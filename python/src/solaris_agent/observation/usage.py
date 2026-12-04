"""Read-only usage aggregation (usage-statistics@0.4.0) and confirmed session token lower bound."""

from typing import Any, Mapping

from ..errors import ServiceError
from ..records.attempt import ATTEMPT_PREFIX, MAX_SAFE_INT, parse_attempt_key
from ..records.summary import USAGE_FIELDS, extract_attempt_meta


def _safe_add(a: int, b: int) -> int:
    total = a + b
    if total < 0 or total > MAX_SAFE_INT:
        raise ServiceError("usage-overflow", 503)
    return total


def _is_suffixed_attempt_key(key: str) -> bool:
    parsed = parse_attempt_key(key)
    return parsed is not None and parsed[1] is not None


class _UsageAcc:
    __slots__ = (
        "attempts",
        "incomplete_attempts",
        "observed",
        "reported",
        "final",
        "final_input_sum",
        "eligible_attempts",
        "eligible_input_tokens",
        "hit_tokens",
        "non_read_input_sum",
    )

    def __init__(self) -> None:
        self.attempts = 0
        self.incomplete_attempts = 0
        self.observed: dict[str, int] = {f: 0 for f in USAGE_FIELDS}
        self.reported: dict[str, int] = {f: 0 for f in USAGE_FIELDS}
        self.final: dict[str, int] = {f: 0 for f in USAGE_FIELDS}
        self.final_input_sum = 0
        self.eligible_attempts = 0
        self.eligible_input_tokens = 0
        self.hit_tokens = 0
        self.non_read_input_sum = 0

    def add(self, usage: dict[str, int] | None, final_fields: list[str] | None) -> None:
        self.attempts += 1
        u = usage or {}
        ff = set(final_fields or ())

        for field in USAGE_FIELDS:
            if field in u:
                self.observed[field] = _safe_add(self.observed[field], u[field])
                self.reported[field] += 1
                if field in ff:
                    self.final[field] += 1

        input_final = "input" in ff and "input" in u
        output_final = "output" in ff and "output" in u
        cache_read_final = "cacheRead" in ff and "cacheRead" in u

        if not (input_final and output_final):
            self.incomplete_attempts += 1

        if input_final:
            self.final_input_sum = _safe_add(self.final_input_sum, u["input"])

        if input_final and cache_read_final:
            diff = u["input"] - u["cacheRead"]
            if diff < 0:
                raise ServiceError("corrupt-session", 503)
            self.eligible_attempts += 1
            self.eligible_input_tokens = _safe_add(self.eligible_input_tokens, u["input"])
            self.hit_tokens = _safe_add(self.hit_tokens, u["cacheRead"])
            self.non_read_input_sum = _safe_add(self.non_read_input_sum, diff)

    def finalize(self) -> dict[str, Any]:
        tokens: dict[str, Any] = {}
        for field in USAGE_FIELDS:
            if self.attempts == 0:
                obs_val: int | None = 0
            elif self.reported[field] == 0:
                obs_val = None
            else:
                obs_val = self.observed[field]
            tokens[field] = {
                "observed": obs_val,
                "reportedAttempts": self.reported[field],
                "finalAttempts": self.final[field],
            }

        if self.attempts == 0:
            total_val: int | None = 0
        elif self.incomplete_attempts == 0:
            total_val = _safe_add(self.observed["input"], self.observed["output"])
        else:
            total_val = None
        tokens["total"] = total_val

        hit_rate = (
            self.hit_tokens / self.eligible_input_tokens
            if self.eligible_input_tokens > 0
            else None
        )
        attempt_coverage = (
            self.eligible_attempts / self.attempts
            if self.attempts > 0
            else None
        )
        input_coverage = (
            self.eligible_input_tokens / self.final_input_sum
            if (
                self.attempts > 0
                and self.final["input"] == self.attempts
                and self.final_input_sum > 0
            )
            else None
        )
        if self.attempts == 0:
            non_read_input: int | None = 0
        elif self.eligible_attempts == self.attempts:
            non_read_input = self.non_read_input_sum
        else:
            non_read_input = None

        return {
            "attempts": self.attempts,
            "incompleteAttempts": self.incomplete_attempts,
            "tokens": tokens,
            "cache": {
                "eligibleAttempts": self.eligible_attempts,
                "eligibleInputTokens": self.eligible_input_tokens,
                "hitTokens": self.hit_tokens,
                "hitRate": hit_rate,
                "attemptCoverage": attempt_coverage,
                "inputCoverage": input_coverage,
                "nonReadInputTokens": non_read_input,
            },
        }


def _collect_unique_attempt_metas(records: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Collect, validate, and deduplicate every physical-branch attempt by ``(requestRef, number)``.

    Uses warm ``journal.iter_attempt_metas()`` (0 pread) when available and produces
    byte-for-byte identical validation and deduplication on cold dict fallbacks.
    """
    journal = getattr(records, "_journal", None)
    raw_metas: list[dict[str, Any]] = []
    if journal is not None and hasattr(journal, "iter_attempt_metas"):
        for meta in journal.iter_attempt_metas():
            raw_metas.append(meta)
    else:
        for key in records:
            if not key.startswith(ATTEMPT_PREFIX):
                continue
            val = records.get(key)
            if val is None:
                continue
            if not isinstance(val, dict):
                raise ServiceError("corrupt-session", 503)
            raw_metas.append(extract_attempt_meta(key, val))

    groups: dict[tuple[str, int], list[dict[str, Any]]] = {}
    for meta in raw_metas:
        if meta.get("malformed") is True:
            raise ServiceError("corrupt-session", 503)
        req_ref = meta.get("requestRef")
        num = meta.get("number")
        if not isinstance(req_ref, str) or not req_ref or type(num) is not int or num < 1:
            raise ServiceError("corrupt-session", 503)
        groups.setdefault((req_ref, num), []).append(meta)

    unique: list[dict[str, Any]] = []
    for group in groups.values():
        settled = [m for m in group if m.get("status") != "pending"]
        if settled:
            chosen = next(
                (m for m in settled if _is_suffixed_attempt_key(str(m.get("key", "")))),
                settled[0],
            )
            chosen_digest = chosen.get("digest")
            for other in settled:
                if other is chosen:
                    continue
                if other.get("digest") != chosen_digest:
                    raise ServiceError("corrupt-session", 503)
            unique.append(chosen)
        else:
            chosen = next(
                (m for m in group if _is_suffixed_attempt_key(str(m.get("key", "")))),
                group[0],
            )
            unique.append(chosen)
    return unique


def confirmed_session_tokens_lower_bound(records: Mapping[str, Any]) -> int:
    """Compute exact confirmed token lower bound across all physical branches.

    Sums ONLY ``finalFields``-confirmed ``input`` and ``output`` per unique attempt
    (ignoring provisional unconfirmed streaming snapshots and missing fields).
    Raises ``503 usage-overflow`` if the sum exceeds ``9007199254740991``.
    """
    total = 0
    for meta in _collect_unique_attempt_metas(records):
        u = meta.get("usage")
        ff = meta.get("finalFields")
        if not isinstance(u, dict) or not isinstance(ff, list) or not ff:
            continue
        ff_set = set(ff)
        if "input" in ff_set and "input" in u:
            total = _safe_add(total, u["input"])
        if "output" in ff_set and "output" in u:
            total = _safe_add(total, u["output"])
    return total


def project_usage(
    records: Mapping[str, Any],
    *,
    conversation_id: str | None = None,
    turn_id: str | None = None,
    purpose: str | None = None,
    commit_seq: int | None = None,
) -> dict[str, Any]:
    """Aggregate committed model attempt usage per ``usage-statistics@0.4.0``.

    Includes EVERY unique ``(requestRef, number)`` attempt across all physical branches
    (including non-``succeeded`` zero-usage attempts), distinguishes ``None`` from ``0``,
    sorts group keys by ASCII/Unicode codepoint ascending, and raises ``503 corrupt-session``
    on malformed/conflicting attempt records or ``503 usage-overflow`` on safe-int overflow.
    """
    totals = _UsageAcc()
    by_model: dict[str, _UsageAcc] = {}
    by_conv: dict[str, _UsageAcc] = {}
    by_purpose: dict[str, _UsageAcc] = {}

    for meta in _collect_unique_attempt_metas(records):
        cid = meta.get("conversationId")
        tid = meta.get("turnId")
        eff_purpose = meta.get("purpose") or "turn"
        if conversation_id is not None and cid != conversation_id:
            continue
        if turn_id is not None and tid != turn_id:
            continue
        if purpose is not None and eff_purpose != purpose:
            continue

        usage = meta.get("usage")
        final_fields = meta.get("finalFields")
        totals.add(usage, final_fields)

        if isinstance(cid, str) and cid:
            by_conv.setdefault(cid, _UsageAcc()).add(usage, final_fields)
        model_key = meta.get("model")
        if isinstance(model_key, str) and model_key:
            by_model.setdefault(model_key, _UsageAcc()).add(usage, final_fields)
        if isinstance(eff_purpose, str) and eff_purpose:
            by_purpose.setdefault(eff_purpose, _UsageAcc()).add(usage, final_fields)

    scope: dict[str, Any] = {}
    if conversation_id is not None:
        scope["conversationId"] = conversation_id
    if turn_id is not None:
        scope["turnId"] = turn_id
    if purpose is not None:
        scope["purpose"] = purpose

    return {
        "scope": scope,
        "snapshot": {"commitSeq": commit_seq or 0},
        "totals": totals.finalize(),
        "byModel": [
            {"model": model_key, "usage": by_model[model_key].finalize()}
            for model_key in sorted(by_model)
        ],
        "byConversation": [
            {"conversationId": cid, "usage": by_conv[cid].finalize()}
            for cid in sorted(by_conv)
        ],
        "byPurpose": [
            {"purpose": p, "usage": by_purpose[p].finalize()}
            for p in sorted(by_purpose)
        ],
    }
