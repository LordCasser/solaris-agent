"""Persistent ``delegation:<callRef>`` records and bounded outcome projection (Schema v7)."""

import json
from typing import Any, Mapping

from ..util.json_copy import clone, sanitize_utf8, serialized_prefix
from ..util.time import now

DELEGATION_PREFIX = "delegation:"
OPEN_DELEGATION_STATUSES: frozenset[str] = frozenset({"queued", "running"})
SETTLED_DELEGATION_STATUSES: frozenset[str] = frozenset({
    "completed",
    "failed",
    "cancelled",
    "paused",
    "closed",
})
ABNORMAL_DELEGATION_STATUSES: frozenset[str] = frozenset({
    "failed",
    "cancelled",
    "paused",
    "closed",
})
ALL_DELEGATION_STATUSES: frozenset[str] = OPEN_DELEGATION_STATUSES | SETTLED_DELEGATION_STATUSES

DELEGATION_SUMMARY_MAX_BYTES = 4_096
DELEGATION_OUTPUT_MAX_BYTES = 8_192


def delegation_key(delegation_ref: str) -> str:
    return f"{DELEGATION_PREFIX}{delegation_ref}"


def delegation_change(record: dict[str, Any]) -> dict[str, Any]:
    return {"id": delegation_key(record["delegationRef"]), "value": record}


def parse_delegation_key(key: str) -> str | None:
    if not isinstance(key, str) or not key.startswith(DELEGATION_PREFIX):
        return None
    rest = key[len(DELEGATION_PREFIX):]
    return rest if rest else None


def _truncate_utf8(text: str, max_bytes: int) -> str:
    clean = sanitize_utf8(text)
    raw = clean.encode("utf-8")
    if len(raw) <= max_bytes:
        return clean
    return serialized_prefix(clean, max_bytes)


def build_completed_delegation_outcome(
    *,
    output: Any,
    is_structured_submit: bool,
    summary_text: str | None = None,
) -> dict[str, Any]:
    """Build bounded ``delegation:<callRef>.outcome`` for a completed target turn.

    - Plain-text completion: populate bounded ``summary`` (<= 4096 UTF-8 bytes) and OMIT ``output``.
    - ``submit_turn_output`` completion: populate bounded ``output`` (<= 8192 UTF-8 JSON bytes,
      falling back to ``{"_truncated": True, "bytes": N}``) plus optional bounded ``summary``.
    """
    if not is_structured_submit:
        text = output if isinstance(output, str) else (
            json.dumps(output, ensure_ascii=False, separators=(",", ":"))
            if output is not None
            else ""
        )
        return {
            "status": "completed",
            "summary": _truncate_utf8(text, DELEGATION_SUMMARY_MAX_BYTES),
        }

    out_obj: dict[str, Any] = {"status": "completed"}
    try:
        encoded = json.dumps(output, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    except (TypeError, ValueError):
        encoded = json.dumps(str(output), ensure_ascii=False).encode("utf-8")
        output = str(output)
    if len(encoded) <= DELEGATION_OUTPUT_MAX_BYTES:
        out_obj["output"] = clone(output)
    else:
        out_obj["output"] = {"_truncated": True, "bytes": len(encoded)}
    if isinstance(summary_text, str) and summary_text.strip():
        out_obj["summary"] = _truncate_utf8(summary_text.strip(), DELEGATION_SUMMARY_MAX_BYTES)
    return out_obj


def build_failed_delegation_outcome(
    code: str,
    message: str | None = None,
    details: dict[str, Any] | None = None,
) -> dict[str, Any]:
    err: dict[str, Any] = {"code": code}
    if isinstance(message, str) and message:
        err["message"] = _truncate_utf8(message, 1024)
    if isinstance(details, dict) and details:
        err["details"] = clone(details)
    return {"status": "failed", "error": err}


def build_cancelled_delegation_outcome(message: str | None = None) -> dict[str, Any]:
    err: dict[str, Any] = {"code": "cancelled"}
    if isinstance(message, str) and message:
        err["message"] = _truncate_utf8(message, 1024)
    return {"status": "cancelled", "error": err}


def build_closed_delegation_outcome(message: str | None = None) -> dict[str, Any]:
    err: dict[str, Any] = {"code": "target-closed"}
    if isinstance(message, str) and message:
        err["message"] = _truncate_utf8(message, 1024)
    return {"status": "closed", "error": err}


def build_paused_delegation_outcome(
    pause_reason: str | None,
    pause_note: str | None = None,
) -> dict[str, Any]:
    out: dict[str, Any] = {"status": "paused"}
    if isinstance(pause_reason, str) and pause_reason:
        out["pauseReason"] = pause_reason
    if isinstance(pause_note, str) and pause_note:
        out["pauseNote"] = _truncate_utf8(pause_note, 1024)
    return out


def build_delegation_record(
    *,
    delegation_ref: str,
    delegator_conversation_id: str,
    delegator_turn_id: str,
    target_conversation_id: str,
    kind: str,
    status: str,
    target_turn_id: str | None = None,
    artifact_refs: list[str] | None = None,
    producer_call_refs: dict[str, str] | None = None,
    created_at: str | None = None,
) -> dict[str, Any]:
    """Construct a new ``delegation:<callRef>`` record matching Schema v7."""
    rec: dict[str, Any] = {
        "delegationRef": delegation_ref,
        "kind": kind,
        "delegatorConversationId": delegator_conversation_id,
        "delegatorTurnId": delegator_turn_id,
        "targetConversationId": target_conversation_id,
        "targetTurnId": target_turn_id,
        "status": status,
        "createdAt": created_at or now(),
        "settledAt": None,
        "pauseReason": None,
        "outcome": None,
        "deliveredToDelegator": False,
        "observedByDelegator": False,
    }
    if artifact_refs:
        rec["artifactRefs"] = list(artifact_refs)
    if producer_call_refs:
        rec["producerCallRefs"] = dict(producer_call_refs)
    return rec


def load_all_delegations(
    records: Mapping[str, Any],
    *,
    statuses: frozenset[str] | None = None,
) -> list[dict[str, Any]]:
    """Return active-branch ``delegation:*`` records sorted deterministically, pre-filtering via ``SecondaryMetaIndex`` before ``records.get``."""
    journal = getattr(records, "_journal", None)
    sec = getattr(journal, "secondary_meta", None) if journal is not None else None
    items: list[dict[str, Any]] = []
    if sec is not None and hasattr(sec, "active_delegations"):
        if (
            statuses is not None
            and statuses <= OPEN_DELEGATION_STATUSES
            and hasattr(sec, "active_open_delegations")
        ):
            keys_iter = list(sec.active_open_delegations)
        else:
            keys_iter = list(sec.active_delegations)
        for key in keys_iter:
            if statuses is not None:
                entry = sec.active_delegations.get(key)
                if entry is None or entry[1].get("status") not in statuses:
                    continue
            val = records.get(key)
            if isinstance(val, dict) and (statuses is None or val.get("status") in statuses):
                items.append(val)
    else:
        for key in records:
            if not key.startswith(DELEGATION_PREFIX):
                continue
            val = records.get(key)
            if isinstance(val, dict) and (statuses is None or val.get("status") in statuses):
                items.append(val)
    items.sort(key=lambda d: (d.get("createdAt", ""), d.get("delegationRef", "")))
    return items


def _turn_delegation_index(
    records: Mapping[str, Any],
    delegator_conversation_id: str,
    delegator_turn_id: str,
) -> tuple[Any, set[str] | None]:
    journal = getattr(records, "_journal", None)
    sec = getattr(journal, "secondary_meta", None) if journal is not None else None
    if sec is not None and hasattr(sec, "active_delegations_by_turn"):
        bucket = sec.active_delegations_by_turn.get(
            (delegator_conversation_id, delegator_turn_id)
        )
        return sec, (set(bucket) if bucket else set())
    return None, None


def load_delegations_for_delegator_turn(
    records: Mapping[str, Any],
    delegator_conversation_id: str,
    delegator_turn_id: str,
) -> list[dict[str, Any]]:
    """Return all delegations initiated by ``(delegator_conversation_id, delegator_turn_id)`` in O(turn delegations)."""
    sec, keys = _turn_delegation_index(records, delegator_conversation_id, delegator_turn_id)
    if sec is not None and keys is not None:
        if not keys:
            return []
        items: list[dict[str, Any]] = []
        for key in keys:
            val = records.get(key)
            if (
                isinstance(val, dict)
                and val.get("delegatorConversationId") == delegator_conversation_id
                and val.get("delegatorTurnId") == delegator_turn_id
            ):
                items.append(val)
        items.sort(key=lambda d: (d.get("createdAt", ""), d.get("delegationRef", "")))
        return items
    return [
        d
        for d in load_all_delegations(records)
        if d.get("delegatorConversationId") == delegator_conversation_id
        and d.get("delegatorTurnId") == delegator_turn_id
    ]


def load_open_delegations_for_turn(
    records: Mapping[str, Any],
    delegator_conversation_id: str,
    delegator_turn_id: str,
) -> list[dict[str, Any]]:
    """Return open (``queued`` / ``running``) delegations for ``(delegator_conversation_id, delegator_turn_id)``."""
    sec, keys = _turn_delegation_index(records, delegator_conversation_id, delegator_turn_id)
    if sec is not None and keys is not None:
        if not keys:
            return []
        items: list[dict[str, Any]] = []
        for key in keys:
            entry = sec.active_delegations.get(key)
            if entry is None or entry[1].get("status") not in OPEN_DELEGATION_STATUSES:
                continue
            val = records.get(key)
            if (
                isinstance(val, dict)
                and val.get("status") in OPEN_DELEGATION_STATUSES
                and val.get("delegatorConversationId") == delegator_conversation_id
                and val.get("delegatorTurnId") == delegator_turn_id
            ):
                items.append(val)
        items.sort(key=lambda d: (d.get("createdAt", ""), d.get("delegationRef", "")))
        return items
    return [
        d
        for d in load_delegations_for_delegator_turn(
            records, delegator_conversation_id, delegator_turn_id
        )
        if d.get("status") in OPEN_DELEGATION_STATUSES
    ]


def load_unseen_settled_delegations_for_turn(
    records: Mapping[str, Any],
    delegator_conversation_id: str,
    delegator_turn_id: str,
) -> list[dict[str, Any]]:
    """Return settled delegations for ``(delegator_conversation_id, delegator_turn_id)`` not yet delivered or observed."""
    sec, keys = _turn_delegation_index(records, delegator_conversation_id, delegator_turn_id)
    if sec is not None and keys is not None:
        if not keys:
            return []
        items: list[dict[str, Any]] = []
        for key in keys:
            entry = sec.active_delegations.get(key)
            if entry is None:
                continue
            dm = entry[1]
            if (
                dm.get("status") not in SETTLED_DELEGATION_STATUSES
                or dm.get("deliveredToDelegator") is True
                or dm.get("observedByDelegator") is True
            ):
                continue
            val = records.get(key)
            if (
                isinstance(val, dict)
                and val.get("delegatorConversationId") == delegator_conversation_id
                and val.get("delegatorTurnId") == delegator_turn_id
                and val.get("status") in SETTLED_DELEGATION_STATUSES
                and val.get("deliveredToDelegator") is not True
                and val.get("observedByDelegator") is not True
            ):
                items.append(val)
        items.sort(key=lambda d: (d.get("createdAt", ""), d.get("delegationRef", "")))
        return items
    return [
        d
        for d in load_delegations_for_delegator_turn(
            records, delegator_conversation_id, delegator_turn_id
        )
        if (
            d.get("status") in SETTLED_DELEGATION_STATUSES
            and d.get("deliveredToDelegator") is not True
            and d.get("observedByDelegator") is not True
        )
    ]


def load_open_delegations_targeting(
    records: Mapping[str, Any],
    target_conversation_id: str,
    *,
    target_turn_id: str | None = None,
    statuses: frozenset[str] = OPEN_DELEGATION_STATUSES,
) -> list[dict[str, Any]]:
    """Return open delegations targeting ``target_conversation_id`` (optionally matching ``target_turn_id``)."""
    journal = getattr(records, "_journal", None)
    sec = getattr(journal, "secondary_meta", None) if journal is not None else None
    if sec is not None and hasattr(sec, "active_delegations"):
        keys_iter = (
            list(sec.active_open_delegations)
            if (statuses <= OPEN_DELEGATION_STATUSES and hasattr(sec, "active_open_delegations"))
            else list(sec.active_delegations)
        )
        out: list[dict[str, Any]] = []
        for key in keys_iter:
            entry = sec.active_delegations.get(key)
            if entry is None:
                continue
            dm = entry[1]
            if dm.get("targetConversationId") != target_conversation_id:
                continue
            if dm.get("status") not in statuses:
                continue
            if target_turn_id is not None and dm.get("targetTurnId") != target_turn_id:
                continue
            val = records.get(key)
            if (
                isinstance(val, dict)
                and val.get("targetConversationId") == target_conversation_id
                and val.get("status") in statuses
                and (target_turn_id is None or val.get("targetTurnId") == target_turn_id)
            ):
                out.append(val)
        out.sort(key=lambda d: (d.get("createdAt", ""), d.get("delegationRef", "")))
        return out

    out = []
    for d in load_all_delegations(records, statuses=statuses):
        if d.get("targetConversationId") != target_conversation_id:
            continue
        if target_turn_id is not None and d.get("targetTurnId") != target_turn_id:
            continue
        out.append(d)
    return out


def settle_delegation_record(
    delegation: dict[str, Any],
    *,
    status: str,
    outcome: dict[str, Any] | None = None,
    pause_reason: str | None = None,
    settled_at: str | None = None,
) -> dict[str, Any]:
    """Return a settled copy of ``delegation`` (caller writes via ``delegation_change``)."""
    upd = clone(delegation)
    upd["status"] = status
    upd["settledAt"] = settled_at or now()
    if pause_reason is not None:
        upd["pauseReason"] = pause_reason
    elif status != "paused":
        upd["pauseReason"] = None
    if outcome is not None:
        upd["outcome"] = clone(outcome)
    return upd
