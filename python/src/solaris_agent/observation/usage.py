"""Read-only usage aggregation (totals + byConversation + byModel + byPurpose + snapshot)."""

from typing import Any


def _empty_bucket() -> dict[str, Any]:
    return {
        "attempts": 0,
        "tokens": {
            "input": 0,
            "output": 0,
            "cacheRead": 0,
            "cacheWrite": 0,
            "reasoning": 0,
            "total": 0,
        },
    }


def _add_usage(bucket: dict[str, Any], usage: dict[str, Any]) -> None:
    bucket["attempts"] += 1
    tok = bucket["tokens"]
    inp = int(usage.get("input", 0))
    out = int(usage.get("output", 0))
    cr = int(usage.get("cacheRead", 0))
    cw = int(usage.get("cacheWrite", 0))
    rs = int(usage.get("reasoning", 0))
    tok["input"] += inp
    tok["output"] += out
    tok["cacheRead"] += cr
    tok["cacheWrite"] += cw
    tok["reasoning"] += rs
    tok["total"] += inp + out


def project_usage(
    records: dict[str, Any],
    *,
    conversation_id: str | None = None,
    turn_id: str | None = None,
    commit_seq: int | None = None,
) -> dict[str, Any]:
    """Aggregate committed model attempt usage into totals, byConversation, byModel, and byPurpose.

    Counts EVERY terminal/interrupted attempt carrying confirmed usage (not only succeeded),
    so interrupted/aborted/schema-failed model calls retain exact token accounting.
    """
    totals = _empty_bucket()
    by_conv: dict[str, dict[str, Any]] = {}
    by_model: dict[str, dict[str, Any]] = {}
    by_purpose: dict[str, dict[str, Any]] = {}

    journal = getattr(records, "_journal", None)
    if journal is not None and hasattr(journal, "iter_attempt_metas"):
        for val in journal.iter_attempt_metas():
            status = val.get("status")
            usage = val.get("usage")
            has_usage = isinstance(usage, dict) and bool(usage)
            if status != "succeeded" and not has_usage:
                continue
            cid = val.get("conversationId")
            tid = val.get("turnId")
            if conversation_id is not None and cid != conversation_id:
                continue
            if turn_id is not None and tid != turn_id:
                continue
            if not isinstance(usage, dict):
                usage = {}
            _add_usage(totals, usage)
            if isinstance(cid, str) and cid:
                bucket = by_conv.setdefault(cid, _empty_bucket())
                _add_usage(bucket, usage)
            model_key = val.get("model")
            if isinstance(model_key, str) and model_key:
                mb = by_model.setdefault(model_key, _empty_bucket())
                _add_usage(mb, usage)
            purpose = val.get("purpose") or "turn"
            if isinstance(purpose, str) and purpose:
                pb = by_purpose.setdefault(purpose, _empty_bucket())
                _add_usage(pb, usage)
    else:
        for key in records:
            if not key.startswith("attempt:"):
                continue
            val = records.get(key)
            if not isinstance(val, dict):
                continue
            status = val.get("status")
            usage = val.get("usage")
            has_usage = isinstance(usage, dict) and bool(usage)
            if status != "succeeded" and not has_usage:
                continue
            cid = val.get("conversationId")
            tid = val.get("turnId")
            if conversation_id is not None and cid != conversation_id:
                continue
            if turn_id is not None and tid != turn_id:
                continue
            if not isinstance(usage, dict):
                usage = {}
            _add_usage(totals, usage)
            if isinstance(cid, str) and cid:
                bucket = by_conv.setdefault(cid, _empty_bucket())
                _add_usage(bucket, usage)
            model_key = val.get("model")
            if isinstance(model_key, str) and model_key:
                mb = by_model.setdefault(model_key, _empty_bucket())
                _add_usage(mb, usage)
            purpose = val.get("purpose") or "turn"
            if isinstance(purpose, str) and purpose:
                pb = by_purpose.setdefault(purpose, _empty_bucket())
                _add_usage(pb, usage)

    by_conversation = [
        {"conversationId": cid, "usage": by_conv[cid]}
        for cid in sorted(by_conv)
    ]
    by_model_list = [
        {"model": m, "usage": by_model[m]}
        for m in sorted(by_model)
    ]
    by_purpose_list = [
        {"purpose": p, "usage": by_purpose[p]}
        for p in sorted(by_purpose)
    ]
    return {
        "totals": totals,
        "byConversation": by_conversation,
        "byModel": by_model_list,
        "byPurpose": by_purpose_list,
        "snapshot": {"commitSeq": commit_seq or 0},
    }
