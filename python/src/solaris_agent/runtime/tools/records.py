"""Tool CallRecord helpers, bounded structured error receipts, and schedule terminal ordering."""

import json
from typing import Any

from ...definitions.profile import ERROR_CONTENT_MAX_BYTES
from ...util.json_copy import sanitize_utf8, serialized_inner_json_bytes, serialized_prefix


def call_key(call_ref: str) -> str:
    return f"call:{call_ref}"


def call_change(record: dict[str, Any]) -> dict[str, Any]:
    return {"id": call_key(record["callRef"]), "value": record}


def _fit_error_message(
    base_err: dict[str, Any],
    message: str,
    max_bytes: int,
) -> str | None:
    clean_msg = sanitize_utf8(message)
    empty_enc = json.dumps({"error": {**base_err, "message": ""}}, ensure_ascii=False, separators=(",", ":"))
    if serialized_inner_json_bytes(empty_enc) > max_bytes:
        return None
    lo = 0
    hi = min(len(clean_msg), max_bytes)
    best_enc = empty_enc
    while lo <= hi:
        mid = (lo + hi) // 2
        cand_enc = json.dumps(
            {"error": {**base_err, "message": clean_msg[:mid]}},
            ensure_ascii=False,
            separators=(",", ":"),
        )
        if serialized_inner_json_bytes(cand_enc) <= max_bytes:
            best_enc = cand_enc
            lo = mid + 1
        else:
            hi = mid - 1
    return best_enc


def error_content(code: str, message: str | None = None, extra: dict[str, Any] | None = None) -> str:
    """Serialize structured tool error receipt strictly bounded to ``ERROR_CONTENT_MAX_BYTES`` serialized inner bytes."""
    safe_code = sanitize_utf8(code) if isinstance(code, str) else str(code)
    err: dict[str, Any] = {"code": safe_code}
    if message is not None:
        err["message"] = sanitize_utf8(message) if isinstance(message, str) else str(message)
    if extra:
        err.update(extra)
    encoded = json.dumps({"error": err}, ensure_ascii=False, separators=(",", ":"))
    if serialized_inner_json_bytes(encoded) <= ERROR_CONTENT_MAX_BYTES:
        return encoded

    # Try keeping code + extra while shrinking message to fit ERROR_CONTENT_MAX_BYTES.
    base_with_extra = {k: v for k, v in err.items() if k != "message"}
    if isinstance(err.get("message"), str):
        fitted = _fit_error_message(base_with_extra, err["message"], ERROR_CONTENT_MAX_BYTES)
        if fitted is not None:
            return fitted

    # Drop oversized extra and bound code + message cleanly.
    bounded_code = serialized_prefix(safe_code, 256)
    base_min: dict[str, Any] = {"code": bounded_code}
    if isinstance(err.get("message"), str):
        fitted = _fit_error_message(base_min, err["message"], ERROR_CONTENT_MAX_BYTES)
        if fitted is not None:
            return fitted
    return json.dumps({"error": base_min}, ensure_ascii=False, separators=(",", ":"))


def next_schedule_terminal_order(records: dict[str, Any], turn_id: str) -> int:
    highest = 0
    journal = getattr(records, "_journal", None)
    sec = getattr(journal, "secondary_meta", None) if journal is not None else None
    if sec is not None:
        for _seq, c_meta in sec.active_calls.values():
            if c_meta.get("turnId") != turn_id:
                continue
            order = c_meta.get("scheduleTerminalOrder")
            if isinstance(order, int) and order > highest:
                highest = order
        return highest + 1
    for key in records:
        if not key.startswith("call:"):
            continue
        val = records.get(key)
        if not isinstance(val, dict):
            continue
        if val.get("turnId") != turn_id:
            continue
        sched = val.get("schedule")
        if isinstance(sched, dict):
            order = sched.get("terminalOrder")
            if isinstance(order, int) and order > highest:
                highest = order
    return highest + 1
