"""Tool CallRecord helpers, bounded structured error receipts, and schedule terminal ordering."""

from collections.abc import Mapping
import json
from typing import Any

from ...definitions.profile import ERROR_CONTENT_MAX_BYTES
from ...util.json_copy import (
    parse_strict_finite_json,
    sanitize_utf8,
    serialized_inner_json_bytes,
    serialized_prefix,
)

ERROR_CODE_MAX_BYTES = 256

SAFE_BUILTIN_TOOL_NAMES: frozenset[str] = frozenset({
    "read_artifact",
    "recall_context",
    "search_tools",
    "search_skills",
    "load_skill",
    "conversation_observe",
    "conversation_ask",
    "submit_turn_output",
})


def is_call_idempotent(surface: Any, call_name: str) -> bool:
    """Return True iff ``call_name`` is known replay-safe / idempotent at admission/dispatch time."""
    if not isinstance(call_name, str) or not call_name:
        return False
    if call_name in SAFE_BUILTIN_TOOL_NAMES:
        return True
    tools = getattr(surface, "all_tools", None)
    if not isinstance(tools, dict):
        tools = getattr(surface, "tools", None)
    if isinstance(tools, dict):
        tdef = tools.get(call_name)
        if tdef is not None:
            return getattr(tdef, "replay", None) == "safe" or getattr(tdef, "idempotent", False) is True
    return False


def resolve_call_replay(surface: Any, call_name: str, tool_def: Any = None) -> str:
    """Resolve persisted ``'safe' | 'unsafe'`` replay attribute at admission/dispatch time."""
    if tool_def is not None:
        if getattr(tool_def, "replay", None) == "safe" or getattr(tool_def, "idempotent", False) is True:
            return "safe"
        return "unsafe"
    return "safe" if is_call_idempotent(surface, call_name) else "unsafe"


def is_persisted_call_replay_safe(call_record: Mapping[str, Any]) -> bool:
    """Classify an already-dispatched ``call:*`` strictly from persisted ``replay``.

    NEVER consults live ``host._surface``.
    - ``call_record.get("replay") == "safe"`` -> ``True``
    - ``call_record.get("replay") == "unsafe"`` -> ``False``
    - Legacy journal record missing ``"replay"`` -> ``True`` ONLY for built-in safe system tools,
      conservatively ``False`` for all host/domain tools.
    """
    replay = call_record.get("replay")
    if replay == "safe":
        return True
    if replay == "unsafe":
        return False
    name = call_record.get("name")
    return isinstance(name, str) and name in SAFE_BUILTIN_TOOL_NAMES


def call_key(call_ref: str) -> str:
    return f"call:{call_ref}"


def call_change(record: dict[str, Any]) -> dict[str, Any]:
    return {"id": call_key(record["callRef"]), "value": record}


def _sanitize_details(details: Any) -> dict[str, Any] | None:
    if not isinstance(details, dict) or not details:
        return None
    try:
        raw = json.dumps(details, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    except (TypeError, ValueError):
        return None
    ok, clean = parse_strict_finite_json(sanitize_utf8(raw))
    if not ok or not isinstance(clean, dict) or not clean:
        return None
    return clean


def _fit_error_message_with_record(
    base_err: dict[str, Any],
    message: str,
    max_bytes: int,
) -> tuple[str, dict[str, Any]] | None:
    clean_msg = sanitize_utf8(message)
    empty_rec = {**base_err, "message": ""}
    empty_enc = json.dumps({"error": empty_rec}, ensure_ascii=False, separators=(",", ":"))
    if serialized_inner_json_bytes(empty_enc) > max_bytes:
        return None
    lo = 0
    hi = min(len(clean_msg), max_bytes)
    best_enc = empty_enc
    best_rec = empty_rec
    while lo <= hi:
        mid = (lo + hi) // 2
        cand_rec = {**base_err, "message": clean_msg[:mid]}
        cand_enc = json.dumps(
            {"error": cand_rec},
            ensure_ascii=False,
            separators=(",", ":"),
        )
        if serialized_inner_json_bytes(cand_enc) <= max_bytes:
            best_enc = cand_enc
            best_rec = cand_rec
            lo = mid + 1
        else:
            hi = mid - 1
    return best_enc, best_rec


def bounded_error_receipt_and_record(
    code: str,
    message: str | None = None,
    details: dict[str, Any] | None = None,
) -> tuple[str, dict[str, Any]]:
    """Return ``(receipt_json, error_record)`` strictly bounded to ``ERROR_CONTENT_MAX_BYTES``.

    Caps ``code`` to ``<= 256`` serialized UTF-8 bytes even on the fast path. On overflow,
    preserves structured ``details`` first by binary-searching ``message`` on UTF-8 code points
    (and omitting ``message`` if needed) before ever dropping ``details``.
    """
    safe_code = sanitize_utf8(code) if isinstance(code, str) else sanitize_utf8(str(code))
    bounded_code = serialized_prefix(safe_code, ERROR_CODE_MAX_BYTES)
    clean_msg: str | None = None
    if message is not None:
        clean_msg = sanitize_utf8(message) if isinstance(message, str) else sanitize_utf8(str(message))
    clean_details = _sanitize_details(details)

    err: dict[str, Any] = {"code": bounded_code}
    if clean_msg is not None:
        err["message"] = clean_msg
    if clean_details is not None:
        err["details"] = clean_details
    encoded = json.dumps({"error": err}, ensure_ascii=False, separators=(",", ":"))
    if serialized_inner_json_bytes(encoded) <= ERROR_CONTENT_MAX_BYTES:
        return encoded, err

    # Preserve details first: shrink message on code-point boundaries, or drop message if details alone fits.
    if clean_details is not None:
        base_with_details: dict[str, Any] = {"code": bounded_code, "details": clean_details}
        if clean_msg is not None:
            fitted = _fit_error_message_with_record(base_with_details, clean_msg, ERROR_CONTENT_MAX_BYTES)
            if fitted is not None:
                return fitted
        details_only_enc = json.dumps({"error": base_with_details}, ensure_ascii=False, separators=(",", ":"))
        if serialized_inner_json_bytes(details_only_enc) <= ERROR_CONTENT_MAX_BYTES:
            return details_only_enc, base_with_details

    # Drop oversized details and bound code + message cleanly.
    base_min: dict[str, Any] = {"code": bounded_code}
    if clean_msg is not None:
        fitted = _fit_error_message_with_record(base_min, clean_msg, ERROR_CONTENT_MAX_BYTES)
        if fitted is not None:
            return fitted
    return json.dumps({"error": base_min}, ensure_ascii=False, separators=(",", ":")), base_min


def error_content(code: str, message: str | None = None, extra: dict[str, Any] | None = None) -> str:
    """Serialize structured tool error receipt strictly bounded to ``ERROR_CONTENT_MAX_BYTES`` serialized inner bytes."""
    if not extra:
        receipt, _ = bounded_error_receipt_and_record(code, message)
        return receipt
    safe_code = sanitize_utf8(code) if isinstance(code, str) else sanitize_utf8(str(code))
    bounded_code = serialized_prefix(safe_code, ERROR_CODE_MAX_BYTES)
    clean_msg: str | None = None
    if message is not None:
        clean_msg = sanitize_utf8(message) if isinstance(message, str) else sanitize_utf8(str(message))
    err: dict[str, Any] = {"code": bounded_code}
    if clean_msg is not None:
        err["message"] = clean_msg
    err.update(extra)
    encoded = json.dumps({"error": err}, ensure_ascii=False, separators=(",", ":"))
    if serialized_inner_json_bytes(encoded) <= ERROR_CONTENT_MAX_BYTES:
        return encoded

    # Try keeping code + extra while shrinking or omitting message to fit ERROR_CONTENT_MAX_BYTES.
    base_with_extra = {k: v for k, v in err.items() if k != "message"}
    if isinstance(err.get("message"), str):
        fitted = _fit_error_message_with_record(base_with_extra, err["message"], ERROR_CONTENT_MAX_BYTES)
        if fitted is not None:
            return fitted[0]
    extra_only_enc = json.dumps({"error": base_with_extra}, ensure_ascii=False, separators=(",", ":"))
    if serialized_inner_json_bytes(extra_only_enc) <= ERROR_CONTENT_MAX_BYTES:
        return extra_only_enc

    # Drop oversized extra and bound code + message cleanly.
    base_min: dict[str, Any] = {"code": bounded_code}
    if isinstance(err.get("message"), str):
        fitted = _fit_error_message_with_record(base_min, err["message"], ERROR_CONTENT_MAX_BYTES)
        if fitted is not None:
            return fitted[0]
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
