"""Tool CallRecord helpers, structured error receipts, and schedule terminal ordering."""

import json
from typing import Any


def call_key(call_ref: str) -> str:
    return f"call:{call_ref}"


def call_change(record: dict[str, Any]) -> dict[str, Any]:
    return {"id": call_key(record["callRef"]), "value": record}


def error_content(code: str, message: str | None = None, extra: dict[str, Any] | None = None) -> str:
    err: dict[str, Any] = {"code": code}
    if message is not None:
        err["message"] = message
    if extra:
        err.update(extra)
    return json.dumps({"error": err}, ensure_ascii=False, separators=(",", ":"))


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
