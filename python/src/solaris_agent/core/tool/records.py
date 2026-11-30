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
    for key, val in records.items():
        if not key.startswith("call:") or not isinstance(val, dict):
            continue
        if val.get("turnId") != turn_id:
            continue
        sched = val.get("schedule")
        if isinstance(sched, dict):
            order = sched.get("terminalOrder")
            if isinstance(order, int) and order > highest:
                highest = order
    return highest + 1
