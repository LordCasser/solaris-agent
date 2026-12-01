"""Scheduling history projection & durable BoundaryCommit materialization (Layer 2)."""

import json
from typing import Any

from ...records.synthetic import build_synthetic_exchange, materialize_synthetic_pair
from ..tools.records import call_change


def _iter_turn_scheduled_calls(
    records: dict[str, Any],
    *,
    conversation_id: str,
    turn_id: str,
):
    journal = getattr(records, "_journal", None)
    sec = getattr(journal, "secondary_meta", None) if journal is not None else None
    if sec is not None:
        for cref, (_seq, c_meta) in sec.active_calls.items():
            if c_meta.get("conversationId") != conversation_id or c_meta.get("turnId") != turn_id:
                continue
            if c_meta.get("scheduleAck") not in ("running", "queued"):
                continue
            if c_meta.get("scheduleDelivered") is True:
                continue
            val = records.get(f"call:{cref}")
            if isinstance(val, dict):
                yield val
        return
    for key in records:
        if not key.startswith("call:"):
            continue
        value = records.get(key)
        if not isinstance(value, dict):
            continue
        if value.get("conversationId") != conversation_id or value.get("turnId") != turn_id:
            continue
        yield value


def collect_undelivered_late_settled(
    records: dict[str, Any],
    *,
    conversation_id: str,
    turn_id: str,
) -> list[dict[str, Any]]:
    """Return scheduled calls from this turn that got running/queued ACK, later settled, and were NOT yet committed into durable history."""
    found: list[tuple[int, str, dict[str, Any]]] = []
    for value in _iter_turn_scheduled_calls(records, conversation_id=conversation_id, turn_id=turn_id):
        sched = value.get("schedule")
        if not isinstance(sched, dict):
            continue
        if sched.get("ack") not in ("running", "queued"):
            continue
        if value.get("status") == "running":
            continue
        if sched.get("delivered") is True:
            continue
        order = int(sched.get("terminalOrder", 0))
        found.append((order, str(value.get("callRef") or ""), value))
    found.sort(key=lambda t: (t[0], t[1]))
    return [item for _, _, item in found]


def materialize_late_scheduling_results(
    records: dict[str, Any],
    *,
    conversation_id: str,
    turn_id: str,
    request_id: str,
    next_msg_index: int,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], int]:
    """Convert undelivered late-settled scheduled calls into durable paired synthetic history messages + call marks (P0-4 / P1-3).

    Because settled results are durably appended into ``conv:<cid>:msg:*`` at BoundaryCommit,
    they survive into Turn 2+, are visible to ``sideband``/``compaction``/``recall_context``,
    and never shift the KV-cache prefix on later steps!
    """
    undelivered = collect_undelivered_late_settled(
        records,
        conversation_id=conversation_id,
        turn_id=turn_id,
    )
    if not undelivered:
        return [], [], next_msg_index

    settled_items: list[dict[str, Any]] = []
    settled_image_parts: list[dict[str, Any]] = []
    call_updates: list[dict[str, Any]] = []
    for rec in undelivered:
        sched = rec.get("schedule") or {}
        status = rec.get("status")
        settled_items.append({
            "callId": sched.get("callId") or rec.get("callId"),
            "callRef": rec.get("callRef"),
            "name": rec.get("name"),
            "status": status,
            "content": sched.get("content", rec.get("receiptContent", "")),
            "isError": bool(rec.get("receiptIsError", status in ("failed", "not-executed"))),
        })
        for p in (sched.get("parts") or rec.get("receiptParts") or ()):
            if isinstance(p, dict) and p.get("type") == "image":
                settled_image_parts.append(p)
        upd_rec = {
            **rec,
            "schedule": {**sched, "delivered": True},
        }
        call_updates.append(call_change(upd_rec))

    exchange = build_synthetic_exchange(
        tool_name="tool_scheduling_results",
        arguments={"settledCount": len(settled_items), "view": "settled"},
        result={"settled": settled_items},
        is_error=False,
    )
    a_msg, t_msg = materialize_synthetic_pair(
        exchange,
        start_index=next_msg_index,
        turn_id=turn_id,
        request_id=request_id,
    )
    if settled_image_parts:
        t_msg["parts"] = [{"type": "text", "text": t_msg["content"]}, *settled_image_parts]
    return call_updates, [a_msg, t_msg], next_msg_index + 2


def build_scheduling_delivery_messages(
    *,
    records: dict[str, Any],
    conversation_id: str,
    turn_id: str,
    include_active_status: bool = True,
) -> list[dict[str, Any]]:
    """Project only still-active (or not-yet-materialized) scheduled tasks at the tail for mid-turn visibility."""
    late_settled: list[tuple[int, dict[str, Any]]] = []
    still_active: list[dict[str, Any]] = []

    for value in _iter_turn_scheduled_calls(records, conversation_id=conversation_id, turn_id=turn_id):
        sched = value.get("schedule")
        if not isinstance(sched, dict):
            continue
        ack = sched.get("ack")
        if ack not in ("running", "queued"):
            continue
        status = value.get("status")
        if status == "running":
            still_active.append({
                "callId": sched.get("callId") or value.get("callId"),
                "callRef": value.get("callRef"),
                "name": value.get("name"),
                "status": "running" if value.get("dispatchStarted") else "queued",
            })
        elif sched.get("delivered") is not True:
            order = int(sched.get("terminalOrder", 0))
            late_settled.append((
                order,
                {
                    "callId": sched.get("callId") or value.get("callId"),
                    "callRef": value.get("callRef"),
                    "name": value.get("name"),
                    "status": status,
                    "content": sched.get("content", value.get("receiptContent", "")),
                    "isError": bool(value.get("receiptIsError", status in ("failed", "not-executed"))),
                    "_imageParts": [
                        p
                        for p in (sched.get("parts") or value.get("receiptParts") or ())
                        if isinstance(p, dict) and p.get("type") == "image"
                    ],
                },
            ))

    if not late_settled and not (include_active_status and still_active):
        return []

    late_settled.sort(key=lambda pair: (pair[0], pair[1].get("callRef") or ""))
    settled_image_parts: list[dict[str, Any]] = []
    settled_items: list[dict[str, Any]] = []
    for _, raw_item in late_settled:
        imgs = raw_item.pop("_imageParts", None) or []
        settled_image_parts.extend(imgs)
        settled_items.append(raw_item)
    call_id = f"sched_{turn_id[:8]}_{len(settled_items)}_{len(still_active)}"
    payload: dict[str, Any] = {}
    if settled_items:
        payload["settled"] = settled_items
    if include_active_status and still_active:
        payload["active"] = still_active

    assistant_msg = {
        "role": "assistant",
        "content": "",
        "blocks": [],
        "synthetic": True,
        "toolCalls": [
            {
                "id": call_id,
                "name": "tool_scheduling_results",
                "arguments": json.dumps(
                    {
                        "settledCount": len(settled_items),
                        "activeCount": len(still_active) if include_active_status else 0,
                    },
                    ensure_ascii=False,
                    separators=(",", ":"),
                ),
            }
        ],
    }
    tool_content = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    tool_msg: dict[str, Any] = {
        "role": "tool",
        "callId": call_id,
        "name": "tool_scheduling_results",
        "synthetic": True,
        "content": tool_content,
    }
    if settled_image_parts:
        tool_msg["parts"] = [{"type": "text", "text": tool_content}, *settled_image_parts]
    return [assistant_msg, tool_msg]
