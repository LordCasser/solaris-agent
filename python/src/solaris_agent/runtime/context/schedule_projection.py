"""Scheduling history projection & row-budgeted durable BoundaryCommit materialization (Layer 2)."""

import json
from typing import Any

from ...records.conversation import message_change
from ...records.runtime_event import (
    EVENT_TOOL_SCHEDULING_RESULTS,
    build_staged_event,
    build_transient_event,
    materialize_runtime_event,
)
from ..tools.records import call_change

LATE_SCHEDULING_ROW_CAP_BYTES = 768 * 1024
_JOURNAL_ROW_ENVELOPE_OVERHEAD = 64


def _scheduled_call_content(call: dict[str, Any]) -> Any:
    """Read scheduled call result content, falling back to non-running ``receiptContent``."""
    sched = call.get("schedule")
    if isinstance(sched, dict) and sched.get("content") is not None:
        return sched["content"]
    if call.get("status") != "running":
        return call.get("receiptContent")
    return None


def _scheduled_call_parts(call: dict[str, Any]) -> Any:
    """Read scheduled call multimodal parts, falling back to non-running ``receiptParts``."""
    sched = call.get("schedule")
    if isinstance(sched, dict) and sched.get("parts") is not None:
        return sched["parts"]
    if call.get("status") != "running":
        return call.get("receiptParts")
    return None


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


def _select_late_settled_batch(
    undelivered: list[dict[str, Any]],
    *,
    conversation_id: str,
    turn_id: str,
    request_id: str,
    next_msg_index: int,
    max_row_bytes: int = LATE_SCHEDULING_ROW_CAP_BYTES,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]], dict[str, Any] | None]:
    """Select the maximal prefix of ``undelivered`` whose ENTIRE physical commit row fits ``<= max_row_bytes``.

    Guarantees strict single-item forward progress even if the first item alone exceeds ``max_row_bytes``.
    Accounts for the single ``role: 'event'`` record (including ``parts``) PLUS all selected ``call_updates``.
    """
    selected_items: list[dict[str, Any]] = []
    selected_image_parts: list[dict[str, Any]] = []
    selected_updates: list[dict[str, Any]] = []
    selected_msg: dict[str, Any] | None = None
    updates_bytes = 0

    for rec in undelivered:
        sched = rec.get("schedule") or {}
        status = rec.get("status")
        content_val = _scheduled_call_content(rec)
        parts_val = _scheduled_call_parts(rec)
        item = {
            "callId": sched.get("callId") or rec.get("callId"),
            "callRef": rec.get("callRef"),
            "name": rec.get("name"),
            "status": status,
            "content": content_val if isinstance(content_val, str) else "",
            "isError": bool(rec.get("receiptIsError", status in ("failed", "not-executed"))),
        }
        imgs = [
            p
            for p in (parts_val or ())
            if isinstance(p, dict) and p.get("type") == "image"
        ]
        upd_sched = {k: v for k, v in sched.items() if k not in ("content", "parts")}
        upd_sched["delivered"] = True
        upd_rec = {
            **rec,
            "schedule": upd_sched,
        }
        c_upd = call_change(upd_rec)
        c_upd_bytes = (
            len(json.dumps(c_upd, ensure_ascii=False, separators=(",", ":")).encode("utf-8")) + 1
        )

        trial_items = [*selected_items, item]
        trial_imgs = [*selected_image_parts, *imgs]
        content_str = json.dumps({"settled": trial_items}, ensure_ascii=False, separators=(",", ":"))
        ev_parts = (
            [{"type": "text", "text": content_str}, *trial_imgs]
            if trial_imgs
            else None
        )
        ev_spec = build_staged_event(
            event=EVENT_TOOL_SCHEDULING_RESULTS,
            content=content_str,
            parts=ev_parts,
            meta={"settledCount": len(trial_items), "view": "settled"},
        )
        trial_msg = materialize_runtime_event(
            ev_spec,
            index=next_msg_index,
            turn_id=turn_id,
            request_id=request_id,
        )

        msg_bytes = (
            len(
                json.dumps(
                    message_change(conversation_id, trial_msg),
                    ensure_ascii=False,
                    separators=(",", ":"),
                ).encode("utf-8")
            )
            + 1
        )
        projected_row_bytes = (
            _JOURNAL_ROW_ENVELOPE_OVERHEAD + updates_bytes + c_upd_bytes + msg_bytes
        )
        if selected_items and projected_row_bytes > max_row_bytes:
            break

        selected_items = trial_items
        selected_image_parts = trial_imgs
        selected_updates.append(c_upd)
        updates_bytes += c_upd_bytes
        selected_msg = trial_msg

    return selected_updates, selected_items, selected_image_parts, selected_msg


def materialize_late_scheduling_results(
    records: dict[str, Any],
    *,
    conversation_id: str,
    turn_id: str,
    request_id: str,
    next_msg_index: int,
    max_row_bytes: int = LATE_SCHEDULING_ROW_CAP_BYTES,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], int]:
    """Convert undelivered late-settled scheduled calls into a durable ``role: 'event'`` message + call marks."""
    undelivered = collect_undelivered_late_settled(
        records,
        conversation_id=conversation_id,
        turn_id=turn_id,
    )
    if not undelivered:
        return [], [], next_msg_index

    call_updates, _items, _imgs, ev_msg = _select_late_settled_batch(
        undelivered,
        conversation_id=conversation_id,
        turn_id=turn_id,
        request_id=request_id,
        next_msg_index=next_msg_index,
        max_row_bytes=max_row_bytes,
    )
    if ev_msg is None:
        return [], [], next_msg_index
    return call_updates, [ev_msg], next_msg_index + 1


def build_scheduling_delivery_messages(
    *,
    records: dict[str, Any],
    conversation_id: str,
    turn_id: str,
    include_active_status: bool = True,
    max_row_bytes: int = LATE_SCHEDULING_ROW_CAP_BYTES,
) -> list[dict[str, Any]]:
    """Project still-active and row-budgeted undelivered late-settled scheduled tasks as one transient ``role: 'event'``."""
    still_active: list[dict[str, Any]] = []
    undelivered: list[tuple[int, str, dict[str, Any]]] = []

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
            undelivered.append((order, str(value.get("callRef") or ""), value))

    if not undelivered and not (include_active_status and still_active):
        return []

    undelivered.sort(key=lambda t: (t[0], t[1]))
    settled_items: list[dict[str, Any]] = []
    settled_image_parts: list[dict[str, Any]] = []
    if undelivered:
        _updates, settled_items, settled_image_parts, _msg = _select_late_settled_batch(
            [item for _, _, item in undelivered],
            conversation_id=conversation_id,
            turn_id=turn_id,
            request_id="",
            next_msg_index=0,
            max_row_bytes=max_row_bytes,
        )

    payload: dict[str, Any] = {}
    if settled_items:
        payload["settled"] = settled_items
    if include_active_status and still_active:
        payload["active"] = still_active

    content_str = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    parts = (
        [{"type": "text", "text": content_str}, *settled_image_parts]
        if settled_image_parts
        else None
    )
    return [
        build_transient_event(
            event=EVENT_TOOL_SCHEDULING_RESULTS,
            content=content_str,
            parts=parts,
        )
    ]
