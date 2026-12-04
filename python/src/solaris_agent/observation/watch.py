"""Bounded per-subscriber WatchStream (18-event family), WatchHub, and durable commit watch projection."""

import asyncio
from collections import deque
import json
from typing import Any, Callable

from ..errors import ServiceError
from ..llm.transport_diagnostics import public_diagnostics
from ..records.conversation import CONVERSATION_PREFIX, parse_turn_key
from ..records.task_board import parse_task_board_key
from ..runtime.context.selection import resolve_effective_binding
from ..util.json_copy import clone
from .indexed_reads import (
    extract_call_arguments_meta,
    extract_call_id,
    extract_schedule_view,
    model_retryable,
)

MAX_WATCH_QUEUE_ITEMS = 128
MAX_WATCH_QUEUE_BYTES = 1024 * 1024
MAX_WATCH_RAW_ARGUMENTS_BYTES = 4096
_TERMINAL_ATTEMPT_STATUSES = frozenset({"succeeded", "failed", "cancelled"})
_USAGE_FIELDS = ("input", "output", "cacheRead", "cacheWrite", "reasoning")
_USAGE_FIELD_SET = frozenset(_USAGE_FIELDS)
_MAX_SAFE_INT = 9007199254740991


def _event_bytes(event: dict[str, Any]) -> int:
    return len(json.dumps(event, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))


class WatchStream:
    """Bounded async event iterator for one Session watch subscriber."""

    def __init__(
        self,
        *,
        conversation_id: str | None,
        initial_snapshot: dict[str, Any],
        on_dispose: Callable[["WatchStream"], None],
        max_items: int = MAX_WATCH_QUEUE_ITEMS,
        max_bytes: int = MAX_WATCH_QUEUE_BYTES,
    ) -> None:
        self.conversation_id = conversation_id
        self._on_dispose = on_dispose
        self._max_items = max(1, max_items)
        self._max_bytes = max(1024, max_bytes)
        self._queue: deque[tuple[dict[str, Any], int]] = deque()
        self._queued_bytes = 0
        self._last_delivered_seq = 0
        self._waiter: asyncio.Future[None] | None = None
        self._closed = False
        self._disposed = False
        self._error: ServiceError | None = None

        snap_copy = clone(initial_snapshot)
        snap_bytes = _event_bytes(snap_copy)
        self._queue.append((snap_copy, snap_bytes))
        self._queued_bytes = snap_bytes

    @property
    def last_delivered_seq(self) -> int:
        return self._last_delivered_seq

    def __aiter__(self) -> "WatchStream":
        return self

    def _wake(self) -> None:
        waiter = self._waiter
        self._waiter = None
        if waiter is not None and not waiter.done():
            waiter.set_result(None)

    def _dispose_once(self) -> None:
        if not self._disposed:
            self._disposed = True
            self._on_dispose(self)

    def push(self, event: dict[str, Any]) -> None:
        if self._closed:
            return
        if self.conversation_id is not None:
            ev_cid = event.get("conversationId")
            if ev_cid is None and isinstance(event.get("interaction"), dict):
                ev_cid = event["interaction"].get("conversationId")
            if ev_cid != self.conversation_id:
                return

        ev_copy = clone(event)
        ev_size = _event_bytes(ev_copy)
        if (
            len(self._queue) >= self._max_items
            or (self._queued_bytes + ev_size) > self._max_bytes
        ):
            self._queue.clear()
            self._queued_bytes = 0
            self._error = ServiceError(
                "slow-observer",
                503,
                {
                    "constraint": "observation",
                    "lastCommitSeq": self._last_delivered_seq,
                },
            )
            self._closed = True
            self._dispose_once()
            self._wake()
            return

        self._queue.append((ev_copy, ev_size))
        self._queued_bytes += ev_size
        self._wake()

    def close(self) -> None:
        """Cleanly terminate the watch stream, clearing any undelivered buffered events."""
        if self._closed and not self._queue and self._error is None:
            return
        self._queue.clear()
        self._queued_bytes = 0
        self._error = None
        self._closed = True
        self._dispose_once()
        self._wake()

    async def aclose(self) -> None:
        self.close()

    async def __anext__(self) -> dict[str, Any]:
        while True:
            if self._queue:
                ev, ev_size = self._queue.popleft()
                self._queued_bytes = max(0, self._queued_bytes - ev_size)
                cseq = ev.get("commitSeq")
                if type(cseq) is int:
                    self._last_delivered_seq = cseq
                return ev
            if self._error is not None:
                err = self._error
                self._error = None
                raise err
            if self._closed:
                raise StopAsyncIteration
            fut: asyncio.Future[None] = asyncio.get_running_loop().create_future()
            self._waiter = fut
            try:
                await fut
            finally:
                if self._waiter is fut:
                    self._waiter = None


class WatchHub:
    """Fan-out hub managing independent bounded ``WatchStream`` subscribers."""

    def __init__(
        self,
        max_queue_size: int = MAX_WATCH_QUEUE_ITEMS,
        max_queue_bytes: int = MAX_WATCH_QUEUE_BYTES,
    ) -> None:
        self._max_queue_size = max_queue_size
        self._max_queue_bytes = max_queue_bytes
        self._streams: list[WatchStream] = []
        self._closed = False

    def _remove(self, stream: WatchStream) -> None:
        if stream in self._streams:
            self._streams.remove(stream)

    def subscribe(
        self,
        initial_snapshot: dict[str, Any],
        *,
        conversation_id: str | None = None,
    ) -> WatchStream:
        stream = WatchStream(
            conversation_id=conversation_id,
            initial_snapshot=initial_snapshot,
            on_dispose=self._remove,
            max_items=self._max_queue_size,
            max_bytes=self._max_queue_bytes,
        )
        if self._closed:
            stream.close()
        else:
            self._streams.append(stream)
        return stream

    def emit(self, event: dict[str, Any]) -> None:
        if self._closed:
            return
        for stream in list(self._streams):
            stream.push(event)

    def close(self) -> None:
        self._closed = True
        for stream in list(self._streams):
            stream.close()
        self._streams.clear()


def _call_watch_sig(rec: Any) -> Any:
    if not isinstance(rec, dict):
        return None
    sched = rec.get("schedule") if isinstance(rec.get("schedule"), dict) else {}
    return (
        rec.get("status"),
        bool(rec.get("dispatchStarted", False)),
        rec.get("interactionId"),
        sched.get("batchRef"),
        sched.get("ack"),
        bool(sched.get("delivered") is True),
        rec.get("error"),
        rec.get("effectUncertain"),
    )


def _build_tool_watch_event(key: str, val: dict[str, Any], seq: int) -> dict[str, Any]:
    call_ev: dict[str, Any] = {
        "type": "tool",
        "commitSeq": seq,
        "conversationId": val.get("conversationId"),
        "turnId": val.get("turnId"),
        "requestId": val.get("requestId"),
        "callRef": val.get("callRef") or key[len("call:"):],
        "name": val.get("name"),
        "status": val.get("status"),
        "dispatchStarted": bool(val.get("dispatchStarted", False)),
    }
    call_id = extract_call_id(val)
    if call_id is not None:
        call_ev["callId"] = call_id
    if val.get("interactionId") is not None:
        call_ev["interactionId"] = val["interactionId"]
    err = val.get("error")
    if isinstance(err, dict):
        if isinstance(err.get("code"), str) and err["code"]:
            call_ev["errorCode"] = err["code"]
        call_ev["error"] = clone(err)
    if val.get("effectUncertain") is not None:
        call_ev["effectUncertain"] = bool(val["effectUncertain"])

    arg_bytes, _arg_art_ref, arg_oversized, inline_raw, _prep_art_ref = extract_call_arguments_meta(val)
    if arg_bytes is not None:
        call_ev["argumentsBytes"] = arg_bytes
    if (
        not arg_oversized
        and inline_raw is not None
        and arg_bytes is not None
        and arg_bytes <= MAX_WATCH_RAW_ARGUMENTS_BYTES
    ):
        call_ev["rawArguments"] = inline_raw
    if arg_oversized:
        call_ev["argumentsOversized"] = True

    sched_view = extract_schedule_view(val)
    if sched_view is not None:
        call_ev["schedule"] = sched_view
    return call_ev


def _extract_valid_usage(raw: Any) -> dict[str, int] | None:
    if not isinstance(raw, dict):
        return None
    out: dict[str, int] = {}
    for field in _USAGE_FIELDS:
        val = raw.get(field)
        if type(val) is int and 0 <= val <= _MAX_SAFE_INT:
            out[field] = val
    return out if out else None


def _extract_final_fields(raw: Any) -> list[str] | None:
    if not isinstance(raw, list):
        return None
    seen: set[str] = set()
    out: list[str] = []
    for item in raw:
        if isinstance(item, str) and item in _USAGE_FIELD_SET and item not in seen:
            seen.add(item)
            out.append(item)
    return out if out else None


def _build_usage_watch_event(val: dict[str, Any], prev: Any, seq: int) -> dict[str, Any] | None:
    prev_st = prev.get("status") if isinstance(prev, dict) else None
    new_st = val.get("status")
    if new_st == prev_st or new_st not in _TERMINAL_ATTEMPT_STATUSES:
        return None
    valid_usage = _extract_valid_usage(val.get("usage"))
    if valid_usage is None:
        return None
    cid = val.get("conversationId")
    rref = val.get("requestRef")
    att_num = val.get("number")
    model = val.get("model")
    purpose = val.get("purpose") or "turn"
    if not (
        isinstance(cid, str) and cid
        and isinstance(rref, str) and rref
        and type(att_num) is int and att_num >= 1
        and isinstance(model, str) and model
        and isinstance(purpose, str) and purpose
    ):
        return None
    ev: dict[str, Any] = {
        "type": "usage",
        "commitSeq": seq,
        "conversationId": cid,
        "requestRef": rref,
        "attempt": att_num,
        "purpose": purpose,
        "model": model,
        "status": new_st,
        "usage": valid_usage,
    }
    tid = val.get("turnId")
    if isinstance(tid, str) and tid:
        ev["turnId"] = tid
    ff = _extract_final_fields(val.get("finalFields"))
    if ff is not None:
        ev["finalFields"] = ff
    return ev


def emit_commit_watch_events(
    *,
    emit_watch: Callable[[dict[str, Any]], None],
    drivers: dict[str, Any],
    seq: int,
    changes: list[dict[str, Any]],
    prev_map: dict[str, Any],
    profiles: dict[str, Any] | None = None,
    providers: dict[str, dict[str, Any]] | None = None,
    fallback_reasons: dict[str, str] | None = None,
) -> None:
    """Project committed record transitions onto durable WatchStream events (early -> terminal turn -> conv_state)."""
    early_events: list[dict[str, Any]] = []
    terminal_turn_events: list[dict[str, Any]] = []
    conv_state_events: list[dict[str, Any]] = []

    for ch in changes:
        if not isinstance(ch, dict):
            continue
        key = ch.get("id")
        val = ch.get("value")
        if not isinstance(key, str) or not isinstance(val, dict):
            continue
        prev = prev_map.get(key)

        parsed_turn = parse_turn_key(key)
        if parsed_turn is not None:
            prev_st = prev.get("status") if isinstance(prev, dict) else None
            new_st = val.get("status")
            if new_st != prev_st:
                cid = val["conversationId"]
                tid = val["turnId"]
                rid = val.get("requestId")
                if new_st == "running":
                    early_events.append({
                        "type": "turn_started",
                        "commitSeq": seq,
                        "conversationId": cid,
                        "turnId": tid,
                        "requestId": rid,
                    })
                elif new_st == "completed":
                    terminal_turn_events.append({
                        "type": "turn_completed",
                        "commitSeq": seq,
                        "conversationId": cid,
                        "turnId": tid,
                        "requestId": rid,
                        "output": clone(val.get("output")),
                        **({"outputKind": val["outputKind"]} if "outputKind" in val else {}),
                    })
                elif new_st == "failed":
                    err_val = val.get("error")
                    code = val.get("code") or (err_val.get("code") if isinstance(err_val, dict) else None) or "internal-error"
                    tf_ev: dict[str, Any] = {
                        "type": "turn_failed",
                        "commitSeq": seq,
                        "conversationId": cid,
                        "turnId": tid,
                        "requestId": rid,
                        "code": code,
                    }
                    if isinstance(err_val, dict):
                        tf_ev["error"] = clone(err_val)
                        raw_details = err_val.get("details")
                        if isinstance(raw_details, dict) and raw_details:
                            if model_retryable(code) is not None:
                                sanitized = public_diagnostics(code, raw_details)
                                if sanitized is not None:
                                    tf_ev["details"] = sanitized
                            else:
                                tf_ev["details"] = clone(raw_details)
                    terminal_turn_events.append(tf_ev)
                elif new_st == "cancelled":
                    terminal_turn_events.append({
                        "type": "turn_cancelled",
                        "commitSeq": seq,
                        "conversationId": cid,
                        "turnId": tid,
                        "requestId": rid,
                    })
            continue

        if key.startswith(CONVERSATION_PREFIX):
            prev_lc = (
                (prev.get("lifecycle"), prev.get("pauseReason"), prev.get("pauseNote"))
                if isinstance(prev, dict)
                else None
            )
            new_lc = (val.get("lifecycle"), val.get("pauseReason"), val.get("pauseNote"))
            if new_lc != prev_lc:
                cid = val["conversationId"]
                drv = drivers.get(cid)
                lc = val.get("lifecycle", "idle")
                default_phase = (
                    "Closed" if lc == "closed"
                    else "Paused" if lc == "paused"
                    else "Sampling" if lc == "active"
                    else "Idle"
                )
                phase = drv.phase if (drv is not None and drv.is_running) else default_phase
                conv_state_events.append({
                    "type": "conversation_state",
                    "commitSeq": seq,
                    "conversationId": cid,
                    "lifecycle": lc,
                    "phase": phase,
                    **({"pauseReason": val["pauseReason"]} if "pauseReason" in val else {}),
                    **({"pauseNote": val["pauseNote"]} if "pauseNote" in val else {}),
                })
            if isinstance(prev, dict):
                prof = profiles.get(val.get("profileKey")) if isinstance(profiles, dict) else None
                prev_prof = profiles.get(prev.get("profileKey")) if isinstance(profiles, dict) else prof
                old_m, old_e, old_max = resolve_effective_binding(
                    prev_prof, prev.get("activeBinding"), providers
                )
                new_m, new_e, new_max = resolve_effective_binding(
                    prof, val.get("activeBinding"), providers
                )
                changed_fields: list[str] = []
                if new_e != old_e:
                    changed_fields.append("effort")
                if new_max != old_max:
                    changed_fields.append("maxOutputTokens")
                if new_m != old_m:
                    changed_fields.append("model")
                if changed_fields:
                    changed_fields.sort()
                    b_ev: dict[str, Any] = {
                        "type": "conversation_binding",
                        "commitSeq": seq,
                        "conversationId": val["conversationId"],
                        "model": new_m,
                        "changedFields": changed_fields,
                    }
                    if new_e is not None:
                        b_ev["effort"] = new_e
                    if new_max is not None:
                        b_ev["maxOutputTokens"] = new_max
                    fb_reason = (
                        fallback_reasons.get(val["conversationId"])
                        if isinstance(fallback_reasons, dict)
                        else None
                    )
                    if isinstance(fb_reason, str) and fb_reason:
                        b_ev["fallbackReason"] = fb_reason
                    conv_state_events.append(b_ev)
            continue

        if parse_task_board_key(key) is not None:
            early_events.append({
                "type": "task_board",
                "commitSeq": seq,
                "conversationId": val["conversationId"],
                "rev": val["rev"],
                "activeHeadline": val["activeHeadline"],
                "summary": clone(val["summary"]),
                "items": clone(val["items"]),
            })
            continue

        if key.startswith("call:"):
            if _call_watch_sig(val) != _call_watch_sig(prev):
                early_events.append(_build_tool_watch_event(key, val, seq))
            continue

        if key.startswith("attempt:"):
            usage_ev = _build_usage_watch_event(val, prev, seq)
            if usage_ev is not None:
                early_events.append(usage_ev)
            continue

        if key.startswith("interaction:"):
            prev_ist = prev.get("status") if isinstance(prev, dict) else None
            new_ist = val.get("status")
            if new_ist != prev_ist:
                early_events.append({
                    "type": "interaction",
                    "commitSeq": seq,
                    "conversationId": val.get("conversationId"),
                    "interaction": clone(val),
                })

    for ev in early_events:
        emit_watch(ev)
    for ev in terminal_turn_events:
        emit_watch(ev)
    for ev in conv_state_events:
        emit_watch(ev)
