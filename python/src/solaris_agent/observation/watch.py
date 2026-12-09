"""Bounded per-subscriber WatchStream (19-discriminant vocabulary), WatchHub, coalescing, and commit projection."""

import asyncio
from collections import deque
from collections.abc import Sequence, Set as AbstractSet
from dataclasses import dataclass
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

WATCH_EVENT_TYPES: tuple[str, ...] = (
    "snapshot",
    "activity",
    "delta",
    "turn_started",
    "turn_completed",
    "turn_failed",
    "turn_cancelled",
    "conversation_state",
    "conversation_binding",
    "tool",
    "usage",
    "attempt_retry",
    "tool_progress",
    "interaction",
    "task_board",
    "compaction_started",
    "compaction_settled",
    "tools_changed",
    "skills_changed",
)
_WATCH_EVENT_TYPE_TO_BIT: dict[str, int] = {
    name: (1 << idx) for idx, name in enumerate(WATCH_EVENT_TYPES)
}
_ALL_WATCH_TYPES_MASK: int = (1 << len(WATCH_EVENT_TYPES)) - 1
_SNAPSHOT_BIT: int = _WATCH_EVENT_TYPE_TO_BIT["snapshot"]

DEFAULT_WATCH_QUEUE_ITEMS = 128
MIN_WATCH_QUEUE_ITEMS = 1
MAX_CONFIGURED_WATCH_QUEUE_ITEMS = 16_384
DEFAULT_WATCH_QUEUE_BYTES = 1_048_576
MIN_WATCH_QUEUE_BYTES = 1_024
MAX_CONFIGURED_WATCH_QUEUE_BYTES = 67_108_864

MAX_WATCH_QUEUE_ITEMS = DEFAULT_WATCH_QUEUE_ITEMS
MAX_WATCH_QUEUE_BYTES = DEFAULT_WATCH_QUEUE_BYTES
MAX_WATCH_RAW_ARGUMENTS_BYTES = 4096
_TERMINAL_ATTEMPT_STATUSES = frozenset({"succeeded", "failed", "cancelled"})
_USAGE_FIELDS = ("input", "output", "cacheRead", "cacheWrite", "reasoning")
_USAGE_FIELD_SET = frozenset(_USAGE_FIELDS)
_MAX_SAFE_INT = 9007199254740991

_SERVER_WATCH_ALLOWED_KEYS = frozenset({
    "max_queue_items",
    "maxQueueItems",
    "max_queue_bytes",
    "maxQueueBytes",
    "coalesce_deltas",
    "coalesceDeltas",
})
_SERVER_WATCH_ALIAS_PAIRS = (
    ("max_queue_items", "maxQueueItems"),
    ("max_queue_bytes", "maxQueueBytes"),
    ("coalesce_deltas", "coalesceDeltas"),
)

_WATCH_OPTIONS_ALLOWED_KEYS = frozenset({
    "conversation_id",
    "conversationId",
    "include_types",
    "includeTypes",
    "exclude_types",
    "excludeTypes",
    "max_queue_items",
    "maxQueueItems",
    "max_queue_bytes",
    "maxQueueBytes",
    "coalesce_deltas",
    "coalesceDeltas",
})
_CONVERSATION_WATCH_OPTIONS_ALLOWED_KEYS = _WATCH_OPTIONS_ALLOWED_KEYS - {
    "conversation_id",
    "conversationId",
}
_WATCH_OPTIONS_ALIAS_PAIRS = (
    ("conversation_id", "conversationId"),
    ("include_types", "includeTypes"),
    ("exclude_types", "excludeTypes"),
    ("max_queue_items", "maxQueueItems"),
    ("max_queue_bytes", "maxQueueBytes"),
    ("coalesce_deltas", "coalesceDeltas"),
)


@dataclass(frozen=True)
class WatchServerOptions:
    """Process-level transport and backpressure defaults for ``Session`` watch streams."""

    max_queue_items: int = DEFAULT_WATCH_QUEUE_ITEMS
    max_queue_bytes: int = DEFAULT_WATCH_QUEUE_BYTES
    coalesce_deltas: bool = False


@dataclass(frozen=True)
class WatchOptions:
    """Per-subscription scope, event-type filter, queue budget, and ``delta`` coalescing options."""

    conversation_id: str | None = None
    include_types: Sequence[str] | None = None
    exclude_types: Sequence[str] | None = None
    max_queue_items: int | None = None
    max_queue_bytes: int | None = None
    coalesce_deltas: bool | None = None


@dataclass(frozen=True)
class ResolvedWatchOptions:
    """Validated, normalized per-subscription watch configuration."""

    conversation_id: str | None
    type_mask: int
    max_queue_items: int
    max_queue_bytes: int
    coalesce_deltas: bool

    @property
    def includes_snapshot(self) -> bool:
        return bool(self.type_mask & _SNAPSHOT_BIT)


_DEFAULT_WATCH_SERVER_OPTIONS = WatchServerOptions()


def resolve_watch_server_options(
    raw: WatchServerOptions | dict[str, Any] | None,
) -> WatchServerOptions:
    """Validate and normalize optional process-level ``watch`` server defaults."""
    if raw is None:
        return _DEFAULT_WATCH_SERVER_OPTIONS
    if isinstance(raw, WatchServerOptions):
        max_items: Any = raw.max_queue_items
        max_bytes: Any = raw.max_queue_bytes
        coalesce: Any = raw.coalesce_deltas
    elif isinstance(raw, dict):
        unknown = set(raw) - _SERVER_WATCH_ALLOWED_KEYS
        if unknown:
            raise ServiceError(
                "invalid-server-config",
                400,
                {"field": "watch", "unknownFields": sorted(str(k) for k in unknown)},
            )
        for snake, camel in _SERVER_WATCH_ALIAS_PAIRS:
            if snake in raw and camel in raw:
                raise ServiceError(
                    "invalid-server-config",
                    400,
                    {"field": f"watch.{camel}"},
                )
        max_items = (
            raw["maxQueueItems"]
            if "maxQueueItems" in raw
            else raw.get("max_queue_items", DEFAULT_WATCH_QUEUE_ITEMS)
        )
        max_bytes = (
            raw["maxQueueBytes"]
            if "maxQueueBytes" in raw
            else raw.get("max_queue_bytes", DEFAULT_WATCH_QUEUE_BYTES)
        )
        coalesce = (
            raw["coalesceDeltas"]
            if "coalesceDeltas" in raw
            else raw.get("coalesce_deltas", False)
        )
    else:
        raise ServiceError("invalid-server-config", 400, {"field": "watch"})

    if (
        type(max_items) is not int
        or max_items < MIN_WATCH_QUEUE_ITEMS
        or max_items > MAX_CONFIGURED_WATCH_QUEUE_ITEMS
    ):
        raise ServiceError(
            "invalid-server-config",
            400,
            {
                "field": "watch.maxQueueItems",
                "min": MIN_WATCH_QUEUE_ITEMS,
                "max": MAX_CONFIGURED_WATCH_QUEUE_ITEMS,
            },
        )
    if (
        type(max_bytes) is not int
        or max_bytes < MIN_WATCH_QUEUE_BYTES
        or max_bytes > MAX_CONFIGURED_WATCH_QUEUE_BYTES
    ):
        raise ServiceError(
            "invalid-server-config",
            400,
            {
                "field": "watch.maxQueueBytes",
                "min": MIN_WATCH_QUEUE_BYTES,
                "max": MAX_CONFIGURED_WATCH_QUEUE_BYTES,
            },
        )
    if type(coalesce) is not bool:
        raise ServiceError(
            "invalid-server-config",
            400,
            {"field": "watch.coalesceDeltas"},
        )
    return WatchServerOptions(
        max_queue_items=max_items,
        max_queue_bytes=max_bytes,
        coalesce_deltas=coalesce,
    )


def _parse_type_list_mask(raw: Any, field: str) -> int:
    if isinstance(raw, (str, bytes, bytearray)) or not isinstance(
        raw, (Sequence, AbstractSet)
    ):
        raise ServiceError("invalid-input", 400, {"field": field})
    mask = 0
    for item in raw:
        if not isinstance(item, str) or item not in _WATCH_EVENT_TYPE_TO_BIT:
            raise ServiceError(
                "invalid-input",
                400,
                {"field": field, "eventType": item},
            )
        mask |= _WATCH_EVENT_TYPE_TO_BIT[item]
    return mask


def resolve_watch_options(
    options: WatchOptions | dict[str, Any] | None = None,
    *,
    defaults: WatchServerOptions = _DEFAULT_WATCH_SERVER_OPTIONS,
    conversation_id: str | None = None,
    include_types: Sequence[str] | None = None,
    exclude_types: Sequence[str] | None = None,
    max_queue_items: int | None = None,
    max_queue_bytes: int | None = None,
    coalesce_deltas: bool | None = None,
    scoped_conversation_id: str | None = None,
) -> ResolvedWatchOptions:
    """Validate and merge per-subscription ``WatchOptions`` against server defaults."""
    opt_cid: Any = None
    opt_inc: Any = None
    opt_exc: Any = None
    opt_items: Any = None
    opt_bytes: Any = None
    opt_coal: Any = None

    if options is not None:
        if isinstance(options, WatchOptions):
            if scoped_conversation_id is not None and options.conversation_id is not None:
                raise ServiceError("invalid-input", 400, {"field": "conversationId"})
            opt_cid = options.conversation_id
            opt_inc = options.include_types
            opt_exc = options.exclude_types
            opt_items = options.max_queue_items
            opt_bytes = options.max_queue_bytes
            opt_coal = options.coalesce_deltas
        elif isinstance(options, dict):
            allowed = (
                _CONVERSATION_WATCH_OPTIONS_ALLOWED_KEYS
                if scoped_conversation_id is not None
                else _WATCH_OPTIONS_ALLOWED_KEYS
            )
            unknown = set(options) - allowed
            if unknown:
                raise ServiceError(
                    "invalid-input",
                    400,
                    {"unknownFields": sorted(str(k) for k in unknown)},
                )
            for snake, camel in _WATCH_OPTIONS_ALIAS_PAIRS:
                if snake in options and camel in options:
                    raise ServiceError("invalid-input", 400, {"field": camel})
            if scoped_conversation_id is None:
                opt_cid = options.get("conversationId", options.get("conversation_id"))
            opt_inc = options.get("includeTypes", options.get("include_types"))
            opt_exc = options.get("excludeTypes", options.get("exclude_types"))
            opt_items = options.get("maxQueueItems", options.get("max_queue_items"))
            opt_bytes = options.get("maxQueueBytes", options.get("max_queue_bytes"))
            opt_coal = options.get("coalesceDeltas", options.get("coalesce_deltas"))
        else:
            raise ServiceError("invalid-input", 400, {"field": "options"})

    eff_cid = (
        scoped_conversation_id
        if scoped_conversation_id is not None
        else (conversation_id if conversation_id is not None else opt_cid)
    )
    eff_inc = include_types if include_types is not None else opt_inc
    eff_exc = exclude_types if exclude_types is not None else opt_exc
    eff_items = max_queue_items if max_queue_items is not None else opt_items
    eff_bytes = max_queue_bytes if max_queue_bytes is not None else opt_bytes
    eff_coal = coalesce_deltas if coalesce_deltas is not None else opt_coal

    if eff_cid is not None and not isinstance(eff_cid, str):
        raise ServiceError("invalid-input", 400, {"field": "conversationId"})

    if eff_inc is not None and eff_exc is not None:
        raise ServiceError(
            "invalid-input",
            400,
            {"field": "includeTypes", "reason": "mutually-exclusive-with-excludeTypes"},
        )

    if eff_inc is not None:
        type_mask = _parse_type_list_mask(eff_inc, "includeTypes")
        if type_mask == 0:
            raise ServiceError(
                "invalid-input",
                400,
                {"field": "includeTypes", "reason": "empty"},
            )
    elif eff_exc is not None:
        excluded_mask = _parse_type_list_mask(eff_exc, "excludeTypes")
        type_mask = _ALL_WATCH_TYPES_MASK & ~excluded_mask
        if type_mask == 0:
            raise ServiceError(
                "invalid-input",
                400,
                {"field": "excludeTypes", "reason": "excludes-all-types"},
            )
    else:
        type_mask = _ALL_WATCH_TYPES_MASK

    if eff_items is None:
        resolved_items = defaults.max_queue_items
    else:
        if (
            type(eff_items) is not int
            or eff_items < MIN_WATCH_QUEUE_ITEMS
            or eff_items > MAX_CONFIGURED_WATCH_QUEUE_ITEMS
        ):
            raise ServiceError(
                "invalid-input",
                400,
                {
                    "field": "maxQueueItems",
                    "min": MIN_WATCH_QUEUE_ITEMS,
                    "max": MAX_CONFIGURED_WATCH_QUEUE_ITEMS,
                },
            )
        resolved_items = eff_items

    if eff_bytes is None:
        resolved_bytes = defaults.max_queue_bytes
    else:
        if (
            type(eff_bytes) is not int
            or eff_bytes < MIN_WATCH_QUEUE_BYTES
            or eff_bytes > MAX_CONFIGURED_WATCH_QUEUE_BYTES
        ):
            raise ServiceError(
                "invalid-input",
                400,
                {
                    "field": "maxQueueBytes",
                    "min": MIN_WATCH_QUEUE_BYTES,
                    "max": MAX_CONFIGURED_WATCH_QUEUE_BYTES,
                },
            )
        resolved_bytes = eff_bytes

    if eff_coal is None:
        resolved_coal = defaults.coalesce_deltas
    else:
        if type(eff_coal) is not bool:
            raise ServiceError("invalid-input", 400, {"field": "coalesceDeltas"})
        resolved_coal = eff_coal

    return ResolvedWatchOptions(
        conversation_id=eff_cid,
        type_mask=type_mask,
        max_queue_items=resolved_items,
        max_queue_bytes=resolved_bytes,
        coalesce_deltas=resolved_coal,
    )


def _event_bytes(event: dict[str, Any]) -> int:
    return len(json.dumps(event, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))


def _extract_event_conversation_id(event: dict[str, Any]) -> str | None:
    ev_cid = event.get("conversationId")
    if ev_cid is None and isinstance(event.get("interaction"), dict):
        ev_cid = event["interaction"].get("conversationId")
    if isinstance(ev_cid, str) and ev_cid:
        return ev_cid
    return None


_DeltaCoalesceKey = tuple[str, tuple[int, str | None], str, int, str, int]


def _extract_delta_coalesce_key(
    event: dict[str, Any],
) -> _DeltaCoalesceKey | None:
    if "commitSeq" in event:
        return None
    cid = event.get("conversationId")
    if not isinstance(cid, str) or not cid:
        return None
    if "turnId" not in event:
        turn_key: tuple[int, str | None] = (0, None)
    else:
        raw_turn_id = event["turnId"]
        if raw_turn_id is None:
            turn_key = (1, None)
        elif isinstance(raw_turn_id, str):
            turn_key = (2, raw_turn_id)
        else:
            return None
    req_ref = event.get("requestRef")
    if not isinstance(req_ref, str) or not req_ref:
        return None
    attempt = event.get("attempt")
    if type(attempt) is not int or attempt < 1:
        return None
    kind = event.get("kind")
    if kind not in ("text", "reasoning"):
        return None
    block_index = event.get("blockIndex")
    if type(block_index) is not int or block_index < 0:
        return None
    text = event.get("text")
    if not isinstance(text, str):
        return None
    if "sequence" in event:
        seq = event["sequence"]
        if type(seq) is not int or seq < 0:
            return None
    return (cid, turn_key, req_ref, attempt, kind, block_index)


class _QueueItem:
    __slots__ = ("event", "size", "delta_key", "text_chunks")

    def __init__(
        self,
        event: dict[str, Any],
        size: int,
        *,
        delta_key: _DeltaCoalesceKey | None = None,
        text_chunks: list[str] | None = None,
    ) -> None:
        self.event = event
        self.size = size
        self.delta_key = delta_key
        self.text_chunks = text_chunks


class WatchStream:
    """Bounded async event iterator for one Session watch subscriber."""

    def __init__(
        self,
        *,
        conversation_id: str | None,
        initial_snapshot: dict[str, Any] | None,
        on_dispose: Callable[["WatchStream"], None],
        max_items: int = DEFAULT_WATCH_QUEUE_ITEMS,
        max_bytes: int = DEFAULT_WATCH_QUEUE_BYTES,
        type_mask: int = _ALL_WATCH_TYPES_MASK,
        coalesce_deltas: bool = False,
    ) -> None:
        self.conversation_id = conversation_id
        self._on_dispose = on_dispose
        self._max_items = max(MIN_WATCH_QUEUE_ITEMS, max_items)
        self._max_bytes = max(MIN_WATCH_QUEUE_BYTES, max_bytes)
        self._type_mask = type_mask
        self._coalesce_deltas = coalesce_deltas
        self._queue: deque[_QueueItem] = deque()
        self._pending_delta_by_conv: dict[str, _QueueItem] = {}
        self._queued_bytes = 0
        self._last_delivered_seq = 0
        self._waiter: asyncio.Future[None] | None = None
        self._closed = False
        self._disposed = False
        self._error: ServiceError | None = None

        if initial_snapshot is not None:
            snap_copy = clone(initial_snapshot)
            snap_bytes = _event_bytes(snap_copy)
            self._queue.append(_QueueItem(snap_copy, snap_bytes))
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

    def _trip_slow_observer(self) -> None:
        self._queue.clear()
        self._pending_delta_by_conv.clear()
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

    def _push_matched(
        self,
        event: dict[str, Any],
        *,
        ev_type: str,
        ev_cid: str | None,
        precomputed_size: int | None,
    ) -> int | None:
        delta_key = (
            _extract_delta_coalesce_key(event)
            if (self._coalesce_deltas and ev_type == "delta")
            else None
        )
        if delta_key is not None:
            cid = delta_key[0]
            pending = self._pending_delta_by_conv.get(cid)
            if (
                pending is not None
                and pending.delta_key == delta_key
                and (("sequence" in pending.event) == ("sequence" in event))
            ):
                new_text = event["text"]
                text_bytes = (
                    len(
                        json.dumps(
                            new_text,
                            ensure_ascii=False,
                            separators=(",", ":"),
                        ).encode("utf-8")
                    )
                    - 2
                )
                seq_delta = 0
                updated_seq: int | None = None
                if "sequence" in event:
                    prev_seq = pending.event["sequence"]
                    new_seq = event["sequence"]
                    updated_seq = new_seq if new_seq >= prev_seq else prev_seq
                    seq_delta = len(str(updated_seq)) - len(str(prev_seq))
                added_bytes = text_bytes + seq_delta
                if (self._queued_bytes + added_bytes) > self._max_bytes:
                    self._trip_slow_observer()
                    return precomputed_size
                if pending.text_chunks is None:
                    pending.text_chunks = [pending.event["text"], new_text]
                else:
                    pending.text_chunks.append(new_text)
                if updated_seq is not None:
                    pending.event["sequence"] = updated_seq
                pending.size += added_bytes
                self._queued_bytes += added_bytes
                self._wake()
                return precomputed_size

        if len(self._queue) >= self._max_items:
            self._trip_slow_observer()
            return precomputed_size

        ev_size = precomputed_size if precomputed_size is not None else _event_bytes(event)
        if (self._queued_bytes + ev_size) > self._max_bytes:
            self._trip_slow_observer()
            return ev_size

        ev_copy = clone(event)
        if self._coalesce_deltas:
            if delta_key is not None:
                item = _QueueItem(
                    ev_copy,
                    ev_size,
                    delta_key=delta_key,
                    text_chunks=[ev_copy["text"]],
                )
                self._queue.append(item)
                self._pending_delta_by_conv[delta_key[0]] = item
            else:
                self._queue.append(_QueueItem(ev_copy, ev_size))
                if ev_cid is not None:
                    self._pending_delta_by_conv.pop(ev_cid, None)
                else:
                    self._pending_delta_by_conv.clear()
        else:
            self._queue.append(_QueueItem(ev_copy, ev_size))

        self._queued_bytes += ev_size
        self._wake()
        return ev_size

    def push(self, event: dict[str, Any]) -> None:
        if self._closed:
            return
        ev_type = event.get("type")
        if not isinstance(ev_type, str):
            return
        bit = _WATCH_EVENT_TYPE_TO_BIT.get(ev_type, 0)
        if bit == 0 or (self._type_mask & bit) == 0:
            return
        ev_cid = _extract_event_conversation_id(event)
        if self.conversation_id is not None and ev_cid != self.conversation_id:
            return
        self._push_matched(event, ev_type=ev_type, ev_cid=ev_cid, precomputed_size=None)

    def _close_from_hub(self) -> None:
        """Cleanly close from ``WatchHub.close()`` without erasing a latched ``slow-observer`` error."""
        if self._error is not None:
            return
        self.close()

    def close(self) -> None:
        """Cleanly terminate the watch stream, clearing any undelivered buffered events."""
        if self._closed and not self._queue and self._error is None:
            return
        self._queue.clear()
        self._pending_delta_by_conv.clear()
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
                item = self._queue.popleft()
                self._queued_bytes = max(0, self._queued_bytes - item.size)
                if item.delta_key is not None:
                    cid = item.delta_key[0]
                    if self._pending_delta_by_conv.get(cid) is item:
                        del self._pending_delta_by_conv[cid]
                    if item.text_chunks is not None and len(item.text_chunks) > 1:
                        item.event["text"] = "".join(item.text_chunks)
                    item.text_chunks = None
                cseq = item.event.get("commitSeq")
                if type(cseq) is int and cseq > self._last_delivered_seq:
                    self._last_delivered_seq = cseq
                return item.event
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
    """Fan-out hub managing independent bounded ``WatchStream`` subscribers with type-mask fast-path."""

    def __init__(
        self,
        max_queue_size: int = DEFAULT_WATCH_QUEUE_ITEMS,
        max_queue_bytes: int = DEFAULT_WATCH_QUEUE_BYTES,
        *,
        coalesce_deltas: bool = False,
    ) -> None:
        self._max_queue_size = max_queue_size
        self._max_queue_bytes = max_queue_bytes
        self._coalesce_deltas = coalesce_deltas
        self._streams: list[WatchStream] = []
        self._type_refcounts: list[int] = [0] * len(WATCH_EVENT_TYPES)
        self._active_type_mask: int = 0
        self._closed = False

    @property
    def active_type_mask(self) -> int:
        return self._active_type_mask

    def has_subscribers(self) -> bool:
        return not self._closed and self._active_type_mask != 0

    def has_subscribers_for(self, event_type: str) -> bool:
        if self._closed or self._active_type_mask == 0:
            return False
        bit = _WATCH_EVENT_TYPE_TO_BIT.get(event_type, 0)
        return bool(bit and (self._active_type_mask & bit))

    def _inc_mask(self, mask: int) -> None:
        for idx in range(len(WATCH_EVENT_TYPES)):
            if mask & (1 << idx):
                self._type_refcounts[idx] += 1
        self._active_type_mask |= mask

    def _dec_mask(self, mask: int) -> None:
        new_mask = self._active_type_mask
        for idx in range(len(WATCH_EVENT_TYPES)):
            bit = 1 << idx
            if mask & bit:
                cnt = self._type_refcounts[idx] - 1
                if cnt <= 0:
                    self._type_refcounts[idx] = 0
                    new_mask &= ~bit
                else:
                    self._type_refcounts[idx] = cnt
        self._active_type_mask = new_mask

    def _remove(self, stream: WatchStream) -> None:
        try:
            self._streams.remove(stream)
        except ValueError:
            return
        self._dec_mask(stream._type_mask)

    def subscribe(
        self,
        initial_snapshot: dict[str, Any] | None,
        *,
        conversation_id: str | None = None,
        type_mask: int = _ALL_WATCH_TYPES_MASK,
        max_items: int | None = None,
        max_bytes: int | None = None,
        coalesce_deltas: bool | None = None,
    ) -> WatchStream:
        stream = WatchStream(
            conversation_id=conversation_id,
            initial_snapshot=initial_snapshot,
            on_dispose=self._remove,
            max_items=self._max_queue_size if max_items is None else max_items,
            max_bytes=self._max_queue_bytes if max_bytes is None else max_bytes,
            type_mask=type_mask,
            coalesce_deltas=(
                self._coalesce_deltas if coalesce_deltas is None else coalesce_deltas
            ),
        )
        if self._closed:
            stream.close()
        else:
            self._streams.append(stream)
            self._inc_mask(type_mask)
        return stream

    def emit(self, event: dict[str, Any]) -> None:
        if self._closed or self._active_type_mask == 0:
            return
        ev_type = event.get("type")
        if not isinstance(ev_type, str):
            return
        bit = _WATCH_EVENT_TYPE_TO_BIT.get(ev_type, 0)
        if bit == 0 or (self._active_type_mask & bit) == 0:
            return

        ev_cid = _extract_event_conversation_id(event)
        cached_size: int | None = None
        for stream in list(self._streams):
            if stream._closed:
                continue
            if (stream._type_mask & bit) == 0:
                continue
            if stream.conversation_id is not None and ev_cid != stream.conversation_id:
                continue
            cached_size = stream._push_matched(
                event,
                ev_type=ev_type,
                ev_cid=ev_cid,
                precomputed_size=cached_size,
            )

    def close(self) -> None:
        self._closed = True
        streams = list(self._streams)
        self._streams.clear()
        self._type_refcounts = [0] * len(WATCH_EVENT_TYPES)
        self._active_type_mask = 0
        for stream in streams:
            stream._close_from_hub()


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
    watch_hub: WatchHub | None = None,
) -> None:
    """Project committed record transitions onto durable WatchStream events (early -> terminal turn -> conv_state)."""
    if watch_hub is not None and not watch_hub.has_subscribers():
        return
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
