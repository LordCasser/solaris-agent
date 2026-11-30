"""Bounded per-subscriber WatchStream with initial snapshot and 503 slow-observer(lastCommitSeq)."""

import asyncio
from collections import deque
import json
from typing import Any, Callable

from ..errors import ServiceError
from ..util.json_copy import clone

MAX_WATCH_QUEUE_ITEMS = 128
MAX_WATCH_QUEUE_BYTES = 1024 * 1024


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
