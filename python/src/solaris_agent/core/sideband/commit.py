"""Controlled SidebandCommit handle: collects synthetic backfills, CompactionView, and meta, seals after on_complete."""

from typing import Any

from ...errors import ServiceError


class SidebandCommit:
    """Bounded mutation collector handed to ``sideband`` ``on_complete`` callbacks.

    Callbacks run OUTSIDE the session commit lock. Any recorded mutations are
    queued on this handle and CAS-flushed atomically inside ``commit_lock`` only
    after ``on_complete`` returns and ``seal()`` is called. Late async calls
    after ``seal()`` fail deterministically with ``409 sideband-sealed``.
    """

    def __init__(self, *, target_closed: bool) -> None:
        self._target_closed = target_closed
        self._sealed = False
        self.synthetic_exchanges: list[dict[str, Any]] = []
        self.compaction_view: dict[str, Any] | None = None
        self.meta_updates: dict[str, Any] = {}

    def seal(self) -> None:
        self._sealed = True

    def record_synthetic_exchange(self, exchange: dict[str, Any]) -> None:
        if self._sealed:
            raise ServiceError("sideband-sealed", 409)
        if self._target_closed:
            # Read-only sideband on closed conversations performs zero writeback!
            return
        self.synthetic_exchanges.append(exchange)

    def commit_compaction_view(self, view: dict[str, Any]) -> None:
        if self._sealed:
            raise ServiceError("sideband-sealed", 409)
        if self._target_closed:
            return
        self.compaction_view = view

    def set_conversation_meta(self, key: str, value: Any) -> None:
        if self._sealed:
            raise ServiceError("sideband-sealed", 409)
        if not isinstance(key, str) or not key:
            raise ServiceError("invalid-metadata", 400)
        if self._target_closed:
            return
        self.meta_updates[key] = value
