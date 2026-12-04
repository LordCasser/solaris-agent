"""Five-lane asyncio TurnScheduler (control / suspend / parallel / serial + HITL slot release)."""

import asyncio
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Callable, Coroutine


@dataclass
class ScheduledCall:
    call_ref: str
    mode: str  # "control" | "suspend" | "parallel" | "serial"
    start: Callable[[asyncio.Event], Coroutine[Any, Any, None]]
    cancel_queued: Callable[[], None] | None = None


@dataclass
class _ActiveSlot:
    call_ref: str
    mode: str
    cancel_event: asyncio.Event = field(default_factory=asyncio.Event)
    task: asyncio.Task[None] | None = None
    slot_released_for_approval: bool = False


class TurnScheduler:
    """Per-Turn five-lane tool scheduler with zero-slot control/suspend and HITL slot release.

    Invariants:
    - ``control`` and ``suspend`` NEVER consume ``max_concurrent_tools`` pool slots.
    - ``parallel`` consumes 1 pool slot, blocked by an active or earlier-queued ``serial`` call.
    - ``serial`` drains all running pool calls before running exclusively, holding later pool/serial calls.
    - ``suspend_for_approval(ref)`` releases a call's pool/serial slot immediately while pending human reply;
      ``resume_approved(ref, fn)`` reclaims a slot with high priority!
    - ``cancel(ref)`` cancels queued calls via ``cancel_queued()`` ONCE (never running ``start``), and
      signals/cancels running calls while keeping their slot occupied until the task finishes!
    """

    def __init__(self, max_concurrent_tools: int = 8) -> None:
        self.limit = max(1, max_concurrent_tools)
        self._closed = False
        self._queue: deque[ScheduledCall] = deque()
        self._running_pool: dict[str, _ActiveSlot] = {}
        self._running_serial: _ActiveSlot | None = None
        self._running_nonpool: dict[str, _ActiveSlot] = {}
        self._awaiting_approval: dict[str, ScheduledCall] = {}
        self._approval_monitors: dict[str, asyncio.Task[None]] = {}
        self._watchers: list[Callable[[], None]] = []

    def track_approval_monitor(self, call_ref: str, task: asyncio.Task[None]) -> None:
        """Track a detached approval monitor task so ``cancel()`` and ``stop()`` cancel and await it."""
        if self._closed:
            if not task.done():
                task.cancel()
            return
        self._approval_monitors[call_ref] = task

        def _cleanup(done_task: asyncio.Task[None]) -> None:
            if self._approval_monitors.get(call_ref) is done_task:
                self._approval_monitors.pop(call_ref, None)

        task.add_done_callback(_cleanup)

    def subscribe(self, fn: Callable[[], None]) -> Callable[[], None]:
        self._watchers.append(fn)

        def _unsub() -> None:
            if fn in self._watchers:
                self._watchers.remove(fn)

        return _unsub

    def _notify(self) -> None:
        for fn in list(self._watchers):
            try:
                fn()
            except Exception:
                pass

    def active_count(self) -> int:
        return (
            len(self._running_pool)
            + (1 if self._running_serial is not None else 0)
            + len(self._running_nonpool)
            + len(self._queue)
            + len(self._awaiting_approval)
        )

    def snapshot_refs(self) -> list[str]:
        refs: list[str] = []
        refs.extend(self._running_pool.keys())
        if self._running_serial is not None:
            refs.append(self._running_serial.call_ref)
        refs.extend(self._running_nonpool.keys())
        refs.extend(c.call_ref for c in self._queue)
        refs.extend(self._awaiting_approval.keys())
        return refs

    def admit(self, calls: list[ScheduledCall]) -> None:
        """Synchronously admit a batch of ScheduledCalls and pump ready lanes."""
        if self._closed:
            for c in calls:
                if c.cancel_queued is not None:
                    c.cancel_queued()
            return
        for c in calls:
            if c.mode in ("control", "suspend"):
                # Lane 1 & Lane 2 bypass the pool slot limit immediately!
                self._launch_nonpool(c)
            else:
                self._queue.append(c)
        self._pump()

    def _launch_nonpool(self, entry: ScheduledCall) -> None:
        slot = _ActiveSlot(call_ref=entry.call_ref, mode=entry.mode)
        self._running_nonpool[entry.call_ref] = slot

        async def _runner() -> None:
            try:
                await entry.start(slot.cancel_event)
            finally:
                self._running_nonpool.pop(entry.call_ref, None)
                self._pump()
                self._notify()

        slot.task = asyncio.create_task(_runner())

    def _pump(self) -> None:
        if self._closed:
            return
        while self._queue:
            head = self._queue[0]
            if head.mode == "serial":
                if self._running_serial is not None or len(self._running_pool) > 0:
                    break
                entry = self._queue.popleft()
                self._launch_serial(entry)
                break
            else:
                # parallel
                if self._running_serial is not None:
                    break
                if len(self._running_pool) >= self.limit:
                    break
                entry = self._queue.popleft()
                self._launch_parallel(entry)

    def _launch_parallel(self, entry: ScheduledCall) -> None:
        slot = _ActiveSlot(call_ref=entry.call_ref, mode="parallel")
        self._running_pool[entry.call_ref] = slot

        async def _runner() -> None:
            try:
                await entry.start(slot.cancel_event)
            finally:
                if not slot.slot_released_for_approval:
                    self._running_pool.pop(entry.call_ref, None)
                    self._pump()
                    self._notify()

        slot.task = asyncio.create_task(_runner())

    def _launch_serial(self, entry: ScheduledCall) -> None:
        slot = _ActiveSlot(call_ref=entry.call_ref, mode="serial")
        self._running_serial = slot

        async def _runner() -> None:
            try:
                await entry.start(slot.cancel_event)
            finally:
                if not slot.slot_released_for_approval:
                    if self._running_serial is slot:
                        self._running_serial = None
                    self._pump()
                    self._notify()

        slot.task = asyncio.create_task(_runner())

    def suspend_for_approval(self, call_ref: str) -> None:
        """Release pool/serial slot immediately while call waits for human approval (Layer 5)."""
        if call_ref in self._running_pool:
            slot = self._running_pool.pop(call_ref)
            slot.slot_released_for_approval = True
            self._awaiting_approval[call_ref] = ScheduledCall(
                call_ref=call_ref, mode=slot.mode, start=lambda _e: asyncio.sleep(0)
            )
            self._pump()
            self._notify()
            return
        if self._running_serial is not None and self._running_serial.call_ref == call_ref:
            slot = self._running_serial
            self._running_serial = None
            slot.slot_released_for_approval = True
            self._awaiting_approval[call_ref] = ScheduledCall(
                call_ref=call_ref, mode="serial", start=lambda _e: asyncio.sleep(0)
            )
            self._pump()
            self._notify()

    def resume_approved(
        self,
        call_ref: str,
        start_fn: Callable[[asyncio.Event], Coroutine[Any, Any, None]],
        cancel_queued: Callable[[], None] | None = None,
    ) -> bool:
        """Re-enqueue an approved tool call at the FRONT of the queue (high-priority slot reclaim)."""
        prev = self._awaiting_approval.pop(call_ref, None)
        if prev is None or self._closed:
            return False
        self._queue.appendleft(
            ScheduledCall(
                call_ref=call_ref,
                mode=prev.mode,
                start=start_fn,
                cancel_queued=cancel_queued,
            )
        )
        self._pump()
        self._notify()
        return True

    def finish_without_slot(self, call_ref: str) -> None:
        """Settle a suspended call that was denied, timed out, or cancelled before re-acquiring a slot."""
        self._awaiting_approval.pop(call_ref, None)
        self._pump()
        self._notify()

    def cancel(self, call_ref: str) -> bool:
        """Cancel a single queued, awaiting-approval, or running call without closing the scheduler."""
        # 1. Check queued
        for idx, item in enumerate(self._queue):
            if item.call_ref == call_ref:
                del self._queue[idx]
                if item.cancel_queued is not None:
                    item.cancel_queued()
                self._pump()
                self._notify()
                return True
        # 2. Check awaiting approval (and any tracked detached approval monitor)
        mon = self._approval_monitors.pop(call_ref, None)
        if mon is not None and not mon.done():
            mon.cancel()
        if call_ref in self._awaiting_approval:
            self._awaiting_approval.pop(call_ref, None)
            self._notify()
            return True
        if mon is not None:
            self._notify()
            return True
        # 3. Check running slots (signal cancel_event + cancel task)
        slot = self._running_pool.get(call_ref) or self._running_nonpool.get(call_ref)
        if slot is None and self._running_serial is not None and self._running_serial.call_ref == call_ref:
            slot = self._running_serial
        if slot is not None:
            slot.cancel_event.set()
            if slot.task is not None and not slot.task.done():
                slot.task.cancel()
            self._notify()
            return True
        return False

    def cancel_all_live(self) -> None:
        """Cancel every currently queued and running call WITHOUT closing the scheduler (P1-A!)."""
        queued = list(self._queue)
        self._queue.clear()
        for item in queued:
            if item.cancel_queued is not None:
                item.cancel_queued()
        for slot in list(self._running_pool.values()):
            slot.cancel_event.set()
            if slot.task is not None and not slot.task.done():
                slot.task.cancel()
        if self._running_serial is not None:
            self._running_serial.cancel_event.set()
            if self._running_serial.task is not None and not self._running_serial.task.done():
                self._running_serial.task.cancel()
        for slot in list(self._running_nonpool.values()):
            slot.cancel_event.set()
            if slot.task is not None and not slot.task.done():
                slot.task.cancel()
        self._notify()

    async def stop(self) -> None:
        """Permanently close the scheduler, cancel queued & running work, and wait for exit."""
        self._closed = True
        tasks: list[asyncio.Task[None]] = []
        queued = list(self._queue)
        self._queue.clear()
        for item in queued:
            if item.cancel_queued is not None:
                item.cancel_queued()
        self._awaiting_approval.clear()
        monitors = list(self._approval_monitors.values())
        self._approval_monitors.clear()
        for mon in monitors:
            if not mon.done():
                mon.cancel()
                tasks.append(mon)
        for slot in list(self._running_pool.values()) + list(self._running_nonpool.values()):
            slot.cancel_event.set()
            if slot.task is not None and not slot.task.done():
                slot.task.cancel()
                tasks.append(slot.task)
        if self._running_serial is not None:
            self._running_serial.cancel_event.set()
            if self._running_serial.task is not None and not self._running_serial.task.done():
                self._running_serial.task.cancel()
                tasks.append(self._running_serial.task)
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._notify()
