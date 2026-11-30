"""Per-Turn adaptive coalescing & CompletionGate coordinator (Layer 2)."""

import asyncio
from typing import Any, Callable

from ...errors import ServiceError
from .turn_scheduler import TurnScheduler

QUIET_WIN_S = 0.25
MAX_WIN_S = 0.75
ERROR_WIN_S = 0.10


class SchedulingTurn:
    """Coordinates TurnScheduler with adaptive coalescing windows and pausable turnDurationMs."""

    def __init__(
        self,
        *,
        turn_id: str,
        max_concurrent_tools: int = 8,
        get_remaining_duration_s: Callable[[], float | None] | None = None,
    ) -> None:
        self.turn_id = turn_id
        self.scheduler = TurnScheduler(max_concurrent_tools=max_concurrent_tools)
        self._get_remaining_duration_s = get_remaining_duration_s
        self._event = asyncio.Event()
        self._wait_depth = 0
        self._unsub = self.scheduler.subscribe(self.notify)

    def notify(self) -> None:
        self._event.set()

    def begin_wait(self) -> Callable[[], None]:
        self._wait_depth += 1
        released = False

        def _release() -> None:
            nonlocal released
            if not released:
                released = True
                self._wait_depth = max(0, self._wait_depth - 1)
                self.notify()

        return _release

    async def wait_for_round(
        self,
        *,
        batch_refs: list[str],
        non_ack_refs: set[str],
        is_terminal: Callable[[str], bool],
        is_error: Callable[[str], bool],
        cancel_event: asyncio.Event,
        batch_abort_event: asyncio.Event,
        has_boundary: Callable[[], bool] | None = None,
    ) -> None:
        """Wait for one tool batch round under adaptive coalescing rules.

        - NEVER returns while any ``ref`` in ``non_ack_refs`` is still non-terminal!
        - Returns immediately once all ``batch_refs`` are terminal (or on ``cancel_event``).
        - If ``batch_abort_event`` is set (e.g. ``interrupt(cancel_running_tools=True)``),
          exits once all calls settle or immediately so caller awaits ``all_call_promises``.
        - Enforces live pausable ``turnDurationMs`` (paused while HITL wait is active!).
        """
        loop = asyncio.get_running_loop()
        first_terminal_at: float | None = None
        last_terminal_at: float | None = None
        saw_error_at: float | None = None
        prev_terminal_count = sum(1 for r in batch_refs if is_terminal(r))
        was_blocking_non_ack = False

        while True:
            if cancel_event.is_set():
                return
            if batch_abort_event.is_set():
                return

            # Enforce live pausable turnDurationMs when NOT paused inside HITL!
            rem_budget = self._get_remaining_duration_s() if self._get_remaining_duration_s else None
            if rem_budget is not None and rem_budget <= 0:
                raise ServiceError("turn-duration-exceeded", 408)

            now_t = loop.time()
            terminal_refs = [r for r in batch_refs if is_terminal(r)]
            non_terminal = [r for r in batch_refs if not is_terminal(r)]

            if not non_terminal:
                return

            if len(terminal_refs) > prev_terminal_count:
                prev_terminal_count = len(terminal_refs)
                if first_terminal_at is None:
                    first_terminal_at = now_t
                last_terminal_at = now_t
                if saw_error_at is None and any(is_error(r) for r in terminal_refs):
                    saw_error_at = now_t

            # Any non-ACK call (ask_user, tool_approval, control, serial, submit_turn_output)
            # MUST finish before emitting this batch's tool receipts!
            blocking_non_ack = [r for r in non_terminal if r in non_ack_refs]
            if blocking_non_ack:
                was_blocking_non_ack = True
            else:
                if was_blocking_non_ack:
                    # Do NOT charge HITL approval-wait duration against the freshly-approved tool's quiet window!
                    was_blocking_non_ack = False
                    if first_terminal_at is not None:
                        first_terminal_at = now_t
                        last_terminal_at = now_t
                    if saw_error_at is not None:
                        saw_error_at = now_t
                if has_boundary is not None and has_boundary():
                    return
                if saw_error_at is not None and (now_t - saw_error_at) >= ERROR_WIN_S:
                    return
                if first_terminal_at is not None and last_terminal_at is not None:
                    if (now_t - last_terminal_at) >= QUIET_WIN_S or (now_t - first_terminal_at) >= MAX_WIN_S:
                        return
                # If ALL parallel calls are still running after MAX_WIN_S? Keep waiting zero-timer
                # if none finished yet, unless we had a fast sibling that already finished!
                # Wait: what if batch has [slow_1, slow_2] and both take > 300ms?
                # If neither finished yet, staying idle until the FIRST finishes (or boundary/cancel/timeout)
                # achieves zero unnecessary extra model steps on all-slow topologies (per Layer 2 spec)!

            # Compute next wake timeout (minimum of coalescing window or remaining turnDurationMs).
            wait_s: float | None = None
            if not blocking_non_ack:
                if saw_error_at is not None:
                    wait_s = max(0.005, ERROR_WIN_S - (now_t - saw_error_at))
                elif first_terminal_at is not None and last_terminal_at is not None:
                    q_rem = QUIET_WIN_S - (now_t - last_terminal_at)
                    m_rem = MAX_WIN_S - (now_t - first_terminal_at)
                    wait_s = max(0.005, min(q_rem, m_rem))
            if rem_budget is not None:
                wait_s = rem_budget if wait_s is None else min(wait_s, max(0.005, rem_budget))

            self._event.clear()
            # Re-check immediately after clearing to avoid lost wakeups.
            if cancel_event.is_set() or batch_abort_event.is_set():
                return
            if all(is_terminal(r) for r in batch_refs):
                return
            try:
                if wait_s is not None:
                    await asyncio.wait_for(self._event.wait(), timeout=wait_s)
                else:
                    await self._event.wait()
            except TimeoutError:
                pass

    async def drain_for_completion_gate(
        self,
        *,
        running_refs_fn: Callable[[], list[str]],
        has_new_failure_fn: Callable[[], bool],
        cancel_event: asyncio.Event,
        has_interrupt_or_steer: Callable[[], bool],
    ) -> str:
        """Zero-sampling drain at CompletionGate.

        Returns:
        - ``"drained"`` when all running tools converged cleanly with no new failure.
        - ``"failure-preempted"`` immediately when ANY running tool fails (no waiting on slow siblings!).
        - ``"boundary-preempted"`` when steer/interrupt arrives.
        - ``"cancelled"`` when turn is cancelled.
        """
        while True:
            if cancel_event.is_set():
                return "cancelled"
            if has_interrupt_or_steer():
                return "boundary-preempted"
            if has_new_failure_fn():
                return "failure-preempted"
            if not running_refs_fn():
                return "drained"
            rem_budget = self._get_remaining_duration_s() if self._get_remaining_duration_s else None
            if rem_budget is not None and rem_budget <= 0:
                raise ServiceError("turn-duration-exceeded", 408)
            self._event.clear()
            if cancel_event.is_set() or has_interrupt_or_steer() or has_new_failure_fn() or not running_refs_fn():
                continue
            try:
                if rem_budget is not None:
                    await asyncio.wait_for(self._event.wait(), timeout=max(0.005, rem_budget))
                else:
                    await self._event.wait()
            except TimeoutError:
                pass

    async def close(self) -> None:
        self._unsub()
        await self.scheduler.stop()
