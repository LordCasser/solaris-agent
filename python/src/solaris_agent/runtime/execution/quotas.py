"""Three-tier orthogonal quota enforcement: Tier 1 turn budgets, Tier 2 watchdogs, Tier 3 session watermark."""

import asyncio
from typing import Any, Callable

from ...errors import ServiceError


class TurnQuotaTracker:
    """Tier 1 per-turn soft budgets with pausable active duration (excludes HITL wait time)."""

    def __init__(self) -> None:
        self.steps: int = 0
        self.model_calls: int = 0
        self.tool_calls: int = 0
        self._active_elapsed_s: float = 0.0
        self._running_since: float | None = None
        self._hitl_wait_depth: int = 0

    def reset_for_fresh_turn(self) -> None:
        """Reset Tier 1 counters ONLY when opening a fresh Turn from Idle (NEVER on Paused resume!)."""
        self.steps = 0
        self.model_calls = 0
        self.tool_calls = 0
        self._active_elapsed_s = 0.0
        self._running_since = asyncio.get_running_loop().time()
        self._hitl_wait_depth = 0

    def resume_clock(self) -> None:
        """Resume active duration clock without resetting Tier 1 counters (P1-4)."""
        if self._hitl_wait_depth == 0 and self._running_since is None:
            self._running_since = asyncio.get_running_loop().time()

    def pause_clock(self) -> None:
        if self._running_since is not None:
            self._active_elapsed_s += max(0.0, asyncio.get_running_loop().time() - self._running_since)
            self._running_since = None

    def enter_hitl_wait(self) -> Callable[[], None]:
        """Pause active turnDurationMs timer while waiting on human interaction (Layer 5)."""
        if self._hitl_wait_depth == 0:
            self.pause_clock()
        self._hitl_wait_depth += 1
        exited = False

        def _exit() -> None:
            nonlocal exited
            if exited:
                return
            exited = True
            self._hitl_wait_depth = max(0, self._hitl_wait_depth - 1)
            if self._hitl_wait_depth == 0:
                self._running_since = asyncio.get_running_loop().time()

        return _exit

    def active_elapsed_s(self) -> float:
        base = self._active_elapsed_s
        if self._running_since is not None and self._hitl_wait_depth == 0:
            base += max(0.0, asyncio.get_running_loop().time() - self._running_since)
        return base

    def remaining_duration_s(self, turn_duration_ms: int | None) -> float | None:
        """Return remaining active seconds, or ``None`` if unlimited or paused in HITL wait."""
        if turn_duration_ms is None or self._hitl_wait_depth > 0:
            return None
        return (turn_duration_ms / 1000.0) - self.active_elapsed_s()

    def check_before_step(self, limits: dict[str, Any], active_binding: dict[str, Any]) -> None:
        max_steps = limits.get("maxTurnSteps")
        if max_steps is not None and self.steps >= max_steps:
            raise ServiceError("turn-step-limit", 429)
        max_models = limits.get("maxTurnModelCalls")
        if max_models is not None and self.model_calls >= max_models:
            raise ServiceError("turn-model-limit", 429)
        turn_dur = active_binding.get("turnDurationMs", limits.get("turnDurationMs"))
        rem = self.remaining_duration_s(turn_dur)
        if rem is not None and rem <= 0:
            raise ServiceError("turn-duration-exceeded", 408)

    def check_tool_budget(self, limits: dict[str, Any], count: int) -> None:
        max_tools = limits.get("maxTurnToolCalls")
        if max_tools is not None and self.tool_calls + count > max_tools:
            raise ServiceError("turn-tool-limit", 429)

    async def race_with_turn_duration(
        self,
        awaitable: Any,
        get_turn_duration_ms: Callable[[], int | None],
        cancel_event: asyncio.Event,
    ) -> Any:
        """Await ``awaitable`` while honoring live pausable ``turnDurationMs`` even in default mode (P1-4!)."""
        task = asyncio.ensure_future(awaitable)
        try:
            while not task.done():
                if cancel_event.is_set():
                    task.cancel()
                    raise asyncio.CancelledError()
                rem = self.remaining_duration_s(get_turn_duration_ms())
                if rem is not None and rem <= 0:
                    task.cancel()
                    try:
                        await task
                    except (asyncio.CancelledError, Exception):
                        pass
                    raise ServiceError("turn-duration-exceeded", 408)
                poll_s = 0.05 if rem is None else max(0.005, min(0.05, rem))
                done, _ = await asyncio.wait({task}, timeout=poll_s)
                if done:
                    break
            return task.result()
        except asyncio.CancelledError:
            if not task.done():
                task.cancel()
                try:
                    await task
                except (asyncio.CancelledError, Exception):
                    pass
            raise


class ToolWatchdog:
    """Tier 2 isolated single-tool timeout with ``heartbeat()`` liveness reset."""

    def __init__(self, timeout_ms: int | None) -> None:
        self._timeout_s = (timeout_ms / 1000.0) if timeout_ms is not None else None
        self.timed_out = False
        self.cancel_event = asyncio.Event()
        self._handle: asyncio.TimerHandle | None = None
        if self._timeout_s is not None:
            self._arm()

    def _arm(self) -> None:
        if self._handle is not None:
            self._handle.cancel()
        if self._timeout_s is None:
            return
        loop = asyncio.get_running_loop()

        def _fire() -> None:
            self.timed_out = True
            self.cancel_event.set()

        self._handle = loop.call_later(self._timeout_s, _fire)

    def heartbeat(self) -> None:
        if not self.timed_out:
            self._arm()

    def dispose(self) -> None:
        if self._handle is not None:
            self._handle.cancel()
            self._handle = None
