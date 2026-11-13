"""Public handle of one accepted submission."""

import asyncio


class Submission:
    """Awaitable handle to one accepted business input."""

    def __init__(self, request_id):
        self.request_id = request_id
        self._done = asyncio.Event()
        self._result = None
        self._task = None

    def _attach(self, task) -> None:
        """Keep the driving task referenced so it cannot be collected."""
        self._task = task

    def _finish(self, result: dict) -> None:
        """Publish the latest projection; only a blocked input may be replaced."""
        if self._done.is_set() and self._result.get("status") != "blocked":
            return
        self._result = result
        self._done.set()

    def _reopen(self) -> None:
        """Wait again once a blocked checkpoint is explicitly resumed.

        The blocked projection already woke the previous waiter. The resumed
        drive publishes the later terminal through the same handle.
        """
        if self._result is None or self._result.get("status") != "blocked":
            return
        self._result = None
        self._done.clear()

    def _cancel(self) -> None:
        """Request cooperative cancellation of the driving task."""
        if self._task is not None and not self._task.done():
            self._task.cancel()

    async def _join(self, timeout: float | None = None) -> bool:
        """Wait for the driving task to settle; report whether it did.

        A provider that ignores cooperative cancellation keeps its task
        running, so `timeout` bounds the wait instead of blocking the caller
        forever. The task itself is shielded: it stays referenced and keeps
        running, and its late result still meets the saved-decision guard.
        """
        if self._task is None:
            return True
        settling = asyncio.gather(self._task, return_exceptions=True)
        if timeout is None:
            await settling
            return True
        try:
            await asyncio.wait_for(asyncio.shield(settling), timeout)
        except TimeoutError:
            return False
        return True

    async def wait(self) -> dict:
        """Wait for the terminal state and return its surface projection."""
        await self._done.wait()
        return self._result
