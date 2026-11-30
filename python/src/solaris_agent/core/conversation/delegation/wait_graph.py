"""Session-wide directed DependencyWaitGraph with synchronous BFS cycle detection (Layer 3)."""

from collections import deque
from typing import Callable

from ....errors import ServiceError


class DependencyWaitGraph:
    """Tracks live directed wait edges (``observe(wait=True)`` & ``conversation_ask``) to prevent deadlocks."""

    def __init__(self) -> None:
        self._edges: dict[str, dict[str, int]] = {}

    def _can_reach(self, start: str, target: str) -> bool:
        if start == target:
            return True
        visited: set[str] = {start}
        q: deque[str] = deque([start])
        while q:
            cur = q.popleft()
            for nxt in self._edges.get(cur, ()):
                if nxt == target:
                    return True
                if nxt not in visited:
                    visited.add(nxt)
                    q.append(nxt)
        return False

    def try_acquire_wait_edge(self, waiter: str, targets: list[str] | tuple[str, ...]) -> Callable[[], None]:
        """Synchronously check for any cycle (2-node or N-node) and register directed wait edges."""
        unique_targets = list(dict.fromkeys(targets))
        for t in unique_targets:
            if t == waiter or self._can_reach(t, waiter):
                raise ServiceError("deadlock-detected", 400, {"waiter": waiter, "target": t})

        bucket = self._edges.setdefault(waiter, {})
        for t in unique_targets:
            bucket[t] = bucket.get(t, 0) + 1

        released = False

        def _release() -> None:
            nonlocal released
            if released:
                return
            released = True
            b = self._edges.get(waiter)
            if not b:
                return
            for t in unique_targets:
                cnt = b.get(t, 0) - 1
                if cnt <= 0:
                    b.pop(t, None)
                else:
                    b[t] = cnt
            if not b:
                self._edges.pop(waiter, None)

        return _release
