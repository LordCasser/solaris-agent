"""Session-wide directed DependencyWaitGraph with lock-protected explicit & delegation mirror edges."""

from collections import deque
import threading
from typing import Any, Callable, Iterable, Mapping

from ...errors import ServiceError
from ...records.delegation import (
    OPEN_DELEGATION_STATUSES,
    load_all_delegations,
    load_open_delegations_for_turn,
)


class DependencyWaitGraph:
    """Tracks live directed wait edges (``explicit`` + ``activeDelegation``) under fixed lock order ``commit_lock -> wait_graph``.

    - ``explicit`` edges: ``observe(wait=True)`` and ``conversation_ask``.
    - ``activeDelegation`` mirror edges: keyed by ``delegationRef`` as ``(delegator -> target)`` mirroring
      open (``queued`` / ``running``) ``delegation:*`` records on the active branch.
    - ``observe(wait=True)`` and ``conversation_delegate`` check cycles over ``explicit ∪ activeDelegation``.
    - ``conversation_ask`` checks cycles over ``explicit`` only (allowing delegated children to read-only
      consult their delegator without false deadlock).
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._explicit: dict[str, dict[str, int]] = {}
        self._delegations: dict[str, tuple[str, str]] = {}
        self._delegation_adj: dict[str, dict[str, set[str]]] = {}

    def _neighbors_locked(self, node: str, *, include_delegations: bool) -> set[str]:
        out = set(self._explicit.get(node, ()))
        if include_delegations:
            out.update(self._delegation_adj.get(node, ()))
        return out

    def _can_reach_locked(
        self,
        start: str,
        target: str,
        *,
        include_delegations: bool,
    ) -> bool:
        if start == target:
            return True
        visited: set[str] = {start}
        q: deque[str] = deque([start])
        while q:
            cur = q.popleft()
            for nxt in self._neighbors_locked(cur, include_delegations=include_delegations):
                if nxt == target:
                    return True
                if nxt not in visited:
                    visited.add(nxt)
                    q.append(nxt)
        return False

    def try_acquire_wait_edge(
        self,
        waiter: str,
        targets: list[str] | tuple[str, ...],
        *,
        include_delegations: bool = True,
    ) -> Callable[[], None]:
        """Atomically check for cycles and register directed explicit wait edges."""
        unique_targets = list(dict.fromkeys(targets))
        with self._lock:
            for t in unique_targets:
                if t == waiter or self._can_reach_locked(
                    t, waiter, include_delegations=include_delegations
                ):
                    raise ServiceError("deadlock-detected", 409, {"waiter": waiter, "target": t})

            bucket = self._explicit.setdefault(waiter, {})
            for t in unique_targets:
                bucket[t] = bucket.get(t, 0) + 1

        released = False

        def _release() -> None:
            nonlocal released
            with self._lock:
                if released:
                    return
                released = True
                b = self._explicit.get(waiter)
                if not b:
                    return
                for t in unique_targets:
                    cnt = b.get(t, 0) - 1
                    if cnt <= 0:
                        b.pop(t, None)
                    else:
                        b[t] = cnt
                if not b:
                    self._explicit.pop(waiter, None)

        return _release

    def try_register_delegation(
        self,
        delegator_id: str,
        target_id: str,
        delegation_ref: str,
    ) -> None:
        """Atomically verify cycle-freedom on ``explicit ∪ activeDelegation`` and insert mirror edge."""
        with self._lock:
            if target_id == delegator_id or self._can_reach_locked(
                target_id, delegator_id, include_delegations=True
            ):
                raise ServiceError(
                    "deadlock-detected",
                    409,
                    {
                        "waiter": delegator_id,
                        "target": target_id,
                        "delegationRef": delegation_ref,
                    },
                )
            self._insert_delegation_locked(delegator_id, target_id, delegation_ref)

    def _insert_delegation_locked(
        self,
        delegator_id: str,
        target_id: str,
        delegation_ref: str,
    ) -> None:
        prev = self._delegations.get(delegation_ref)
        if prev is not None:
            self._remove_delegation_locked(delegation_ref)
        self._delegations[delegation_ref] = (delegator_id, target_id)
        adj = self._delegation_adj.setdefault(delegator_id, {})
        adj.setdefault(target_id, set()).add(delegation_ref)

    def _remove_delegation_locked(self, delegation_ref: str) -> None:
        pair = self._delegations.pop(delegation_ref, None)
        if pair is None:
            return
        delegator_id, target_id = pair
        adj = self._delegation_adj.get(delegator_id)
        if adj is not None:
            refs = adj.get(target_id)
            if refs is not None:
                refs.discard(delegation_ref)
                if not refs:
                    adj.pop(target_id, None)
            if not adj:
                self._delegation_adj.pop(delegator_id, None)

    def remove_delegation(self, delegation_ref: str) -> None:
        with self._lock:
            self._remove_delegation_locked(delegation_ref)

    def remove_delegations(self, delegation_refs: Iterable[str]) -> None:
        with self._lock:
            for dref in delegation_refs:
                self._remove_delegation_locked(dref)

    def restore_delegation_edges_for_turn(
        self,
        records: Mapping[str, Any],
        delegator_cid: str,
        delegator_turn_id: str,
    ) -> None:
        """Re-register open outbound ``activeDelegation`` mirror edges for a resumed ``(delegator_cid, delegator_turn_id)``."""
        to_restore: list[tuple[str, str, str]] = []
        journal = getattr(records, "_journal", None)
        sec = getattr(journal, "secondary_meta", None) if journal is not None else None
        if (
            sec is not None
            and hasattr(sec, "active_delegations_by_turn")
            and hasattr(sec, "active_delegations")
        ):
            bucket = sec.active_delegations_by_turn.get((delegator_cid, delegator_turn_id))
            if bucket:
                for key in list(bucket):
                    entry = sec.active_delegations.get(key)
                    if entry is None:
                        continue
                    dm = entry[1]
                    if dm.get("status") not in OPEN_DELEGATION_STATUSES:
                        continue
                    dref = dm.get("delegationRef")
                    target = dm.get("targetConversationId")
                    if isinstance(dref, str) and dref and isinstance(target, str) and target:
                        to_restore.append((delegator_cid, target, dref))
        else:
            for d in load_open_delegations_for_turn(records, delegator_cid, delegator_turn_id):
                dref = d.get("delegationRef")
                target = d.get("targetConversationId")
                if isinstance(dref, str) and dref and isinstance(target, str) and target:
                    to_restore.append((delegator_cid, target, dref))
        if not to_restore:
            return
        with self._lock:
            for delegator, target, dref in to_restore:
                self._insert_delegation_locked(delegator, target, dref)

    def rebuild_delegation_edges(self, records: Mapping[str, Any]) -> None:
        """Rebuild all ``activeDelegation`` mirror edges strictly from durable active-branch ``delegation:*`` records."""
        open_edges: list[tuple[str, str, str]] = []
        journal = getattr(records, "_journal", None)
        sec = getattr(journal, "secondary_meta", None) if journal is not None else None
        if (
            sec is not None
            and hasattr(sec, "active_open_delegations")
            and hasattr(sec, "active_delegations")
        ):
            meta_rows: list[dict[str, Any]] = []
            for key in list(sec.active_open_delegations):
                entry = sec.active_delegations.get(key)
                if entry is not None and entry[1].get("status") in OPEN_DELEGATION_STATUSES:
                    meta_rows.append(entry[1])
        else:
            meta_rows = load_all_delegations(records, statuses=OPEN_DELEGATION_STATUSES)

        for d in meta_rows:
            dref = d.get("delegationRef")
            delegator = d.get("delegatorConversationId")
            target = d.get("targetConversationId")
            if (
                isinstance(dref, str)
                and dref
                and isinstance(delegator, str)
                and delegator
                and isinstance(target, str)
                and target
            ):
                # Only mirror if delegator is actively running the turn that initiated this delegation
                # (QNX late-reply isolation & paused delegator edge release).
                p_conv = records.get(f"conversation:{delegator}")
                if (
                    isinstance(p_conv, dict)
                    and p_conv.get("lifecycle") == "active"
                    and p_conv.get("activeTurnId") == d.get("delegatorTurnId")
                ):
                    open_edges.append((delegator, target, dref))
        with self._lock:
            self._delegations.clear()
            self._delegation_adj.clear()
            for delegator, target, dref in open_edges:
                self._insert_delegation_locked(delegator, target, dref)
