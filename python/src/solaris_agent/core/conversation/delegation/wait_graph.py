"""Wait dependencies: cycle detection, wakeups, joins, and finish readiness."""

import asyncio
import json

from ....errors import ServiceError
from ....util.time import parse, seconds_until
from ...tool import evidence
from . import message, state


def notify(session) -> None:
    """Wake every registered waiter; each removes itself and re-checks facts."""
    for event in list(session._waiters):
        event.set()


def tree_deadline(session, record):
    deadline = record.get("deadlineAt")
    if getattr(session, "interactive", False):
        root = session._inputs.get(record.get("requestId"), {})
        parent = session._effective_record(root).get("deadlineAt")
        if parent is not None and (deadline is None or parse(parent) < parse(deadline)):
            return parent
    return deadline


async def bounded(awaitable, deadline_at) -> None:
    """Await one wakeup, bounded by an optional persisted deadline."""
    if deadline_at is None:
        await awaitable
        return
    await asyncio.wait_for(awaitable, seconds_until(deadline_at))


async def watch(session, deadline_at) -> None:
    """Register a wakeup, then let the caller re-check the committed facts."""
    event = asyncio.Event()
    session._waiters.append(event)
    try:
        await bounded(event.wait(), deadline_at)
    finally:
        session._waiters.remove(event)


async def join_children(session, turn_id, record, *, interrupted=None) -> bool:
    """Wait for this turn's children, unless its owner invalidates the candidate."""
    while True:
        if interrupted is not None and interrupted():
            return False
        working = [carrier for carrier in state.children_of(session, turn_id)
                   if carrier.conversation.get("status") == state.WORKING]
        if not working:
            return True
        try:
            await watch(session, tree_deadline(session, record))
        except TimeoutError:
            raise ServiceError("deadline") from None


async def ready_to_finish(session, carrier, turn_id, record, *,
                          interrupted=None) -> bool:
    """Process accepted messages and finished children before a success commit.

    A message accepted before the commit is consumed first and the caller
    keeps looping: the next model round, not the completion, judges it.
    Children join before the commit, and a message arriving during the join
    restarts the round the same way.
    """
    if interrupted is not None and interrupted():
        return False
    if message.consume(session, carrier, turn_id):
        return False
    if not await join_children(session, turn_id, record,
                               interrupted=interrupted):
        return False
    if interrupted is not None and interrupted():
        return False
    return not message.consume(session, carrier, turn_id)


def _edges(session) -> dict:
    """Current dependency edges: parent joins plus admitted blocking waits."""
    index = state.conversations(session)
    edges = {}
    for child in session._children.values():
        record = child.conversation
        if record.get("status") != state.WORKING:
            continue
        parent = index.get(record["parent"]["conversationKey"])
        if parent is not None and state.working(parent):
            edges.setdefault(parent["key"], set()).add(record["key"])
    for entry in index.values():
        _wait_edges(session, edges, entry)
    return edges


def _wait_edges(session, edges, entry) -> None:
    """Edges of one admitted observe(wait) whose call is still running.

    The wait is one edge set, drawn to every target that still resolves.
    A finished target, an empty target list, or a message the caller can
    read are reasons this wait may complete. None of them drops an edge:
    a target can be written back to ``working``, and a read can be revoked.
    The edges disappear when this call's own ending commits, because a
    call that is no longer running is not an admitted wait. Recovery does
    not rebuild it.
    """
    carrier = entry["carrier"]
    if carrier is None or not state.working(entry) or entry["turn_id"] is None:
        return
    call = state.suspended_wait(session, carrier, entry["turn_id"])
    if call is None:
        return
    for target in _wait_targets(session, entry, call):
        edges.setdefault(entry["key"], set()).add(target["key"])


def _wait_targets(session, entry, call) -> list:
    """Resolved targets of one admitted wait, including finished ones."""
    try:
        args = json.loads(evidence.original_arguments(
            evidence.artifacts_dir(session), call["rawArguments"]))
    except ValueError:
        raise ServiceError("corrupt-session", 503) from None
    ids = args.get("conversationIds")
    if ids is None:
        ids = [item.conversation["conversationId"]
               for item in state.children_of(session, entry["turn_id"])]
    targets = []
    for identity in ids:
        if not isinstance(identity, str):
            raise ServiceError("corrupt-session", 503)
        target = state.find(session, identity)
        if target is not None:
            targets.append(target)
    return targets


def deadlock_target(session, caller_entry, targets):
    """The first candidate target that reaches the caller in the wait graph."""
    edges = _edges(session)
    for target in targets:
        if _reaches(edges, target["key"], caller_entry["key"]):
            return target
    return None


def _reaches(edges, start, goal) -> bool:
    """Whether the dependency graph walks from start to goal."""
    pending = [start]
    seen = set()
    while pending:
        node = pending.pop()
        if node == goal:
            return True
        if node in seen:
            continue
        seen.add(node)
        pending.extend(edges.get(node, ()))
    return False
