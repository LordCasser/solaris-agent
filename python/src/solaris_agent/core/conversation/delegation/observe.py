"""conversation_observe: bounded snapshots and the persistent blocking wait."""

import asyncio

from ....errors import ServiceError
from ....util.time import expired
from ...tool import arguments, receipt
from . import message, receipts, state, wait_graph
from .specs import OBSERVE_SPEC

MAX_TARGETS = 100


def resolve_targets(session, carrier, turn_id, prepared) -> list:
    """Resolve the explicit ids, or the caller's direct children, as entries."""
    ids = prepared.get("conversationIds")
    if ids is None:
        children = state.children_of(session, turn_id)
        if len(children) > MAX_TARGETS:
            raise ServiceError("observation-too-large")
        return [state.entry_of(session, item) for item in children]
    _valid_ids(ids)
    return [state.require_same_tree(session, carrier, identity) for identity in ids]


def _valid_ids(ids) -> None:
    if not isinstance(ids, list) or not 1 <= len(ids) <= MAX_TARGETS \
            or any(not isinstance(identity, str) for identity in ids) \
            or len(set(ids)) != len(ids):
        raise ServiceError("invalid-arguments")


async def run(session, carrier, record, call, prepared, staged) -> dict:
    """Snapshot the targets, or wait for one to settle or for mail."""
    entries = resolve_targets(session, carrier, record["turnId"], prepared)
    if not prepared.get("wait"):
        return {"items": _summaries(session, entries), "reason": "snapshot"}
    if message.consumable_pending(session, carrier, record["turnId"]):
        return {"items": _summaries(session, entries), "reason": "message"}
    if not entries or any(not state.working(entry) for entry in entries):
        return {"items": _summaries(session, entries), "reason": "completed"}
    cycle = wait_graph.deadlock_target(session, state.entry_of(session, carrier),
                                       entries)
    if cycle is not None:
        raise ServiceError("wait-deadlock",
                           details={"constraint": "wait-cycle",
                                    "conversationId":
                                        carrier.conversation["conversationId"],
                                    "targetConversationId":
                                        cycle["conversationId"]})
    receipt.open_running(carrier, call, record, prepared)
    reason = await _await_targets(session, carrier, record["turnId"], entries,
                                  record)
    return {"items": _summaries(session, entries), "reason": reason}


async def _await_targets(session, carrier, turn_id, entries, record) -> str:
    """Wait until a message for this turn arrives or any target settles.

    `turn_id` is the waiting conversation's own turn, not the turn named by
    `record`: `record` is the batch owner on a first dispatch but the
    external input record when an admitted wait is rebuilt, and that record's
    turn belongs to the parent conversation. Both facts are read from
    committed records on entry, after every wakeup and before registering the
    next one, so a notification racing the check is never lost. A message the
    receiver may still deliver comes first: it ends the wait with `message`
    and the next boundary claims it once, even when a target settled
    meanwhile. The wakeup only asks the wait to look again; it carries no
    fact of its own.
    """
    ids = [entry["conversationId"] for entry in entries]
    while True:
        if message.consumable_pending(session, carrier, turn_id):
            return "message"
        if any(not state.working(state.find(session, identity)) for identity in ids):
            return "completed"
        try:
            await wait_graph.watch(session, record.get("deadlineAt"))
        except TimeoutError:
            raise ServiceError("deadline") from None


def _summaries(session, entries) -> list:
    """Fresh activity snapshots; the wait result reads committed facts."""
    return [state.summary(state.find(session, entry["conversationId"]))
            for entry in entries]


async def before_round(session, carrier, turn_id, record) -> None:
    """Resume the admitted wait, pair its original tail, then consume messages."""
    suspended = state.suspended_wait(session, carrier, turn_id)
    if suspended is not None:
        await resume(session, carrier, turn_id, record, suspended)
        if not _resume_active(session, record):
            return
        receipt.close_recovered_tail(carrier, turn_id, record["requestId"],
                                     suspended["callRef"])
    message.consume(session, carrier, turn_id)


def _resume_active(session, record) -> bool:
    """The original owner must still permit recovery receipts to be saved."""
    task = asyncio.current_task()
    if session._closing or (task is not None and task.cancelling()):
        raise asyncio.CancelledError
    if session._input_settled(record["requestId"]):
        return False
    if expired(record.get("deadlineAt")):
        raise ServiceError("deadline")
    return True


async def resume(session, carrier, turn_id, record, call_record) -> None:
    """Re-enter one wait admitted before an interruption and receipt it.

    Admission already validated the wait against the same graph, so the
    resumed wait only re-reads facts; a stale edge never rejects it.
    """
    prepared = arguments.prepare(call_record["rawArguments"],
                                 OBSERVE_SPEC["parameters"])
    entries = resolve_targets(session, carrier, turn_id, prepared)
    if not _resume_active(session, record):
        return
    with carrier._track_tool(call_record["callRef"]):
        reason = await _await_targets(session, carrier, turn_id, entries,
                                      record)
    if not _resume_active(session, record) or carrier._calls[
            call_record["callRef"]]["status"] != "running":
        return
    value = {"items": _summaries(session, entries), "reason": reason}
    owner = {"turnId": turn_id, "requestId": record["requestId"]}
    receipts.succeed(carrier, owner, _call_entry(carrier, call_record["callRef"]),
                     prepared, value)


def _call_entry(carrier, call_ref) -> dict:
    """The original model call fact of one admitted coordination call."""
    for item in carrier._messages:
        for call in item.get("toolCalls", ()):
            if call["callRef"] == call_ref:
                return call
    raise ServiceError("corrupt-session", 503)
