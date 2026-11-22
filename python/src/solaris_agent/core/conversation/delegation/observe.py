"""conversation_observe: bounded snapshots and the persistent blocking wait."""

import asyncio

from ....errors import ServiceError
from ....util.time import expired
from ...tool import arguments, dispatch, evidence, receipt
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
    # Commit ready waits that would still occupy this cycle, then walk the
    # graph those commits left. Omitting the edges first and writing the
    # receipts later would admit the other direction of a cycle.
    _settle_ready(session, carrier, entries)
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
            await wait_graph.watch(session, wait_graph.tree_deadline(session, record))
        except TimeoutError:
            raise ServiceError("deadline") from None


def _settle_ready(session, caller, targets) -> None:
    """Commit admitted waits that can already return and sit on this path.

    Only a wait that lies on a path from a candidate target to the caller
    can change this cycle check. Its paired receipt is committed here,
    before the graph is built. Stop, deadline, authorization, and the
    drive's original qualification still apply. If the ending cannot be
    committed, the wait stays running and its edges stay in the graph.
    """
    _stop_wins(session)
    caller_key = state.entry_of(session, caller)["key"]
    edges = wait_graph._edges(session)
    committed = False
    for entry in state.conversations(session).values():
        if entry["key"] == caller_key:
            continue
        if not _on_admission_path(edges, entry["key"], caller_key, targets):
            continue
        if _finish_wait(session, entry):
            committed = True
    if committed:
        wait_graph.notify(session)


def _on_admission_path(edges, key, caller_key, targets) -> bool:
    """Whether one wait lies on a path from a candidate target to the caller."""
    return any(wait_graph._reaches(edges, target["key"], key)
               and wait_graph._reaches(edges, key, caller_key)
               for target in targets)


def _finish_wait(session, entry) -> bool:
    """Commit one ready wait. False leaves its edges in place."""
    carrier = entry["carrier"]
    turn_id = entry["turn_id"]
    if carrier is None or turn_id is None:
        return False
    call = state.suspended_wait(session, carrier, turn_id)
    if call is None or not _finish_allowed(session, carrier, call):
        return False
    ready = _ready_wait(session, carrier, turn_id, call)
    if ready is None:
        return False
    _stop_wins(session)
    call = state.suspended_wait(session, carrier, turn_id)
    if call is None or not _finish_allowed(session, carrier, call):
        return False
    prepared, entries, reason = ready
    actor = _execution_carrier(carrier)
    try:
        receipts.succeed(
            actor, {"turnId": turn_id, "requestId": call["requestId"]},
            _call_entry(actor, call["callRef"]), prepared,
            {"items": _summaries(session, entries), "reason": reason})
    except ServiceError as error:
        if error.code == "corrupt-session":
            raise
        return False
    except asyncio.CancelledError:
        _stop_wins(session)
        return False
    return state.suspended_wait(session, carrier, turn_id) is None


def _finish_allowed(session, carrier, call) -> bool:
    """Stop, deadline, qualification, and current execute still allow it.

    Execute is the admitted observe, asked again on the conversation that
    owns the wait. Only an explicit allow settles. Denial or an
    unconfirmable decision leaves the call running.
    """
    request_id = call.get("requestId")
    if not isinstance(request_id, str) or session._input_settled(request_id):
        return False
    record = session._inputs.get(request_id) or {}
    if expired(record.get("deadlineAt")):
        return False
    actor = _execution_carrier(carrier)
    try:
        dispatch.check_execution(actor)
    except ServiceError:
        return False
    except asyncio.CancelledError:
        _stop_wins(session)
        return False
    return _execute_allowed(session, actor, call)


def _execute_allowed(session, actor, call) -> bool:
    """Whether this observe's current execute decision is an explicit allow.

    The tool name and raw arguments come from the running call record, the
    same subject the original dispatch authorized. A persisted argumentsRef
    marker is read back first; the marker text itself is not an argument
    string. The actor is that wait's conversation, not the admission that
    is trying to settle it.
    """
    try:
        dispatch.authorize(actor, "execute", {
            "name": call["name"],
            "arguments": evidence.original_arguments(
                evidence.artifacts_dir(session), call["rawArguments"])}, [])
    except ServiceError as error:
        if error.code in ("forbidden", "authorization-unavailable"):
            return False
        raise
    except asyncio.CancelledError:
        _stop_wins(session)
        return False
    return True


def _stop_wins(session) -> None:
    """The admitting turn's own stop or close outranks settling someone else."""
    task = asyncio.current_task()
    if session._closing or (task is not None and task.cancelling()):
        raise asyncio.CancelledError


def _ready_wait(session, carrier, turn_id, call):
    """The completion this admitted wait would return, or None if it cannot."""
    prepared = _stored_wait(session, call)
    if prepared is None:
        return None
    try:
        entries = resolve_targets(session, carrier, turn_id, prepared)
    except ServiceError:
        return None
    if message.consumable_pending(session, carrier, turn_id):
        return prepared, entries, "message"
    if not entries or any(not state.working(entry) for entry in entries):
        return prepared, entries, "completed"
    return None


def _stored_wait(session, call):
    """The admitted wait arguments, including a record saved before S6.

    A record from before dispatch markers still carries the raw argument
    string. That string may be only an argumentsRef marker. The marker is
    not the wait: read the original back before preparing it. A missing
    artifact is a corrupt session, not "no wait" and not the marker object.
    """
    prepared = call.get("prepared")
    if isinstance(prepared, dict) and prepared.get("wait") is True:
        return prepared
    if "dispatchStarted" in call:
        return None
    try:
        raw = evidence.original_arguments(
            evidence.artifacts_dir(session), call.get("rawArguments"))
        prepared = arguments.prepare(raw, OBSERVE_SPEC["parameters"])
    except ServiceError as error:
        if error.code == "corrupt-session":
            raise
        return None
    if not isinstance(prepared, dict) or prepared.get("wait") is not True:
        return None
    return prepared


def _execution_carrier(carrier):
    """The suspended drive carrier, whose qualification the receipt must use.

    The index holds the persistent child. A workflow descendant's original
    qualification lives on the run view that `drive` is suspended in, and
    that is the carrier its own receipt path would check.
    """
    found = _drive_carrier(getattr(carrier, "task", None))
    if found is not None:
        return found
    identity = None
    conversation = getattr(carrier, "conversation", None)
    if isinstance(conversation, dict):
        identity = conversation.get("conversationId")
    if not isinstance(identity, str):
        return carrier
    for task in asyncio.all_tasks():
        found = _drive_carrier(task)
        if found is None:
            continue
        other = getattr(found, "conversation", None)
        if (isinstance(other, dict)
                and other.get("conversationId") == identity):
            return found
    return carrier


def _drive_carrier(task):
    """The `carrier` argument of one suspended `drive`, when this task is it."""
    if task is None or task.done():
        return None
    get_coro = getattr(task, "get_coro", None)
    if get_coro is None:
        return None
    try:
        coro = get_coro()
    except (RuntimeError, asyncio.InvalidStateError):
        return None
    frame = getattr(coro, "cr_frame", None)
    if frame is None or frame.f_code.co_name != "drive":
        return None
    found = frame.f_locals.get("carrier")
    return found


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
    The persisted rawArguments string may be an argumentsRef marker. That
    marker is not the argument text: read the original back before
    preparing the wait. A missing artifact is a corrupt session.
    """
    raw = evidence.original_arguments(
        evidence.artifacts_dir(session), call_record["rawArguments"])
    prepared = arguments.prepare(raw, OBSERVE_SPEC["parameters"])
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
