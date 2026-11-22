"""Session-side coordination of interactive turns.

Admission staging, queue promotion, and the terminal batches that carry the
assistant message plus the failure/stop discard cascades. Module functions
take the owning `Session`, which stays the single state owner over its
journal projections.
"""

from ..core.conversation import (RECORD_KEY, append_messages, closed_turn, inbox,
                                 new_turn)
from ..core.conversation import delegation
from ..core.execution import run_turn
from ..core.surface import submission_view
from ..core.tool import receipt
from ..errors import ServiceError
from ..records import checkpoint
from ..util.ids import new_ref
from ..util.json_copy import clone
from ..util.time import deadline_after, expired, now, parse
from . import steer
from .status import OPEN_TURNS

WORKFLOW_KEY = checkpoint.WORKFLOW_KEY


def require_queue_capacity(session, *, discard_followups=False) -> None:
    """Count the queued inputs surviving this admission's queue policy."""
    capacity = session.channel.limits.get("maxQueuedInputs")
    if capacity is None:
        return
    queued = [record for record in session._inputs.values()
              if record["status"] == "queued"
              and (not discard_followups
                   or record.get("delivery") == inbox.NEXT_STEP)]
    if len(queued) >= capacity:
        raise ServiceError("queue-full")


def _accepted(session, request_id, content, active, turn_id) -> dict:
    """Build the accepted record; a declared timeout starts its deadline here."""
    record = {"requestId": request_id, "content": content,
              "status": "accepted" if active else "queued", "acceptedAt": now()}
    if session.interactive:
        record["branchId"] = session._journal.records["current"]["branchId"]
    if turn_id is not None:
        record["turnId"] = turn_id
    timeout = session.channel.limits.get("timeoutMs")
    if timeout is not None:
        record["deadlineAt"] = deadline_after(timeout)
    return record


def _has_open_main_turn(session) -> bool:
    """Locate from committed main inputs, including a cold or blocked turn."""
    branch_id = session._journal.records["current"]["branchId"]
    for record in session._inputs.values():
        if record.get("branchId") != branch_id:
            continue
        turn = session._turns.get(record.get("turnId"))
        if turn is not None and turn["status"] in OPEN_TURNS:
            return True
    return False


def deliver_input(session, request_id, content, *, mode="followUp") -> dict:
    """Stage external input through the shared delivery mechanism.

    followUp retains next-turn delivery. A steer waits unbound for the next
    main step while a running or blocked main turn exists; otherwise it uses
    the ordinary idle start. This staging segment adds no authorization
    checkpoint of its own: the `submit` gate ran at the admission boundary in
    `admission.submit` before staging, create ran at `create_session`,
    execute runs before each round.
    """
    next_step = mode == "steer" and _has_open_main_turn(session)
    target = inbox.NEXT_STEP if next_step else inbox.NEXT_TURN

    def locate():
        if session.interactive:
            require_queue_capacity(session)
        return (not next_step and session._active is None
                and (not session.interactive or not _has_open_main_turn(session)))

    def accept(active):
        batch, record = stage_admission(session, request_id, content, active)
        if next_step:
            record["delivery"] = inbox.NEXT_STEP
        # locate() ran before new_turn / accepted clocks. A different id
        # submitted inside those callbacks can already own the slot.
        return _yield_taken_slot(session, batch, record)

    return inbox.deliver(target, locate=locate, accept=accept)


def _yield_taken_slot(session, batch, record) -> tuple[list, dict]:
    """Queue a next-turn candidate whose idle slot a reentry already took.

    The original acceptedAt and deadline stay. The candidate turn and user
    message are dropped, leaving this input as one queued change. Admission's
    pre-commit capacity check still applies to that queued record.
    """
    if (record.get("status") != "accepted" or "turnId" not in record
            or record.get("delivery") == inbox.NEXT_STEP
            or session._active is None):
        return batch, record
    queued = {key: value for key, value in record.items() if key != "turnId"}
    queued["status"] = "queued"
    return [{"id": "input:" + queued["requestId"], "value": queued}], queued


def relocate_steer(session, batch, record) -> tuple[list, dict, bool]:
    """Recheck a staged next-step after callbacks, without reading time again."""
    if _has_open_main_turn(session):
        return batch, record, False
    record = {key: value for key, value in record.items() if key != "delivery"}
    batch = [{"id": "input:" + record["requestId"], "value": record}]
    if session._active is None:
        turn_id = new_ref()
        turn = {"turnId": turn_id, "requestId": record["requestId"],
                "status": "running", "startedAt": record["acceptedAt"]}
        record.update(status="accepted", turnId=turn_id)
        batch.append({"id": "turn:" + turn_id, "value": turn})
        stage_message(session, batch, "user", record["content"], turn_id)
    return batch, record, True


def stage_admission(session, request_id, content, active) -> tuple[list, dict]:
    """Stage one admission batch: the input delivery record, turn, message.

    An idle conversation starts the input at once: its turn, the input bound
    to it, and its user message are one batch. A busy one only admits it as
    queued — no turn exists until the input is actually included.
    """
    batch = []
    turn_id = None
    if session.interactive and active:
        turn_id, turn = new_turn(request_id)
        batch.append({"id": "turn:" + turn_id, "value": turn})
    record = _accepted(session, request_id, content, active, turn_id)
    batch.insert(0, {"id": "input:" + request_id, "value": record})
    if session.interactive and active:
        stage_message(session, batch, "user", content, turn_id)
    return batch, record


def stage_message(session, batch, role, content, turn_id, *, response=None) -> None:
    """Stage one message append plus the conversation count bump."""
    message = {"role": role, "content": content, "turnId": turn_id}
    if response is not None:
        message.update(blocks=clone(response["blocks"]),
                       responseRef=response["responseRef"])
    append_messages(batch, session.conversation, [message])


def _route_conversation(session, change_id, value) -> None:
    """Route one conversation record to the conversation owning it."""
    if change_id == RECORD_KEY:
        session.conversation = value
        return
    if change_id.startswith(delegation.state.CHILD_PREFIX):
        carrier = session._children.get(change_id)
        if carrier is None:
            raise ServiceError("corrupt-session", 503)
        carrier.conversation = value
        return
    carrier = session._investigations.get(change_id)
    if carrier is None:
        raise ServiceError("corrupt-session", 503)
    carrier.conversation = value


def _route_message(session, change_id, value) -> None:
    """Route one committed message to its conversation's physical list."""
    conversation_id = change_id.split(":")[1]
    messages = None
    if session.conversation is not None \
            and session.conversation.get("conversationId") == conversation_id:
        messages = session._messages
    if messages is None:
        carrier = _conversation_carrier(session, conversation_id)
        messages = carrier._messages if carrier is not None else None
    if messages is None:
        raise ServiceError("corrupt-session", 503)
    messages.append(value)


def _conversation_carrier(session, conversation_id):
    """The investigation or child carrier owning one conversationId."""
    for carrier in session._investigations.values():
        if carrier.conversation.get("conversationId") == conversation_id:
            return carrier
    for carrier in session._children.values():
        if carrier.conversation.get("conversationId") == conversation_id:
            return carrier
    return None


def apply_changes(session, batch) -> None:
    """Mirror one committed batch into the in-memory projections."""
    for change in batch:
        value = change["value"]
        if change["id"].startswith("input:"):
            session._inputs[value["requestId"]] = value
        elif change["id"].startswith("turn:"):
            session._turns[value["turnId"]] = value
        elif change["id"] == RECORD_KEY:
            session.conversation = value
        elif change["id"].startswith("message:"):
            _route_message(session, change["id"], value)
        elif change["id"].startswith("call:"):
            session._calls[value["callRef"]] = value
        elif change["id"].startswith("conversation:"):
            _route_conversation(session, change["id"], value)
        elif change["id"].startswith(delegation.state.INBOX_PREFIX):
            session._inbox[change["id"][len(delegation.state.INBOX_PREFIX):]] = value
        elif change["id"] == WORKFLOW_KEY:
            session._workflow = value


def stage_discards(session, batch, code, keep=(), pending=()) -> list[dict]:
    """Stage queued-input discards into a terminal batch, keeping their cause.

    A queued input has no turn, so dropping it closes no turn record: the
    delivery fact is the whole record and its cause is the terminal result.
    Unbound next-step steer is excluded: the terminal's final fallback staging
    retains it as next-turn after all host callbacks have finished.

    The cascade judges the queue the commit leaves behind, not the one it
    replaces, so its candidates are the committed queued inputs plus `pending`
    — the inputs the same commit admits as queued, which the projections do
    not carry yet. `keep` names the candidate ids this cascade must not drop:
    a caller that admits an input together with the decision still owns that
    input's position, so the discard may only cover the inputs admitted before
    it. Both are passed in by the caller that knows what it is admitting,
    instead of each one re-deriving the set.
    """
    staged = []
    for record in list(session._inputs.values()) + list(pending):
        if (record["status"] != "queued" or record["requestId"] in keep
                or record.get("delivery") == inbox.NEXT_STEP):
            continue
        dropped = {**record, "status": "discarded", "code": code,
                   "discardedAt": now()}
        batch.append({"id": "input:" + record["requestId"], "value": dropped})
        staged.append({"requestId": record["requestId"], "record": dropped})
    return staged


def _stop_preserves_queue(session) -> bool:
    """Whether the saved stop decision asked this session to keep its queue.

    The choice travels with the decision, so a finalize caused by that
    decision reads it instead of re-applying the default: a record without
    the field — every record written before the parameter existed — is
    `discard`, which is also what a business failure keeps doing.
    """
    stop = session._stop
    return isinstance(stop, dict) and stop.get("queue") == "preserve"


def _keeps_queue(session, by_stop, interrupted) -> bool:
    """Whether this terminal must leave the queued inputs where they stand.

    A terminal arriving under the decision that names it follows that
    decision's choice. A crash finalize also reads the decision still in
    force even when it named another input: nobody judged this turn failed,
    the outcome was simply lost, so the queue it left behind is the queue the
    same decision asked to keep. A committed business failure is different —
    it is a verdict of its own and keeps dropping the queue by default,
    because nothing asked to keep it.
    """
    if not _stop_preserves_queue(session):
        return False
    return by_stop is not None or interrupted


def defer_completion(session, record, extra) -> None:
    """Pair an end before internal material is consumed on the next round."""
    if not extra:
        return
    at = now()
    if session._turn_interrupted(record):
        return
    deadline = session._effective_record(record).get("deadlineAt")
    if deadline is not None and parse(deadline) <= parse(at):
        raise ServiceError("deadline")
    session._append(extra)
    session._apply_batch(extra)


def close_turn(session, submission, turn, status, *, output=None, code=None,
               details=None, assistant_text=None, extra=None, interrupted=False,
               _response=None) -> bool:
    """Commit one turn terminal with its message and queue effects in a batch.

    The turn owns the terminal; its bound input keeps only the delivery state
    that included it. A failed or cancelled turn closes its unreceipted tool
    calls and marks its still-pending inbox messages unprocessed, keeping the
    history pairable and leaving no accepted message under a turn that can no
    longer deliver it; a completed one leaves the queue for the promotion that
    follows. A terminal that arrives under a saved stop decision finishes as
    cancelled at that decision's time and follows its queue choice:
    `preserve` keeps the queued inputs for the promotion that follows the
    finalize, `discard` (and any business failure without a decision) drops
    them with the cause. `interrupted` marks the finalize of a turn whose
    outcome a crash lost — recovery is the only caller that sets it, and only
    that shape reads a decision naming another input (see `_keeps_queue`).

    Only a confirmed successful terminal asks what it can still deliver: a
    message the receiver's current read allows defers the completion to the
    next boundary, a decided refusal fails the turn, and an unavailable
    decision blocks it. That source check reenters the host even when it
    judged nothing, so the live turn, close, persisted stop and real deadline
    are read again before a success commit and win over the candidate. The
    deadline uses a clock sample taken before those reads: the sample itself
    can save a stop, and the completed value from before it must not
    overwrite that decision. Steer admitted by the same callback is claimed
    again before that commit; only the candidate still successful after that
    claim is checked for a consumable or still-unjudged message, then for
    the original refusal or unavailable error.
    """
    current = session._turns.get(turn["turnId"])
    if current is None or current["status"] not in ("running", "blocked"):
        return True
    # A blocked checkpoint is not a successful completion. Settlement may
    # still close it as failed or cancelled; a plain completion must not
    # free the queue ahead of that turn.
    if (current["status"] == "blocked" and status == "completed"
            and session._stopped_turn(current) is None):
        return False
    by_stop = session._stopped_turn(current)
    terminal = by_stop or closed_turn(current, status, output=output, code=code,
                                      details=details)
    if status == "completed":
        owner = session._inputs[current["requestId"]]
        # The terminal clock may admit material after the async gate. Claim
        # valid steer with the end receipt; otherwise retain extra for success.
        if session._claim_steer(owner, extra=extra):
            return False
        current = session._turns.get(turn["turnId"])
        if current is None or current["status"] != "running":
            return True
        if session._closing:
            return False
        terminal = session._stopped_turn(current) or terminal
        deadline = session._effective_record(owner).get("deadlineAt")
        if (terminal["status"] == "completed" and deadline is not None
                and parse(deadline) <= parse(terminal["endedAt"])):
            raise ServiceError("deadline")
        if terminal["status"] == "completed":
            # Only a confirmed successful terminal asks what it can still
            # deliver. A stop decision or a deadline that already won closes
            # the turn without reaching the host with a source check of its
            # own; the message then leaves through that terminal's own path.
            gate = delegation.message.completion_pending(
                session, session, turn["turnId"])
            # The source check reentered the host even when it judged
            # nothing. Sample the clock before the live turn and closing
            # reads when a deadline is in force: that read can itself save
            # a stop, and the completed candidate from before it must not
            # be the value that gets committed.
            deadline = session._effective_record(owner).get("deadlineAt")
            instant = now() if deadline is not None else None
            current = session._turns.get(turn["turnId"])
            if current is None or current["status"] != "running":
                return True
            if session._closing:
                return False
            terminal = session._stopped_turn(current) or terminal
            deadline = session._effective_record(owner).get("deadlineAt")
            if (terminal["status"] == "completed" and instant is not None
                    and deadline is not None
                    and parse(deadline) <= parse(instant)):
                raise ServiceError("deadline")
            if terminal["status"] != "completed":
                extra = None
            elif session._claim_steer(owner, extra=extra):
                return False
            else:
                # The claim's clock read can save a stop or accept a send.
                # Re-read the live turn after it. Only a candidate that is
                # still successful asks what it can still deliver.
                current = session._turns.get(turn["turnId"])
                if current is None or current["status"] != "running":
                    return True
                if session._closing:
                    return False
                terminal = session._stopped_turn(current) or terminal
                if terminal["status"] != "completed":
                    extra = None
                elif gate.consumable or delegation.message.unjudged_pending(
                        session, session, turn["turnId"], gate):
                    defer_completion(session, owner, extra)
                    return False
                else:
                    error = delegation.message.completion_error(
                        gate, session.conversation["conversationId"])
                    if error is not None:
                        # Pair a staged end before a blocked checkpoint: that
                        # receipt is a committed fact, and the history stays
                        # pairable while the message awaits an allowed read.
                        if error.code == "authorization-unavailable":
                            defer_completion(session, owner, extra)
                        raise error
        else:
            extra = None
    response = None
    if (terminal["status"] == "completed" and _response is not None
            and _response.get("responseRef") is not None):
        # Only this plain caller's adopted result survives the final gates.
        response = _response
        terminal = {**terminal, "responseRef": response["responseRef"]}
    batch = [{"id": "turn:" + terminal["turnId"], "value": terminal}]
    if extra:
        batch.extend(extra)
    staged = []
    if terminal["status"] in ("failed", "cancelled"):
        cause = terminal.get("code", terminal["status"])
        if not _keeps_queue(session, by_stop, interrupted):
            staged = stage_discards(session, batch, cause)
        receipt.stage_open_closures(session, batch, terminal["turnId"],
                                    terminal["requestId"], cause)
        delegation.child.stage_turn_closures(session, batch, terminal["turnId"],
                                             cause)
        delegation.message.discard_closed_turn(
            session, batch, session, terminal["turnId"])
    if assistant_text is not None:
        stage_message(session, batch, "assistant", assistant_text,
                      terminal["turnId"], response=response)
    owner = session._inputs[current["requestId"]]
    steer.stage_fallback(session, batch, owner)
    session._append(batch, point_kind="interactive-turn")
    apply_changes(session, batch)
    for item in staged:
        session._submissions[item["requestId"]]._finish(
            submission_view(item["record"]))
    session._active = None
    delegation.wait_graph.notify(session)
    if terminal["status"] in ("failed", "cancelled"):
        delegation.child.cancel_tasks(session, terminal["turnId"])
    steer.publish(session, terminal)
    return True


def block_turn(session, submission, record, code, details=None) -> None:
    """Persist the blocked checkpoint on the turn; blocked is not a failure.

    The turn keeps the conversation's single open slot, so the queue stays
    where it stands. `Session.recover` continues this same turn after the
    current execute grant; it does not start a later queued input first. A
    diagnostic is written only when the checkpoint's cause carried one, so a
    bare authorization checkpoint keeps its previous shape.
    """
    turn = session._turns.get(record.get("turnId"))
    if turn is None or turn["status"] != "running":
        return
    blocked = {**turn, "status": "blocked", "code": code, "blockedAt": now()}
    if details is not None:
        blocked["details"] = details
    batch = [{"id": "turn:" + blocked["turnId"], "value": blocked}]
    session._append(batch)
    apply_changes(session, batch)
    steer.publish(session, blocked)


def reopen_turn(session, record) -> None:
    """Put a blocked turn back to running without opening another one.

    The queued inputs stay behind this turn. Recover calls this only after
    the execute grant, so a refusal never writes the reopen.
    """
    turn = session._turns.get(record.get("turnId"))
    if turn is None or turn["status"] != "blocked":
        raise ServiceError("corrupt-session", 503)
    # The checkpoint's cause and its diagnostic belong to that checkpoint;
    # the reopened turn starts without them.
    opened = {key: value for key, value in turn.items()
              if key not in ("code", "blockedAt", "details")}
    opened["status"] = "running"
    batch = [{"id": "turn:" + opened["turnId"], "value": opened}]
    session._append(batch)
    apply_changes(session, batch)
    for item in session._inputs.values():
        if item.get("turnId") == opened["turnId"] and item["status"] == "accepted":
            session._submissions[item["requestId"]]._reopen()


def stage_cancel(session, record, queue="discard", keep=(),
                 pending=()) -> tuple[list, dict, list]:
    """Stage the stop decision, the cancelled outcome, and queue disposal.

    The stop decision names the request it stopped, so a restart can finish
    that turn as cancelled without reaching later inputs admitted after the
    stop. The turn owns that cancelled outcome when the request is included in
    one; a generation input has no turn and keeps its own record as the
    terminal. `queue` is the caller's resolved choice: `preserve` leaves the
    queued inputs where they stand and writes the intent into the decision
    itself, so recovery disposes of them by the same choice instead of
    re-applying the default.

    `keep` and `pending` describe the queue this decision leaves behind: the
    ids it must not drop, and the same-commit admissions the projections do
    not carry yet. Both are passed through, so the caller that knows what it
    is admitting owns the exclusion.

    The cancelled batch also marks the turn's still-pending inbox messages
    unprocessed: the stop wins over any completion candidate, so nothing the
    turn already accepted may outlive it as deliverable work.
    """
    if session.interactive:
        record = steer.canonical_record(session, record)
    stopped_at = now()
    stop = {"status": "cancelled", "requestId": record["requestId"],
            "requestedAt": stopped_at}
    # 只有 preserve 才写字段:缺省(discard)不写,旧记录因此天然按 discard
    # 读,无需迁移。没有队列的 kind 也照写——它记录的是调用方的选择,
    # 而"保留零个排队输入"恒成立。
    if queue == "preserve":
        stop["queue"] = "preserve"
    batch = [{"id": "stop", "value": stop}]
    if not session.interactive:
        stopped = {key: value for key, value in record.items()
                   if key not in ("code", "details")}
        stopped.update(status="cancelled", cancelledAt=stopped_at)
        batch.append({"id": "input:" + record["requestId"], "value": stopped})
        return batch, stopped, []
    turn = session._turns.get(record.get("turnId"))
    if turn is None or turn["status"] not in OPEN_TURNS:
        raise ServiceError("nothing-to-cancel")
    stopped = {key: value for key, value in turn.items()
               if key not in ("code", "details")}
    stopped.update(status="cancelled", endedAt=stopped_at)
    batch.append({"id": "turn:" + turn["turnId"], "value": stopped})
    staged = [] if queue == "preserve" else stage_discards(session, batch,
                                                          "cancelled", keep,
                                                          pending)
    receipt.stage_open_closures(session, batch, turn["turnId"],
                                record["requestId"], "cancelled")
    delegation.child.stage_turn_closures(session, batch, turn["turnId"],
                                         "cancelled")
    delegation.message.discard_closed_turn(session, batch, session, turn["turnId"])
    steer.stage_fallback(session, batch, record)
    return batch, stopped, staged


async def continue_turn(session, submission, record, position) -> None:
    """Continue the interrupted turn from an adopted compaction replacement.

    The turn is the same one the crash interrupted: no second turn opens, the
    queued inputs stay behind it, and the replacement request is its next
    round (its `replaces` keeps the logical call count). The caller has
    already opened a blocked position behind the `execute` gate and re-armed
    the submission, so this drive publishes the terminal `wait()` returns.
    Suspended children are rebuilt and the other interrupted children close
    through the same restart path an ordinary resume uses.
    """
    turn = session._turns.get(record.get("turnId"))
    if turn is None:
        raise ServiceError("corrupt-session", 503)
    if turn["status"] != "running":
        return
    delegation.child.resume_after_restart(session, turn["turnId"])
    session._active = record["requestId"]
    try:
        await run_turn(session, submission, session._inputs[record["requestId"]],
                       resume=(position["replacement"],
                               position["replacementRequest"]))
    finally:
        if session._active == record["requestId"]:
            session._active = None


def pump(session) -> None:
    """Start the next queued input when the main conversation became idle."""
    if session.interactive and session._active is None:
        resume_queue(session)


def branch_inputs(session) -> list[dict]:
    """One current branch's input records in admission order."""
    branch_id = session._journal.records["current"]["branchId"]
    return [record for record in session._inputs.values()
            if record.get("branchId") == branch_id]


def _discard_expired(session, record) -> None:
    """Commit one expired queued input's discarded/deadline terminal.

    Pure persistent revision (design-f12 B3+③): an expired queued input is
    terminal delivery state without a turn, so its deadline verdict is a
    durable fact whatever the recovery verdict is; it promotes and drives
    nothing.
    """
    discarded = {**record, "status": "discarded", "code": "deadline",
                 "discardedAt": now()}
    batch = [{"id": "input:" + record["requestId"], "value": discarded}]
    session._append(batch)
    apply_changes(session, batch)
    session._submissions[record["requestId"]]._finish(
        submission_view(discarded))


def discard_expired_heads(session) -> None:
    """Settle expired queued heads under every verdict; promote nothing.

    Recovery's settle segment (design-f12 B3+③): the scan follows
    `resume_queue` — an open turn holds the queue and the first surviving
    head stops it — but only the expired head's durable discarded/deadline
    revision commits here; the survivor's promotion stays behind the
    `execute` gate.
    """
    records = branch_inputs(session)
    if any(session._turns.get(record.get("turnId"), {}).get("status")
           in OPEN_TURNS for record in records):
        return
    for record in records:
        if (record["status"] == "queued"
                and record.get("delivery", inbox.NEXT_TURN) == inbox.NEXT_TURN):
            if expired(record.get("deadlineAt")):
                _discard_expired(session, record)
                continue
            return


def resume_queue(session) -> bool:
    """Start the first unexpired queued input when no work holds the conversation.

    Closed turns do not hold the slot even when their input remains accepted.
    An expired queued input is terminal delivery state without a turn; settle
    it here and keep scanning in FIFO order. Running and blocked turns still
    hold the queue at their original position.
    """
    records = branch_inputs(session)
    if any(session._turns.get(record.get("turnId"), {}).get("status")
           in OPEN_TURNS for record in records):
        return False
    for record in records:
        if (record["status"] == "queued"
                and record.get("delivery", inbox.NEXT_TURN) == inbox.NEXT_TURN):
            if expired(record.get("deadlineAt")):
                _discard_expired(session, record)
                continue
            promote(session, record)
            return True
        turn = session._turns.get(record.get("turnId"))
        if turn is not None and turn["status"] in OPEN_TURNS:
            return False
    return False


def promote(session, record) -> None:
    """Start the queued head: open its turn, claim it, append its message.

    The queued input keeps its original admission deadline; promotion never
    extends or restarts it. Its claim boundary is the turn start, so the new
    turn, the input revision that binds it, and the user message it releases
    land as one batch.
    """
    started = {**record, "status": "accepted"}
    turn_id, turn = new_turn(record["requestId"])
    started["turnId"] = turn_id
    batch = []
    marks = [{"id": "input:" + record["requestId"], "value": started},
             {"id": "turn:" + turn_id, "value": turn}]
    entries = [{"role": "user", "content": record["content"],
                "turnId": turn_id}]
    inbox.claim(batch, session.conversation, marks, entries)
    session._append(batch)
    apply_changes(session, batch)
    submission = session._submissions[record["requestId"]]
    session._drive(submission, started)
