"""Session-side coordination of workflow inputs.

Admission staging with the first checkpoint and optional business projection,
investigation closures for
failure/stop/recovery batches, the workflow cancel batch, restore adoption,
and the checkpoint-anchored recovery. Module functions take the owning
`Session`, mirroring `session/interactive.py`.
"""

import inspect

from ..core.conversation import closed_turn
from ..core.conversation import delegation
from ..core.execution.workflow import WorkflowContext, investigation
from ..core.surface import submission_view
from ..core.tool import receipt
from ..errors import ServiceError
from ..records import checkpoint
from ..util.json_copy import clone
from ..util.time import deadline_after, expired, now
from . import progress
from .status import SETTLED


def _takes_argument(callback) -> bool:
    """Whether the host callback accepts at least one positional argument."""
    try:
        return len(inspect.signature(callback).parameters) > 0
    except (TypeError, ValueError):
        return True


def parse_initial(channel, content):
    """Run the host initial callback; its parsed value becomes the state.

    The returned state must be a JSON value: it is cloned here so a host
    value the journal could never persist rejects the input at admission.
    """
    try:
        parsed = channel.initial(content) if _takes_argument(channel.initial) \
            else channel.initial()
        if inspect.isawaitable(parsed):
            raise ServiceError("invalid-channel")
        return clone(parsed)
    except ServiceError:
        raise
    except Exception:
        raise ServiceError("invalid-input") from None


def stage_admission(session, request_id, content) -> tuple[list, dict]:
    """Stage the workflow admission: the accepted input and its checkpoint.

    A declared `timeoutMs` is this input's own deadline, read once here.
    The admission stamp may tighten it afterwards; recovery never rereads it.
    """
    record = {"requestId": request_id, "content": content, "status": "accepted",
              "acceptedAt": now()}
    timeout = session.channel.limits.get("timeoutMs")
    if timeout is not None:
        record["deadlineAt"] = deadline_after(timeout)
    if session.kind == "workflow":
        record["branchId"] = session._journal.records["current"]["branchId"]
    workflow = checkpoint.initial_record(parse_initial(session.channel, content))
    if session.channel.progress is not None:
        workflow["progress"] = progress.evaluate(session.channel, workflow)
    batch = [{"id": "input:" + request_id, "value": record},
             {"id": checkpoint.WORKFLOW_KEY, "value": workflow}]
    return batch, record


def stage_closures(session, batch, request_id, code, skip=()) -> None:
    """Close active investigations and their children with one cause.

    Each closed investigation also marks its own pending inbox messages
    unprocessed in the same batch: its turn can never deliver what it
    accepted, so the entries must not outlive it as pending work. The
    discard is keyed by the investigation's conversation, so a child's or the
    main conversation's messages keep their own disposition.

    `skip` names the investigations that keep their committed position (a
    recovery that resumes a suspended wait); their children stay untouched
    here and follow the resume decision instead.
    """
    session._ensure_child_carriers()
    entries = session._workflow.get("investigations", {})
    closed = {}
    for key, entry in entries.items():
        if entry.get("status") != "active" or key in skip:
            continue
        carrier = session._investigations.get(entry.get("conversationKey"))
        if carrier is None:
            raise ServiceError("corrupt-session", 503)
        receipt.stage_open_closures(carrier, batch, carrier.turn_id, request_id, code)
        delegation.message.discard_pending(session, batch, carrier)
        batch.append({"id": "turn:" + carrier.turn_id,
                      "value": closed_turn(session._turns[carrier.turn_id], "failed")})
        delegation.child.stage_turn_closures(session, batch, carrier.turn_id, code)
        closed[key] = {**entry, "status": "failed", "code": code}
    if closed:
        batch.append({"id": checkpoint.WORKFLOW_KEY,
                      "value": checkpoint.with_investigations(session._workflow,
                                                              closed)})


def close_input(session, submission, terminal, *, cause=None,
                rearm_loop=True, replace_blocked=False) -> None:
    """Commit one workflow input terminal with its investigation closures.

    `cause` names the closure when the investigations' own verdict differs
    from the input's terminal code: the recovery deadline close judges the
    input by its original deadline (priority 3) while its crash-lost
    investigations still close as `result-unknown` in the same batch.
    `rearm_loop=False` is the settle form (B3): the schedule revision in the
    batch stays a committed fact, while reinstalling the in-process timer is
    the resume the `execute` gate rules.
    """
    current = session._inputs.get(terminal["requestId"])
    if current is not None and current["status"] in SETTLED:
        if not (replace_blocked and current["status"] == "blocked"):
            return
    terminal = session._stopped_terminal(terminal) or terminal
    batch = [{"id": "input:" + terminal["requestId"], "value": terminal}]
    stage_closures(session, batch, terminal["requestId"],
                   cause or terminal.get("code", terminal["status"]))
    batch.extend(session._loop_terminal(terminal))
    session._append(batch)
    session._apply_batch(batch, rearm_loop=rearm_loop)
    delegation.wait_graph.notify(session)
    delegation.child.cancel_tasks(session)
    submission._finish(submission_view(terminal))


def stage_cancel(session, record, scope="current-turn") -> tuple[list, dict]:
    """Stage the stop decision and the cancelled workflow input terminal.

    The two scopes differ only where a future trigger exists, and only a loop
    has one: `session` carries the schedule stop in the same batch, so the
    round ends and every future fixed point ends with it; `current-turn` stops
    just this round and carries the round's own schedule revision instead, so
    the next fixed point still fires. A workflow input has no future trigger,
    so both values stage the same batch there.
    """
    stopped = {key: value for key, value in record.items()
               if key not in ("code", "details")}
    stopped.update(status="cancelled", cancelledAt=now())
    stop = {"status": "cancelled", "requestId": record["requestId"],
            "requestedAt": stopped["cancelledAt"]}
    batch = [{"id": "stop", "value": stop},
             {"id": "input:" + record["requestId"], "value": stopped}]
    stage_closures(session, batch, record["requestId"], "cancelled")
    if scope == "session":
        batch.extend(session._loop_stop())
    else:
        batch.extend(session._loop_terminal(stopped))
    return batch, stopped


def adopt(session, value) -> None:
    """Adopt the replayed workflow record and rebuild its live investigations.

    A session that was created and never admitted anything has no checkpoint
    yet: it keeps none, and the first admission writes the first revision. A
    record that is present but malformed stays session corruption.
    """
    if value is None:
        session._workflow = None
        return
    workflow = checkpoint.checked_workflow(value)
    session._workflow = workflow
    for key, entry in workflow["investigations"].items():
        conversation = session._journal.records.get(entry["conversationKey"])
        _adopt_entry(session, key, entry, conversation)


def _adopt_entry(session, key, entry, conversation) -> None:
    """Rebuild the carrier of one still-active replayed investigation."""
    if entry["status"] != "active":
        return
    if not isinstance(conversation, dict):
        raise ServiceError("corrupt-session", 503)
    if conversation.get("turnId") not in session._turns:
        raise ServiceError("corrupt-session", 503)
    name = conversation.get("configuration")
    if not isinstance(name, str):
        raise ServiceError("corrupt-session", 503)
    configuration, model_entry, provider, tools = session.configuration(name)
    session._investigations[entry["conversationKey"]] = investigation.restore(
        session, key, entry["conversationKey"], conversation, configuration,
        model_entry, provider, tools)


async def continue_investigation(session, submission, record, position) -> None:
    """Continue an investigation from its adopted compaction replacement.

    The replacement belongs to the same investigation conversation and turn,
    so its drive resumes there: the checkpoint is not rebuilt and the answer
    is not sampled again. Its interrupted children first take the ordinary
    restart path (suspended waits rebuild, the rest close result-unknown), so
    the continued end candidate cannot wait on a child whose driver is gone.
    The caller has already opened a blocked position behind the `execute`
    gate; after this drive it settles the remaining positions and advances
    the workflow from its saved checkpoint as it does for any interrupted
    input.
    """
    session._ensure_child_carriers()
    carrier = session._investigations.get(position["conversationKey"])
    if carrier is None:
        raise ServiceError("corrupt-session", 503)
    record = session._inputs.get(record["requestId"], record)
    delegation.child.resume_after_restart(session, carrier.turn_id)
    context = WorkflowContext(session, submission, record)
    run = investigation.InvestigationRun(carrier, context._execution_check)
    try:
        await investigation.drive(
            session, submission, record, run, context._revoke,
            resume=(position["replacement"], position["replacementRequest"]))
    finally:
        context._revoke()


def settle(session):
    """Settlement half of workflow recovery; returns the gated resume.

    The closures are the priority 1-3 extensions of decisions already saved
    (design-f12 D3), so they run whatever the resume gate decides: a saved
    stop decision finishes the input as cancelled and resolves the
    interruption; an input whose original deadline was already reached ends
    as that deadline terminal, its crash-lost investigations still closing
    `result-unknown` in the same batch; anything else interrupted
    mid-flight keeps its checkpoint for the gated resume while its
    investigations close as `result-unknown` (their children cascade); an
    investigation interrupted while suspended in one observe wait keeps its
    committed position. The returned callable re-drives the input from the
    checkpoint — only that resume waits for `execute` authorization, and
    while it is refused the interruption stays pending so a later allowed
    recover resumes the same input. Like the saved stop decision, a
    deadline close finishes the input itself, so the gate then only rules
    whether recovery happened.
    """
    if session._recovering is None:
        return None
    submission, record = session._recovering
    stopped = session._stopped_terminal(record)
    if stopped is not None:
        session._recovering = None
        close_input(session, submission, stopped, rearm_loop=False)
        return lambda: True
    if expired(record.get("deadlineAt")):
        # 期限在崩溃前已成立:按原期限落 deadline 终态(优先序 3),不是
        # 丢失的结果;被打断的调查仍按 result-unknown 同批收尾——它们的
        # 结局是丢失而非判定。输入就此终态,settle 段不做任何续行。
        session._recovering = None
        close_input(session, submission,
                    {**record, "status": "failed", "code": "deadline",
                     "failedAt": now()}, cause="result-unknown",
                    rearm_loop=False)
        return lambda: True
    keep = _close_interrupted(session, record["requestId"])

    def resume():
        if session._recovering is None:
            return False
        session._recovering = None
        session._ensure_child_carriers()
        for key in keep:
            carrier = session._investigations[
                session._workflow["investigations"][key]["conversationKey"]]
            delegation.child.resume_after_restart(session, carrier.turn_id)
        session._drive(submission, record)
        return True
    return resume


def _close_interrupted(session, request_id) -> set:
    """Close everything interrupted except suspended waits; return the keeps."""
    keep = set()
    for key, entry in session._workflow["investigations"].items():
        carrier = session._investigations.get(entry.get("conversationKey"))
        if entry.get("status") == "active" and carrier is not None \
                and delegation.state.suspended_wait(session, carrier,
                                                    carrier.turn_id) is not None:
            keep.add(key)
    batch = []
    stage_closures(session, batch, request_id, "result-unknown", skip=keep)
    if batch:
        session._append(batch)
        session._apply_batch(batch)
        delegation.wait_graph.notify(session)
    return keep
