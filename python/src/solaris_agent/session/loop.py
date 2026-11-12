"""Session-side coordination of loop rounds: admission, schedule, and stop.

A loop session owns exactly one fixed external input; every later round is
admitted by the service at a fixed point and runs as its own workflow input.
Module functions take the owning `Session`, mirroring `session/workflow.py`:
the schedule record lives in `records/loop.py`, the round's work in
`core/execution/loop`, and this module keeps the two in one commit. Each new
round stages its optional initial business projection in that same batch and
rechecks the waiting schedule after host callbacks before admission.
"""

from ..errors import ServiceError
from ..records import checkpoint
from ..records import loop as loop_records
from ..util.time import call_later, deadline_after, expired, now, seconds_until
from . import progress, workflow
from .selection import stamp
from .status import FINISHED
from .submission import Submission


def stage_first(session, request_id, content) -> tuple[list, dict]:
    """Stage the first external round: its input, checkpoint, and schedule.

    The admission anchor, the first round's point, and the parsed state are
    one committed fact, so a lost receipt replays the same round instead of
    starting a second schedule. The reserved `loop-` prefix names
    service-generated rounds and cannot be claimed by an external submit.
    A session stop already saved, including one that lands inside initial
    or progress, refuses with `loop-stopped` and does not create the round.
    """
    if request_id.startswith(loop_records.REQUEST_PREFIX):
        raise ServiceError("invalid-request-id")
    _reject_stopped(session)
    at = now()
    state = workflow.parse_initial(session.channel, content)
    record = _round_record(session, request_id, content, at, at, "external", 1)
    batch = [{"id": "input:" + request_id, "value": record},
             {"id": checkpoint.WORKFLOW_KEY,
              "value": _round_checkpoint(session.channel, state, record)},
             {"id": loop_records.LOOP_KEY,
              "value": loop_records.first_record(at, session.channel.interval_ms,
                                                 request_id)}]
    # A session stop that committed inside initial/progress won the race:
    # this batch is discarded, so the first round is never created.
    _reject_stopped(session)
    return batch, record


def stage_round(session, at: str) -> tuple[Submission, dict]:
    """Admit one scheduled round over the fixed input and a fresh checkpoint.

    The round re-parses the admitted content, so its state starts empty: no
    saved phase, cached request, or investigation of an earlier round is
    reachable from it, and its conversations are recorded under its own round
    scope.
    """
    record = session._loop
    content = session._inputs[record["first"]]["content"]
    round_number = record["rounds"] + 1
    session._check("execute")
    state = workflow.parse_initial(session.channel, content)
    request_id = loop_records.request_id(at)
    admitted = _round_record(session, request_id, content, at, now(), "schedule",
                             round_number)
    batch = [{"id": "input:" + request_id, "value": admitted},
             {"id": checkpoint.WORKFLOW_KEY,
              "value": _round_checkpoint(session.channel, state, admitted)},
             {"id": loop_records.LOOP_KEY,
              "value": loop_records.admitted(record, request_id, at)}]
    if (session._loop != record or record_holds_no_wait(session._loop)
            or session._closing):
        raise ServiceError("invalid-workflow-call")
    stamp(session, admitted)
    session._append(batch)
    session._apply_batch(batch)
    submission = Submission(request_id)
    session._submissions[request_id] = submission
    return submission, admitted


def _round_checkpoint(channel, state, record) -> dict:
    """One round's first checkpoint with its trusted schedule and projection."""
    schedule = {"source": record["source"], "scheduledAt": record["scheduledAt"]}
    if record.get("deadlineAt") is not None:
        schedule["deadlineAt"] = record["deadlineAt"]
    workflow = checkpoint.initial_record(state, record["round"], schedule)
    if channel.progress is not None:
        workflow["progress"] = progress.evaluate(channel, workflow)
    return workflow


def _round_record(session, request_id, content, scheduled, accepted, source,
                  round_number) -> dict:
    """One round's accepted input record with its trusted schedule facts."""
    record = {"requestId": request_id, "content": content, "status": "accepted",
              "acceptedAt": accepted, "scheduledAt": scheduled, "source": source,
              "round": round_number}
    timeout = session.channel.limits.get("timeoutMs")
    if timeout is not None:
        record["deadlineAt"] = deadline_after(timeout)
    return record


def terminal_changes(session, terminal) -> list:
    """The schedule revision that belongs in one round's terminal batch.

    A finished round clears the active marker and moves the next point past
    the instant it ended; a blocked round keeps its checkpoint and stops the
    schedule until a host decision. Anything else is not this round's fact.
    """
    record = session._loop
    if record is None or record.get("active") != terminal["requestId"]:
        return []
    if record.get("stoppedAt") is not None:
        return []
    if terminal["status"] == "blocked":
        return [_change(loop_records.blocked(record, terminal["code"]))]
    if terminal["status"] in FINISHED:
        return [_change(loop_records.settled(record, now()))]
    return []


def stop_changes(session) -> list:
    """The schedule revision that ends future triggers exactly once."""
    record = session._loop
    if record is None or record.get("stoppedAt") is not None:
        return []
    return [_change(loop_records.stopped(record, now()))]


def commit_unadmitted_stop(session) -> None:
    """Persist a session stop that precedes the first round, and drop timers.

    The saved record is only `{stoppedAt, rounds:0}`: no anchor and no input.
    Repeating it does not append again. A schedule that already exists keeps
    the ordinary stop revision instead of being replaced by that empty shape.
    """
    record = session._loop
    if record is None:
        _commit(session, loop_records.stopped_unadmitted(now()))
        return
    if record.get("stoppedAt") is not None:
        cancel_timer(session)
        return
    batch = stop_changes(session)
    if batch:
        session._append(batch)
        session._apply_batch(batch)
    else:
        cancel_timer(session)


def _reject_stopped(session) -> None:
    """Refuse a new round once a session stop has been saved."""
    record = session._loop
    if record is not None and record.get("stoppedAt") is not None:
        raise ServiceError("loop-stopped")


def _change(value) -> dict:
    """One journal change of the loop schedule record."""
    return {"id": loop_records.LOOP_KEY, "value": value}


def adopt(session, value) -> None:
    """Adopt the replayed loop record; a malformed one is session corruption."""
    session._loop = None if value is None else loop_records.checked_loop(value)


def apply(session, value, *, rearm_timer=True) -> None:
    """Mirror one committed schedule and re-derive the one in-process timer.

    The schedule is the timer's only source of truth: a running, stopped, or
    blocked schedule admits no timer, a waiting one arms exactly the next
    point. `rearm_timer=False` is the settle form (B3): it mirrors the
    committed revision only — the next point stays the fact, while
    reinstalling the timer waits for the `execute` gate, whose allowed
    resume re-arms through `settle`'s resume half or `_resume_wait`.
    """
    session._loop = value
    if rearm_timer:
        rearm(session)


def record_holds_no_wait(value) -> bool:
    """Whether one schedule state admits no timer: running, stopped, or blocked."""
    return bool(value.get("stoppedAt") or value.get("blocked")
                or value.get("active") is not None)


def unfinished(session) -> dict | None:
    """The round that still holds the schedule, if any."""
    for record in session._inputs.values():
        if record["status"] not in FINISHED:
            return record
    return None


def view(session) -> dict | None:
    """Project the persisted schedule: its state, entry count, and next point."""
    record = session._loop
    if record is None:
        return None
    if record.get("rounds") == 0:
        return {"status": "stopped", "active": None, "rounds": 0,
                "stoppedAt": record["stoppedAt"]}
    section = {"status": schedule_status(record), "active": record.get("active"),
               "rounds": record["rounds"], "anchorAt": record["anchorAt"],
               "intervalMs": record["intervalMs"], "nextAt": record.get("nextAt")}
    if record.get("stoppedAt") is not None:
        section["stoppedAt"] = record["stoppedAt"]
    if record.get("blocked") is not None:
        section["blocked"] = record["blocked"]
    return section


def schedule_status(record) -> str:
    """The schedule state: stopped, blocked, running, or waiting for a point."""
    if record.get("stoppedAt") is not None:
        return "stopped"
    if record.get("blocked") is not None:
        return "blocked"
    return "running" if record.get("active") is not None else "waiting"


def cancel_timer(session) -> None:
    """Drop the armed timer; an already fired one has released itself."""
    timer, session._loop_timer = session._loop_timer, None
    if timer is not None:
        timer.cancel()


def rearm(session) -> None:
    """Derive the one in-process timer from the persisted schedule."""
    cancel_timer(session)
    record = session._loop
    if session.kind != "loop" or record is None or record.get("nextAt") is None:
        return
    if record_holds_no_wait(record):
        return
    session._loop_timer = call_later(seconds_until(record["nextAt"]),
                                     lambda: fire(session))


def fire(session) -> None:
    """Timer callback: admit the most recent due point, or save the blocker.

    A wake that crossed several points takes only the latest one, and a wake
    that arrives early re-arms instead of admitting. A failed admission saves
    the reason and ends the schedule instead of retrying in the callback.
    """
    session._loop_timer = None
    record = session._loop
    try:
        _due_round(session)
    except ServiceError as error:
        # A staging callback may already have stopped or admitted a round.
        # Only the original waiting schedule can own this failure.
        if (record is not None and session._loop == record
                and not record_holds_no_wait(record) and not session._closing):
            block(session, error.code)


def _due_round(session) -> None:
    """Admit one round for the point that is due and start driving it."""
    record = session._loop
    if record is None or record_holds_no_wait(record):
        return
    if not expired(record["nextAt"]):
        rearm(session)
        return
    at = loop_records.passed_point(record["anchorAt"], record["intervalMs"], now())
    at = loop_records.later(record["nextAt"], at)
    submission, admitted = stage_round(session, at)
    session._drive(submission, admitted)


def block(session, code: str) -> None:
    """Persist the scheduling stop reason; a timer never retries by itself."""
    record = session._loop
    if record is None or record.get("blocked") == code or record.get("stoppedAt"):
        return
    _commit(session, loop_records.blocked(record, code))


def _commit(session, value) -> None:
    """Commit one schedule revision and mirror it, timer included."""
    change = _change(value)
    session._append([change])
    session._apply_batch([change])


def settle(session):
    """Settlement half of loop recovery; returns the gated resume.

    The interrupted round's saved-decision closures run through
    `workflow.settle` whatever the resume gate decides (design-f12 D3); the
    settle half commits the schedule revision without re-arming (B3).
    Re-deriving the next fixed point and re-arming the timer is the resume
    the `execute` gate rules: a re-driven round keeps the schedule's
    `active` round (no timer until it finishes on the normal terminal path),
    while a round the settlement itself closed leaves a waiting schedule and
    the allowed resume re-arms it here.
    """
    resume_round = workflow.settle(session)
    if resume_round is not None:
        def resume():
            resumed = resume_round()
            if resumed:
                rearm(session)
            return resumed
        return resume
    record = session._loop
    if record is None:
        return None
    return lambda: _resume_wait(session, record)


def _resume_wait(session, record) -> bool:
    """Skip every point that passed while offline; only a future one is kept."""
    if record_holds_no_wait(record):
        rearm(session)
        return False
    awaited = loop_records.settled(record, now())
    if awaited.get("nextAt") == record.get("nextAt"):
        rearm(session)
        return False
    _commit(session, awaited)
    return True
