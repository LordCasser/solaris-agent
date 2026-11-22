"""External input admission in the session's synchronous commit boundary."""

import re

from ..core.conversation import delegation, inbox
from ..definitions.configuration import resolve_selection, stored_limit
from ..errors import ServiceError
from ..records import timeline
from ..util.time import deadline_after, now
from . import branch_control, interactive, interrupt, loop as loop_session, workflow
from .selection import stamp
from .submission import Submission

_NO_TURN = object()
_REQUEST_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")


def _lookup_submission(session, request_id) -> Submission | None:
    """Only string keys can name admitted input; validate new IDs later."""
    if not isinstance(request_id, str):
        return None
    return session._submissions.get(request_id)


def _validate(request_id, content) -> None:
    if not isinstance(request_id, str) or request_id in (".", ".."):
        raise ServiceError("invalid-request-id")
    if _REQUEST_ID.fullmatch(request_id) is None:
        raise ServiceError("invalid-request-id")
    if not isinstance(content, str) or not content:
        raise ServiceError("invalid-input")


def _capture_submitter(submitter):
    """Copy a claim before a host callback can mutate it.

    `None` means the caller did not claim an identity and is `(None, False)`.
    Any other value is either an independent `{namespace, id}` copy or
    `(None, True)`. This does not raise: a replay raises the shape error only
    after the current read succeeds.
    """
    if submitter is None:
        return None, False
    if type(submitter) is not dict or set(submitter) != {"namespace", "id"}:
        return None, True
    namespace = submitter["namespace"]
    identifier = submitter["id"]
    if (type(namespace) is not str or type(identifier) is not str
            or not namespace or not identifier):
        return None, True
    return {"namespace": namespace, "id": identifier}, False


def _snapshot_submitter(submitter):
    """The copied claim, or `invalid-submitter` when the shape is refused."""
    snapshot, invalid = _capture_submitter(submitter)
    if invalid:
        raise ServiceError("invalid-submitter")
    return snapshot


def _stored_submitter(session, request_id):
    """The identity frozen on the original input, if this record has one."""
    record = session._inputs.get(request_id)
    if not isinstance(record, dict):
        return None
    return record.get("submitter")


def _same_submitter(bound, snapshot) -> bool:
    return (type(bound) is dict
            and bound.get("namespace") == snapshot["namespace"]
            and bound.get("id") == snapshot["id"])


def _replay(session, existing, request_id, snapshot, invalid):
    """Reread one committed input after the current read.

    A shape refusal captured before that callback is raised only once read
    succeeds, and only then is a valid claim compared with the first binding.
    """
    session._check("read")
    if invalid:
        raise ServiceError("invalid-submitter")
    if snapshot is not None and not _same_submitter(
            _stored_submitter(session, request_id), snapshot):
        raise ServiceError("submitter-conflict", 409)
    return existing


def _check_branch(session, branch_id):
    """Bind this commit to current, allowing workflow initial only at birth."""
    if session.kind not in ("interactive", "workflow"):
        if branch_id is not None:
            raise ServiceError("unsupported-capability")
        return None
    if branch_id is not None and (
            not isinstance(branch_id, str) or not branch_id):
        raise ServiceError("invalid-branch-id")
    index = timeline.checked_timeline(session._journal.records)
    current = index["current"]
    if current is None:
        raise ServiceError("corrupt-session", 503)
    target_branch = current["branchId"]
    if branch_id is not None and branch_id != target_branch:
        raise ServiceError("stale-branch", 409)
    if session.kind == "workflow":
        branch = index["branches"][target_branch]
        base = index["nodes"][branch["baseHead"]]
        if base["parent"] is not None or branch["createdSeq"] != base["seq"]:
            raise ServiceError("invalid-input")
    return target_branch


def submit(session, *, request_id, content, branch_id=None,
           mode="followUp", submitter=None, turn_id=_NO_TURN, extra_options=()) -> Submission:
    """Validate, stage, append, mirror and register without yielding control.

    Session-wide idempotency reads the original submission before inspecting
    new-input parameters. No timeline is required by generation or loop.
    `submitter` is accepted only for a new interactive followUp. The copy
    made here is the identity both the submit decision and the input record
    freeze; a later retry compares that first binding after the current read.
    """
    existing = _lookup_submission(session, request_id)
    if existing is not None:
        snapshot, invalid = _capture_submitter(submitter)
        return _replay(session, existing, request_id, snapshot, invalid)
    from . import manual
    if extra_options or mode not in ("followUp", "steer", "interrupt"):
        raise ServiceError("invalid-input")
    if mode == "interrupt":
        if not isinstance(turn_id, str) or not turn_id:
            raise ServiceError("invalid-input")
        if branch_id is not None and (not isinstance(branch_id, str) or not branch_id):
            raise ServiceError("invalid-branch-id")
    elif turn_id is not _NO_TURN:
        raise ServiceError("invalid-input")
    if mode == "steer" and not session.interactive:
        raise ServiceError("unsupported-capability")
    _validate(request_id, content)
    snapshot = _snapshot_submitter(submitter)
    if mode == "interrupt" and not session.interactive:
        raise ServiceError("unsupported-capability")
    if snapshot is not None and not (
            session.interactive and mode == "followUp"):
        raise ServiceError("unsupported-capability")
    # New-ID submit authorization sits after the idempotency lookup and
    # input-shape validation but before every host staging callback and
    # business check: a deny or unknown decision must cost zero appends and
    # zero callbacks (design-f12 D1); the replay path above stays `read`.
    if mode == "interrupt":
        entry_branch = session._journal.records["current"]["branchId"]
        captured = interrupt.candidate(session, turn_id)
    session._check("submit", submitter=snapshot)
    # The submit callback can admit this same ID and take the last queue
    # slot. Replay before every capacity check, or queue-full hides the
    # binding. The later recheck still covers a callback during staging.
    existing = _lookup_submission(session, request_id)
    if existing is not None:
        return _replay(session, existing, request_id, snapshot, False)
    manual.require_idle(session)
    if mode == "interrupt":
        record = interactive._accepted(session, request_id, content, False, turn_id)
        record["branchId"] = branch_id or entry_branch
        # Only the correction's deadline contributes to the original selection.
        _, defaults = session._configuration_surface()
        timeout = stored_limit(resolve_selection(defaults, session._explicit_layer()), "timeoutMs")
        if timeout is not None:
            record["deadlineAt"] = deadline_after(timeout)
        session._check("submit")
        at = now()
        existing = _lookup_submission(session, request_id)
        if existing is not None:
            return _replay(session, existing, request_id, snapshot, False)
        manual.require_idle(session)
        return interrupt.admit(session, record, entry_branch, captured, at)
    target_branch = _check_branch(session, branch_id)
    if not session.interactive and session._submissions:
        raise ServiceError("input-limit")
    wakeup = True
    if session.kind == "loop":
        batch, record = loop_session.stage_first(session, request_id, content)
    elif session.kind == "workflow":
        batch, record = workflow.stage_admission(session, request_id, content)
    else:
        delivered = interactive.deliver_input(
            session, request_id, content, mode=mode)
        batch, record = delivered["batch"], delivered["record"]
        wakeup = delivered["wakeup"]
    if target_branch is not None:
        record["branchId"] = target_branch

    # A host staging callback may synchronously submit this same ID. Preserve
    # the ordinary old-ID rule and return that already committed submission.
    # A submitter carried by this outer call is judged against that first
    # binding, same as a later retry.
    existing = _lookup_submission(session, request_id)
    if existing is not None:
        return _replay(session, existing, request_id, snapshot, False)
    branch_control.require_current_branch(session, target_branch)
    if record.get("delivery") == inbox.NEXT_STEP:
        batch, record, wakeup = interactive.relocate_steer(session, batch, record)
    if session.interactive and record["status"] == "queued":
        interactive.require_queue_capacity(session)
    if session.kind in ("workflow", "loop") and session._submissions:
        raise ServiceError("input-limit")

    # Staging callbacks may configure. The selection that commits is the
    # layer visible in this same synchronous segment, not the one observed
    # before those callbacks. The submitter copy is this batch's input, not
    # the caller's object and not the object shown to authorize.
    if snapshot is not None:
        record["submitter"] = {"namespace": snapshot["namespace"],
                               "id": snapshot["id"]}
    stamp(session, record)
    manual.require_idle(session)
    point_kind = "workflow-start" if session.kind == "workflow" else None
    session._append(batch, point_kind=point_kind)
    session._apply_batch(batch)
    submission = Submission(request_id)
    session._submissions[request_id] = submission
    if record.get("delivery") == inbox.NEXT_STEP:
        delegation.wait_graph.notify(session)
    if wakeup and record["status"] == "accepted":
        session._drive(submission, record)
    return submission
