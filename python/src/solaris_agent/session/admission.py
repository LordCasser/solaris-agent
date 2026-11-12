"""External input admission in the session's synchronous commit boundary."""

import re

from ..core.conversation import delegation, inbox
from ..errors import ServiceError
from ..records import timeline
from . import branch_control, interactive, loop as loop_session, workflow
from .selection import stamp
from .submission import Submission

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
           mode="followUp") -> Submission:
    """Validate, stage, append, mirror and register without yielding control.

    Session-wide idempotency reads the original submission before inspecting
    new-input parameters. No timeline is required by generation or loop.
    """
    existing = _lookup_submission(session, request_id)
    if existing is not None:
        session._check("read")
        return existing
    if mode not in ("followUp", "steer"):
        raise ServiceError("invalid-input")
    if mode == "steer" and not session.interactive:
        raise ServiceError("unsupported-capability")
    _validate(request_id, content)
    # New-ID submit authorization sits after the idempotency lookup and
    # input-shape validation but before every host staging callback and
    # business check: a deny or unknown decision must cost zero appends and
    # zero callbacks (design-f12 D1); the replay path above stays `read`.
    session._check("submit")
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
    existing = _lookup_submission(session, request_id)
    if existing is not None:
        session._check("read")
        return existing
    branch_control.require_current_branch(session, target_branch)
    if record.get("delivery") == inbox.NEXT_STEP:
        batch, record, wakeup = interactive.relocate_steer(session, batch, record)
    if session.interactive and record["status"] == "queued":
        interactive.require_queue_capacity(session)
    if session.kind in ("workflow", "loop") and session._submissions:
        raise ServiceError("input-limit")

    # Staging callbacks may configure. The selection that commits is the
    # layer visible in this same synchronous segment, not the one observed
    # before those callbacks.
    stamp(session, record)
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
