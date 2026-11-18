"""Explicit workflow continuation on a selected rewind branch."""

from ..core.conversation import inbox
from ..errors import ServiceError
from ..records import checkpoint, timeline
from ..util.ids import new_ref
from ..util.json_copy import clone
from ..util.time import deadline_after, now
from . import history
from .admission import _lookup_submission, _validate
from .selection import stamp
from .submission import Submission


def _locate(session, branch_id):
    """Bind one unused branch to its actual rewind receipt and base head."""
    if session.kind != "workflow":
        raise ServiceError("unsupported-capability")
    if not isinstance(branch_id, str) or not branch_id:
        raise ServiceError("invalid-branch-id")
    index = timeline.checked_timeline(session._journal.records)
    current = index["current"]
    if current is None or current["branchId"] != branch_id:
        raise ServiceError("stale-branch", 409)
    branch = index["branches"][branch_id]
    base = branch["baseHead"]
    receipts = [value for key, value in session._journal.records.items()
                if key.startswith("rewind:") and isinstance(value, dict)
                and value.get("branch") == {"branchId": branch_id, "head": base}
                and value.get("commitSeq") == branch["createdSeq"]
                and index["points"].get(value.get("pointId"), {}).get("nodeId") == base]
    if not receipts:
        raise ServiceError("invalid-input")
    if any(key.startswith("input:") and record.get("branchId") == branch_id
           for key, record in session._journal.records.items()):
        raise ServiceError("input-limit", 409)
    if current["head"] != base:
        raise ServiceError("stale-branch", 409)
    return dict(current)


def _stage(session, request_id, location):
    """Clone the fixed checkpoint and authorize its adopted investigation facts."""
    view = history.snapshot(session, location["branchId"], location["head"])
    workflow = clone(checkpoint.checked_workflow(
        view.records.get(checkpoint.WORKFLOW_KEY)))
    # A snapshot's map order is not the admission order. Preserve the physical
    # journal's first-insert order while selecting only this exact prefix.
    inputs = [view.records[key] for key in session._journal.records
              if key.startswith("input:") and key in view.records]
    if not inputs:
        raise ServiceError("corrupt-session", 503)
    source = inputs[-1]
    workflow = checkpoint.bind_input(
        workflow, request_id, expected_previous_input=source["requestId"])
    session._check("read")
    for entry in workflow["investigations"].values():
        key = entry["conversationKey"]
        messages = history.conversation_messages(session, view, key)
        history.authorize(session, view, key, messages)
    workflow["scope"] = new_ref()
    record = {"requestId": request_id, "content": source["content"],
              "status": "accepted", "acceptedAt": now(),
              "branchId": location["branchId"],
              "continuation": {"requestId": source["requestId"],
                               "head": location["head"]}}
    # A continuation is a new input: its deadline starts at this admission,
    # not at the source input's deadlineAt.
    timeout = session.channel.limits.get("timeoutMs")
    if timeout is not None:
        record["deadlineAt"] = deadline_after(timeout)
    return ([{"id": "input:" + request_id, "value": record},
             {"id": checkpoint.WORKFLOW_KEY, "value": workflow}], record)


def continue_workflow(session, *, request_id, branch_id) -> Submission:
    """Stage, append, mirror, register and wake without yielding control."""
    existing = _lookup_submission(session, request_id)
    if existing is not None:
        session._check("read")
        return existing
    _validate(request_id, "continuation")
    # design-f12 D1: the new continuation input is authorized at the shared
    # admission boundary — after the idempotency lookup and format check,
    # before any staging callback — so a refusal costs no admission; the
    # replay above keeps its plain `read`.
    session._check("submit")
    delivered = inbox.deliver(
        inbox.NEXT_TURN, locate=lambda: _locate(session, branch_id),
        accept=lambda location: _stage(session, request_id, location))
    existing = _lookup_submission(session, request_id)
    if existing is not None:
        session._check("read")
        return existing
    record = delivered["record"]
    location = {"branchId": record["branchId"],
                "head": record["continuation"]["head"]}
    # Host authorization is synchronous but may re-enter and change current.
    # Commit only if the original branch, head and input slot still match.
    if _locate(session, branch_id) != location:
        raise ServiceError("stale-branch", 409)
    batch, record = delivered["batch"], delivered["record"]
    stamp(session, record)
    session._append(batch)
    session._apply_batch(batch)
    submission = Submission(request_id)
    session._submissions[request_id] = submission
    if delivered["wakeup"]:
        session._drive(submission, record)
    return submission
