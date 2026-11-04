"""Session activity: committed input stage, frozen requests, local previews.

Pure projection over one fixed records snapshot plus the caller's runtime
summary. Committed facts give each input's stage, each frozen request's origin,
purpose and status, and every preview's binding; the runtime summary only
separates a live dispatch (`running`) from an orphaned one (`unknown`) and
carries the previews this process still holds. Nothing here starts, resumes or
authorizes work: watch wiring, read authorization and the conversation section
of the activity contract belong to the session layer.

Per-input stage lives here because the progress read of a committed input is
exactly its status; no finer phase is invented from facts the snapshot does not
carry.
"""

from ...errors import ServiceError
from ...util.json_copy import clone
from . import snapshot

INPUT_STATUSES = ("accepted", "queued", "blocked", "completed", "failed",
                  "cancelled", "discarded")
_STOPPED = ("cancelled", "discarded")


def session_activity(records, commit_seq, *, runtime=None) -> dict:
    """Project the activity snapshot of one fixed commit boundary.

    `inputs` is the per-input stage section of the read, `requests` the frozen
    requests with their committed status and real conversation, and `partials`
    the previews still bound to a pending attempt. The conversation section of
    the activity contract needs turn-level status and call counters the records
    layer does not carry yet, so it is not derived here.
    """
    identity = snapshot.identity(records)
    inputs = snapshot.inputs(records)
    turns = snapshot.turns(records)
    requests = snapshot.requests(records)
    attempts = _attempts(requests, snapshot.attempts(records))
    conversations = snapshot.conversations(records)
    active = frozenset(snapshot.runtime_list(runtime, "active_requests"))
    return {
        "sessionId": identity["sessionId"],
        "commitSeq": commit_seq,
        "inputs": _inputs(inputs),
        "requests": _requests(requests, attempts, inputs, turns, conversations,
                              active),
        "partials": _partials(requests, attempts, conversations, runtime),
    }


def _attempts(requests, attempts) -> dict:
    """Attempts by request reference; one naming no frozen request is damage."""
    for ref in attempts:
        if ref not in requests:
            raise snapshot.corrupt()
    return attempts


def _inputs(inputs) -> list:
    """Every committed input's stage, in journal-key order."""
    items = []
    for request_id, record in inputs.items():
        status = record.get("status")
        if status not in INPUT_STATUSES:
            raise snapshot.corrupt()
        items.append(_stage(request_id, record, status))
    return items


def _stage(request_id, record, status) -> dict:
    """One input stage; `turnId` appears only when the input is bound to a turn."""
    turn_id = record.get("turnId")
    if turn_id is None:
        return {"requestId": request_id, "status": status}
    if not isinstance(turn_id, str):
        raise snapshot.corrupt()
    return {"requestId": request_id, "status": status, "turnId": turn_id}


def _requests(requests, attempts, inputs, turns, conversations, active) -> list:
    """One entry per frozen request: both attribution axes, status, conversation."""
    items = []
    for ref, request in requests.items():
        owner = snapshot.owner(requests, request)
        items.append({
            "requestRef": ref,
            "origin": _axis(request, "origin"),
            "purpose": _axis(request, "purpose"),
            "status": _request_status(ref, request, attempts.get(ref, ()),
                                      _owner_status(inputs, turns, owner), active),
            "conversationId": snapshot.conversation_id(conversations, owner),
        })
    return items


def _axis(request, field) -> str:
    """One non-empty attribution axis a committed request must carry."""
    value = request.get(field)
    if not isinstance(value, str) or not value:
        raise snapshot.corrupt()
    return value


def _owner_status(inputs, turns, owner) -> str:
    """The committed status of the work that owns one request.

    The turn owns the outcome once the request names one; the input keeps only
    its delivery state, so reading it would report a delivered input as
    undecided. An input that names no committed turn — a generation/workflow
    input, or a drop that never had one — states its own status.
    """
    record = inputs.get(owner["submissionId"])
    if record is None or record.get("status") not in INPUT_STATUSES:
        raise snapshot.corrupt()
    turn_id = owner["turnId"]
    turn = turns.get(turn_id) if turn_id is not None else None
    if turn is None:
        return record["status"]
    status = turn.get("status")
    if not isinstance(status, str):
        raise snapshot.corrupt()
    return status


def _request_status(ref, request, attempts, owner_status, active) -> str:
    """The committed status of one frozen request.

    An accepted result settles the request as completed even when its owner is
    stopped afterwards; otherwise the owning turn/input's stop decision wins
    over the attempt's own outcome, and a pending attempt is `running` only
    while the runtime summary lists its dispatch — an orphaned one reads as
    `unknown` rather than a guessed running or failed.
    """
    if request.get("result") is not None or any(
            attempt.get("status") == "succeeded" for attempt in attempts):
        return "completed"
    if owner_status in _STOPPED:
        return "cancelled"
    if owner_status == "failed":
        return "failed"
    if not attempts:
        return "pending"
    latest = attempts[-1].get("status")
    if latest == "failed":
        return "failed"
    if latest != "pending":
        raise snapshot.corrupt()
    return "running" if ref in active else "unknown"


def _partials(requests, attempts, conversations, runtime) -> list:
    """Current in-process previews, bound to their request and attempt.

    A preview is delivered only for an attempt this snapshot still shows as
    pending: retry, cancel, failure and close all drop the preview, and a fixed
    snapshot never resurrects one. A preview naming a request or attempt
    outside this boundary cannot be delivered against it either.
    """
    pending = {(ref, attempt["number"]) for ref, items in attempts.items()
               for attempt in items if attempt.get("status") == "pending"}
    entries = []
    for preview in snapshot.runtime_list(runtime, "partials"):
        entry = _preview(requests, conversations, preview)
        if entry is not None and (entry["requestRef"], entry["attempt"]) in pending:
            entries.append(entry)
    return entries


def _preview(requests, conversations, preview) -> dict | None:
    """Bind one runtime preview to its committed request; None when stale."""
    if not isinstance(preview, dict):
        raise ServiceError("invalid-input", 400)
    ref = preview.get("requestRef")
    attempt = preview.get("attempt")
    blocks = preview.get("blocks")
    if (not isinstance(ref, str) or type(attempt) is not int or attempt < 1
            or not isinstance(blocks, list)):
        raise ServiceError("invalid-input", 400)
    request = requests.get(ref)
    if request is None:
        return None
    owner = snapshot.owner(requests, request)
    return {
        "requestRef": ref,
        "attempt": attempt,
        "conversationId": _bound(preview.get("conversationId"),
                                 snapshot.conversation_id(conversations, owner)),
        "turnId": _bound(preview.get("turnId"), owner["turnId"]),
        "blocks": clone(blocks),
    }


def _bound(given, committed):
    """One preview identity: the caller's value when it names one, else the fact."""
    if given is None:
        return committed
    if not isinstance(given, str):
        raise ServiceError("invalid-input", 400)
    return given
