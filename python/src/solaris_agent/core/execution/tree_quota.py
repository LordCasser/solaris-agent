"""Shared quotas for one external submission and its whole tree.

A channel that opens ``configuration.limits.maxModelCalls`` or
``maxToolCalls`` fixes that integer on each admitted input. The value is
one budget for the input and every descendant: root samples,
investigations, delegated children, asks and compaction summaries. Counts
are read from committed request and ToolCall records. This module does not
keep a second ledger.

The check and the append that freezes a new logical request share one
synchronous call, so two children cannot both pass a stale remainder.
Further attempts of an already frozen request, and a compaction
replacement (``replaces``), are not new logical model calls. Cancelling a
child leaves the committed facts in place, so that spend is not refunded.

When the input's selection does not fix a limit, callers keep the existing
per-conversation ceilings (``model-limit`` / ``tool-limit``). Those host
ceilings stay in force beside a shared quota.
"""

from ...definitions.configuration import stored_limit
from ...errors import ServiceError
from ..surface import snapshot

MODEL_CODE = "model-call-limit"
TOOL_CODE = "tool-call-limit"


def logical_model_calls(records, submission_id) -> int:
    """Distinct frozen logical requests owned by one external submission.

    A replacement is the same logical call as the request it replaces.
    Attempt records are not requests, so a transport retry does not add one.
    """
    count = 0
    for request in snapshot.requests(records).values():
        if request.get("replaces"):
            continue
        owner = request.get("owner")
        if (isinstance(owner, dict)
                and owner.get("submissionId") == submission_id):
            count += 1
    return count


def logical_tool_calls(records, submission_id) -> int:
    """Distinct ToolCalls admitted for one external submission.

    System tools, ``end`` and not-executed calls all count. One call
    reference is one logical call, however many times its record is revised.
    """
    return sum(1 for call in snapshot.calls(records).values()
               if call.get("requestId") == submission_id)


def commit_model_request(carrier, record, changes) -> bool:
    """Freeze one new logical request, or fail the input without writing it.

    ``changes`` may also revise an existing request in the same commit, as
    the compaction marker does. Revisions and ``replaces`` rows are not new
    logical calls. The quota read and the append do not await.
    """
    session = _session(carrier)
    request_id = record["requestId"]
    if session.input_settled(request_id):
        return False
    fresh = _fresh_model_changes(session, changes)
    ceiling = _ceiling(session, request_id, "maxModelCalls")
    if ceiling is not None and fresh:
        used = logical_model_calls(session.journal.records, request_id)
        if used + fresh > ceiling:
            _fail(session, request_id, MODEL_CODE)
            return False
    carrier.append(changes)
    return True


def admit_tool_batch(carrier, record, calls) -> str:
    """``execute``, ``settled`` or ``over`` for one not-yet-running batch.

    ``over`` means the shared quota cannot fit every new call reference.
    The caller saves those calls as not-executed and fails the input. An
    already settled input returns ``settled`` and must not gain a new stop.
    """
    session = _session(carrier)
    request_id = record["requestId"]
    if session.input_settled(request_id):
        return "settled"
    ceiling = _ceiling(session, request_id, "maxToolCalls")
    if ceiling is None:
        return "execute"
    if _projected_tools(session, request_id, calls) > ceiling:
        return "over"
    return "execute"


def tool_ceiling(carrier, record):
    """The shared tool quota fixed on this input, or None when it is unset."""
    session = _session(carrier)
    if session.input_settled(record["requestId"]):
        return None
    return _ceiling(session, record["requestId"], "maxToolCalls")


def fail_tree(carrier, record, code) -> None:
    """Fail the external input unless a stop reason is already saved."""
    _fail(_session(carrier), record["requestId"], code)


def _projected_tools(session, request_id, calls) -> int:
    records = session.journal.records
    seen = set(snapshot.calls(records))
    extra = 0
    for call in calls:
        ref = call.get("callRef")
        if not isinstance(ref, str) or ref in seen:
            continue
        seen.add(ref)
        extra += 1
    return logical_tool_calls(records, request_id) + extra


def _fresh_model_changes(session, changes) -> int:
    records = session.journal.records
    fresh = 0
    for change in changes:
        identifier = change.get("id")
        if (not isinstance(identifier, str)
                or not identifier.startswith("request:")):
            continue
        if identifier in records:
            continue
        value = change.get("value")
        if isinstance(value, dict) and value.get("replaces"):
            continue
        fresh += 1
    return fresh


def _ceiling(session, request_id, name):
    return stored_limit(_input(session, request_id).get("selection"), name)


def _input(session, request_id) -> dict:
    stored = getattr(session, "_inputs", None)
    if isinstance(stored, dict):
        found = stored.get(request_id)
        if isinstance(found, dict):
            return found
    return {}


def _fail(session, request_id, code) -> None:
    if session.input_settled(request_id):
        return
    full = session._inputs.get(request_id)
    if not isinstance(full, dict):
        raise ServiceError("corrupt-session", 503)
    submission = session._submissions.get(request_id)
    if submission is None:
        raise ServiceError(code)
    session.fail_input(submission, full, code)


def _session(carrier):
    return getattr(carrier, "session", carrier)
