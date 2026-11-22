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
ceilings stay in force beside a shared quota, so this module owns both
readers: the tree quota fixed on the input selection and the channel
ceiling each conversation charges for its own work.
"""

from ...definitions.configuration import stored_limit
from ...errors import ServiceError
from ...records import checkpoint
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


def remaining_shared_model_calls(records, record, submission_id):
    """Slots left under the input's shared quota, or None when unbounded."""
    selection = record.get("selection") if isinstance(record, dict) else None
    ceiling = stored_limit(selection, "maxModelCalls")
    if ceiling is None:
        return None
    return ceiling - logical_model_calls(records, submission_id)


def remaining_conversation_model_calls(carrier, record):
    """Slots left under this conversation's ceiling, or None when unbounded.

    The interactive main turn does not declare this ceiling. An investigation
    or delegated child counts the same attempts ``take_model_call`` charges.
    """
    ceiling = carrier.channel.limits.get("maxModelCalls")
    if ceiling is None:
        return None
    return ceiling - _conversation_attempts(carrier, record)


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
    if session._input_settled(request_id):
        return False
    fresh = _fresh_model_changes(session, changes)
    ceiling = _ceiling(session, request_id, "maxModelCalls")
    if ceiling is not None and fresh:
        used = logical_model_calls(session._journal.records, request_id)
        if used + fresh > ceiling:
            _fail(session, request_id, MODEL_CODE)
            return False
    carrier._append(changes)
    return True


def take_model_call(carrier, record) -> None:
    """Charge one conversation's own model attempts against its ceiling.

    The channel's declared ``limits.maxModelCalls`` bounds the rounds the
    carrier's own conversation runs: every answer, every summary sampled for
    it, and — because an ask samples on the sender's behalf — every ask its
    frozen requests issued. Attempts are the counted facts, so a pending or
    stop-unknown attempt keeps its spend across recovery and a frozen request
    that never dispatched charges nothing. Scope is the admitted submission,
    the carrier's own conversation record and the turns that conversation
    already ran, with the origin kept to the execution class that owns those
    rounds: the investigation or loop round itself, and a delegated child's
    own ``child-<kind>`` rounds, which spend the child conversation exactly
    like an investigation spends its own. Ask targets, other conversations
    and an ancestor submission stay out. Raising is the host
    per-conversation ceiling (``model-limit``), which fails the carrier that
    owns the conversation: the child keeps an observable terminal while the
    input that admitted it goes on, and an investigation without a terminal
    of its own fails its input. A ``maxModelCalls`` fixed on the input
    selection is the separate tree quota ``commit_model_request`` checks.
    """
    ceiling = carrier.channel.limits.get("maxModelCalls")
    if ceiling is None:
        return
    if _conversation_attempts(carrier, record) >= ceiling:
        raise ServiceError("model-limit")


def _conversation_attempts(carrier, record) -> int:
    """Attempts this conversation has already spent on its own rounds."""
    records = carrier._journal.records
    conversation_key = carrier.conversation["key"]
    turn_id = getattr(carrier, "turn_id", None)
    if turn_id is None:
        turn_id = record["turnId"]
    turns = checkpoint.investigation_turns(records, conversation_key, turn_id)
    owned = set()
    for ref, request in snapshot.requests(records).items():
        owner = request.get("owner", {})
        if (_own_round(request)
                and request.get("purpose") in (
                    "answer", "summary", "ask", "recall")
                and owner.get("submissionId") == record["requestId"]
                and owner.get("conversationKey") == conversation_key
                and owner.get("turnId") in turns):
            owned.add(ref)
    return sum(len(attempts)
               for ref, attempts in snapshot.attempts(records).items()
               if ref in owned)


def _own_round(request) -> bool:
    """Whether one request is a round the carrier's own conversation ran.

    An investigation or loop records its channel kind; a delegated child
    records the same kind under ``child-``, and those rounds, summaries and
    asks are the child conversation's own spend. A direct generation request
    and the interactive main turn keep their existing host turn ceiling.
    """
    origin = request.get("origin")
    return origin in ("investigation", "loop-round") or (
        isinstance(origin, str) and origin.startswith("child-"))


def admit_tool_batch(carrier, record, calls) -> str:
    """``execute``, ``settled`` or ``over`` for one not-yet-running batch.

    ``over`` means the shared quota cannot fit every new call reference.
    The caller saves those calls as not-executed and fails the input. An
    already settled input returns ``settled`` and must not gain a new stop.
    """
    session = _session(carrier)
    request_id = record["requestId"]
    if session._input_settled(request_id):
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
    if session._input_settled(record["requestId"]):
        return None
    return _ceiling(session, record["requestId"], "maxToolCalls")


def fail_tree(carrier, record, code) -> None:
    """Fail the external input unless a stop reason is already saved."""
    _fail(_session(carrier), record["requestId"], code)


def _projected_tools(session, request_id, calls) -> int:
    records = session._journal.records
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
    records = session._journal.records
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
    if session._input_settled(request_id):
        return
    full = session._inputs.get(request_id)
    if not isinstance(full, dict):
        raise ServiceError("corrupt-session", 503)
    submission = session._submissions.get(request_id)
    if submission is None:
        raise ServiceError(code)
    session._fail_input(submission, full, code)


def _session(carrier):
    return getattr(carrier, "session", carrier)
