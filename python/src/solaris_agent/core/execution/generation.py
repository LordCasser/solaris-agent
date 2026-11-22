"""Generation execution: context assembly, one attempt, terminal commit."""

from ..context import build_generation_messages
from ..model import (build_request, exceeds_context, failed_attempt, pending_attempt,
                     public_diagnostics, run_attempt, succeeded_attempt)
from ..model.request import reestimate_budget
from ..model.route import route_persisted
from ..model.selection import apply_selection, attach_sources
from ..model.skill_text import authorize_request_read, outbound
from ..surface import snapshot
from ...errors import ModelError, ServiceError
from ...util.json_copy import clone
from ...util.time import expired
from .tree_quota import commit_model_request

_CHANNEL_ORIGIN = {"generation": "generation",
                   "interactive": "interactive-turn",
                   "workflow": "investigation",
                   "loop": "loop-round"}


def request_attribution(kind, record, conversation=None) -> tuple[str, dict]:
    """The origin and owner one frozen request records.

    `origin` names the execution class that initiated the sampling: every
    channel kind has its own value, and a sampling inside a delegated child
    conversation (its record carries its parent) names the channel kind in
    `child-<kind>`. `owner` is the business input the sampling belongs to,
    narrowed to the turn and conversation it ran in; a direct sample (a
    generation input or a workflow phase) runs in neither, so it records the
    input alone. The sampling role is the other axis and is not derived here:
    a main answer, a summary and an ask can all run in the same conversation,
    so the caller states its `purpose` when it freezes the request.
    """
    origin = _CHANNEL_ORIGIN[kind]
    child = conversation is not None and conversation.get("parent") is not None
    if child:
        origin = "child-" + kind
    owner = {"submissionId": record["requestId"]}
    turn_id = conversation.get("turnId") if conversation is not None else None
    turn_id = record.get("turnId") if turn_id is None else turn_id
    if turn_id is not None:
        owner["turnId"] = turn_id
    if conversation is not None:
        owner["conversationKey"] = conversation["key"]
    return origin, owner


def resolve_secret(provider, carrier):
    """Ask the host for one provider's credential for the carrier principal."""
    reference = provider["auth"]["credentialRef"]
    try:
        return carrier.resolve_credential(carrier.principal, reference)
    except ServiceError:
        raise
    except Exception:
        raise ServiceError("invalid-credential", 503) from None


def stop_text(result) -> str:
    """Enforce the no-tool completion contract and return the plain text."""
    if result["stop"] == "length":
        raise ServiceError("truncated-output")
    if result["stop"] != "stop" or result.get("toolCalls"):
        raise ServiceError("unexpected-tool-call")
    return result["text"]


def fail_or_block(session, submission, record, code, details=None) -> None:
    """Unknown authorization keeps the checkpoint blocked; anything else fails.

    `details` is the cause's own diagnostic; the terminal filters it through
    the same narrow gate as the attempt record, so a code-only failure keeps
    its previous shape.
    """
    if code == "authorization-unavailable":
        session._block_input(submission, record, code, details=details)
    else:
        session._fail_input(submission, record, code, details=details)


def register_attempt(session, record, request_ref, number=1) -> dict | None:
    """Register the attempt before dispatch; None when a stop already settled it.

    A crash between dispatch and result then leaves a persisted `pending`
    attempt instead of an invisible model call; the terminal record replaces
    it under the same id. `number` is 1 for a first send and the next ordinal
    when a blocked generation resends the same frozen request.
    """
    attempt = pending_attempt()
    if number != 1:
        attempt = {**attempt, "number": number}
    if not session._record_attempt(record["requestId"], request_ref, attempt):
        return None
    return attempt


def next_attempt_number(session, reference) -> int:
    """The next ordinal for one frozen request. Earlier attempts stay put."""
    prefix = "attempt:" + reference + ":"
    highest = 0
    legacy = session._journal.records.get("attempt:" + reference)
    if isinstance(legacy, dict) and type(legacy.get("number")) is int:
        highest = legacy["number"]
    for key, value in session._journal.records.items():
        if not key.startswith(prefix) or not isinstance(value, dict):
            continue
        number = value.get("number")
        if type(number) is int and number > highest:
            highest = number
    return highest + 1


def frozen_answer_ref(session, request_id) -> str | None:
    """The generation answer request already frozen for one input, if any.

    A direct generation sample has no conversation. Two such requests for the
    same input cannot be told apart, so that journal is corrupt.
    """
    found = None
    for key, value in session._journal.records.items():
        if not key.startswith("request:") or not isinstance(value, dict):
            continue
        owner = value.get("owner")
        if (not isinstance(owner, dict)
                or owner.get("submissionId") != request_id
                or owner.get("conversationKey") is not None
                or value.get("purpose") not in (None, "answer")):
            continue
        if found is not None:
            raise ServiceError("corrupt-session", 503)
        found = key[len("request:"):]
    return found


def _own_answer(requests, request, request_id, turn_id, conversation_key) -> bool:
    """Whether one frozen request is this input's own answer sampling.

    The freeze recorded both axes: the business input (narrowed to the turn and
    the conversation the sampling ran in) as `owner`, and the sampling role as
    `purpose`. Reading them back is what tells this input's answer apart from a
    summary it compacted with, from a child it delegated to, and from an
    earlier turn of the same conversation.
    """
    if request.get("purpose") not in (None, "answer"):
        return False
    owner = snapshot.owner(requests, request)
    return (owner["submissionId"] == request_id
            and owner["turnId"] == turn_id
            and owner["conversationKey"] == conversation_key)


def judged_failure(session, request_id, *, turn_id=None, conversation_key=None):
    """The failure this input's own last answer round already judged, or None.

    A send registers its attempt before dispatching and its own failure ends
    that attempt as `failed` under the same journal id, so a crash between that
    write and the input terminal leaves a verdict on record. Recovery replays
    it instead of settling the input as a lost result: the code and the one
    diagnostic the record was allowed to keep are read back from the record, so
    the same verdict is reported without a second dispatch and without deriving
    the cause again.

    Only the last attempt of the latest matching request answers. An earlier
    failure the round moved past — an endpoint overflow it compacted over, for
    example — is history, not this input's terminal, and a `pending` last
    attempt is an interrupted send rather than a judgment. `stop-unknown` is the
    stop decision's own settlement of a pending send, so it is not a model
    verdict either: both settle as the interruption they are.
    """
    records = session._journal.records
    requests = snapshot.requests(records)
    attempts = snapshot.attempts(records)
    latest = None
    for key in records:
        if not key.startswith(snapshot.ATTEMPT_PREFIX):
            continue
        reference, _number = snapshot.parse_attempt_key(key)
        request = requests.get(reference)
        if request is None or not _own_answer(requests, request, request_id,
                                              turn_id, conversation_key):
            continue
        latest = reference
    if latest is None:
        return None
    attempt = attempts[latest][-1]
    error = attempt.get("error")
    if attempt.get("status") != "failed" or not isinstance(error, dict):
        return None
    code = error.get("code")
    if not isinstance(code, str) or not code or code == "stop-unknown":
        return None
    return {"code": code, "details": public_diagnostics(error.get("details"))}


def _same_number(terminal, attempt):
    """Keep a retry terminal on the attempt number that was registered."""
    if attempt is None:
        return terminal
    number = attempt.get("number", 1)
    if number == 1:
        return terminal
    return {**terminal, "number": number}


def started_at(attempt) -> str | None:
    """The start stamp of a registered attempt, if dispatch was reached."""
    return attempt["startedAt"] if attempt is not None else None


def _validated_output(channel, result, content):
    """Apply the completion contract and the declared output validator."""
    text = stop_text(result)
    if channel.read_output is None:
        return text
    try:
        return channel.read_output(text, clone(content))
    except ServiceError:
        raise
    except Exception:
        raise ServiceError("invalid-output") from None


async def run_generation(session, submission, record, *, resume_ref=None) -> None:
    """Drive one accepted generation input to a persisted terminal state.

    `resume_ref` resends a request that was already frozen before the input
    blocked. The payload and the request reference stay the same; only the
    attempt number increases. A first send still builds a new request.
    """
    request_ref = None
    attempt = None
    try:
        if resume_ref is None:
            messages = build_generation_messages(session.channel.instructions,
                                                 record["content"])
            source, entry, provider, messages, _specs = apply_selection(
                session, record, "generate", session.channel,
                session.model_entry, messages, provider=session.provider)
            origin, owner = request_attribution(session.kind, record)
            request_ref, request = build_request(source, entry, messages,
                                                 origin=origin, purpose="answer",
                                                 owner=owner, provider=provider)
            attach_sources(request, record)
            request["contextBudget"] = reestimate_budget(request, session)
            if not commit_model_request(
                    session, record,
                    [{"id": "request:" + request_ref, "value": request}]):
                return
        else:
            request_ref = resume_ref
            request = session._journal.records.get("request:" + request_ref)
            if not isinstance(request, dict):
                raise ServiceError("corrupt-session", 503)
            provider = session.provider
        provider, entry = route_persisted(session, request, provider)
        session._check("execute", model=request["model"])
        secret = resolve_secret(provider, session)
        if expired(record.get("deadlineAt")):
            session._fail_input(submission, record, "deadline")
            return
        # A refused or unconfirmed source set registers no attempt. The
        # check comes after the credential and deadline callbacks and
        # before the budget branch, so a revoked skill is not reported as
        # a context failure and spend only starts with a dispatch that
        # may send.
        authorize_request_read(session, request)
        if exceeds_context(request, entry, session):
            session._fail_input(submission, record, "context-budget")
            return
        number = (1 if resume_ref is None
                  else next_attempt_number(session, request_ref))
        attempt = register_attempt(session, record, request_ref, number)
        if attempt is None:
            return
        # Registration is not send permission. Credential and deadline
        # callbacks already ran; a stop or close already returned above.
        # Recheck the current execute grant before the provider is called.
        session._check("execute", model=request["model"])
        # The execute callback is the last host callback before dispatch and
        # may have revoked a source right while still allowing execution, so
        # the whole frozen set is checked again under the registered attempt.
        # A refusal settles that attempt as failed instead of leaving it
        # pending, and the provider is never called.
        authorize_request_read(session, request)
        result = await run_attempt(session.protocol, provider,
                                   outbound(session, request), secret,
                                   record.get("deadlineAt"),
                                   observation=session._observe_attempt(
                                       record["requestId"], request_ref, attempt["number"]))
    except TimeoutError as error:
        if not session._record_attempt(
                record["requestId"], request_ref,
                _same_number(failed_attempt("deadline", started_at(attempt),
                                            error), attempt)):
            return
        session._fail_input(submission, record, "deadline")
        return
    except ModelError as error:
        if request_ref is not None:
            if not session._record_attempt(
                    record["requestId"], request_ref,
                    _same_number(failed_attempt(error.code, started_at(attempt),
                                                error), attempt)):
                return
        session._fail_input(submission, record, error.code,
                           details=getattr(error, "details", None))
        return
    except ServiceError as error:
        code = "deadline" if expired(record.get("deadlineAt")) else error.code
        # A registered attempt must not stay pending when send is refused.
        # A stop or close that won inside the recheck rejects the write.
        if attempt is not None and not session._record_attempt(
                record["requestId"], request_ref,
                _same_number(failed_attempt(code, started_at(attempt)),
                             attempt)):
            return
        fail_or_block(session, submission, record, code)
        return
    if not session._record_attempt(
            record["requestId"], request_ref,
            _same_number(succeeded_attempt(result, started_at(attempt)),
                         attempt)):
        return
    try:
        output = _validated_output(session.channel, result, record["content"])
    except ServiceError as error:
        session._fail_input(submission, record, error.code)
        return
    session._complete_input(submission, record, output)
