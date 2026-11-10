"""Generation execution: context assembly, one attempt, terminal commit."""

from ..context import build_generation_messages
from ..model import (build_request, exceeds_context, failed_attempt, pending_attempt,
                     run_attempt, succeeded_attempt)
from ..model.selection import apply_selection, attach_sources
from ...errors import ModelError, ServiceError
from ...util.json_copy import clone
from ...util.time import expired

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


def fail_or_block(session, submission, record, code) -> None:
    """Unknown authorization keeps the checkpoint blocked; anything else fails."""
    if code == "authorization-unavailable":
        session.block_input(submission, record, code)
    else:
        session.fail_input(submission, record, code)


def register_attempt(session, record, request_ref) -> dict | None:
    """Register the attempt before dispatch; None when a stop already settled it.

    A crash between dispatch and result then leaves a persisted `pending`
    attempt instead of an invisible model call; the terminal record replaces
    it under the same id.
    """
    attempt = pending_attempt()
    if not session.record_attempt(record["requestId"], request_ref, attempt):
        return None
    return attempt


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


async def run_generation(session, submission, record) -> None:
    """Drive one accepted generation input to a persisted terminal state."""
    request_ref = None
    attempt = None
    try:
        messages = build_generation_messages(session.channel.instructions,
                                             record["content"])
        source, entry, messages, _specs = apply_selection(
            session, record, "generate", session.channel, session.model_entry,
            messages)
        origin, owner = request_attribution(session.kind, record)
        request_ref, request = build_request(source, entry, messages,
                                             origin=origin, purpose="answer",
                                             owner=owner)
        attach_sources(request, record)
        session.append([{"id": "request:" + request_ref, "value": request}])
        session.check("execute")
        secret = resolve_secret(session.provider, session)
        if expired(record.get("deadlineAt")):
            session.fail_input(submission, record, "deadline")
            return
        if exceeds_context(request, entry):
            session.fail_input(submission, record, "context-budget")
            return
        attempt = register_attempt(session, record, request_ref)
        if attempt is None:
            return
        # Registration is not send permission. Credential and deadline
        # callbacks already ran; a stop or close already returned above.
        # Recheck the current execute grant before the provider is called.
        session.check("execute")
        result = await run_attempt(session.protocol, session.provider, request, secret,
                                   record.get("deadlineAt"),
                                   observation=session.observe_attempt(
                                       record["requestId"], request_ref, attempt["number"]))
    except TimeoutError as error:
        if not session.record_attempt(
                record["requestId"], request_ref,
                failed_attempt("deadline", started_at(attempt), error)):
            return
        session.fail_input(submission, record, "deadline")
        return
    except ModelError as error:
        if request_ref is not None:
            if not session.record_attempt(
                    record["requestId"], request_ref,
                    failed_attempt(error.code, started_at(attempt), error)):
                return
        session.fail_input(submission, record, error.code)
        return
    except ServiceError as error:
        code = "deadline" if expired(record.get("deadlineAt")) else error.code
        # A registered attempt must not stay pending when send is refused.
        # A stop or close that won inside the recheck rejects the write.
        if attempt is not None and not session.record_attempt(
                record["requestId"], request_ref,
                failed_attempt(code, started_at(attempt))):
            return
        fail_or_block(session, submission, record, code)
        return
    if not session.record_attempt(record["requestId"], request_ref,
                                  succeeded_attempt(result, started_at(attempt))):
        return
    try:
        output = _validated_output(session.channel, result, record["content"])
    except ServiceError as error:
        session.fail_input(submission, record, error.code)
        return
    session.complete_input(submission, record, output)
