"""One frozen model round shared by the main turn and workflow investigations."""

import asyncio

from ..context import build_interactive_messages
from ..model import (build_request, exceeds_context, failed_attempt, run_attempt,
                     succeeded_attempt)
from ..model.selection import apply_selection, attach_sources, selector_of
from ..surface import snapshot
from ...errors import ModelError, ServiceError
from ...util.json_copy import clone
from ...util.time import expired
from ..tool.dispatch import check_execution
from .compaction import compact_before_dispatch, settle_abandoned
from .generation import (next_attempt_number, register_attempt,
                         request_attribution, resolve_secret, started_at)
from .tree_quota import commit_model_request, take_model_call
from ..model.skill_text import authorize_request_read, outbound


async def run_round(carrier, source, entry, record, specs, handle, fail) -> bool:
    """Freeze one request over the carrier's history and run its attempt.

    `source` supplies the model key and sampling ceiling (a channel for the
    main turn, a workflow configuration for an investigation). Failures map
    through `fail(code, details=None)`, so the caller keeps its own terminal
    semantics while the cause's own diagnostic travels with the code;
    `handle(result)` decides whether the carrier's loop continues.
    """
    request_ref = None
    attempt = None
    try:
        check_execution(carrier)
        conversation_key = carrier.conversation["key"]
        history = carrier._history_context()
        session = getattr(carrier, "session", carrier)
        messages = build_interactive_messages(
            history.messages, getattr(session, "_turns", None),
            getattr(session, "_calls", None))
        source, entry, messages, specs = apply_selection(
            session, record, selector_of(carrier.conversation), source, entry,
            messages, specs, getattr(carrier, "tools", ()))
        origin, owner = request_attribution(carrier.channel.kind, record,
                                            carrier.conversation)
        request_ref, request = build_request(source, entry, messages, specs,
                                             origin=origin, purpose="answer",
                                             owner=owner)
        attach_sources(request, record, history.original)
        # History captured this basis before its read authorization callbacks.
        # Neither request birth nor the carrier's latest mirror is that bound.
        request["historySource"] = {
            "branchId": history.snapshot.branch_id,
            "head": history.snapshot.head,
            "untilCommit": history.snapshot.until_commit,
            "conversationKey": conversation_key,
            "conversationId": history.snapshot.records[conversation_key][
                "conversationId"],
        }
        if not commit_model_request(
                carrier, record,
                [{"id": "request:" + request_ref, "value": request}]):
            return False
        carrier._check("execute")
        secret = resolve_secret(carrier.provider, carrier)
        check_execution(carrier)
        if expired(record.get("deadlineAt")):
            fail("deadline")
            return False
        request_ref, request = await compact_before_dispatch(
            carrier, source, entry, record, (request_ref, request), secret,
            history)
        if session._input_settled(record["requestId"]):
            return False
    except TimeoutError as error:
        if not carrier._record_attempt(
                record["requestId"], request_ref,
                failed_attempt("deadline", started_at(attempt), error)):
            return False
        fail("deadline")
        return False
    except ModelError as error:
        if request_ref is not None:
            if not carrier._record_attempt(
                    record["requestId"], request_ref,
                    failed_attempt(error.code, started_at(attempt), error)):
                return False
        fail(error.code, getattr(error, "details", None))
        return False
    except ServiceError as error:
        code = "deadline" if expired(record.get("deadlineAt")) else error.code
        fail(code)
        return False
    return await _dispatch(carrier, record, request_ref, request, secret, entry,
                           handle, fail, recheck=history.recheck, source=source,
                           history=history)


async def run_frozen_round(carrier, record, request_ref, request, handle,
                           fail) -> bool:
    """Dispatch a request a compaction adopted before the interruption.

    A replacement is not a new logical call: it carries `replaces`, so it
    keeps the source's identity and never enters the tree quota again. The
    resumed send keeps the round's ordinary contract — the same deadline, the
    same bounded attempt bookkeeping, the same source recheck after the last
    host callback — while `compactionAttempted` spends the one opportunity, so
    an endpoint overflow is `context-budget` instead of a second summary.

    A pending attempt the crash left behind is settled as `stop-unknown` before
    the resend. An attempt the round already judged as failed is not sent
    again: its cause and the diagnostic it kept are read back from the record.
    A successful plain answer already on record is handed to `handle` without
    a second send; a result whose batch already reached the conversation is
    not dispatched again. A result with tool calls is resent, because its
    oversized arguments may exist only in the lost attempt.
    """
    session = getattr(carrier, "session", carrier)
    try:
        if session._input_settled(record["requestId"]):
            return False
        check_execution(carrier)
        secret = resolve_secret(carrier.provider, carrier)
        carrier._check("execute")
        check_execution(carrier)
        if expired(record.get("deadlineAt")):
            fail("deadline")
            return False
        entry = _frozen_entry(request)
        if exceeds_context(request, entry):
            fail("context-budget")
            return False
        if _result_committed(carrier, request_ref):
            return True
        previous = _latest_attempt(session, request_ref)
        settled = (previous.get("error") or {}) if previous is not None \
            and previous.get("status") == "failed" else None
        if settled is not None and settled.get("code") != "stop-unknown":
            # The interrupted round had already judged this send as failed;
            # recovery keeps that cause — read from the attempt record, so its
            # diagnostic is replayed rather than derived again — instead of
            # calling the model a second time.
            fail(settled.get("code") or "internal-error",
                 settled.get("details"))
            return False
        saved = _saved_answer(session, request_ref)
        if saved is not None:
            return await handle(saved)
        settle_abandoned(session, record, request_ref)
        number = next_attempt_number(session, request_ref)
        prepared = carrier._history_context()
    except TimeoutError:
        # No attempt was registered: a pre-send failure never rewrites an
        # earlier attempt of this frozen request.
        fail("deadline")
        return False
    except ModelError as error:
        fail(error.code, getattr(error, "details", None))
        return False
    except ServiceError as error:
        code = "deadline" if expired(record.get("deadlineAt")) else error.code
        fail(code)
        return False
    return await _dispatch(carrier, record, request_ref, request, secret, entry,
                           handle, fail, recheck=prepared.recheck, number=number)


async def _dispatch(carrier, record, request_ref, request, secret, entry, handle,
                    fail, *, recheck, number=1, source=None, history=None) -> bool:
    """Send one frozen request and hand its result to the carrier's loop.

    The caller owns how the request came to exist: a fresh round, a compaction
    replacement adopted before the send, or the one an endpoint overflow
    produced. This helper owns the shared dispatch window — budget, current
    execution right, the source recheck after the last host callback, the
    pending attempt, and failure mapping through `fail(code, details=None)`.
    """
    session = getattr(carrier, "session", carrier)
    attempt = None
    try:
        while True:
            if session._input_settled(record["requestId"]):
                return False
            # The round start already charged a fresh answer, but an adopted
            # replacement is a further send of this conversation: it is
            # re-read at the dispatch it precedes, so no path spends past the
            # channel ceiling by way of compaction or recovery.
            take_model_call(carrier, record)
            if exceeds_context(request, entry):
                fail("context-budget")
                return False
            check_execution(carrier)
            # Dispatch-window recheck: every host callback after the frozen
            # History's round-start authorization (execute checks, credential
            # resolution, compaction) may re-enter the business and revoke a
            # source's current read right. The same frozen history is rechecked
            # once through the compaction adoption mechanism, so a revoked basis
            # fails with zero provider calls and an unconfirmed decision keeps
            # the blocked mapping; stop, deadline and close keep their prior
            # order ahead of this check. The post-overflow replacement send
            # repeats this window; it is a new dispatch, not a second refusal
            # of the same callback.
            recheck()
            # The history basis is not the whole request: selected skills and
            # the material a consumed internal message relayed are on the
            # frozen request itself. Checking them in the same window means a
            # refused send registers no attempt that would count as spend.
            authorize_request_read(session, request)
            attempt = register_attempt(carrier, record, request_ref, number)
            if attempt is None:
                return False
            try:
                result = await run_attempt(
                    carrier.protocol, carrier.provider, outbound(session, request),
                    secret,
                    record.get("deadlineAt"),
                    qualify=getattr(carrier, "qualify", None),
                    observation=carrier._observe_attempt(
                        record["requestId"], request_ref, attempt["number"]))
            except ModelError as error:
                if not carrier._record_attempt(
                        record["requestId"], request_ref,
                        _failed_terminal(error.code, attempt, error)):
                    return False
                # Local budget and this overflow share the one opportunity.
                # The failed attempt keeps the provider code; the input ends
                # as context-budget when that opportunity is already spent or
                # cannot be adopted. The same payload is not sent again.
                if (error.code != "context-overflow"
                        or request.get("compactionAttempted")
                        or source is None):
                    if error.code == "context-overflow":
                        # The mapping, not the provider cause, is the terminal:
                        # a budget verdict has no upstream diagnostic of its
                        # own to replay.
                        fail("context-budget")
                    else:
                        fail(error.code, getattr(error, "details", None))
                    return False
                recovered_ref, recovered = await compact_before_dispatch(
                    carrier, source, entry, record, (request_ref, request),
                    secret, history, overflow=True)
                if (recovered_ref == request_ref
                        or not recovered.get("compactionAttempted")):
                    if session._input_settled(record["requestId"]):
                        return False
                    fail("context-budget")
                    return False
                request_ref, request = recovered_ref, recovered
                attempt = None
                number = 1
                continue
            break
        adopted = carrier._record_attempt(
            record["requestId"], request_ref,
            _numbered(succeeded_attempt(result, started_at(attempt)), attempt))
        if not adopted:
            if session._closing:
                raise asyncio.CancelledError
            # `record_attempt` refuses a result for two different reasons. A
            # settled input (stop, terminal or close already saved) lost to
            # its decision, and that late result continues to the carrier's
            # late branch — which records what this batch declared, closes it
            # with the settling cause, executes nothing and publishes no
            # candidate. A running input only reaches this point when an
            # invocation-bound carrier (investigation, delegated child) had
            # its adoption refused, and the invalidation that refused it owns
            # what happens next: that batch must reach no correction. A plain
            # main turn has no such binding, so an unadopted result keeps the
            # legacy shape — the turn still closes from it, without a guessed
            # reference.
            if not session._input_settled(record["requestId"]) \
                    and getattr(carrier, "qualify", None) is not None:
                return False
        handed_result = {key: value for key, value in result.items()
                         if key != "responseRef"}
        if adopted:
            # Only an adopted round has a reference to hand over.
            handed_result["responseRef"] = request_ref
        return await handle(handed_result)
    except TimeoutError as error:
        if request_ref is not None and (attempt is not None or number == 1):
            if not carrier._record_attempt(
                    record["requestId"], request_ref,
                    _failed_terminal("deadline", attempt, error)):
                return False
        fail("deadline")
        return False
    except ModelError as error:
        if request_ref is not None and (attempt is not None or number == 1):
            if not carrier._record_attempt(
                    record["requestId"], request_ref,
                    _failed_terminal(error.code, attempt, error)):
                return False
        fail(error.code, getattr(error, "details", None))
        return False
    except ServiceError as error:
        code = "deadline" if expired(record.get("deadlineAt")) else error.code
        fail(code)
        return False


def _numbered(terminal, attempt) -> dict:
    """Keep one terminal on the attempt ordinal that was registered."""
    if attempt is None:
        return terminal
    return {**terminal, "number": attempt["number"]}


def _failed_terminal(code, attempt, error) -> dict:
    """One failed attempt record that keeps the ordinal it was sent under."""
    return _numbered(failed_attempt(code, started_at(attempt), error), attempt)


def _frozen_entry(request) -> dict:
    """The window a frozen request was measured against, for the last check."""
    budget = request.get("contextBudget")
    window = budget.get("contextTokens") if isinstance(budget, dict) else None
    return {"contextTokens": window}


def _latest_attempt(session, reference):
    """The last committed attempt of one frozen request, or None."""
    attempts = snapshot.attempts(session._journal.records).get(reference, ())
    return attempts[-1] if attempts else None


def _saved_answer(session, reference):
    """A successful plain answer already saved for one frozen request.

    A crash between the attempt's terminal and the carrier's own commit keeps
    the whole answer, so recovery hands it over instead of sampling again. A
    result with tool calls is not reconstructed here: its oversized arguments
    may exist only in the process that was lost.
    """
    for attempt in reversed(snapshot.attempts(session._journal.records).get(
            reference, ())):
        if attempt.get("status") != "succeeded":
            continue
        if (attempt.get("toolCalls") or attempt.get("stop") != "stop"
                or not isinstance(attempt.get("text"), str)):
            return None
        return {"text": attempt["text"],
                "blocks": clone(attempt.get("blocks") or []),
                "stop": "stop", "responseRef": reference}
    return None


def _result_committed(carrier, reference) -> bool:
    """Whether this frozen answer already reached its conversation history."""
    return any(message.get("responseRef") == reference
               for message in getattr(carrier, "_messages", ())
               if isinstance(message, dict))
