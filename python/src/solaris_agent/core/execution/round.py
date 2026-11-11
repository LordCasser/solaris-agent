"""One frozen model round shared by the main turn and workflow investigations."""

import asyncio

from ..context import build_interactive_messages
from ..model import (build_request, exceeds_context, failed_attempt, run_attempt,
                     succeeded_attempt)
from ..model.selection import apply_selection, attach_sources, selector_of
from ...errors import ModelError, ServiceError
from ...util.time import expired
from ..tool.dispatch import check_execution
from .compaction import compact_before_dispatch
from .generation import (register_attempt, request_attribution, resolve_secret,
                         started_at)
from .tree_quota import commit_model_request
from ..model.skill_text import outbound


async def run_round(carrier, source, entry, record, specs, handle, fail) -> bool:
    """Freeze one request over the carrier's history and run its attempt.

    `source` supplies the model key and sampling ceiling (a channel for the
    main turn, a workflow configuration for an investigation). Failures map
    through `fail(code)`, so the caller keeps its own terminal semantics;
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
        carrier.check("execute")
        secret = resolve_secret(carrier.provider, carrier)
        check_execution(carrier)
        if expired(record.get("deadlineAt")):
            fail("deadline")
            return False
        request_ref, request = await compact_before_dispatch(
            carrier, source, entry, record, (request_ref, request), secret,
            history)
        if session.input_settled(record["requestId"]):
            return False
        while True:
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
            history.recheck()
            attempt = register_attempt(carrier, record, request_ref)
            if attempt is None:
                return False
            try:
                result = await run_attempt(
                    carrier.protocol, carrier.provider, outbound(carrier, request),
                    secret,
                    record.get("deadlineAt"),
                    qualify=getattr(carrier, "qualify", None),
                    observation=carrier.observe_attempt(
                        record["requestId"], request_ref, attempt["number"]))
            except ModelError as error:
                if not carrier.record_attempt(
                        record["requestId"], request_ref,
                        failed_attempt(error.code, started_at(attempt), error)):
                    return False
                # Local budget and this overflow share the one opportunity.
                # The failed attempt keeps the provider code; the input ends
                # as context-budget when that opportunity is already spent or
                # cannot be adopted. The same payload is not sent again.
                if (error.code != "context-overflow"
                        or request.get("compactionAttempted")):
                    fail("context-budget" if error.code == "context-overflow"
                         else error.code)
                    return False
                recovered_ref, recovered = await compact_before_dispatch(
                    carrier, source, entry, record, (request_ref, request),
                    secret, history, overflow=True)
                if (recovered_ref == request_ref
                        or not recovered.get("compactionAttempted")):
                    session = getattr(carrier, "session", carrier)
                    if session.input_settled(record["requestId"]):
                        return False
                    fail("context-budget")
                    return False
                request_ref, request = recovered_ref, recovered
                attempt = None
                continue
            break
        adopted = carrier.record_attempt(
            record["requestId"], request_ref,
            succeeded_attempt(result, started_at(attempt)))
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
            if not session.input_settled(record["requestId"]) \
                    and getattr(carrier, "qualify", None) is not None:
                return False
        handed_result = {key: value for key, value in result.items()
                         if key != "responseRef"}
        if adopted:
            # Only an adopted round has a reference to hand over.
            handed_result["responseRef"] = request_ref
        return await handle(handed_result)
    except TimeoutError as error:
        if not carrier.record_attempt(
                record["requestId"], request_ref,
                failed_attempt("deadline", started_at(attempt), error)):
            return False
        fail("deadline")
        return False
    except ModelError as error:
        if request_ref is not None:
            if not carrier.record_attempt(
                    record["requestId"], request_ref,
                    failed_attempt(error.code, started_at(attempt), error)):
                return False
        fail(error.code)
        return False
    except ServiceError as error:
        code = "deadline" if expired(record.get("deadlineAt")) else error.code
        fail(code)
        return False
