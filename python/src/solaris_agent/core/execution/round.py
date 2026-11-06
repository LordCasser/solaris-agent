"""One frozen model round shared by the main turn and workflow investigations."""

from ..context import build_interactive_messages
from ..model import (build_request, exceeds_context, failed_attempt, run_attempt,
                     succeeded_attempt)
from ...errors import ModelError, ServiceError
from ...util.time import expired
from ..tool.dispatch import check_execution
from .compaction import compact_before_dispatch
from .generation import (register_attempt, request_attribution, resolve_secret,
                         started_at)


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
        history = carrier._history_context()
        messages = build_interactive_messages(history.messages)
        origin, owner = request_attribution(carrier.channel.kind, record,
                                            carrier.conversation)
        request_ref, request = build_request(source, entry, messages, specs,
                                             origin=origin, purpose="answer",
                                             owner=owner)
        carrier.append([{"id": "request:" + request_ref, "value": request}])
        carrier.check("execute")
        secret = resolve_secret(carrier.provider, carrier)
        check_execution(carrier)
        if expired(record.get("deadlineAt")):
            fail("deadline")
            return False
        request_ref, request = await compact_before_dispatch(
            carrier, source, entry, record, (request_ref, request), secret,
            history)
        if exceeds_context(request, entry):
            fail("context-budget")
            return False
        attempt = register_attempt(carrier, record, request_ref)
        if attempt is None:
            return False
        check_execution(carrier)
        result = await run_attempt(
            carrier.protocol, carrier.provider, request, secret,
            record.get("deadlineAt"), qualify=getattr(carrier, "qualify", None))
        adopted = carrier.record_attempt(
            record["requestId"], request_ref,
            succeeded_attempt(result, started_at(attempt)))
        if not adopted and getattr(carrier, "qualify", None) is not None:
            return False
        return await handle(result)
    except TimeoutError as error:
        carrier.record_attempt(record["requestId"], request_ref,
                               failed_attempt("deadline", started_at(attempt), error))
        fail("deadline")
        return False
    except ModelError as error:
        if request_ref is not None:
            carrier.record_attempt(record["requestId"], request_ref,
                                   failed_attempt(error.code, started_at(attempt), error))
        fail(error.code)
        return False
    except ServiceError as error:
        code = "deadline" if expired(record.get("deadlineAt")) else error.code
        fail(code)
        return False
