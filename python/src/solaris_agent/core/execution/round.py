"""One frozen model round shared by the main turn and workflow investigations."""

import asyncio

from ..context import build_interactive_messages
from ..model import (build_request, exceeds_context, failed_attempt, run_attempt,
                     succeeded_attempt)
from ..model.request import input_estimate, reestimate_budget
from ..model.route import route_persisted
from ..model.selection import apply_selection, attach_sources, selector_of
from ..model.skill_catalog import disclose_answer_skills
from ..model.skill_text import authorize_request_read, outbound, source_read
from ..surface import snapshot
from ...errors import ModelError, ServiceError
from ...util.json_copy import clone
from ...util.time import expired
from ..tool import evidence, receipt
from ..tool.dispatch import authorize, check_execution, copy_submitter
from ..tool.discovery import (apply_deferred_admission, declares_system_search,
                              directory_sources, pin_admission, present_deferred)
from .compaction import compact_before_dispatch, settle_abandoned
from .generation import (next_attempt_number, register_attempt,
                         request_attribution, resolve_secret, started_at)
from .tree_quota import commit_model_request, take_model_call
from ..model.skill_text import authorize_request_read, outbound
from ..recall.recall import adopted_answer_tools, declares_system_recall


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
        # The position's deferred declaration decides which ordinary schemas
        # this answer shows. Read it from the declared source before the
        # input's selection replaces it; the selection already narrowed the
        # specs, so only the intersection can be hidden, and an empty one
        # leaves the original specs and adds no directory tool.
        deferred = getattr(source, "deferred_tools", None)
        source, entry, provider, messages, specs = apply_selection(
            session, record, selector_of(carrier.conversation), source, entry,
            messages, specs, getattr(carrier, "tools", ()),
            provider=carrier.provider)
        # A later answer of an already adopted conversation freezes recall.
        # Generation, summary and ask never reach this answer path.
        if history.compaction is not None:
            specs = adopted_answer_tools(specs, True)
        specs, discoverable = present_deferred(specs, deferred)
        origin, owner = request_attribution(carrier.channel.kind, record,
                                            carrier.conversation)
        request_ref, request = build_request(source, entry, messages, specs,
                                             origin=origin, purpose="answer",
                                             owner=owner, provider=provider)
        if discoverable:
            # 私有名单:只定位本轮隐藏的普通注册名,不进入出向协议副本。
            request["discoverableTools"] = discoverable
        # The next ordinary answer replaces candidates from the latest paired
        # search of this same turn, then trial-fits whole schemas. A schema
        # that does not fit is skipped. The pin keeps the definition this
        # freeze admitted, so a later refresh cannot retarget the send.
        _admit_deferred(carrier, session, request_ref, request, history)
        if (history.compaction is not None and _synthesis_enabled(carrier)
                and declares_system_recall(request.get("tools"))):
            request["recallSynthesis"] = True
        attach_sources(request, record, history.original)
        # The catalog one answer discloses rides the same not-yet-persisted
        # request: eligible entries, one mode, and the loadable ids this
        # turn may still load. The estimate below is the provider projection
        # of the trial; the persisted budget is reestimated once it lands.
        _disclose_skills(session, request, record, history)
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
        bound = _submitter_input_id(history.snapshot.records, record, request)
        if bound is not None:
            # The id only. The identity stays on the input record.
            request["submitterInputId"] = bound
        request["contextBudget"] = reestimate_budget(request, session)
        if not commit_model_request(
                carrier, record,
                [{"id": "request:" + request_ref, "value": request}]):
            return False
        provider, entry = route_persisted(session, request, provider)
        carrier._check("execute", model=request["model"])
        secret = resolve_secret(provider, carrier)
        check_execution(carrier)
        if expired(record.get("deadlineAt")):
            fail("deadline")
            return False
        # Read early only when projecting skill bodies changes the budget
        # decision. Stop and the deadline above still win.
        if (not exceeds_context(request, entry)
                and exceeds_context(request, entry, session)):
            authorize_request_read(session, request)
        request_ref, request = await compact_before_dispatch(
            carrier, source, entry, record, (request_ref, request), secret,
            history, provider=provider)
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
                           history=history, provider=provider)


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
    A saved plain answer or a continuation's saved ordered tool candidates
    go directly to `handle`. Interactive interrupt recovery only dispatches
    when its original frozen request has zero attempts. Legacy compaction
    recovery retains its original retry policy for results without candidates.
    """
    session = getattr(carrier, "session", carrier)
    continuation = (request.get("origin") == "interactive-turn"
                    and session._turns.get(record.get("turnId"), {}).get("resumeAfterInterrupt"))
    source = None

    def can_continue() -> bool:
        deadline_expired = expired(record.get("deadlineAt"))
        if session._closing:
            raise asyncio.CancelledError
        if (session._input_settled(record["requestId"])
                or session._stopped_terminal(record) is not None):
            return False
        check_execution(carrier)
        if deadline_expired:
            raise TimeoutError
        return True

    try:
        if not can_continue():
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
            if continuation:
                carrier._check("execute", model=request["model"])
            else:
                carrier._check("execute")
            if not can_continue():
                return False
            if continuation:
                carrier._frozen_history(request)
            else:
                carrier._history_context()
            authorize_request_read(session, request)
            if not can_continue():
                return False
            return await _deliver(handle, saved, request)

        provider, _catalog = route_persisted(session, request, carrier.provider)
        carrier._check("execute", model=request["model"])
        secret = resolve_secret(provider, carrier)
        if not can_continue():
            return False
        entry = _frozen_entry(request)
        settle_abandoned(session, record, request_ref)
        number = next_attempt_number(session, request_ref)
        if continuation:
            prepared = carrier._frozen_history(request)
            if not request.get("compactionAttempted") and previous is None:
                from types import SimpleNamespace
                source = SimpleNamespace(model=request["model"],
                    sampling={"maxOutputTokens": request["maxOutputTokens"]})
                entry = _catalog
                request_ref, request = await compact_before_dispatch(
                    carrier, source, entry, record, (request_ref, request), secret,
                    prepared, provider=provider)
        else:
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
                           handle, fail, recheck=prepared.recheck, number=number,
                           source=source, history=prepared, provider=provider)


async def _dispatch(carrier, record, request_ref, request, secret, entry, handle,
                    fail, *, recheck, number=1, source=None, history=None,
                    provider) -> bool:
    """Send one frozen request and hand its result to the carrier's loop.

    The caller owns how the request came to exist: a fresh round, a compaction
    replacement adopted before the send, or the one an endpoint overflow
    produced. This helper owns the shared dispatch window — budget, current
    execution right, the source recheck after the last host callback, the
    pending attempt, and failure mapping through `fail(code, details=None)`.
    """
    session = getattr(carrier, "session", carrier)
    attempt = None

    def interrupted():
        return (attempt is not None and request.get("origin") == "interactive-turn"
                and session._settle_invalidated(request_ref, attempt["number"]))

    def continuation():
        return (request.get("origin") == "interactive-turn"
                and session._turns.get(record.get("turnId"), {}).get("resumeAfterInterrupt"))

    try:
        while True:
            if session._input_settled(record["requestId"]):
                return False
            # The round start already charged a fresh answer, but an adopted
            # replacement is a further send of this conversation: it is
            # re-read at the dispatch it precedes, so no path spends past the
            # channel ceiling by way of compaction or recovery.
            take_model_call(carrier, record)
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
            if continuation():
                carrier._check("execute", model=request["model"])
            recheck()
            # The history basis is not the whole request: selected skills and
            # the material a consumed internal message relayed are on the
            # frozen request itself. Checking them in the same window means a
            # refused send registers no attempt that would count as spend.
            # Permission is decided before the budget branch, so a revoked
            # skill is not reported as a context failure.
            authorize_request_read(session, request)
            if continuation() and expired(record.get("deadlineAt")):
                fail("deadline")
                return False
            if exceeds_context(request, entry, session):
                fail("context-budget")
                return False
            attempt = register_attempt(carrier, record, request_ref, number)
            if attempt is None:
                return False
            try:
                result = await run_attempt(
                    carrier.protocol, provider, outbound(session, request),
                    secret,
                    record.get("deadlineAt"),
                    qualify=getattr(carrier, "qualify", None),
                    observation=carrier._observe_attempt(
                        record["requestId"], request_ref, attempt["number"]))
            except ModelError as error:
                if interrupted():
                    return True
                if not carrier._record_attempt(
                        record["requestId"], request_ref,
                        _failed_terminal(error.code, attempt, error)):
                    return interrupted()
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
                    secret, history, provider=provider, overflow=True)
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
        terminal = _numbered(succeeded_attempt(result, started_at(attempt)), attempt)
        if continuation():
            carrier._check("execute", model=request["model"])
            recheck()
            authorize_request_read(session, request)
            if expired(record.get("deadlineAt")):
                raise TimeoutError
            if interrupted():
                return True
            if result.get("toolCalls"):
                terminal["candidates"] = _save_candidates(session, result["toolCalls"])
                del terminal["toolCalls"]
        adopted = carrier._record_attempt(record["requestId"], request_ref, terminal)
        if not adopted:
            if interrupted():
                return True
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
        return await _deliver(handle, handed_result, request)
    except TimeoutError as error:
        if request_ref is not None and (attempt is not None or number == 1):
            if not carrier._record_attempt(
                    record["requestId"], request_ref,
                    _failed_terminal("deadline", attempt, error)):
                return interrupted()
        fail("deadline")
        return False
    except ModelError as error:
        if request_ref is not None and (attempt is not None or number == 1):
            if not carrier._record_attempt(
                    record["requestId"], request_ref,
                    _failed_terminal(error.code, attempt, error)):
                return interrupted()
        fail(error.code, getattr(error, "details", None))
        return False
    except ServiceError as error:
        code = "deadline" if expired(record.get("deadlineAt")) else error.code
        if interrupted():
            return True
        fail(code)
        return False


def _disclose_skills(session, request, record, history) -> None:
    """Freeze one answer's skill catalog disclosure beside its sources.

    The session catalog is the frozen host declaration; an empty entry list
    or a session without discovery leaves the request unchanged. The
    estimate is the provider projection of the fixed request plus the trial
    schemas and the note, and the allowance is the frozen input window — the
    same double constraint the send uses.
    """
    catalog = getattr(session, "skill_catalog", None)
    if not isinstance(catalog, dict) or not catalog.get("entries"):
        return

    def estimate(messages, tools):
        trial = {**request, "messages": list(messages),
                 "tools": list(tools) if tools is not None else None}
        # Same projection the send measures, not the private frozen record.
        return input_estimate(trial, session)

    owner = request.get("owner") if isinstance(request, dict) else None
    turn_id = (owner.get("turnId") if isinstance(owner, dict) else None) or record.get("turnId")
    allowance = _input_allowance(request)
    disclose_answer_skills(
        request, catalog,
        selection=record,
        records=history.snapshot.records,
        messages=history.original,
        turn_id=turn_id,
        request_id=record.get("requestId"),
        read=lambda skill_id: source_read(session, ["skill:" + skill_id]),
        estimate=estimate,
        allowance=allowance if allowance is not None else 2**63)


def _published_tools(carrier) -> dict:
    """The carrier's current registry, keyed by registered name."""
    tools = getattr(carrier, "tools", None)
    if not tools:
        session = getattr(carrier, "session", None)
        tools = getattr(session, "tools", ()) if session is not None else ()
    return {tool.name: tool for tool in tools}


def _input_allowance(request):
    """`B = W - O - H` frozen on the request, or None when no window is declared.

    A null window stays unchecked, matching `exceeds_context`: admission then
    keeps every eligible schema instead of inventing a budget.
    """
    budget = request.get("contextBudget")
    if not isinstance(budget, dict):
        return None
    window = budget.get("contextTokens")
    reserved = budget.get("reservedOutputTokens")
    headroom = budget.get("headroomTokens", 0)
    if (type(window) is not int or type(reserved) is not int
            or type(headroom) is not int):
        return None
    return window - reserved - headroom


def _directory_read(carrier, tool):
    """Current `read` of one directory entry: True, False, or None.

    None is an unavailable decision. Admission fails the freeze with
    `authorization-unavailable` instead of admitting or skipping the entry.
    """
    try:
        authorize(
            carrier, "read",
            {"name": tool.name, "arguments": {"name": tool.name}},
            directory_sources(tool))
    except ServiceError as error:
        if error.code == "forbidden":
            return False
        if error.code == "authorization-unavailable":
            return None
        raise
    return True


def _admit_deferred(carrier, session, request_ref, request, history) -> None:
    """Admit deferred schemas onto one not-yet-persisted answer and pin them.

    The estimate is the provider projection of the fixed request plus the
    trial schemas and the status sentence. Sources are attached after this
    returns, so the trial matches the pre-source measurement; the persisted
    budget is reestimated once sources are on the record.
    """
    registry = _published_tools(carrier)
    base_messages = list(request.get("messages") or [])
    allowance = _input_allowance(request)

    def estimate(tools, note):
        trial = {**request, "tools": tools, "messages": base_messages}
        if note is not None:
            trial["messages"] = [*base_messages,
                                 {"role": "system", "content": note}]
        # Same projection the send measures, not the private frozen record.
        return input_estimate(trial, session)

    apply_deferred_admission(
        request, history.snapshot.records, history.original, registry,
        lambda tool: _directory_read(carrier, tool), estimate,
        allowance if allowance is not None else 2**63)
    pin_admission(request_ref, request.get("admittedTools"), registry)


def _synthesis_enabled(carrier) -> bool:
    """Whether this carrier's channel froze auxiliary recall synthesis on."""
    recall = getattr(getattr(carrier, "channel", None), "recall", None)
    return isinstance(recall, dict) and recall.get("synthesis") is True


def _submitter_input_id(records, record, request):
    """The main input id when this frozen answer has exactly one submitter.

    Only an interactive main answer is considered. The main input is read
    first: without a trusted submitter the other inputs of the turn are not
    scanned. A second included external input of that turn — a claimed
    steer — drops the reference. The identity itself is not copied.
    """
    if (request.get("origin") != "interactive-turn"
            or request.get("purpose") != "answer"):
        return None
    owner = request.get("owner")
    turn_id = record.get("turnId")
    original = record.get("requestId")
    if (not isinstance(owner, dict) or not isinstance(turn_id, str)
            or not isinstance(original, str) or not turn_id or not original
            or owner.get("conversationKey") != "conversation:main"
            or owner.get("turnId") != turn_id
            or owner.get("submissionId") != original):
        return None
    item = records.get("input:" + original)
    if (not isinstance(item, dict) or item.get("requestId") != original
            or item.get("status") != "accepted" or item.get("turnId") != turn_id
            or copy_submitter(item.get("submitter")) is None):
        return None
    prefix = "input:"
    for key, value in records.items():
        if key == prefix + original or not isinstance(key, str):
            continue
        if not key.startswith(prefix) or not isinstance(value, dict):
            continue
        request_id = value.get("requestId")
        if (isinstance(request_id, str) and key == prefix + request_id
                and value.get("turnId") == turn_id
                and value.get("status") == "accepted"):
            return None
    return original


async def _deliver(handle, result, request):
    """Hand the model result over with the request this send actually used.

    A request that froze `submitterInputId`, that declares system recall,
    system search, or a skill catalog disclosure, is passed as the keyword.
    The handler is the main, child or investigation closure, each declared as
    `handle(result, *, request=None)`. Callers that have none of those, and
    the tests that stand in for them, stay `handle(result)`. The same rule
    covers a fresh send, a compaction replacement and a saved frozen answer.
    Nothing is stored on the carrier.
    """
    visible = (isinstance(request, dict) and (
        isinstance(request.get("submitterInputId"), str)
        or declares_system_recall(request.get("tools"))
        or declares_system_search(request.get("tools"))
        or isinstance(request.get("skillDisclosure"), dict)))
    if visible:
        return await handle(result, request=request)
    return await handle(result)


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


def _save_candidates(session, calls):
    candidates = []
    for call in calls:
        if not isinstance(call, dict) or any(not isinstance(call.get(field), str)
                for field in ("id", "name", "arguments")):
            raise ServiceError("invalid-stream")
        raw = call["arguments"]
        saved = receipt.reference_arguments(raw, evidence.artifacts_dir(session))
        field = "arguments" if raw == saved else "argumentsMarker"
        candidates.append({"id": call["id"], "name": call["name"], field: saved})
    return candidates


def _restore_candidates(session, candidates):
    calls = []
    if not isinstance(candidates, list) or not candidates:
        raise ServiceError("corrupt-session", 503)
    for item in candidates:
        if not isinstance(item, dict):
            raise ServiceError("corrupt-session", 503)
        args = item.get("arguments")
        if "argumentsMarker" in item:
            args = evidence.original_arguments(evidence.artifacts_dir(session), item["argumentsMarker"])
        if not all(isinstance(value, str) for value in (args, item.get("id"), item.get("name"))):
            raise ServiceError("corrupt-session", 503)
        calls.append({"id": item["id"], "name": item["name"], "arguments": args})
    return calls


def _saved_answer(session, reference):
    """Restore a saved plain answer or the ordered candidates of a continuation."""
    for attempt in reversed(snapshot.attempts(session._journal.records).get(
            reference, ())):
        if attempt.get("status") != "succeeded":
            continue
        if "candidates" in attempt:
            return {"text": attempt["text"], "blocks": clone(attempt["blocks"]),
                    "stop": attempt["stop"], "responseRef": reference,
                    "toolCalls": _restore_candidates(session, attempt["candidates"])}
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
