"""Resolve one recall call against the frozen answer's adopted range.

History never moves past that answer's bound. A replacement finds its
same-batch adoption by `replaces` and checks the endpoints on the source
snapshot. Text is scored only after the page's current read rights pass.
"""

import asyncio

from ..core.context.compaction import checked_compactions, project_messages
from ..core.execution.generation import resolve_secret
from ..core.execution.tree_quota import (commit_model_request,
                                         remaining_conversation_model_calls,
                                         remaining_shared_model_calls,
                                         take_model_call)
from ..core.model.attempt import (failed_attempt, pending_attempt,
                                  run_attempt, succeeded_attempt)
from ..core.model.request import build_request
from ..core.model.route import route_persisted
from ..core.model.skill_text import authorize_request_read, outbound
from ..core.recall.recall import (RECALL_RECEIPT_BYTES, recall_arguments,
                                  recall_item, recall_page, recall_query,
                                  recall_units, search_recall)
from ..core.recall.synthesis import (build_recall_receipt,
                                     build_recall_synthesis_messages,
                                     build_skipped_receipt,
                                     has_parent_synthesis_room,
                                     recall_candidate_locators,
                                     validate_synthesis_result)
from ..errors import ModelError, ServiceError
from ..storage.journal_index import value_digest_of
from ..util.json_copy import clone
from ..util.time import expired
from . import history, usage
from .fact_read import MaterialRead


def _corrupt():
    return ServiceError("corrupt-session", 503)


def _unavailable():
    return ServiceError("authorization-unavailable", 503)


def _not_found():
    return ServiceError("recall-not-found", 404, {"hint": "按问题检索已压缩历史"})


def _instance_of(session) -> str:
    """The initialization value digest distinguishes a rebuilt same session id."""
    versions = session._journal.versions("session")
    if not versions or versions[0][0] != 1:
        raise _corrupt()
    return value_digest_of(versions[0][1])


def _authorize_item(session, bound, item) -> None:
    """Assistant text uses its producing request and the history it consumed.

    A tool receipt rechecks the original prepared closure, including artifact
    and delegated material. Either denial fails the whole call.
    """
    message = item["message"]
    owner = usage._metadata_owner(bound.snapshot.records)
    reader = MaterialRead(session, owner, bound.snapshot.records)
    if message.get("role") == "tool":
        call_ref = message.get("callRef")
        if not isinstance(call_ref, str) or not call_ref:
            raise _unavailable()
        saved = bound.records.get("call:" + call_ref)
        if not isinstance(saved, dict):
            raise _unavailable()
        reader.authorize([(bound.snapshot, saved, bound.span["historyId"])])
        return
    response_ref = message.get("responseRef")
    if not isinstance(response_ref, str) or not response_ref:
        raise _unavailable()
    request = bound.records.get("request:" + response_ref)
    if not isinstance(request, dict):
        raise _corrupt()
    authorize_request_read(session, request)
    consumed = [entry for entry in bound.messages
                if entry.get("index", -1) < message.get("index", -1)]
    reader.authorize(reader._message_producers(bound.snapshot, consumed, bound.span["historyId"]))


def _receipt_cap(request) -> int:
    basis = request.get("contextBudget")
    if not isinstance(basis, dict):
        return RECALL_RECEIPT_BYTES
    window = basis.get("contextTokens")
    reserved = basis.get("reservedOutputTokens", request.get("maxOutputTokens"))
    headroom = basis.get("headroomTokens", 0)
    estimated = basis.get("estimatedInputTokens")
    if (type(window) is not int or type(reserved) is not int
            or type(headroom) is not int or type(estimated) is not int):
        raise ServiceError("context-budget")
    remaining = window - reserved - headroom - estimated
    if remaining < 1 or remaining > 2**53 - 1:
        raise ServiceError("context-budget")
    return min(RECALL_RECEIPT_BYTES, remaining * 3)


class _Bound:
    def __init__(self, span, messages, snapshot, branch):
        self.span = span
        self.messages = messages
        self.snapshot = snapshot
        self.records = snapshot.records
        self.branch = branch


def _history_of(session, request, request_ref) -> _Bound:
    """The one adopted range this frozen answer may read, at its own endpoint."""
    source = request.get("historySource")
    if not isinstance(source, dict):
        raise _unavailable()
    branch_id = source.get("branchId")
    head = source.get("head")
    snapshot = history.snapshot(
        session,
        None if branch_id is None else branch_id,
        None if head is None else head,
        source.get("untilCommit"))
    if (snapshot.branch_id != branch_id
            or snapshot.until_commit != source.get("untilCommit")):
        raise _corrupt()
    key = source.get("conversationKey")
    messages = history.conversation_messages(session, snapshot, key)
    replaces = request.get("replaces")
    if isinstance(replaces, str):
        span = checked_compactions(session._journal.records).get(replaces)
        if (span is None or span.get("replacement") != request_ref
                or span.get("historyId") != source.get("conversationId")):
            raise _corrupt()
        indexes = {message.get("index") for message in messages}
        if span["from"] not in indexes or (span["to"] - 1) not in indexes:
            raise _corrupt()
        branch = "" if branch_id is None else branch_id
        return _Bound(span, messages, snapshot, branch)
    _projected, compaction = project_messages(
        snapshot.records, messages, source.get("conversationId"))
    if compaction is None:
        raise _not_found()
    branch = "" if branch_id is None else branch_id
    return _Bound(compaction, messages, snapshot, branch)


def execute_recall(session, prepared, request_ref, request) -> str:
    """Run one system recall call. The returned text is the complete receipt."""
    args = recall_arguments(prepared)
    session._check("read")
    bound = _history_of(session, request, request_ref)
    identity = {
        "instance": _instance_of(session),
        "branch": bound.branch,
        "conversation": bound.span["historyId"],
        "adoption": bound.span["source"],
    }
    units = recall_units(bound.messages, bound.span, identity, bound.records)
    cap = _receipt_cap(request)
    if args["kind"] == "read":
        item = recall_item(units, args["ref"])
        _authorize_item(session, bound, item)
        return recall_page(item, args["offset"], args["limit"], cap)[1]
    scope = _scope_of(identity, bound, request)

    def authorize(items) -> None:
        for item in items:
            _authorize_item(session, bound, item)

    return recall_query(units, args["query"], scope, args.get("cursor"), cap,
                        authorize)[1]


def _scope_of(identity, bound, _request) -> str:
    return "\0".join((
        identity["instance"], identity["branch"], identity["conversation"],
        identity["adoption"], str(bound.span["from"]), str(bound.span["to"]),
    ))


def _identity_of(session, bound) -> dict:
    return {
        "instance": _instance_of(session),
        "branch": bound.branch,
        "conversation": bound.span["historyId"],
        "adoption": bound.span["source"],
    }


def resolve_candidates(bound, identity, locators) -> list:
    """The supplied locators, in order, against the frozen adopted range."""
    by_ref = {}
    for unit in recall_units(bound.messages, bound.span, identity,
                             bound.records):
        for item in unit["items"]:
            by_ref[item["ref"]] = item
    selected = []
    for locator in locators:
        item = by_ref.get(locator.get("ref"))
        if (item is None or item["index"] != locator.get("index")
                or item["role"] != locator.get("role")):
            raise _corrupt()
        if ("callRef" in locator
                and item["message"].get("callRef") != locator["callRef"]):
            raise _corrupt()
        if ("responseRef" in locator and item["message"].get("responseRef")
                != locator["responseRef"]):
            raise _corrupt()
        selected.append(item)
    return selected


def _stopped(session, record) -> bool:
    task = asyncio.current_task()
    if session._closing or (task is not None and task.cancelling()):
        raise asyncio.CancelledError
    return (session._input_settled(record["requestId"])
            or session._stopped_terminal(record) is not None)


def _deadline_of(carrier, record):
    from ..core.tool.batch import _parallel_deadline

    return _parallel_deadline(carrier, record)


def _guard(session, carrier, record) -> None:
    """Stop and the original deadline beat a late synthesis result."""
    if _stopped(session, record):
        raise ServiceError("cancelled")
    if expired(_deadline_of(carrier, record)):
        raise ServiceError("deadline")


def _reauthorize(session, bound, selected, model) -> None:
    session._check("read")
    for item in selected:
        _authorize_item(session, bound, item)
    session._check("execute", model=model)


def _known_window(request, entry) -> bool:
    budget = request.get("contextBudget")
    window = budget.get("contextTokens") if isinstance(budget, dict) else None
    return type(window) is int and type(entry.get("contextTokens")) is int


class _Sampling:
    """The answer's frozen model, without raising its output ceiling."""

    def __init__(self, model, max_output):
        self.model = model
        self.sampling = {"maxOutputTokens": max_output}


def _freeze_recall(session, carrier, record, answer, messages, link):
    """One logical purpose=recall request on the caller's frozen binding."""
    provider, entry = route_persisted(session, answer, carrier.provider)
    reference, frozen = build_request(
        _Sampling(answer["model"], answer["maxOutputTokens"]), entry,
        messages, origin=answer["origin"], purpose="recall",
        owner=clone(answer["owner"]),
        binding_hash=answer.get("modelBindingHash"))
    frozen["wireModel"] = answer["wireModel"]
    frozen["maxOutputTokens"] = answer["maxOutputTokens"]
    if "modelBindingHash" in answer:
        frozen["modelBindingHash"] = answer["modelBindingHash"]
    else:
        frozen.pop("modelBindingHash", None)
    if answer.get("historySource") is not None:
        frozen["historySource"] = clone(answer["historySource"])
    frozen["recallFor"] = link
    budget = frozen.get("contextBudget")
    if isinstance(budget, dict):
        budget["reservedOutputTokens"] = answer["maxOutputTokens"]
        from ..core.model.request import reestimate_budget
        frozen["contextBudget"] = reestimate_budget(frozen, session)
    take_model_call(carrier, record)
    _guard(session, carrier, record)
    if not commit_model_request(
            carrier, record,
            [{"id": "request:" + reference, "value": frozen}]):
        raise ServiceError(session._settled_code(record["requestId"]))
    return reference, frozen


async def execute_synthesis_attempt(carrier, record, recall_ref, recall,
                                    link, bound, selected) -> tuple:
    """The one attempt of an already frozen recall request."""
    session = getattr(carrier, "session", carrier)
    _guard(session, carrier, record)
    qualify = getattr(carrier, "qualify", None)
    if qualify is not None:
        qualify()
    provider, _entry = route_persisted(session, recall, carrier.provider)
    session._check("execute", model=recall["model"])
    secret = resolve_secret(provider, carrier)
    _guard(session, carrier, record)
    if qualify is not None:
        qualify()
    _reauthorize(session, bound, selected, recall["model"])
    take_model_call(carrier, record)
    _guard(session, carrier, record)
    if qualify is not None:
        qualify()
    pending = pending_attempt()
    if not session._record_attempt(record["requestId"], recall_ref, pending):
        raise ServiceError("cancelled")
    observation = session._observe_attempt(
        record["requestId"], recall_ref, pending["number"])
    try:
        result = await run_attempt(
            session.protocol, provider, outbound(session, recall), secret,
            _deadline_of(carrier, record), qualify=qualify,
            observation=observation)
    except asyncio.CancelledError:
        # Stop/close owns the pending record and freezes usage observed so far.
        raise
    except TimeoutError as error:
        session._record_attempt(
            record["requestId"], recall_ref,
            failed_attempt("deadline", pending["startedAt"], error))
        raise ServiceError("deadline") from error
    except ModelError as error:
        terminal = observation.freeze(failed_attempt(
            error.code, pending["startedAt"], error))
        terminal["_observed"] = True
        if not session._record_attempt(
                record["requestId"], recall_ref, terminal):
            raise ServiceError("cancelled")
        _reauthorize(session, bound, selected, recall["model"])
        _guard(session, carrier, record)
        if qualify is not None:
            qualify()
        _result, content = build_recall_receipt(
            link["status"], selected, link["query"], link["cap"],
            link["next"], None)
        return content, recall_ref
    except ServiceError:
        raise
    except Exception as error:
        session._record_attempt(
            record["requestId"], recall_ref,
            failed_attempt("internal-error", pending["startedAt"], error))
        raise
    if _stopped(session, record):
        session._record_attempt(
            record["requestId"], recall_ref,
            failed_attempt("cancelled", pending["startedAt"]))
        raise ServiceError("cancelled")
    adopted = succeeded_attempt(result, pending["startedAt"])
    if not session._record_attempt(record["requestId"], recall_ref, adopted):
        raise ServiceError("cancelled")
    _guard(session, carrier, record)
    if qualify is not None:
        qualify()
    _reauthorize(session, bound, selected, recall["model"])
    _guard(session, carrier, record)
    if qualify is not None:
        qualify()
    allowed = {item["ref"] for item in selected}
    candidate = validate_synthesis_result(result, allowed)
    built, content = build_recall_receipt(
        link["status"], selected, link["query"], link["cap"], link["next"],
        candidate)
    return content, recall_ref


async def run_recall(carrier, record, call, prepared, answer_ref,
                     answer) -> tuple:
    """One system recall. Synthesis is at most one purpose=recall attempt.

    Exact reads, evidence-only queries, empty pages and policy skips return
    a receipt and never freeze a model request. The second value is the
    recall request reference when one was frozen, else None.
    """
    session = getattr(carrier, "session", carrier)
    args = recall_arguments(prepared)
    session._check("read")
    bound = _history_of(session, answer, answer_ref)
    identity = _identity_of(session, bound)
    units = recall_units(bound.messages, bound.span, identity, bound.records)
    if args["kind"] == "read" or answer.get("recallSynthesis") is not True:
        return execute_recall(session, prepared, answer_ref, answer), None
    scope = _scope_of(identity, bound, answer)

    def authorize(items) -> None:
        for item in items:
            _authorize_item(session, bound, item)

    search = search_recall(units, args["query"], scope, args.get("cursor"),
                           authorize)
    provider, entry = route_persisted(session, answer, carrier.provider)
    cap = (RECALL_RECEIPT_BYTES if not _known_window(answer, entry)
           else _receipt_cap(answer))
    # No candidates: skip before any quota or window decision. A partial
    # page that already selected evidence still synthesizes from that page.
    if not search["selected"]:
        _result, content = build_skipped_receipt(
            search["status"], [], search["phrase"], cap, search["next"])
        return content, None
    status = "partial" if search["status"] == "partial" else "matches"
    _guard(session, carrier, record)
    if not _known_window(answer, entry) or not has_parent_synthesis_room(
            status, search["selected"], search["phrase"], cap, search["next"]):
        _result, content = build_skipped_receipt(
            status, search["selected"], search["phrase"], cap, search["next"])
        return content, None
    shared = remaining_shared_model_calls(
        session._journal.records, session._inputs.get(record["requestId"]),
        record["requestId"])
    conversation = remaining_conversation_model_calls(carrier, record)
    if ((shared is not None and shared < 2)
            or (conversation is not None and conversation < 2)):
        _result, content = build_skipped_receipt(
            status, search["selected"], search["phrase"], cap, search["next"])
        return content, None
    messages = build_recall_synthesis_messages(
        args["query"], search["selected"], search["phrase"], {
            "model": answer["model"],
            "maxOutputTokens": answer["maxOutputTokens"],
            "contextTokens": entry.get("contextTokens"),
        })
    if messages is None:
        _result, content = build_skipped_receipt(
            status, search["selected"], search["phrase"], cap, search["next"])
        return content, None
    session._check("execute", model=answer["model"])
    _guard(session, carrier, record)
    link = {
        "callRef": call["callRef"],
        "answerRef": answer_ref,
        "query": args["query"],
        "status": status,
        "next": search["next"],
        "cap": cap,
        "candidates": recall_candidate_locators(search["selected"]),
    }
    if args.get("cursor") is not None:
        link["cursor"] = args["cursor"]
    recall_ref, frozen = _freeze_recall(
        session, carrier, record, answer, messages, link)
    return await execute_synthesis_attempt(
        carrier, record, recall_ref, frozen, link, bound, search["selected"])
