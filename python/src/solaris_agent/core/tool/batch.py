"""Tool batches: end exclusivity, bounded ordinary groups, and call budgets.

The batch chain runs against a conversation *carrier*: an object exposing
its journal, conversation, messages, call records and authorization facts.
Interactive turns, workflow/loop investigations and delegated children use
this same consumer. A missing or unit maxConcurrentTools keeps the original
serial chain; an explicit larger limit groups ordinary declaration positions
and runs only their external asynchronous waits concurrently.

The driver prepares and authorizes a whole group, durably saves its prepared
snapshots and dispatch facts, then checks the original stop/close/deadline
before each execute. Workers return local results; the driver alone settles
evidence and receipts in declaration order before advancing the next group.
"""

import asyncio
import inspect
import json
import re
from contextlib import ExitStack
from types import SimpleNamespace

from ...errors import ServiceError
from ...records import call_sources, checkpoint
from ...util.ids import new_ref
from ...util.time import expired, parse, seconds_until
from ..execution.tree_quota import (TOOL_CODE, admit_tool_batch, fail_tree,
                                   tool_ceiling)
from ..recall.recall import RECALL_RECEIPT_BYTES, declares_system_recall
from ..model.skill_text import source_read
from . import (arguments, dispatch, discovery, end, evidence, model_projection,
               read_artifact, receipt, skill_tools)

_P1_REF = re.compile(r"p1\.[0-9a-f]{64}")


def _over_limit(carrier, turn_id, calls) -> bool:
    """Whether this batch would exceed the carrier's declared maxToolCalls."""
    limit = carrier.channel.limits.get("maxToolCalls")
    if limit is None:
        return False
    turns = checkpoint.investigation_turns(
        carrier._journal.records, carrier.conversation.get("key"), turn_id)
    used = sum(1 for call in carrier._calls.values() if call.get("turnId") in turns)
    return used + len(calls) > limit


def _oversized(call) -> bool:
    """Whether one raw argument string exceeds the pre-dispatch bound."""
    raw = call.get("arguments")
    return isinstance(raw, str) and len(raw.encode("utf-8")) > receipt.ARGUMENTS_MAX_BYTES


def _over_stored_limit(value) -> bool:
    """Whether one prepared snapshot exceeds the artifact storage bound."""
    return len(evidence.serialize(value)) > receipt.ARGUMENTS_MAX_BYTES


def _saved_details(details):
    """A non-empty JSON object, or None when this failure has no diagnostic."""
    if not isinstance(details, dict) or not details:
        return None
    return details


def _error_details(error):
    """Details a caught service error already made public, if any."""
    return _saved_details(getattr(error, "details", None))


def _conversation_id(carrier):
    """The carrier conversation id, when the record actually has one."""
    conversation = getattr(carrier, "conversation", None)
    if not isinstance(conversation, dict):
        return None
    identifier = conversation.get("conversationId")
    return identifier if isinstance(identifier, str) and identifier else None


def _conversation_tools(carrier, call) -> dict:
    """Why this name is outside the frozen conversation tool face."""
    details = {"constraint": "conversation-tools", "tool": call["name"],
               "callRef": call["callRef"]}
    identifier = _conversation_id(carrier)
    if identifier is not None:
        details["conversationId"] = identifier
    return details


def _material_read(carrier, producer) -> dict:
    """A source-read refusal naming the producer, never its body."""
    details = {"constraint": "material-read", "sourceTool": producer["name"],
               "sourceCallRef": producer["callRef"]}
    identifier = _conversation_id(carrier)
    if identifier is not None:
        details["conversationId"] = identifier
    return details


def _terminal_base(carrier, record, call, opened) -> dict:
    """The record a terminal is shaped from: tier-deferred, committed, or new.

    `open_dispatch` shapes this base for an ordinary call. `unsafe` has
    already committed it; `safe` commits the same base when the host callback
    is entered, and the terminal still overlays this copy. Every other path
    reads the committed record, or builds the base a refusal still needs when
    the call was never registered.
    """
    if opened is not None:
        return opened
    return carrier._calls.get(call["callRef"]) \
        or receipt.new_call(call, record, evidence.artifacts_dir(carrier))


def _reject(carrier, record, call, code, details=None, *, opened=None) -> None:
    """Commit one never-dispatched call as not-executed with its receipt."""
    receipt.commit_closed(
        carrier, _terminal_base(carrier, record, call, opened), "not-executed",
        code, details, call, record["turnId"])


def _fail(carrier, record, call, code, evidence_record=None, details=None,
          *, opened=None) -> None:
    """Commit one processed call that produced no usable result."""
    receipt.commit_closed(
        carrier, _terminal_base(carrier, record, call, opened), "failed",
        code, details, call, record["turnId"], evidence=evidence_record)


def _settle(carrier, record, call, definition, value, *, opened=None) -> None:
    """Shape the evidence, project the model view, and pair the receipt."""
    directory = evidence.artifacts_dir(carrier)
    dispatch.check_execution(carrier)
    try:
        # Serialize host containers before the final eligibility check so
        # their callbacks cannot cause an artifact write after revocation.
        value = json.loads(evidence.serialize(value))
        dispatch.check_execution(carrier)
        evidence_record = evidence.shape(value, directory)
    except ServiceError as error:
        _fail(carrier, record, call, error.code, details=_error_details(error),
              opened=opened)
        return
    try:
        content, continuation = model_projection.receipt_projection(
            evidence_record, definition, directory,
            qualify=getattr(carrier, "qualify", None),
            producer=model_projection.Producer(
                call["callRef"], lambda: _committed_session_id(carrier)))
        dispatch.check_execution(carrier)
    except ServiceError as error:
        _fail(carrier, record, call, error.code, evidence_record,
              _error_details(error), opened=opened)
        return
    base = carrier._calls[call["callRef"]] if opened is None else opened
    terminal = {**base, "status": "succeeded", "evidence": evidence_record}
    if continuation is not None:
        # The producer link of the omitted display suffix; it commits in the
        # same batch as the receipt that carries its `p1.` locator.
        terminal = {**terminal, "continuation": continuation}
    receipt.commit(carrier, terminal,
                   receipt.tool_value(record["turnId"], call, content, False))


def _committed_session_id(carrier) -> str:
    """The session id baked into a continuation locator.

    Read from the committed session record, not from memory, so the locator
    always names the session the journal actually holds. A journal without a
    usable id is damaged: a receipt that fits never asks for it.
    """
    records = getattr(receipt._root_session(carrier), "_journal", None)
    saved = records.records.get("session") if records is not None else None
    if not isinstance(saved, dict):
        raise ServiceError("corrupt-session", 503)
    identifier = saved.get("sessionId")
    if not isinstance(identifier, str) or not identifier:
        raise ServiceError("corrupt-session", 503)
    return identifier


def _session_of(carrier):
    """The conversation owner whose input records bound this carrier."""
    return getattr(carrier, "session", carrier)


class _ExternalGate(ServiceError):
    """Stop, close or deadline observed after signing and before tools/call."""


def _refuse_external(carrier, record) -> None:
    """Re-read eligibility after the signer and before the external call.

    Signing is a host callback. A stop, close or deadline that lands inside
    it is not permission to send, so the returned tools/call coroutine is
    closed and this error leaves instead.
    """
    session = _session_of(carrier)
    task = asyncio.current_task()
    if session._closing or (task is not None and task.cancelling()):
        raise asyncio.CancelledError
    if session._input_settled(record["requestId"]):
        raise _ExternalGate(session._settled_code(record["requestId"]))
    if expired(_parallel_deadline(carrier, record)):
        raise _ExternalGate("deadline")


def _dispatch_qualify(carrier, record, definition):
    """The qualify callback for one user execute.

    An attested MCP tool signs before it returns its tools/call coroutine.
    That callback needs the stop and deadline read again. Other tools keep
    the carrier's own qualify so a finished synchronous execute is not
    failed after its external work already happened.
    """
    qualify = getattr(carrier, "qualify", None)
    if not getattr(definition.execute, "signs_before_send", False):
        return qualify

    def gate(inner=qualify):
        _refuse_external(carrier, record)
        if inner is not None:
            inner()

    return gate


def _dispatch_allowed(carrier, record, call, *, opened=None) -> bool:
    """Re-read the input after the authorization returned, before dispatching.

    The stop decision is persisted by another task, so a call can cross its
    own authorization window with the decision already saved: the earlier
    calls of this batch awaited, the stop batch closed every unreceipted call
    of the turn, and the host still answers `True` because it was never asked
    about the stop. Nothing may reach the outside world afterwards, so an
    already-settled input leaves the call closed with its settling cause —
    never rewritten, never given a second receipt.
    """
    dispatch.check_execution(carrier)
    session = _session_of(carrier)
    if not session._input_settled(record["requestId"]):
        return True
    _reject(carrier, record, call, session._settled_code(record["requestId"]),
            opened=opened)
    return False


def _execute_submitter(carrier, request):
    """The submitter named by this batch's request, copied from its input.

    `request` is the object the round passed in. A missing argument, and
    every read, end or delegation call, stays without a submitter.
    """
    if not isinstance(request, dict):
        return None
    return dispatch.request_submitter(carrier, request)


def _authorize_or_reject(carrier, record, call, action, sources, prepared,
                         *, tool_name=None, denial=None, opened=None,
                         submitter=None) -> bool:
    """Authorize one prepared tool action; a denial keeps it not-executed.

    `denial` is the public constraint for a decided refusal. An unknown
    decision stays a bare authorization-unavailable and invents no details.
    `submitter` is attached only by an ordinary execute; read keeps its
    original access.
    """
    try:
        dispatch.authorize(carrier, action,
                           {"name": call["name"] if tool_name is None else tool_name,
                            "arguments": prepared}, sources,
                           submitter=submitter)
    except ServiceError as error:
        if error.code == "forbidden":
            _reject(carrier, record, call, "forbidden", denial, opened=opened)
            return False
        if error.code == "authorization-unavailable":
            _reject(carrier, record, call, "authorization-unavailable",
                    opened=opened)
        raise
    return True


def _path_calls(carrier) -> list:
    """Committed calls on the selected path, in message order, each once.

    The raw History ports validate sparse branch messages against the physical
    log. The call record must come from that same snapshot and be named by an
    actual assistant/tool message. A call declared in this batch is visible
    once its terminal has committed, which is how an earlier sibling is
    readable before the batch's later calls run. The carrier's physical
    `_messages` remains the append allocator, never the ownership view.
    """
    session = _session_of(carrier)
    view = session._history_snapshot()
    messages = session._history_messages(view, carrier.conversation["key"])
    found = []
    seen = set()
    for message in messages:
        if message["role"] == "assistant":
            calls = message.get("toolCalls", ())
        elif message["role"] == "tool":
            calls = (message,)
        else:
            continue
        for item in calls:
            ref = item["callRef"]
            if ref in seen:
                continue
            call = view.records.get("call:" + ref)
            if call is None and message["role"] == "assistant":
                # A declared call can be awaiting its first call record.
                continue
            if (not isinstance(call, dict) or call.get("callRef") != ref
                    or call.get("turnId") != message.get("turnId")
                    or call.get("name") != item.get("name")):
                raise ServiceError("corrupt-session", 503)
            call_sources(call)
            if "producerCallRef" in call:
                model_projection.parse_producer_call_ref(
                    call.get("producerCallRef"), ref, call.get("name"),
                    call.get("status"))
            seen.add(ref)
            found.append(call)
    return found


def conversation_refs(carrier) -> dict:
    """Original calls owning bare content addresses on this path.

    In message order the first producer wins if two calls expose the same
    content address. `p1.` locators are not resolved here: a duplicate
    producer locator is corruption, and `owned_refs` only exposes them so
    history recursion can see the same link.
    """
    owned = {}
    for call in _path_calls(carrier):
        for artifact_ref in evidence.owned_refs(call):
            if isinstance(artifact_ref, str) and artifact_ref.startswith("p1."):
                continue
            owned.setdefault(artifact_ref, call)
    return owned


def _continuation_owner(carrier, reference, reader):
    """The unique producer of one exact `p1.` locator, or None when absent.

    A string that merely starts with `p1.` but is not the locator shape is
    unaddressable. Every continuation on the path is checked: a malformed
    link, an evidence link that contradicts its artifact, or two calls
    publishing the same locator is `corrupt-session` before any host question
    or artifact read. The reader's own call is not a producer of itself.
    """
    if not isinstance(reference, str) or _P1_REF.fullmatch(reference) is None:
        return None
    owners = {}
    for call in _path_calls(carrier):
        if call.get("callRef") == reader:
            continue
        continuation = call.get("continuation")
        if continuation is None:
            continue
        if call.get("status") != "succeeded":
            raise ServiceError("corrupt-session", 503)
        model_projection.parse_continuation(continuation)
        if continuation["kind"] == "evidence":
            saved = call.get("evidence")
            if (not isinstance(saved, dict)
                    or saved.get("artifactRef") != continuation["digest"]
                    or saved.get("bytes") != continuation["bytes"]):
                raise ServiceError("corrupt-session", 503)
        locator = continuation["p1"]
        if locator in owners:
            raise ServiceError("corrupt-session", 503)
        owners[locator] = call
    return owners.get(reference)


def _still_running(carrier, call) -> bool:
    """Re-read this call after a host callback before any further decision.

    The authorize callback can re-enter and close the same call ref. A base
    captured before that callback must not decide a later read or a capacity
    check.
    """
    current = carrier._calls.get(call["callRef"])
    return isinstance(current, dict) and current.get("status") == "running"


def producer_prepared(carrier, producer):
    """Materialize the original resource only after the reader is allowed.

    A preparedRef can itself be the requested artifact. Reading its bytes
    before the operation grant would expose material even on a reader denial.
    """
    value = producer.get("prepared")
    if isinstance(value, dict) and set(value) == {"preparedRef", "bytes"}:
        try:
            return json.loads(evidence.read(evidence.artifacts_dir(carrier),
                                            value["preparedRef"]))
        except (ValueError, UnicodeDecodeError):
            raise ServiceError("corrupt-session", 503) from None
    return value


def _producer_sources(session, producer) -> list:
    """The producer's material sources: its dispatch fact, else its declaration.

    The saved set is what the original read was authorized with. Only a
    record written before that field existed falls back to the current tool
    declaration, so a later tool-face refresh cannot narrow an old producer.
    """
    frozen = call_sources(producer)
    return list(frozen) if frozen is not None else session._sources_for(producer)


def _host_entry(carrier, record, call, prepared, sources, host):
    """Persist the dispatch fact as the host callback is entered.

    Stop and qualification checks run before this wrapper, so a `safe` call
    that never reaches it still has no fact. `open_running` is idempotent:
    `unsafe` already committed this record and is not appended again. After
    this write, a crash, cancel, stop or deadline leaves a dispatched call
    whose prepared snapshot and sources stay with it.
    """
    def entered(context):
        receipt.open_running(carrier, call, record, prepared, sources=sources)
        return host(context)

    return entered


def _frozen_call_material(catalog_skills, definition) -> list:
    """Declared tool sources plus the skill catalog this answer already disclosed."""
    merged = list(definition.sources)
    if isinstance(catalog_skills, list):
        for source in catalog_skills:
            if (isinstance(source, str) and source
                    and source not in merged):
                merged.append(source)
    return merged


async def _run_user_call(carrier, record, call, definition, *,
                         submitter_request=None, catalog_skills=None) -> None:
    """One host tool call: fix arguments, authorize, dispatch, settle."""
    try:
        prepared = arguments.prepare(call["arguments"], definition.parameters,
                                     definition.parse)
    except ServiceError as error:
        _fail(carrier, record, call, error.code, details=_error_details(error))
        return
    dispatch.check_execution(carrier)
    if _over_stored_limit(prepared):
        _reject(carrier, record, call, "tool-arguments-too-large")
        return
    sources = _frozen_call_material(catalog_skills, definition)
    # `unsafe` is committed running before authorization. `safe` returns the
    # same base with no journal write; that write happens as the host
    # callback is entered, not with the terminal.
    opened = receipt.open_dispatch(carrier, call, record, prepared,
                                   sources=sources,
                                   replay=definition.replay)
    submitter = _execute_submitter(carrier, submitter_request)
    if not _authorize_or_reject(carrier, record, call, "execute", sources,
                                prepared, opened=opened, submitter=submitter):
        return
    if not _dispatch_allowed(carrier, record, call, opened=opened):
        return
    try:
        context = dispatch.tool_context(carrier, record, call, prepared,
                                        submitter=submitter)
        dispatch.check_execution(carrier)
        # The fact lands inside the host callback, after this stop check and
        # before the host body: the crash cut at `dispatch.execute`'s entry
        # still sees no `safe` record.
        host = SimpleNamespace(execute=_host_entry(
            carrier, record, call, prepared, sources,
            definition.execute))
        with carrier._track_tool(call["callRef"]):
            value = await dispatch.execute(
                host, context, qualify=_dispatch_qualify(
                    carrier, record, definition))
    except _ExternalGate as error:
        _fail(carrier, record, call, error.code, details=_error_details(error),
              opened=opened)
        # A passed deadline has not settled the input yet. Leave it to the
        # round so the turn stops instead of starting another model call.
        if error.code == "deadline":
            raise
        return
    except ServiceError as error:
        _fail(carrier, record, call, error.code, details=_error_details(error),
              opened=opened)
        return
    except Exception:
        _fail(carrier, record, call, "tool-failed", opened=opened)
        return
    _settle(carrier, record, call, definition, value, opened=opened)


def _answer_of(response, answer):
    """The frozen answer a system recall call is bound to, when it declares one."""
    if not isinstance(answer, dict) or not isinstance(response, dict):
        return None
    ref = response.get("responseRef")
    if not isinstance(ref, str) or not ref:
        return None
    if not declares_system_recall(answer.get("tools")):
        return None
    return ref, answer


def _answer_for_search(answer):
    """The frozen answer a system search call reads its ceiling from.

    A historical business tool of the same name never reaches here: only a
    frozen declaration deep-equal to the system schema is the directory.
    """
    if not isinstance(answer, dict) or not discovery.declares_system_search(
            answer.get("tools")):
        return None
    return answer


def _commit_recall(carrier, record, call, page, content,
                   recall_request_ref=None) -> None:
    """Pair one successful recall receipt without projecting or truncating it."""
    if len(content.encode("utf-8")) > RECALL_RECEIPT_BYTES:
        _fail(carrier, record, call, "context-budget")
        return
    dispatch.check_execution(carrier)
    if not _still_running(carrier, call):
        return
    base = carrier._calls[call["callRef"]]
    terminal = {**base, "status": "succeeded", "evidence": {"value": page}}
    if recall_request_ref is not None:
        terminal["recallRequestRef"] = recall_request_ref
    receipt.commit(carrier, terminal,
                   receipt.tool_value(record["turnId"], call, content, False))


def _commit_read_page(carrier, record, call, page, content, producer_ref) -> None:
    """Pair one successful page without projecting, truncating, or linking it.

    The encoded JSON is already the final tool content. Evidence stays the
    inline page object, and the call records the producer it actually read.
    The call id is read again after qualification: a callback that already
    closed it is left alone.
    """
    dispatch.check_execution(carrier)
    if not _still_running(carrier, call):
        return
    base = carrier._calls[call["callRef"]]
    terminal = {**base, "status": "succeeded", "evidence": {"value": page},
                "producerCallRef": producer_ref}
    receipt.commit(carrier, terminal,
                   receipt.tool_value(record["turnId"], call, content, False))


async def _run_recall(carrier, record, call, answer) -> None:
    """Run one system recall call against the frozen answer that declared it.

    A historical business tool of the same name never reaches here. Argument
    and page failures stay paired receipts so the model can continue.
    A known denial fails the input; an unknown decision blocks it. Neither
    path returns a partial page.
    """
    from ...session.recall import run_recall

    try:
        prepared = json.loads(call["arguments"])
    except (ValueError, TypeError):
        _fail(carrier, record, call, "invalid-arguments")
        return
    if not isinstance(prepared, dict):
        _fail(carrier, record, call, "invalid-arguments")
        return
    dispatch.check_execution(carrier)
    receipt.open_running(carrier, call, record, prepared, sources=[])
    if not _authorize_or_reject(carrier, record, call, "execute", [], prepared):
        return
    if not _dispatch_allowed(carrier, record, call):
        return
    request_ref, request = answer
    try:
        with carrier._track_tool(call["callRef"]):
            content, recall_ref = await run_recall(
                carrier, record, call, prepared, request_ref, request)
            page = json.loads(content)
    except ServiceError as error:
        if error.code == "corrupt-session":
            raise
        _fail(carrier, record, call, error.code, details=_error_details(error))
        if error.code in ("forbidden", "authorization-unavailable", "deadline",
                          "cancelled", "implementation-incompatible",
                          "model-call-limit", "model-limit"):
            raise
        return
    except Exception:
        _fail(carrier, record, call, "tool-failed")
        return
    _commit_recall(carrier, record, call, page, content, recall_ref)


async def _run_search(carrier, record, call, registry, answer, request_ref) -> None:
    """Run one system search call against the frozen answer that declared it.

    A historical business tool of the same name never reaches here. Invalid
    arguments and a denied operation stay paired refusals; an unavailable
    decision blocks the whole turn. Neither path returns a partial receipt.
    """
    try:
        prepared = arguments.prepare(
            call["arguments"], discovery.SEARCH_SPEC["parameters"],
            discovery.parse_query)
    except ServiceError as error:
        _fail(carrier, record, call, error.code, details=_error_details(error))
        return
    dispatch.check_execution(carrier)
    receipt.open_running(carrier, call, record, prepared, sources=[])
    if not _authorize_or_reject(carrier, record, call, "read", [], prepared,
                                tool_name=discovery.SEARCH_SPEC["name"]):
        return
    if not _dispatch_allowed(carrier, record, call):
        return
    try:
        with carrier._track_tool(call["callRef"]):
            content, sources = discovery.search_call(
                carrier, prepared, (), answer, registry)
    except ServiceError as error:
        if error.code == "authorization-unavailable":
            _fail(carrier, record, call, error.code,
                  details=_error_details(error))
            raise
        _fail(carrier, record, call, error.code, details=_error_details(error))
        return
    except Exception:
        _fail(carrier, record, call, "tool-failed")
        return
    _commit_search(carrier, record, call, content, sources, registry,
                   request_ref)


def _commit_search(carrier, record, call, content, sources, registry,
                   request_ref) -> None:
    """Pair one successful search receipt without projecting or truncating it.

    The JSON is already complete and at most 2048 bytes. The call keeps the
    delivered entries' read sources, so a later loss refuses the whole
    delivery; this write does not shrink a closed hit into an empty search.
    """
    if len(content.encode("utf-8")) > discovery.SEARCH_RECEIPT_BYTES:
        raise ServiceError("internal-error", 500)
    page = json.loads(content)
    dispatch.check_execution(carrier)
    if not _still_running(carrier, call):
        return
    base = carrier._calls[call["callRef"]]
    # The fingerprint is the snapshot this search just read. A missing ref
    # is an internal wiring fault, not an empty directory.
    if not isinstance(request_ref, str) or not request_ref:
        raise ServiceError("internal-error", 500)
    found = discovery.search_discovery(request_ref, content, registry)
    terminal = {**base, "status": "succeeded", "evidence": {"value": page},
                "sources": list(sources), "discovery": found}
    receipt.commit(carrier, terminal,
                   receipt.tool_value(record["turnId"], call, content, False))


def _disclosure_of(answer):
    """The frozen skill disclosure of one answer, or None."""
    if not isinstance(answer, dict):
        return None
    disclosure = answer.get("skillDisclosure")
    return disclosure if isinstance(disclosure, dict) else None


def _skill_barrier(call, answer) -> bool:
    """System skill calls are serial barriers. A namesake business tool is
    not.

    The frozen disclosure decides which of the two names this answer may
    address: search only in search mode with the frozen schema, load only
    when the answer listed the catalog or froze delivered hits. A guessed
    load in a first search answer stays an ordinary unknown tool.
    """
    disclosure = _disclosure_of(answer)
    if disclosure is None:
        return False
    name = call.get("name")
    loadable = disclosure.get("loadable")
    if name == skill_tools.SEARCH_SKILLS_SPEC["name"]:
        return (disclosure.get("mode") == "search"
                and skill_tools.declares_skill_search(answer.get("tools")))
    if name == skill_tools.LOAD_SKILL_SPEC["name"]:
        wants = (disclosure.get("mode") == "list"
                or (isinstance(loadable, list) and bool(loadable)))
        return wants and skill_tools.declares_skill_load(answer.get("tools"))
    return False


def _skill_read(carrier, skill_id):
    """Current `read` of one skill source: True, False, or None. The access
    names the source only; the executing identity is the frozen call, and
    its own operation read happened before this."""
    return source_read(_session_of(carrier), ["skill:" + skill_id])


def _skill_body_of(carrier):
    """One id's snapshot body, read from disk like every session open.

    The load does not trust a cached copy and does not scan the deployment
    directory; a snapshot missing a frozen id is session damage.
    """
    # 局部 import 断开 tool.batch ↔ session(其会话驱动复用本模块)的环。
    from ...session.skills import load_snapshot

    def body_of(skill_id):
        session = receipt._root_session(carrier)
        return load_snapshot(session._journal.path)["bodies"].get(skill_id)
    return body_of


async def _run_skill_search(carrier, record, call, answer) -> None:
    """Run one system skill search against the answer's frozen disclosure.

    A historical business tool of the same name never reaches here. Invalid
    arguments, a denial and a budget that cannot hold one whole item stay
    paired refusals; an unavailable decision blocks the whole turn. Neither
    path returns a partial delivery.
    """
    disclosure = _disclosure_of(answer)
    if disclosure is None or disclosure.get("mode") != "search":
        raise ServiceError("internal-error", 500)
    try:
        prepared = arguments.prepare(
            call["arguments"], skill_tools.SEARCH_SKILLS_SPEC["parameters"],
            skill_tools.parse_query)
    except ServiceError as error:
        _fail(carrier, record, call, error.code, details=_error_details(error))
        return
    dispatch.check_execution(carrier)
    receipt.open_running(carrier, call, record, prepared, sources=[])
    if not _authorize_or_reject(carrier, record, call, "read", [], prepared,
                                tool_name=skill_tools.SEARCH_SKILLS_SPEC["name"]):
        return
    if not _dispatch_allowed(carrier, record, call):
        return
    try:
        with carrier._track_tool(call["callRef"]):
            outcome = skill_tools.skill_search(
                disclosure, prepared,
                lambda skill_id: _skill_read(carrier, skill_id))
    except ServiceError as error:
        if error.code == "authorization-unavailable":
            _fail(carrier, record, call, error.code,
                  details=_error_details(error))
            raise
        _fail(carrier, record, call, error.code, details=_error_details(error))
        return
    except Exception:
        _fail(carrier, record, call, "tool-failed")
        return
    _commit_skill_search(carrier, record, call, outcome)


async def _run_skill_load(carrier, record, call, answer) -> None:
    """Load one frozen skill id from the session snapshot.

    A guess, a path, a glob or an expired hit is `invalid-arguments` and
    reveals nothing about existence. A receipt at the byte cap succeeds;
    one byte over is `skill-too-large`, and the refusal itself carries the
    readable source it disclosed, with no body, attachment or continuation.
    """
    disclosure = _disclosure_of(answer)
    if disclosure is None:
        raise ServiceError("internal-error", 500)
    try:
        prepared = arguments.prepare(
            call["arguments"], skill_tools.LOAD_SKILL_SPEC["parameters"],
            skill_tools.parse_load)
    except ServiceError as error:
        _fail(carrier, record, call, error.code, details=_error_details(error))
        return
    dispatch.check_execution(carrier)
    receipt.open_running(carrier, call, record, prepared, sources=[])
    if not _authorize_or_reject(carrier, record, call, "read", [], prepared,
                                tool_name=skill_tools.LOAD_SKILL_SPEC["name"]):
        return
    if not _dispatch_allowed(carrier, record, call):
        return
    try:
        with carrier._track_tool(call["callRef"]):
            outcome = skill_tools.skill_load(
                disclosure, prepared, _skill_body_of(carrier),
                lambda skill_id: _skill_read(carrier, skill_id))
    except ServiceError as error:
        if error.code == "authorization-unavailable":
            _fail(carrier, record, call, error.code,
                  details=_error_details(error))
            raise
        if error.code == "skill-too-large":
            # The refusal disclosed one readable id: it stays a source of
            # the failed receipt, never an unowned error text.
            sources = (["skill:" + prepared["id"]]
                       if isinstance(prepared, dict)
                       and isinstance(prepared.get("id"), str) else [])
            base = carrier._calls.get(call["callRef"])
            opened = ({**base, "sources": sources}
                      if sources and isinstance(base, dict) else None)
            _fail(carrier, record, call, error.code, opened=opened)
            return
        _fail(carrier, record, call, error.code, details=_error_details(error))
        return
    except Exception:
        _fail(carrier, record, call, "tool-failed")
        return
    _commit_skill_load(carrier, record, call, outcome)


def _commit_skill_search(carrier, record, call, outcome) -> None:
    """Pair one successful skill search without projecting or truncating it.

    The JSON is already bounded by the receipt fit check. `skillHits` is the
    ordered delivery the next answer may load from; the sources join the
    record, so a later loss refuses the whole delivery and never shrinks a
    closed hit into an empty search.
    """
    content = outcome["content"]
    if len(content.encode("utf-8")) > model_projection.PROJECTION_LIMIT:
        raise ServiceError("internal-error", 500)
    try:
        value = json.loads(content)
    except (ValueError, TypeError):
        raise ServiceError("internal-error", 500) from None
    dispatch.check_execution(carrier)
    if not _still_running(carrier, call):
        return
    base = carrier._calls[call["callRef"]]
    terminal = {**base, "status": "succeeded", "evidence": {"value": value},
                "sources": list(outcome["sources"]),
                "skillHits": outcome["hits"]}
    receipt.commit(carrier, terminal,
                   receipt.tool_value(record["turnId"], call, content, False))


def _commit_skill_load(carrier, record, call, outcome) -> None:
    """Pair one successful exact load: the whole snapshot body is the
    receipt, and only that receipt ever delivers the text once."""
    content = outcome["content"]
    if len(content.encode("utf-8")) > model_projection.PROJECTION_LIMIT:
        raise ServiceError("internal-error", 500)
    try:
        value = json.loads(content)
    except (ValueError, TypeError):
        raise ServiceError("internal-error", 500) from None
    dispatch.check_execution(carrier)
    if not _still_running(carrier, call):
        return
    base = carrier._calls[call["callRef"]]
    terminal = {**base, "status": "succeeded", "evidence": {"value": value},
                "sources": list(outcome["sources"])}
    receipt.commit(carrier, terminal,
                   receipt.tool_value(record["turnId"], call, content, False))


async def _run_read_artifact(carrier, record, call) -> None:
    """Read only owned branch evidence after operation and resource grants.

    A `p1.` locator resolves by the committed `continuation.p1` on this path,
    including an earlier call of this batch. A bare digest keeps the earliest
    content-address owner. Neither lookup asks the host or opens an artifact.
    The reader operation is then authorized with its own prepared arguments
    and only that producer's sources. Only after it allows, and only while
    this call is still running, may a referenced producer snapshot be
    materialized for the second, original-resource authorization.
    """
    try:
        prepared = arguments.prepare(call["arguments"],
                                     read_artifact.SPEC["parameters"])
    except ServiceError as error:
        _fail(carrier, record, call, error.code, details=_error_details(error))
        return
    dispatch.check_execution(carrier)
    if _over_stored_limit(prepared):
        _reject(carrier, record, call, "tool-arguments-too-large")
        return
    reference = prepared["artifactRef"]
    owned = None
    continuation = None
    if isinstance(reference, str) and reference.startswith("p1."):
        producer = _continuation_owner(carrier, reference, call["callRef"])
        from ..conversation.delegation import lineage
        session = _session_of(carrier)
        view = session._history_snapshot()
        messages = session._history_messages(view, carrier.conversation["key"])
        received = lineage.handoff_owner(view.records, messages, carrier.conversation["conversationId"],
                                         record["turnId"], reference)
        if received is not None:
            if producer is not None and producer["callRef"] != received[1]["callRef"]:
                raise lineage.corrupt()
            producer = received[1]
        if producer is not None:
            continuation = producer.get("continuation")
    else:
        owned = conversation_refs(carrier)
        producer = owned.get(reference)
    sources = ([] if producer is None
               else _producer_sources(_session_of(carrier), producer))
    receipt.open_running(carrier, call, record, prepared, sources=sources)
    if producer is None:
        _fail(carrier, record, call, "artifact-not-found")
        return
    if (isinstance(reference, str) and reference.startswith("p1.")
            and continuation is None):
        raise ServiceError("corrupt-session", 503)
    source = _material_read(carrier, producer)
    if not _authorize_or_reject(carrier, record, call, "read", sources, prepared,
                                denial=source):
        return
    if not _still_running(carrier, call):
        return
    try:
        original_prepared = producer_prepared(carrier, producer)
    except ServiceError as error:
        _fail(carrier, record, call, error.code, details=_error_details(error))
        return
    if not _authorize_or_reject(carrier, record, call, "read", sources,
                                original_prepared, tool_name=producer["name"],
                                denial=source):
        return
    if not _dispatch_allowed(carrier, record, call) or not _still_running(
            carrier, call):
        return
    try:
        with carrier._track_tool(call["callRef"]):
            page = await read_artifact.run(
                carrier, prepared, owned, continuation=continuation)
            content = json.dumps(page, ensure_ascii=False, allow_nan=False)
    except ServiceError as error:
        if error.code == "corrupt-session":
            raise
        _fail(carrier, record, call, error.code, details=_error_details(error))
        return
    except Exception:
        _fail(carrier, record, call, "tool-failed")
        return
    _commit_read_page(carrier, record, call, page, content, producer["callRef"])


async def _run_end(carrier, record, call, complete) -> bool:
    """One standalone end call: validate, then complete through the owner.

    `complete(output, extra)` returns whether the carrier's loop continues:
    an accepted internal message may defer the completion so the next round
    judges it, keeping the end receipt paired either way. The validated
    arguments become the call's evidence, so the structured candidate stays
    readable as a tool fact after completion.
    """
    try:
        prepared = arguments.prepare(call["arguments"], carrier.end_parameters)
        output = end.output(prepared)
    except ServiceError as error:
        _fail(carrier, record, call, error.code, details=_error_details(error))
        return True
    dispatch.check_execution(carrier)
    if _over_stored_limit(prepared):
        _reject(carrier, record, call, "tool-arguments-too-large")
        return True
    receipt.open_running(carrier, call, record, prepared)
    if not _authorize_or_reject(carrier, record, call, "execute", [], prepared):
        return True
    if not _dispatch_allowed(carrier, record, call):
        return True
    with carrier._track_tool(call["callRef"]):
        directory = evidence.artifacts_dir(carrier)
        referenced = receipt.reference_prepared(prepared, directory)
        extra = end.extra_changes(carrier, record, call, referenced,
                                  evidence.shape(output, directory))
        return await complete(output, extra)


def _close_unentered(task, result) -> None:
    """Close a signed call cancelled before its worker took a step.

    The done callback still runs when the task never entered, so the
    tools/call coroutine is not left for the runtime to warn about.
    """
    if not task.cancelled() or not inspect.iscoroutine(result):
        return
    if result.cr_frame is not None and not result.cr_running:
        result.close()


async def _await_host_result(result, active, *, before_await=None):
    """A group worker owns local liveness until the host wait really exits.

    `before_await` runs on the worker, after it is scheduled and before the
    first await. A sibling signer or another task can settle the input in
    that gap; only a signed call passes a gate.
    """
    try:
        if before_await is not None:
            try:
                before_await()
            except BaseException:
                if inspect.iscoroutine(result):
                    result.close()
                raise
        return ("succeeded", await result)
    except ServiceError as error:
        return ("failed", error.code, error.details)
    except Exception:
        return ("failed", "tool-failed", None)
    finally:
        active.close()


def _consume_task(task) -> None:
    """Observe abandoned task failures after a bounded driver cancellation."""
    if not task.cancelled():
        task.exception()


def _parallel_deadline(carrier, record):
    """Keep the owner deadline and any tighter boundary supplied by the caller."""
    owner = _session_of(carrier)._inputs[record["requestId"]]
    deadlines = [value for value in (owner.get("deadlineAt"),
                                    record.get("deadlineAt"))
                 if value is not None]
    return min(deadlines, key=parse) if deadlines else None


def _parallel_active(carrier, record) -> bool:
    """The original driver still owns stop, closing and the input deadline."""
    session = _session_of(carrier)
    task = asyncio.current_task()
    if session._closing or (task is not None and task.cancelling()):
        raise asyncio.CancelledError
    if session._input_settled(record["requestId"]):
        return False
    deadline_expired = expired(_parallel_deadline(carrier, record))
    dispatch.check_execution(carrier)
    if deadline_expired:
        raise ServiceError("deadline")
    return True


def _group_plan(carrier, record, calls, face, *, submitter_request=None,
                catalog_skills=None):
    """Validate and authorize each position before any group external action."""
    ready = []
    outcomes = {}
    for call in calls:
        if not _parallel_active(carrier, record):
            return ready, outcomes, False, False
        ref = call["callRef"]
        if _oversized(call):
            outcomes[ref] = ("not-executed", "tool-arguments-too-large", None, None)
            continue
        definition = next((tool for tool in face
                           if tool.name == call["name"]), None)
        if definition is None:
            outcomes[ref] = ("not-executed", "tool-not-allowed", None,
                             _conversation_tools(carrier, call))
            continue
        try:
            prepared = arguments.prepare(call["arguments"], definition.parameters,
                                         definition.parse)
        except ServiceError as error:
            outcomes[ref] = ("failed", error.code, None, _error_details(error))
            continue
        dispatch.check_execution(carrier)
        if _over_stored_limit(prepared):
            outcomes[ref] = ("not-executed", "tool-arguments-too-large", None, None)
            continue
        sources = _frozen_call_material(catalog_skills, definition)
        try:
            dispatch.authorize(carrier, "execute",
                               {"name": call["name"], "arguments": prepared},
                               sources,
                               submitter=_execute_submitter(
                                   carrier, submitter_request))
        except ServiceError as error:
            if error.code == "forbidden":
                outcomes[ref] = ("not-executed", "forbidden", prepared, None)
                continue
            if error.code == "authorization-unavailable":
                outcomes[ref] = ("not-executed", error.code, prepared, None)
                return ready, outcomes, True, True
            raise
        ready.append((call, definition, prepared, sources))
        outcomes[ref] = ("not-executed", "authorization-unavailable", prepared, None)
    return ready, outcomes, False, True


async def _run_parallel_group(carrier, record, calls, remainder, face, *,
                              submitter_request=None,
                              catalog_skills=None) -> bool:
    """Commit possible dispatches together, then pair every result in order."""
    ready, outcomes, unknown, active = _group_plan(
        carrier, record, calls, face, submitter_request=submitter_request,
        catalog_skills=catalog_skills)
    if not active:
        return False
    if unknown:
        if _parallel_active(carrier, record):
            receipt.close_undispatched(carrier, record, remainder, outcomes)
            raise ServiceError("authorization-unavailable")
        return False
    if not _parallel_active(carrier, record):
        return False
    if not receipt.commit_dispatch_group(carrier, record, ready):
        return False
    by_ref = {call["callRef"]: (definition, prepared)
              for call, definition, prepared, _sources in ready}
    results = {}
    waiting = {}
    try:
        for call in calls:
            if call["callRef"] not in by_ref:
                continue
            if not _parallel_active(carrier, record):
                return False
            definition, prepared = by_ref[call["callRef"]]
            context = dispatch.tool_context(
                carrier, record, call, prepared,
                submitter=_execute_submitter(carrier, submitter_request))
            with ExitStack() as active:
                active.enter_context(carrier._track_tool(call["callRef"]))
                try:
                    value = definition.execute(context)
                    try:
                        if getattr(definition.execute, "signs_before_send",
                                   False):
                            _refuse_external(carrier, record)
                        dispatch.check_execution(carrier)
                    except BaseException:
                        if inspect.iscoroutine(value):
                            value.close()
                        raise
                    if inspect.isawaitable(value):
                        held = active.pop_all()
                        before_await = None
                        if getattr(definition.execute, "signs_before_send",
                                   False):
                            before_await = lambda: _refuse_external(
                                carrier, record)
                        task = asyncio.create_task(_await_host_result(
                            value, held, before_await=before_await))
                        # A task cancelled before its first step never enters
                        # the worker's finally. Closing the stack is idempotent.
                        task.add_done_callback(lambda _task, held=held: held.close())
                        if before_await is not None:
                            task.add_done_callback(
                                lambda _task, value=value: _close_unentered(
                                    _task, value))
                        task.add_done_callback(_consume_task)
                        waiting[call["callRef"]] = task
                    else:
                        results[call["callRef"]] = ("succeeded", value)
                except _ExternalGate as error:
                    if error.code == "deadline":
                        raise
                    results[call["callRef"]] = (
                        "failed", error.code, error.details)
                except ServiceError as error:
                    results[call["callRef"]] = ("failed", error.code, error.details)
                except Exception:
                    results[call["callRef"]] = ("failed", "tool-failed", None)
        if waiting:
            deadline = _parallel_deadline(carrier, record)
            timeout = None if deadline is None else max(0.0, seconds_until(deadline))
            _done, pending = await asyncio.wait(waiting.values(), timeout=timeout)
            if pending:
                raise ServiceError("deadline")
        if not _parallel_active(carrier, record):
            return False
        for call in calls:
            if not _parallel_active(carrier, record):
                return False
            ref = call["callRef"]
            if ref not in by_ref:
                receipt.close_undispatched(carrier, record, [call], outcomes)
                continue
            result = waiting[ref].result() if ref in waiting else results[ref]
            if result[0] == "failed":
                _fail(carrier, record, call, result[1], details=_saved_details(result[2]))
            else:
                _settle(carrier, record, call, by_ref[ref][0], result[1])
        return True
    finally:
        # Give cooperative workers a cancellation turn without waiting on a
        # handler that swallowed it. The original Session driver still owns
        # the stop/close bound; abandoned workers can only return local values.
        pending = [task for task in waiting.values() if not task.done()]
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.wait(pending, timeout=0)


def _recall_barrier(call, answer) -> bool:
    """System recall is a serial barrier. A namesake business tool is not."""
    return call.get("name") == "recall" and answer is not None


def _search_barrier(call, answer) -> bool:
    """System search is a serial barrier. A namesake business tool is not."""
    return (call.get("name") == discovery.SEARCH_SPEC["name"]
            and answer is not None)


def _published_registry(carrier, face) -> dict:
    """The registry snapshot a search reads, not the dispatch face.

    Deferred names stay unpublished on the request until a later answer
    admits them, but the directory still has to see those registered
    objects. The dispatch face is a different list.
    """
    tools = getattr(carrier, "tools", None)
    if not tools:
        tools = face
    return {tool.name: tool for tool in tools or ()}


def _request_ref_of(response):
    """The frozen answer ref an adopted round handed to this batch."""
    if not isinstance(response, dict):
        return None
    ref = response.get("responseRef")
    return ref if isinstance(ref, str) and ref else None


def _dispatch_face(captured, registry, answer, request_ref):
    """Ordinary tools this frozen answer may execute.

    A request that did not hide or admit anything keeps the captured face,
    including a historical business tool of the directory's name.
    """
    if not isinstance(answer, dict):
        return captured
    if not answer.get("discoverableTools") and not answer.get("admittedTools"):
        return captured
    return discovery.deferred_dispatch_face(
        captured, registry, answer, request_ref)


async def _run_parallel_batch(carrier, record, calls, face, *,
                              submitter_request=None, answer=None,
                              search=None, skill=None, catalog_skills=None,
                              registry=None, request_ref=None) -> bool:
    """Groups are fixed declaration positions; system calls are barriers."""
    from ..conversation.delegation import SYSTEM_TOOLS, run_tool

    width = carrier.channel.limits.get("maxConcurrentTools", 1)
    offset = 0
    while offset < len(calls):
        if not _parallel_active(carrier, record):
            return False
        call = calls[offset]
        blocked = (call["name"] == "read_artifact" or call["name"] in SYSTEM_TOOLS
                   or _recall_barrier(call, answer)
                   or _search_barrier(call, search)
                   or _skill_barrier(call, skill))
        if blocked:
            if _oversized(call):
                _reject(carrier, record, call, "tool-arguments-too-large")
            elif call["name"] == "read_artifact":
                await _run_read_artifact(carrier, record, call)
            elif _recall_barrier(call, answer):
                await _run_recall(carrier, record, call, answer)
            elif _search_barrier(call, search):
                await _run_search(carrier, record, call, registry, search,
                                  request_ref)
            elif _skill_barrier(call, skill):
                if call["name"] == skill_tools.SEARCH_SKILLS_SPEC["name"]:
                    await _run_skill_search(carrier, record, call, skill)
                else:
                    await _run_skill_load(carrier, record, call, skill)
            else:
                if not _dispatch_allowed(carrier, record, call):
                    return False
                await run_tool(carrier, record, call)
            offset += 1
            continue
        end_index = offset
        while end_index < len(calls) and end_index - offset < width:
            name = calls[end_index]["name"]
            if (name == "read_artifact" or name in SYSTEM_TOOLS
                    or _recall_barrier(calls[end_index], answer)
                    or _search_barrier(calls[end_index], search)
                    or _skill_barrier(calls[end_index], skill)):
                break
            end_index += 1
        if not await _run_parallel_group(carrier, record,
                                         calls[offset:end_index], calls[offset:],
                                         face, submitter_request=submitter_request,
                                         catalog_skills=catalog_skills):
            return False
        offset = end_index
    return True


async def run_batch(carrier, record, calls, complete, *, response=None,
                    tools=None, submitter_request=None, answer=None) -> bool:
    """Execute one model tool-call batch; True continues the carrier's loop.

    The complete model declaration enters history first, retaining the body
    and explicit reference from `response` when its round adopted the result.
    The serial default keeps per-call preparation and dispatch; an explicit
    limit above one adds undispatched placeholders and fixed ordinary groups,
    with artifact
    and coordination system calls as individual barriers. `complete is None`
    means this batch has no end contract: a call named `end` is an ordinary
    tool that is not on the face. Only a contract computes the exclusive
    shortcut and its placeholder exception. Mixed with another call, that
    `end` rejects the whole batch as not-executed/invalid-batch; alone it
    completes through `complete(output, extra)`. Every terminal and
    its receipt commit together; the original owner closes unpaired calls
    on abnormal termination using their saved dispatch facts.

    `tools` is the user-tool face this batch dispatches against. It defaults
    to the carrier's own face; the main interactive turn passes the face its
    request specs froze with, so a mid-turn MCP refresh swaps the
    registration face for later turns without silently re-parameterizing a
    frozen request.

    `submitter_request` is the request this main batch was sent under. Only
    ordinary user tools read it, and serial and parallel reads are the same
    object. `answer` is that same frozen request when the round hands it
    over. System recall runs only when this object deep-equals the system
    schema; a historical business tool of the same name stays ordinary.
    System search binds the same way: the frozen answer's private
    `discoverableTools` list is the directory ceiling, and the search is a
    serial boundary of the batch. The system skill tools bind to that same
    answer's frozen `skillDisclosure`: search only in search mode, load only
    for a listed catalog or delivered hits, each a serial boundary of the
    batch.
    """
    captured = carrier.tools if tools is None else tools
    registry = _published_registry(carrier, captured)
    request_ref = _request_ref_of(response)
    face = _dispatch_face(captured, registry, answer, request_ref)
    bound = _answer_of(response, answer)
    searched = _answer_for_search(answer)
    disclosed = answer if _disclosure_of(answer) is not None else None
    catalog_skills = (answer.get("catalogSkills")
                      if isinstance(answer, dict) else None)
    turn_id = record["turnId"]
    dispatch.check_execution(carrier)
    decision = admit_tool_batch(carrier, record, calls)
    if decision == "settled":
        return False
    if decision == "over":
        # The original calls and their unexecuted receipts are the quota
        # facts. Nothing in the batch is prepared or dispatched.
        receipt.commit_assistant(carrier, turn_id, calls, None,
                                 response=response)
        for call in calls:
            _reject(carrier, record, call, TOOL_CODE)
        fail_tree(carrier, record, TOOL_CODE)
        return False
    if _over_limit(carrier, turn_id, calls):
        raise ServiceError("tool-limit")
    parallel = carrier.channel.limits.get("maxConcurrentTools", 1) > 1
    # Only an explicit completion contract treats `end` as exclusive.
    mixed_end = (complete is not None
                 and any(call["name"] == "end" for call in calls))
    # A shared quota has to reserve every new call ref before the first
    # await, or a sibling batch can pass the same remainder.
    reserve = tool_ceiling(carrier, record) is not None
    placeholder = (parallel and not mixed_end) or (
        reserve and not (mixed_end and len(calls) > 1))
    receipt.commit_assistant(carrier, turn_id, calls,
                             record if placeholder else None,
                             response=response)
    if mixed_end:
        if len(calls) > 1:
            for call in calls:
                _reject(carrier, record, call, "invalid-batch")
            return True
        call = calls[0]
        if _oversized(call):
            _reject(carrier, record, call, "tool-arguments-too-large")
            return True
        return await _run_end(carrier, record, call, complete)
    if parallel:
        return await _run_parallel_batch(carrier, record, calls, face,
                                         submitter_request=submitter_request,
                                         answer=bound, search=searched,
                                         skill=disclosed,
                                         catalog_skills=catalog_skills,
                                         registry=registry, request_ref=request_ref)
    for call in calls:
        if _oversized(call):
            _reject(carrier, record, call, "tool-arguments-too-large")
            continue
        if call["name"] == "read_artifact":
            await _run_read_artifact(carrier, record, call)
            continue
        if _recall_barrier(call, bound):
            await _run_recall(carrier, record, call, bound)
            continue
        if _search_barrier(call, searched):
            await _run_search(carrier, record, call, registry, searched,
                              request_ref)
            continue
        if _skill_barrier(call, disclosed):
            if call["name"] == skill_tools.SEARCH_SKILLS_SPEC["name"]:
                await _run_skill_search(carrier, record, call, disclosed)
            else:
                await _run_skill_load(carrier, record, call, disclosed)
            continue
        if call["name"].startswith("conversation_"):
            # 局部 import 断开 tool.batch ↔ delegation(其子对话循环复用本模块)的环。
            from ..conversation.delegation import run_tool
            # 委派调用会建立带驱动任务的 child:停止已落盘时必须先闭合为
            # not-executed,否则留下父输入已收束而 child 仍 working 的孤儿树,
            # 冷重放按 working 归属核对判 corrupt-session,会话再也恢复不了。
            if not _dispatch_allowed(carrier, record, call):
                continue
            await run_tool(carrier, record, call)
            continue
        definition = next((tool for tool in face
                           if tool.name == call["name"]), None)
        if definition is None:
            _reject(carrier, record, call, "tool-not-allowed",
                    _conversation_tools(carrier, call))
            continue
        await _run_user_call(carrier, record, call, definition,
                             submitter_request=submitter_request,
                             catalog_skills=catalog_skills)
    return True


def adopted_calls(result) -> list:
    """Adopt the model's tool calls, assigning each a fresh call reference."""
    calls = []
    for entry in result["toolCalls"]:
        call = None
        if isinstance(entry, dict):
            call = {"callRef": new_ref(), "id": entry.get("id"),
                    "name": entry.get("name"), "arguments": entry.get("arguments")}
        if call is None or any(not isinstance(call[key], str)
                               for key in ("id", "name", "arguments")):
            raise ServiceError("invalid-stream")
        calls.append(call)
    if not calls:
        raise ServiceError("invalid-stream")
    return calls
