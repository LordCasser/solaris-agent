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
from contextlib import ExitStack
from types import SimpleNamespace

from ...errors import ServiceError
from ...records import call_sources, checkpoint
from ...util.ids import new_ref
from ...util.time import expired, parse, seconds_until
from ..execution.tree_quota import (TOOL_CODE, admit_tool_batch, fail_tree,
                                   tool_ceiling)
from . import (arguments, dispatch, end, evidence, model_projection, read_artifact,
               receipt)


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
    error = receipt.failure(code, details=details)
    terminal = {**_terminal_base(carrier, record, call, opened),
                "status": "not-executed", "error": error}
    receipt.commit(carrier, terminal,
                   receipt.tool_value(record["turnId"], call,
                                      receipt.error_text(code, error.get("details")),
                                      True))


def _fail(carrier, record, call, code, evidence_record=None, details=None,
          *, opened=None) -> None:
    """Commit one processed call that produced no usable result."""
    error = receipt.failure(code, details=details)
    terminal = {**_terminal_base(carrier, record, call, opened),
                "status": "failed", "error": error}
    if evidence_record is not None:
        terminal["evidence"] = evidence_record
    receipt.commit(carrier, terminal,
                   receipt.tool_value(record["turnId"], call,
                                      receipt.error_text(code, error.get("details")),
                                      True))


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
        content = model_projection.project(
            evidence_record, definition, directory,
            qualify=getattr(carrier, "qualify", None))
        dispatch.check_execution(carrier)
    except ServiceError as error:
        _fail(carrier, record, call, error.code, evidence_record,
              _error_details(error), opened=opened)
        return
    base = carrier._calls[call["callRef"]] if opened is None else opened
    terminal = {**base, "status": "succeeded", "evidence": evidence_record}
    receipt.commit(carrier, terminal,
                   receipt.tool_value(record["turnId"], call, content, False))


def _session_of(carrier):
    """The conversation owner whose input records bound this carrier."""
    return getattr(carrier, "session", carrier)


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


def _authorize_or_reject(carrier, record, call, action, sources, prepared,
                         *, tool_name=None, denial=None, opened=None) -> bool:
    """Authorize one prepared tool action; a denial keeps it not-executed.

    `denial` is the public constraint for a decided refusal. An unknown
    decision stays a bare authorization-unavailable and invents no details.
    """
    try:
        dispatch.authorize(carrier, action,
                           {"name": call["name"] if tool_name is None else tool_name,
                            "arguments": prepared}, sources)
    except ServiceError as error:
        if error.code == "forbidden":
            _reject(carrier, record, call, "forbidden", denial, opened=opened)
            return False
        if error.code == "authorization-unavailable":
            _reject(carrier, record, call, "authorization-unavailable",
                    opened=opened)
        raise
    return True


def conversation_refs(carrier) -> dict:
    """Original calls owning refs in this path's selected conversation.

    The raw History ports validate sparse branch messages against the physical
    log. The call record must come from that same snapshot and be named by an
    actual assistant/tool message. In message order the first producer wins
    if two calls expose the same content address. The carrier's physical
    `_messages` remains the append allocator, never the ownership view.
    """
    session = _session_of(carrier)
    view = session._history_snapshot()
    messages = session._history_messages(view, carrier.conversation["key"])
    owned = {}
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
            seen.add(ref)
            for artifact_ref in evidence.owned_refs(call):
                owned.setdefault(artifact_ref, call)
    return owned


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


async def _run_user_call(carrier, record, call, definition) -> None:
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
    # `unsafe` is committed running before authorization. `safe` returns the
    # same base with no journal write; that write happens as the host
    # callback is entered, not with the terminal.
    opened = receipt.open_dispatch(carrier, call, record, prepared,
                                   sources=definition.sources,
                                   replay=definition.replay)
    if not _authorize_or_reject(carrier, record, call, "execute", definition.sources,
                                prepared, opened=opened):
        return
    if not _dispatch_allowed(carrier, record, call, opened=opened):
        return
    try:
        context = dispatch.tool_context(carrier, record, call, prepared)
        dispatch.check_execution(carrier)
        # The fact lands inside the host callback, after this stop check and
        # before the host body: the crash cut at `dispatch.execute`'s entry
        # still sees no `safe` record.
        host = SimpleNamespace(execute=_host_entry(
            carrier, record, call, prepared, definition.sources,
            definition.execute))
        with carrier._track_tool(call["callRef"]):
            value = await dispatch.execute(
                host, context, qualify=getattr(carrier, "qualify", None))
    except ServiceError as error:
        _fail(carrier, record, call, error.code, details=_error_details(error),
              opened=opened)
        return
    except Exception:
        _fail(carrier, record, call, "tool-failed", opened=opened)
        return
    _settle(carrier, record, call, definition, value, opened=opened)


async def _run_read_artifact(carrier, record, call) -> None:
    """Read only owned branch evidence after operation and resource grants.

    Ownership uses the selected original messages and call records, then the
    reader operation is authorized with its own prepared arguments and only
    that producer's sources. Only after it allows may a referenced producer
    snapshot be materialized for the second, original-resource authorization.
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
    owned = conversation_refs(carrier)
    producer = owned.get(prepared["artifactRef"])
    sources = ([] if producer is None
               else _producer_sources(_session_of(carrier), producer))
    receipt.open_running(carrier, call, record, prepared, sources=sources)
    if producer is None:
        _fail(carrier, record, call, "artifact-not-found")
        return
    source = _material_read(carrier, producer)
    if not _authorize_or_reject(carrier, record, call, "read", sources, prepared,
                                denial=source):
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
    if not _dispatch_allowed(carrier, record, call):
        return
    try:
        with carrier._track_tool(call["callRef"]):
            value = await read_artifact.run(carrier, prepared, owned)
    except ServiceError as error:
        _fail(carrier, record, call, error.code, details=_error_details(error))
        return
    except Exception:
        _fail(carrier, record, call, "tool-failed")
        return
    _settle(carrier, record, call, None, value)


def _end_check(carrier, record):
    """The carrier's final-output check bound to this input, when it has one."""
    bind = getattr(carrier, "_end_validate", None)
    return None if bind is None else bind(record)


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
        output = end.output(prepared, _end_check(carrier, record))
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


async def _await_host_result(result, active):
    """A group worker owns local liveness until the host wait really exits."""
    try:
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


def _group_plan(carrier, record, calls, face):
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
        try:
            dispatch.authorize(carrier, "execute",
                               {"name": call["name"], "arguments": prepared},
                               definition.sources)
        except ServiceError as error:
            if error.code == "forbidden":
                outcomes[ref] = ("not-executed", "forbidden", prepared, None)
                continue
            if error.code == "authorization-unavailable":
                outcomes[ref] = ("not-executed", error.code, prepared, None)
                return ready, outcomes, True, True
            raise
        ready.append((call, definition, prepared))
        outcomes[ref] = ("not-executed", "authorization-unavailable", prepared, None)
    return ready, outcomes, False, True


async def _run_parallel_group(carrier, record, calls, remainder, face) -> bool:
    """Commit possible dispatches together, then pair every result in order."""
    ready, outcomes, unknown, active = _group_plan(carrier, record, calls, face)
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
              for call, definition, prepared in ready}
    results = {}
    waiting = {}
    try:
        for call in calls:
            if call["callRef"] not in by_ref:
                continue
            if not _parallel_active(carrier, record):
                return False
            definition, prepared = by_ref[call["callRef"]]
            context = dispatch.tool_context(carrier, record, call, prepared)
            with ExitStack() as active:
                active.enter_context(carrier._track_tool(call["callRef"]))
                try:
                    value = definition.execute(context)
                    try:
                        dispatch.check_execution(carrier)
                    except BaseException:
                        if inspect.iscoroutine(value):
                            value.close()
                        raise
                    if inspect.isawaitable(value):
                        held = active.pop_all()
                        task = asyncio.create_task(_await_host_result(value, held))
                        # A task cancelled before its first step never enters
                        # the worker's finally. Closing the stack is idempotent.
                        task.add_done_callback(lambda _task, held=held: held.close())
                        task.add_done_callback(_consume_task)
                        waiting[call["callRef"]] = task
                    else:
                        results[call["callRef"]] = ("succeeded", value)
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


async def _run_parallel_batch(carrier, record, calls, face) -> bool:
    """Groups are fixed declaration positions; system calls are barriers."""
    from ..conversation.delegation import SYSTEM_TOOLS, run_tool

    width = carrier.channel.limits.get("maxConcurrentTools", 1)
    offset = 0
    while offset < len(calls):
        if not _parallel_active(carrier, record):
            return False
        call = calls[offset]
        if call["name"] == "read_artifact" or call["name"] in SYSTEM_TOOLS:
            if _oversized(call):
                _reject(carrier, record, call, "tool-arguments-too-large")
            elif call["name"] == "read_artifact":
                await _run_read_artifact(carrier, record, call)
            else:
                if not _dispatch_allowed(carrier, record, call):
                    return False
                await run_tool(carrier, record, call)
            offset += 1
            continue
        end_index = offset
        while end_index < len(calls) and end_index - offset < width:
            name = calls[end_index]["name"]
            if name == "read_artifact" or name in SYSTEM_TOOLS:
                break
            end_index += 1
        if not await _run_parallel_group(carrier, record,
                                         calls[offset:end_index], calls[offset:],
                                         face):
            return False
        offset = end_index
    return True


async def run_batch(carrier, record, calls, complete, *, response=None,
                    tools=None) -> bool:
    """Execute one model tool-call batch; True continues the carrier's loop.

    The complete model declaration enters history first, retaining the body
    and explicit reference from `response` when its round adopted the result.
    The serial default keeps per-call preparation and dispatch; an explicit
    limit above one adds undispatched placeholders and fixed ordinary groups,
    with artifact
    and coordination system calls as individual barriers. `end` is exclusive:
    mixed with another call the whole batch is not-executed/invalid-batch;
    alone it completes through `complete(output, extra)`. Every terminal and
    its receipt commit together; the original owner closes unpaired calls
    on abnormal termination using their saved dispatch facts.

    `tools` is the user-tool face this batch dispatches against. It defaults
    to the carrier's own face; the main interactive turn passes the face its
    request specs froze with, so a mid-turn MCP refresh swaps the
    registration face for later turns without silently re-parameterizing a
    frozen request.
    """
    face = carrier.tools if tools is None else tools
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
    mixed_end = any(call["name"] == "end" for call in calls)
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
        return await _run_parallel_batch(carrier, record, calls, face)
    for call in calls:
        if _oversized(call):
            _reject(carrier, record, call, "tool-arguments-too-large")
            continue
        if call["name"] == "read_artifact":
            await _run_read_artifact(carrier, record, call)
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
        await _run_user_call(carrier, record, call, definition)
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
