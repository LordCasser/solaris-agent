"""Tool batch semantics: end exclusivity, serial calls, and the call budget.

The batch chain runs against a conversation *carrier*: an object exposing
the journal, the conversation record, the message history, the call records,
and the authorization facts. The interactive `Session` is the carrier of the
main conversation; a workflow investigation provides its own isolated one.

Per call the chain is fixed: parse+schema first (the prepared snapshot is
persisted with the raw fact), then authorization sees exactly that prepared
value, then the input is re-read once more before dispatch — a stop decision
saved while an earlier call of this batch awaited its host leaves this call
closed as not-executed instead of running — and only then execution dispatches
the same value: what was authorized is what runs, and a parse failure stays
before authorization (未派发).
"""

from ...errors import ServiceError
from ...util.ids import new_ref
from . import (arguments, dispatch, end, evidence, model_projection, read_artifact,
               receipt)


def _over_limit(carrier, turn_id, calls) -> bool:
    """Whether this batch would exceed the carrier's declared maxToolCalls."""
    limit = carrier.channel.limits.get("maxToolCalls")
    if limit is None:
        return False
    used = sum(1 for call in carrier._calls.values() if call.get("turnId") == turn_id)
    return used + len(calls) > limit


def _oversized(call) -> bool:
    """Whether one raw argument string exceeds the pre-dispatch bound."""
    raw = call.get("arguments")
    return isinstance(raw, str) and len(raw.encode("utf-8")) > receipt.ARGUMENTS_MAX_BYTES


def _over_stored_limit(value) -> bool:
    """Whether one prepared snapshot exceeds the artifact storage bound."""
    return len(evidence.serialize(value)) > receipt.ARGUMENTS_MAX_BYTES


def _reject(carrier, record, call, code) -> None:
    """Commit one never-dispatched call as not-executed with its receipt."""
    base = carrier._calls.get(call["callRef"]) \
        or receipt.new_call(call, record, evidence.artifacts_dir(carrier))
    terminal = {**base, "status": "not-executed", "error": receipt.failure(code)}
    receipt.commit(carrier, terminal,
                   receipt.tool_value(record["turnId"], call,
                                      receipt.error_text(code), True))


def _fail(carrier, record, call, code, evidence_record=None) -> None:
    """Commit one processed call that produced no usable result."""
    base = carrier._calls.get(call["callRef"]) \
        or receipt.new_call(call, record, evidence.artifacts_dir(carrier))
    terminal = {**base, "status": "failed", "error": receipt.failure(code)}
    if evidence_record is not None:
        terminal["evidence"] = evidence_record
    receipt.commit(carrier, terminal,
                   receipt.tool_value(record["turnId"], call,
                                      receipt.error_text(code), True))


def _settle(carrier, record, call, definition, value) -> None:
    """Shape the evidence, project the model view, and pair the receipt."""
    directory = evidence.artifacts_dir(carrier)
    try:
        evidence_record = evidence.shape(value, directory)
    except ServiceError as error:
        _fail(carrier, record, call, error.code)
        return
    try:
        content = model_projection.project(evidence_record, definition, directory)
    except ServiceError as error:
        _fail(carrier, record, call, error.code, evidence_record)
        return
    base = carrier._calls[call["callRef"]]
    terminal = {**base, "status": "succeeded", "evidence": evidence_record}
    receipt.commit(carrier, terminal,
                   receipt.tool_value(record["turnId"], call, content, False))


def _session_of(carrier):
    """The conversation owner whose input records bound this carrier."""
    return getattr(carrier, "session", carrier)


def _dispatch_allowed(carrier, record, call) -> bool:
    """Re-read the input after the authorization returned, before dispatching.

    The stop decision is persisted by another task, so a call can cross its
    own authorization window with the decision already saved: the earlier
    calls of this batch awaited, the stop batch closed every unreceipted call
    of the turn, and the host still answers `True` because it was never asked
    about the stop. Nothing may reach the outside world afterwards, so an
    already-settled input leaves the call closed with its settling cause —
    never rewritten, never given a second receipt.
    """
    session = _session_of(carrier)
    if not session.input_settled(record["requestId"]):
        return True
    _reject(carrier, record, call, session.settled_code(record["requestId"]))
    return False


def _authorize_or_reject(carrier, record, call, action, sources, prepared) -> bool:
    """Authorize one dispatch on the prepared value; a denial keeps it not-executed."""
    try:
        dispatch.authorize(carrier, action,
                           {"name": call["name"], "arguments": prepared},
                           sources)
    except ServiceError as error:
        if error.code == "forbidden":
            _reject(carrier, record, call, "forbidden")
            return False
        if error.code == "authorization-unavailable":
            _reject(carrier, record, call, "authorization-unavailable")
        raise
    return True


def conversation_refs(carrier) -> dict:
    """This conversation's own artifact references, mapped to their call.

    A read is bounded by what the conversation itself produced: its committed
    call records are the only source of artifact references, so another
    conversation's reference — or one no call ever wrote — never resolves.
    """
    turn_ids = {message.get("turnId") for message in carrier._messages}
    owned = {}
    for ref, record in carrier._calls.items():
        if record.get("turnId") not in turn_ids:
            continue
        for artifact_ref in evidence.owned_refs(record):
            owned[artifact_ref] = ref
    return owned


def conversation_sources(carrier, owned) -> list:
    """The declared material sources behind one conversation's own evidence.

    design-f5 authorizes an evidence read with the same `sources` its
    producing tool declared, so the grant follows the material rather than
    the name of the reader.
    """
    names = {carrier._calls[ref]["name"] for ref in owned.values()}
    sources = []
    for tool in carrier.tools:
        if tool.name in names:
            sources.extend(item for item in tool.sources if item not in sources)
    return sources


async def _run_user_call(carrier, record, call, definition) -> None:
    """One host tool call: fix arguments, authorize, dispatch, settle."""
    try:
        prepared = arguments.prepare(call["arguments"], definition.parameters,
                                     definition.parse)
    except ServiceError as error:
        _fail(carrier, record, call, error.code)
        return
    if _over_stored_limit(prepared):
        _reject(carrier, record, call, "tool-arguments-too-large")
        return
    receipt.open_running(carrier, call, record, prepared)
    if not _authorize_or_reject(carrier, record, call, "execute", definition.sources,
                                prepared):
        return
    if not _dispatch_allowed(carrier, record, call):
        return
    try:
        context = dispatch.tool_context(carrier, record, call, prepared)
        value = await dispatch.execute(definition, context)
    except ServiceError as error:
        _fail(carrier, record, call, error.code)
        return
    except Exception:
        _fail(carrier, record, call, "tool-failed")
        return
    _settle(carrier, record, call, definition, value)


async def _run_read_artifact(carrier, record, call) -> None:
    """One system read_artifact call: one read authorization, bounded slice.

    The call authorizes exactly once (action `read`, tool = its own prepared
    arguments) with the sources of every tool this conversation has already
    used — the evidence being read came from them. The read itself then
    resolves the reference against this conversation's own calls, so the
    grant and the resource are checked once each, never twice for one call.
    """
    try:
        prepared = arguments.prepare(call["arguments"],
                                     read_artifact.SPEC["parameters"])
    except ServiceError as error:
        _fail(carrier, record, call, error.code)
        return
    if _over_stored_limit(prepared):
        _reject(carrier, record, call, "tool-arguments-too-large")
        return
    receipt.open_running(carrier, call, record, prepared)
    owned = conversation_refs(carrier)
    if not _authorize_or_reject(carrier, record, call, "read",
                                conversation_sources(carrier, owned), prepared):
        return
    if not _dispatch_allowed(carrier, record, call):
        return
    try:
        value = await read_artifact.run(carrier, prepared, owned)
    except ServiceError as error:
        _fail(carrier, record, call, error.code)
        return
    except Exception:
        _fail(carrier, record, call, "tool-failed")
        return
    _settle(carrier, record, call, None, value)


def _end_check(carrier, record):
    """The carrier's final-output check bound to this input, when it has one."""
    bind = getattr(carrier, "end_validate", None)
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
        _fail(carrier, record, call, error.code)
        return True
    if _over_stored_limit(prepared):
        _reject(carrier, record, call, "tool-arguments-too-large")
        return True
    receipt.open_running(carrier, call, record, prepared)
    if not _authorize_or_reject(carrier, record, call, "execute", [], prepared):
        return True
    if not _dispatch_allowed(carrier, record, call):
        return True
    directory = evidence.artifacts_dir(carrier)
    referenced = receipt.reference_prepared(prepared, directory)
    extra = end.extra_changes(carrier, record, call, referenced,
                              evidence.shape(output, directory))
    return await complete(output, extra)


async def run_batch(carrier, record, calls, complete) -> bool:
    """Execute one model tool-call batch; True continues the carrier's loop.

    The model's toolCalls fact enters history first, then the batch runs
    serially in the model's order. `end` is exclusive: mixed with any other
    call the whole batch is rejected as not-executed/invalid-batch; alone it
    completes through `complete(output, extra)` — the main turn closes with
    the arguments as its output, an investigation registers its candidate.
    Each call's terminal record and tool message commit in one batch; a loop
    that ends abnormally closes its unreceipted calls the same way.
    """
    turn_id = record["turnId"]
    if _over_limit(carrier, turn_id, calls):
        raise ServiceError("tool-limit")
    receipt.commit_assistant(carrier, turn_id, calls)
    if any(call["name"] == "end" for call in calls):
        if len(calls) > 1:
            for call in calls:
                _reject(carrier, record, call, "invalid-batch")
            return True
        call = calls[0]
        if _oversized(call):
            _reject(carrier, record, call, "tool-arguments-too-large")
            return True
        return await _run_end(carrier, record, call, complete)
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
        definition = next((tool for tool in carrier.tools
                           if tool.name == call["name"]), None)
        if definition is None:
            _reject(carrier, record, call, "tool-not-allowed")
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
