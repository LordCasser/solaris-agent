"""Tool receipts: the call terminal and its tool message commit in one batch.

Oversized raw arguments (serialized >64KB) never enter a journal batch more
than once: their only full copy is the content-addressed artifact beside the
journal, and every record (assistant message, call record, attempt toolCalls)
carries the `{"argumentsRef": ...}` marker instead — the same artifact
mechanism tool evidence uses, readable back through `read_artifact`.
"""

import hashlib
import json

from ...errors import ServiceError
from ..conversation import append_messages
from . import evidence

# 序列化后不超过 64KB 的参数原样入记录;超过则引用化,超大批次前拒绝派发。
ARGUMENTS_INLINE_LIMIT = 64 * 1024
ARGUMENTS_MAX_BYTES = 1024 * 1024


def error_text(code) -> str:
    """The bounded tool-message text for one error code."""
    return f"Tool error: {code}."


def failure(code, message=None) -> dict:
    """The persisted `error` object of one call: the code plus its message.

    `code` is the stable vocabulary a caller branches on; `message` is the
    human-readable detail design-f5 carries alongside it.
    """
    failure = {"code": code, "message": message or error_text(code)}
    return failure


def _store(directory, data) -> None:
    """Persist one artifact file under its content address; idempotent."""
    try:
        directory.mkdir(parents=True, exist_ok=True)
        path = directory / (hashlib.sha256(data).hexdigest() + ".json")
        if not path.exists():
            path.write_bytes(data)
    except OSError:
        raise ServiceError("storage-failed", 503) from None


def _marker(data) -> str:
    """The canonical `{"argumentsRef": ...}` marker for one artifact payload."""
    return json.dumps({"argumentsRef": hashlib.sha256(data).hexdigest(),
                       "bytes": len(data)}, ensure_ascii=False,
                      separators=(",", ":"))


def arguments_marker(raw):
    """The persisted form of one raw-arguments string: itself, or its marker."""
    if not isinstance(raw, str):
        return raw
    data = evidence.serialize(raw)
    return raw if len(data) <= ARGUMENTS_INLINE_LIMIT else _marker(data)


def reference_arguments(raw, directory):
    """Persist one raw-arguments string inline or as a content-addressed artifact."""
    if not isinstance(raw, str):
        return raw
    data = evidence.serialize(raw)
    if len(data) <= ARGUMENTS_INLINE_LIMIT:
        return raw
    _store(directory, data)
    return _marker(data)


def reference_prepared(value, directory):
    """Persist one prepared snapshot inline or as a content-addressed artifact."""
    data = evidence.serialize(value)
    if len(data) <= ARGUMENTS_INLINE_LIMIT:
        return value
    _store(directory, data)
    return {"preparedRef": hashlib.sha256(data).hexdigest(), "bytes": len(data)}


def assistant_value(turn_id, calls) -> dict:
    """The assistant history entry carrying the model's raw tool calls."""
    return {"role": "assistant", "content": "", "turnId": turn_id,
            "toolCalls": [{"callRef": call["callRef"], "id": call["id"],
                           "name": call["name"], "arguments": call["arguments"]}
                          for call in calls]}


def tool_value(turn_id, call, content, is_error) -> dict:
    """One paired tool receipt message; `callId` is the provider pairing id."""
    return {"role": "tool", "turnId": turn_id, "callRef": call["callRef"],
            "callId": call["id"], "name": call["name"], "content": content,
            "isError": is_error}


def new_call(call, record, directory=None) -> dict:
    """The base call record: the raw model fact, not yet interpreted."""
    raw = call["arguments"]
    if directory is not None:
        raw = reference_arguments(raw, directory)
    return {"callRef": call["callRef"], "name": call["name"],
            "rawArguments": raw, "prepared": None,
            "status": "running", "turnId": record["turnId"],
            "requestId": record["requestId"]}


def rejected(call, record, code, directory=None) -> dict:
    """A call record for a batch- or authorization-level rejection (未派发)."""
    return {**new_call(call, record, directory), "status": "not-executed",
            "error": failure(code)}


def open_running(carrier, call, record, prepared=None) -> None:
    """Persist the raw arguments and prepared snapshot before interpretation.

    A call a stop or closure batch already settled keeps that terminal: a
    later batch step must not reopen it, or its committed receipt would be
    rewritten to `running` and paired a second time.
    """
    existing = carrier._calls.get(call["callRef"])
    if existing is not None and existing.get("status") != "running":
        return
    base = new_call(call, record, evidence.artifacts_dir(carrier))
    if prepared is not None:
        base["prepared"] = reference_prepared(
            prepared, evidence.artifacts_dir(carrier))
    change = {"id": "call:" + call["callRef"], "value": base}
    carrier.journal.append([change])
    carrier.apply_batch([change])


def commit_assistant(carrier, turn_id, calls) -> None:
    """Commit the assistant history entry carrying the model's raw tool calls.

    This fact enters history before any interpretation or dispatch, so an
    interrupted batch still shows what the model actually requested.
    """
    directory = evidence.artifacts_dir(carrier)
    referenced = [{**call, "arguments": reference_arguments(call["arguments"],
                                                            directory)}
                  for call in calls]
    batch = []
    append_messages(batch, carrier.conversation, [assistant_value(turn_id, referenced)])
    carrier.journal.append(batch)
    carrier.apply_batch(batch)


def commit(carrier, terminal, tool_message) -> None:
    """Commit one call terminal and its paired tool message in one batch.

    A call already closed by a stop, failure, or recovery batch keeps that
    state; a late result never rewrites or duplicates the receipt.
    """
    existing = carrier._calls.get(terminal["callRef"])
    if existing is not None and existing.get("status") != "running":
        return
    batch = [{"id": "call:" + terminal["callRef"], "value": terminal}]
    append_messages(batch, carrier.conversation, [tool_message])
    carrier.journal.append(batch)
    carrier.apply_batch(batch)


def _receipted(carrier, ref) -> bool:
    """Whether one call already has its tool message in the history."""
    return any(message.get("role") == "tool" and message.get("callRef") == ref
               for message in carrier._messages)


def _closure_change(carrier, call, turn_id, request_id, code):
    """One closure change plus its receipt for an unreceipted call, or None."""
    ref = call["callRef"]
    if _receipted(carrier, ref):
        return None
    existing = carrier._calls.get(ref)
    if existing is None:
        value = rejected(call, {"turnId": turn_id, "requestId": request_id},
                         code, evidence.artifacts_dir(carrier))
    elif existing.get("status") == "running":
        value = {**existing, "status": "failed", "error": failure(code)}
    else:
        return None
    return ({"id": "call:" + ref, "value": value},
            tool_value(turn_id, call, error_text(code), True))


def stage_open_closures(carrier, batch, turn_id, request_id, code) -> None:
    """Close a conversation's unreceipted calls so the history stays pairable.

    A call never started closes as `not-executed`; a dispatched call still
    `running` closes as `failed` with the closing cause — its external
    outcome is not confirmed. Used by the failure, stop, and recovery batches.
    """
    closures = []
    receipts = []
    for message in carrier._messages:
        if message.get("turnId") != turn_id or message.get("role") != "assistant":
            continue
        for call in message.get("toolCalls", []):
            staged = _closure_change(carrier, call, turn_id, request_id, code)
            if staged is not None:
                closures.append(staged[0])
                receipts.append(staged[1])
    batch.extend(closures)
    append_messages(batch, carrier.conversation, receipts)


def stage_stranded_closures(carrier, turns, batch) -> None:
    """Close unreceipted calls stranded under already-closed turns.

    A stop between the assistant toolCalls commit and the batch's receipts is
    closed by the stop batch itself; this sweep rescues the residual shape —
    a call still `running` under a closed turn, e.g. committed after the stop
    decision was saved — before the conversation is reused or recovered.
    """
    closures = []
    receipts = []
    for message in carrier._messages:
        if message.get("role") != "assistant" or not message.get("toolCalls"):
            continue
        turn = turns.get(message.get("turnId"))
        if turn is None or turn.get("status") in ("running", "blocked"):
            continue
        for call in message["toolCalls"]:
            staged = _closure_change(carrier, call, message["turnId"],
                                     turn["requestId"], turn["status"])
            if staged is not None:
                closures.append(staged[0])
                receipts.append(staged[1])
    batch.extend(closures)
    append_messages(batch, carrier.conversation, receipts)


def settled_close_code(record) -> str:
    """The closing cause carried by one already-settled input record."""
    if not isinstance(record, dict):
        return "cancelled"
    return record.get("code") or record.get("status") or "cancelled"


def close_late_result(carrier, turn_id, request_id, code) -> None:
    """Finalize one model result that landed after its input settled.

    The result itself is discarded — nothing dispatches; anything its batch
    had already committed into history closes with the settling cause so the
    pairing invariant survives the late arrival.
    """
    batch = []
    stage_open_closures(carrier, batch, turn_id, request_id, code)
    if batch:
        carrier.journal.append(batch)
        carrier.apply_batch(batch)
