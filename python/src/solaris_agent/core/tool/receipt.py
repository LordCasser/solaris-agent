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
from ...records import checkpoint
from ...util.json_copy import clone
from ..conversation import append_messages, closed_turn
from . import discovery, evidence, skill_tools

# 序列化后不超过 64KB 的参数原样入记录;超过则引用化,超大批次前拒绝派发。
ARGUMENTS_INLINE_LIMIT = 64 * 1024
ARGUMENTS_MAX_BYTES = 1024 * 1024


# A host-supplied code the journal cannot store is not a vocabulary token.
# `tool-failed` is the existing cause for an execute that produced no result.
_SAFE_CODE = "tool-failed"
_DIAGNOSTIC_REJECTION = ("invalid-json", "record-too-large")
# Cold recovery closes a dispatched call with this cause, not a one-letter
# downgrade. The preflight uses it so the measured line is not smaller than
# the batch `recover()` has to append.
_RECOVERY_CODE = "result-unknown"
# Widest ISO-8601 text `datetime.isoformat()` emits for a UTC instant with
# microseconds (`YYYY-MM-DDTHH:MM:SS.ffffff+00:00`). The preflight stamps
# every clock field with this instead of reading the host clock. A shorter
# stand-in would admit a close the real clock writes past the line limit.
_PREFLIGHT_AT = "1970-01-01T00:00:00.000000+00:00"


def error_message(code) -> str:
    """The stable sentence stored on a call that has no richer receipt."""
    return f"Tool error: {code}."


def _persistable(value) -> bool:
    """Whether one JSON value survives the journal's encode, unchanged."""
    try:
        json.dumps(value, ensure_ascii=False, allow_nan=False).encode("utf-8")
    except (TypeError, ValueError, UnicodeError):
        return False
    return True


def _durable_code(code) -> str:
    """A non-empty UTF-8 string, or the fixed safe code.

    An empty code is not a call reason: fact reads treat it as corruption.
    Lone surrogates encode to nothing the journal can append.
    """
    if isinstance(code, str) and code and _persistable(code):
        return code
    return _SAFE_CODE


def _durable_details(details):
    """A copy of one diagnostic object, or None when it cannot be stored.

    The whole object is omitted. A partial scrub would invent a diagnostic
    the host did not report. Non-finite numbers and lone surrogates are not
    JSON the journal accepts, and neither is a non-serializable value.
    """
    if (not isinstance(details, dict) or not details
            or not _persistable(details)):
        return None
    return clone(details)


def error_text(code, details=None) -> str:
    """The model-visible tool text for one error.

    Details stay out of `message`. A call that has them gives the model one
    JSON object `{error:{code,message,details}}`; every other call keeps the
    original sentence. A diagnostic the journal would reject is not rendered,
    so building the sentence cannot fail the receipt.
    """
    code = _durable_code(code)
    message = error_message(code)
    if not details or not _persistable(details):
        return message
    return json.dumps({"error": {"code": code, "message": message,
                                 "details": details}},
                      ensure_ascii=False, separators=(",", ":"))


def failure(code, message=None, details=None) -> dict:
    """The persisted `error` object of one call: code, message, optional details.

    `code` is the stable vocabulary a caller branches on; `message` stays the
    human-readable sentence. `details` is copied only when it is a non-empty
    JSON object the journal can store, so an absent or unstorable diagnostic
    is not stored as `{}` and does not discard the failure itself. A code
    that cannot be stored becomes `tool-failed`, and a sentence built from
    the rejected code is not kept beside it.
    """
    kept = _durable_code(code)
    if kept != code or (message is not None and not _persistable(message)):
        message = None
    failure = {"code": kept, "message": message or error_message(kept)}
    saved = _durable_details(details)
    if saved:
        failure["details"] = saved
    return failure


def _commit_call(carrier, base, status, error, call, turn_id,
                 evidence) -> None:
    """Commit one closed call record and the receipt text of its error."""
    terminal = {**base, "status": status, "error": error}
    if evidence is not None:
        terminal["evidence"] = evidence
    text = error_text(error["code"], error.get("details"))
    commit(carrier, terminal, tool_value(turn_id, call, text, True))


def commit_closed(carrier, base, status, code, details, call, turn_id, *,
                  evidence=None) -> None:
    """Commit one failed or refused call so its diagnostic cannot drop it.

    The full error keeps a persistable code, its sentence and any persistable
    details. When that batch is still rejected, one retry stores `{code}`
    alone: the sentence stays the receipt text and the oversized diagnostic
    stays out of the record. A second rejection is the call base or the
    journal, not the diagnostic, and propagates.
    """
    error = failure(code, details=details)
    try:
        _commit_call(carrier, base, status, error, call, turn_id, evidence)
        return
    except ServiceError as caught:
        if caught.code not in _DIAGNOSTIC_REJECTION:
            raise
    _commit_call(carrier, base, status, {"code": error["code"]}, call,
                 turn_id, evidence)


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


def assistant_value(turn_id, calls, *, response=None) -> dict:
    """The original declaration, with body only from an adopted response."""
    value = {"role": "assistant", "content": "", "turnId": turn_id,
             "toolCalls": [{"callRef": call["callRef"], "id": call["id"],
                            "name": call["name"], "arguments": call["arguments"]}
                           for call in calls]}
    if response is not None and response.get("responseRef") is not None:
        value.update(content=response["text"], blocks=clone(response["blocks"]),
                     responseRef=response["responseRef"])
    return value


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


def _root_session(carrier):
    """The session that owns the journal this carrier appends to."""
    session = getattr(carrier, "session", None)
    return carrier if session is None else session


def _require_closable(carrier, record, updates) -> None:
    """Refuse a running write whose cold close cannot fit on one line.

    `updates` is the callRef-to-record map this write would commit. The
    measured followup is the recovery close of those calls, not the smaller
    `{code}` downgrade `commit_closed` may retry: recovery stores the full
    `{code, message}` object, and an interactive turn close also carries the
    turn, its point, and — when the session declares delegation — the working
    child subtree that close writes into the same batch. A process close
    settles pending model attempts as `stop-unknown` before `recover()` runs,
    so that batch is projected between the running mark and the close: it
    advances the sequence the close line is numbered with. A batch that still
    fits keeps the existing path.
    """
    session = _root_session(carrier)
    measure = getattr(session, "_followup_exceeds", None)
    if measure is None or not updates:
        return
    predecessor = [{"id": "call:" + ref, "value": base}
                   for ref, base in updates.items()]
    abandoned = _abandoned_attempts(session)
    followup = _recovery_followup(carrier, record, updates)
    point = None
    owns_journal = getattr(carrier, "session", None) is None
    if session.kind == "interactive" and owns_journal:
        point = "interactive-turn"
    if measure(predecessor, [abandoned, followup], point_kind=point):
        raise ServiceError("record-too-large")


def _recovery_followup(carrier, record, updates) -> list:
    """The uncommitted close batch a cold `recover()` would append.

    Child subtree records are staged by the same `stage_turn_closures` a
    turn or investigation close uses, against the live carriers. That call
    only appends to this local batch: it does not write, advance a revision,
    or touch the checkpoint. Timestamps are the fixed-width stand-in, so the
    measurement does not read the host clock.
    """
    session = _root_session(carrier)
    code = _RECOVERY_CODE
    turn_id = record["turnId"]
    request_id = record["requestId"]
    delegated = getattr(carrier, "session", None) is not None
    batch = []
    terminal = None
    if session.kind == "interactive" and not delegated:
        turn = session._turns.get(turn_id)
        if isinstance(turn, dict):
            terminal = closed_turn(turn, "failed", code=code, at=_PREFLIGHT_AT)
            batch.append({"id": "turn:" + terminal["turnId"],
                          "value": terminal})
    elif session.kind in ("workflow", "loop"):
        terminal = _failed_input(session, request_id, code)
        if terminal is not None:
            batch.append({"id": "input:" + request_id, "value": terminal})
    batch.extend(_closure_batch(carrier, turn_id, request_id, code, updates))
    # Interactive closes the children of the turn being closed. Workflow and
    # loop do the same inside `stage_closures`, whose turn and checkpoint the
    # tail below already carries, so only the subtree is added here.
    _stage_child_closures(session, batch, turn_id, code)
    if session.kind in ("workflow", "loop"):
        batch.extend(_workflow_tail(
            session, carrier, turn_id, request_id, code, terminal))
    return batch


def _abandoned_attempts(session) -> list:
    """The `stop-unknown` batch a process close writes before recovery.

    `Session.close` abandons every still-pending model attempt, and that
    append lands before `recover()` numbers the close. The preflight reads
    the committed attempts and restamps them with the fixed-width instant;
    it does not freeze live observations or call the host clock.
    """
    pending = getattr(session, "_pending_attempts", None)
    if pending is None:
        return []
    batch = []
    for key, _reference, attempt in pending():
        if attempt.get("status") != "pending":
            continue
        terminal = {**attempt, "status": "failed",
                    "error": {"code": "stop-unknown"},
                    "finishedAt": _PREFLIGHT_AT}
        batch.append({"id": key, "value": terminal})
    return batch


def _stage_child_closures(session, batch, turn_id, code) -> None:
    """Stage working children the same way the real close batch does.

    Imported lazily: the child driver already imports this module.
    """
    if getattr(session, "delegation", None) is None:
        return
    from ..conversation.delegation import child as delegation_child
    delegation_child.stage_turn_closures(
        session, batch, turn_id, code, at=_PREFLIGHT_AT)


def _failed_input(session, request_id, code):
    """One input terminal shaped the way a workflow failure close writes it."""
    current = session._inputs.get(request_id)
    if not isinstance(current, dict):
        return None
    terminal = {key: value for key, value in current.items()
                if key not in ("code", "details")}
    terminal.update(status="failed", code=code, failedAt=_PREFLIGHT_AT)
    return terminal


def _workflow_tail(session, carrier, turn_id, request_id, code, terminal):
    """Investigation turn, checkpoint revision, and loop schedule, when present."""
    batch = []
    turn = session._turns.get(turn_id)
    if isinstance(turn, dict):
        batch.append({"id": "turn:" + turn_id,
                      "value": closed_turn(turn, "failed", at=_PREFLIGHT_AT)})
    workflow = getattr(session, "_workflow", None)
    key = getattr(carrier, "key", None)
    investigations = (workflow.get("investigations")
                      if isinstance(workflow, dict) else None)
    if isinstance(investigations, dict) and isinstance(key, str) \
            and key in investigations:
        entry = {**investigations[key], "status": "failed", "code": code}
        revised = checkpoint.with_investigations(workflow, {key: entry})
        batch.append({"id": checkpoint.WORKFLOW_KEY, "value": revised})
    if session.kind == "loop" and terminal is not None:
        batch.extend(session._loop_terminal(terminal))
    return batch


def _closure_batch(carrier, turn_id, request_id, code, updates) -> list:
    """Call closures and receipts, with `updates` standing in for unsaved bases."""
    closures = []
    receipts = []
    seen = set()
    for message in carrier._messages:
        if message.get("turnId") != turn_id or message.get("role") != "assistant":
            continue
        for call in message.get("toolCalls", []):
            staged = _pending_closure(
                carrier, call, turn_id, request_id, code, updates)
            if staged is None:
                continue
            closures.append(staged[0])
            receipts.append(staged[1])
            seen.add(call["callRef"])
    for ref, base in updates.items():
        if ref in seen or _receipted(carrier, ref):
            continue
        call = {"callRef": ref, "id": base.get("name", ""),
                "name": base.get("name", "")}
        staged = _pending_closure(
            carrier, call, turn_id, request_id, code, updates)
        if staged is not None:
            closures.append(staged[0])
            receipts.append(staged[1])
    batch = list(closures)
    append_messages(batch, dict(carrier.conversation), receipts)
    return batch


def _directory_close(carrier, existing, code):
    """A saved directory receipt completed by crash recovery, or None.

    Only an already dispatched system search, closed because the process
    died, uses the evidence it had already written. Stop, cancellation and
    the input's own deadline keep their original close and do not promote
    that evidence into a successful search. The pairing does not search
    again and does not invent a candidate commit.
    """
    if code != "result-unknown" or not isinstance(existing, dict):
        return None
    if existing.get("dispatchStarted") is False:
        return None
    records = getattr(getattr(carrier, "_journal", None), "records", None)
    if not isinstance(records, dict):
        return None
    if not discovery.turn_declares_system_search(
            records, existing.get("turnId"), existing.get("requestId")):
        return None
    return discovery.saved_directory_receipt(existing)


def _skill_close(carrier, existing, code):
    """A saved skill receipt completed by crash recovery, or None.

    Only an already dispatched system search or load, closed because the
    process died, pairs the receipt evidence it had already committed:
    search writes back its delivered hits, load only ``{id, body}``. Stop,
    cancellation and the input's own deadline keep their original close and
    do not promote that evidence into a success. The pairing does not search
    or load again, does not read the snapshot or the deployment directory,
    and never borrows another call's hit. The identity is the frozen
    ``skillDisclosure`` plus the exact schema, so a historical business tool
    of the same name stays ordinary.
    """
    if code != "result-unknown" or not isinstance(existing, dict):
        return None
    if existing.get("dispatchStarted") is False:
        return None
    records = getattr(getattr(carrier, "_journal", None), "records", None)
    if not isinstance(records, dict):
        return None
    if not skill_tools.turn_declares_system_skill(
            records, existing.get("turnId"), existing.get("requestId"),
            existing.get("name")):
        return None
    return skill_tools.saved_skill_receipt(existing)


def _closed_call(carrier, call, existing, turn_id, request_id, code):
    """The terminal record and receipt for one still-open call."""
    if existing is None:
        value = rejected(call, {"turnId": turn_id, "requestId": request_id},
                         code, evidence.artifacts_dir(carrier))
        return value, error_text(code), True
    if existing.get("status") != "running":
        return None
    saved = _directory_close(carrier, existing, code)
    if saved is None:
        saved = _skill_close(carrier, existing, code)
    if saved is not None:
        return saved["record"], saved["content"], False
    status = ("not-executed" if existing.get("dispatchStarted") is False
              else "failed")
    return {**existing, "status": status, "error": failure(code)}, error_text(code), True


def _pending_closure(carrier, call, turn_id, request_id, code, updates):
    """One closure shaped as `stage_open_closures` would see it after the write."""
    ref = call["callRef"]
    if _receipted(carrier, ref):
        return None
    existing = updates.get(ref)
    if existing is None:
        existing = carrier._calls.get(ref)
    closed = _closed_call(carrier, call, existing, turn_id, request_id, code)
    if closed is None:
        return None
    value, content, is_error = closed
    return ({"id": "call:" + ref, "value": value},
            tool_value(turn_id, call, content, is_error))


def open_running(carrier, call, record, prepared=None, *, sources=None) -> None:
    """Persist a serial/system call without reopening or erasing its facts.

    A parallel declaration has an undispatched placeholder. The system
    admission path may call this again after it entered a wait; it must keep
    the original prepared snapshot and the dispatch fact in that case. A
    supplied `sources` list is the material set in effect for this dispatch;
    it is frozen on the call record so a later tool-face refresh cannot change
    what this call already read. An unchanged running record is not written
    again. A record that would change is written only when the cold-recovery
    close of that record still fits in one journal line; otherwise this raises
    `record-too-large` and leaves the journal untouched.
    """
    existing = carrier._calls.get(call["callRef"])
    if existing is not None and existing.get("status") != "running":
        return
    base = existing or new_call(call, record, evidence.artifacts_dir(carrier))
    if prepared is not None:
        base = {**base, "prepared": reference_prepared(
            prepared, evidence.artifacts_dir(carrier))}
    if sources is not None:
        base = {**base, "sources": list(sources)}
    if existing is not None and existing.get("dispatchStarted") is False:
        base = {**base, "dispatchStarted": True}
    if existing == base:
        return
    _require_closable(carrier, record, {call["callRef"]: base})
    change = {"id": "call:" + call["callRef"], "value": base}
    carrier._append([change])
    carrier._apply_batch([change])


def open_dispatch(carrier, call, record, prepared, *, sources, replay) -> dict:
    """Fix one call's pre-dispatch facts as far as its replay tier allows.

    `unsafe` — the default — commits the call as `running` before the dispatch
    leaves this process, so a crash inside the handler reopens as a dispatched
    call whose outcome is unconfirmed, never as a declaration whose call has no
    record at all. `safe` declares that repeating the dispatch is externally
    safe, so it commits nothing yet. The batch writes that same running record
    through `open_running` at the moment the host callback is entered; a crash
    before that write still leaves no call fact. Once the write has landed,
    both tiers share one shape: dispatched, outcome unconfirmed, prepared
    snapshot and sources kept.

    Both tiers carry the prepared snapshot and the material sources the
    dispatch was authorized with. An existing undispatched placeholder — a
    widened or quota-reserved batch's false marker — keeps its own facts and
    only gains those two fields. The returned record is the base the terminal
    is shaped from.
    """
    if replay == "unsafe":
        open_running(carrier, call, record, prepared, sources=sources)
        return carrier._calls[call["callRef"]]
    existing = carrier._calls.get(call["callRef"])
    if existing is not None and existing.get("status") != "running":
        # A record already closed by a stop or recovery batch keeps its facts;
        # the terminal commit below is guarded by the same condition.
        return existing
    directory = evidence.artifacts_dir(carrier)
    base = existing or new_call(call, record, directory)
    return {**base, "prepared": reference_prepared(prepared, directory),
            "sources": list(sources)}


def commit_assistant(carrier, turn_id, calls, record=None, *, response=None) -> None:
    """Commit the full original declaration, with optional S6 placeholders.

    Each call in a parallel batch starts as running/dispatchStarted=false in
    the same Journal commit as its assistant declaration. An interruption
    can therefore distinguish a declared future group from a dispatched one.
    """
    directory = evidence.artifacts_dir(carrier)
    referenced = [{**call, "arguments": reference_arguments(call["arguments"],
                                                            directory)}
                  for call in calls]
    batch = []
    append_messages(batch, carrier.conversation, [
        assistant_value(turn_id, referenced, response=response)])
    if record is not None:
        for call in referenced:
            batch.append({"id": "call:" + call["callRef"],
                          "value": {**new_call(call, record),
                                    "dispatchStarted": False}})
    carrier._append(batch)
    carrier._apply_batch(batch)


def commit_dispatch_group(carrier, record, ready) -> bool:
    """Save all prepared snapshots and possible dispatches before any execute.

    `ready` contains only the calls authorized on their current prepared
    values. A rejected Journal append leaves every member undispatched.
    The same is true when their cold-recovery close would not fit: this
    raises `record-too-large` before the append.
    """
    directory = evidence.artifacts_dir(carrier)
    batch = []
    for item in ready:
        if len(item) == 4:
            call, _definition, prepared, sources = item
        else:
            call, _definition, prepared = item
            sources = _definition.sources
        existing = carrier._calls[call["callRef"]]
        if existing["status"] != "running":
            return False
        value = {**existing,
                 "prepared": reference_prepared(prepared, directory),
                 "sources": list(sources),
                 "dispatchStarted": True}
        batch.append({"id": "call:" + call["callRef"], "value": value})
    if batch:
        _require_closable(carrier, record,
                          {change["id"][len("call:"):]: change["value"]
                           for change in batch})
        carrier._append(batch)
        carrier._apply_batch(batch)
    return True


def close_undispatched(carrier, record, calls, outcomes) -> None:
    """Pair an unknown-authority group's remaining calls in model order.

    `outcomes` supplies established invalid/denied positions; every other
    pending call stays not-executed/authorization-unavailable. Stop wins if
    another callback already closed a call. No later group is dispatched.
    """
    batch = []
    messages = []
    directory = evidence.artifacts_dir(carrier)
    for call in calls:
        existing = carrier._calls[call["callRef"]]
        if existing["status"] != "running" or _receipted(carrier, call["callRef"]):
            continue
        status, code, prepared, details = outcomes.get(
            call["callRef"],
            ("not-executed", "authorization-unavailable", None, None))
        value = {**existing, "status": status, "error": failure(code, details=details)}
        if prepared is not None:
            value["prepared"] = reference_prepared(prepared, directory)
        saved = value["error"]
        batch.append({"id": "call:" + call["callRef"], "value": value})
        messages.append(tool_value(
            record["turnId"], call,
            error_text(saved["code"], saved.get("details")), True))
    if batch:
        append_messages(batch, carrier.conversation, messages)
        carrier._append(batch)
        carrier._apply_batch(batch)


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
    carrier._append(batch)
    carrier._apply_batch(batch)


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
    closed = _closed_call(carrier, call, existing, turn_id, request_id, code)
    if closed is None:
        return None
    value, content, is_error = closed
    return ({"id": "call:" + ref, "value": value},
            tool_value(turn_id, call, content, is_error))


def close_recovered_tail(carrier, turn_id, request_id, after_ref) -> None:
    """Pair only undispatched siblings after a recovered, receipted wait.

    The admitted wait retains its own recovery semantics. Its original
    declaration supplies the tail's identities and order; only explicit
    false placeholders qualify, never old serial running records.
    """
    if not _receipted(carrier, after_ref):
        return
    for message in carrier._messages:
        if message.get("turnId") != turn_id or message.get("role") != "assistant":
            continue
        calls = message.get("toolCalls", [])
        position = next((index for index, call in enumerate(calls)
                         if call["callRef"] == after_ref), None)
        if position is None:
            continue
        batch = []
        messages = []
        for call in calls[position + 1:]:
            existing = carrier._calls.get(call["callRef"])
            if existing is None or existing.get("dispatchStarted") is not False:
                continue
            staged = _closure_change(carrier, call, turn_id, request_id,
                                     "result-unknown")
            if staged is not None:
                batch.append(staged[0])
                messages.append(staged[1])
        if batch:
            append_messages(batch, carrier.conversation, messages)
            carrier._append(batch)
            carrier._apply_batch(batch)
        return
    raise ServiceError("corrupt-session", 503)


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
        carrier._append(batch)
        carrier._apply_batch(batch)
