"""Pure activity over committed identities and one fixed local runtime summary.

The caller selects records and captures runtime at the same boundary. This
projection owns no drivers, reads no bodies or artifacts, and authorizes no
work. Recovery keeps a logical investigation key while replacing its lifecycle;
opening message metadata and frozen parent identities retain the old binding.
"""

from datetime import datetime

from ...errors import ServiceError
from ...util.json_copy import clone
from . import snapshot

INPUT_STATUSES = ("accepted", "queued", "blocked", "completed", "failed",
                  "cancelled", "discarded", "included", "pending")
_STOPPED = ("cancelled", "discarded")
_TERMINAL = ("completed", "failed", "cancelled")
_OPEN = ("running", "active", "working")
_TIME_FIELDS = ("startedAt", "endedAt", "finishedAt", "frozenAt", "createdAt",
                "updatedAt", "completedAt", "failedAt", "cancelledAt",
                "blockedAt", "at")
_MAIN = "conversation:main"
_INVESTIGATION = "conversation:investigation:"


def session_activity(records, commit_seq, *, runtime=None,
                     conversation_id=None) -> dict:
    """Return one fixed activity snapshot, optionally for a real conversation.

    Runtime contains ordinary lists: active_requests (requestRef),
    active_tool_calls (callRef), active_turns (turnId), and partials. The
    partials list already names only drafts the holding process decided to
    keep; this projection binds each entry to its frozen attempt and owner
    identity, without judging dispatch liveness or request/owner lifecycle.
    """
    if conversation_id is not None and (
            not isinstance(conversation_id, str) or not conversation_id):
        raise ServiceError("invalid-activity-scope", 400)
    identity = snapshot.identity(records)
    inputs = snapshot.inputs(records)
    turns = snapshot.turns(records)
    requests = snapshot.requests(records)
    attempts = snapshot.attempts(records)
    calls = snapshot.calls(records)
    conversations = snapshot.conversations(records)
    for ref in attempts:
        if ref not in requests:
            raise snapshot.corrupt()
    for record in inputs.values():
        status = record.get("status")
        if status not in INPUT_STATUSES:
            raise snapshot.corrupt()
        if status in ("included", "pending"):
            turn_id = record.get("turnId")
            if not isinstance(turn_id, str) or turn_id not in turns:
                raise snapshot.corrupt()
        elif status == "discarded" and "turnId" in record:
            turn_id = record.get("turnId")
            if not isinstance(turn_id, str) or not turn_id:
                raise snapshot.corrupt()
    active = _active(runtime, "active_requests")
    active_calls = _active(runtime, "active_tool_calls")
    active_turns = _active(runtime, "active_turns")
    for call in calls.values():
        turn_id = call.get("turnId")
        if not isinstance(turn_id, str) or turn_id not in turns:
            raise snapshot.corrupt()
    bindings = _bindings(records, inputs, turns, requests, conversations)
    selected_input = _loop_input(records, inputs)
    visible = _visible_conversations(conversations, turns, selected_input)
    rows = [_conversation(
        key, record, records, inputs, turns, requests, attempts, calls, bindings,
        active, active_calls, active_turns)
        for key, record in visible.items()]
    if conversation_id is not None and not any(
            row["conversationId"] == conversation_id for row in rows):
        raise ServiceError("conversation-not-found", 404)
    items = []
    for ref, request in requests.items():
        if request.get("origin") == "manual-compaction":
            owner = snapshot.manual_owner(records, ref, request)
            cid = _axis(conversations[_MAIN], "conversationId")
            if selected_input is not None:
                continue
            if conversation_id is not None and cid != conversation_id:
                continue
            items.append({
                "requestRef": ref,
                "origin": _axis(request, "origin"),
                "purpose": _axis(request, "purpose"),
                "status": _manual_status(
                    records, request, attempts.get(ref, ()), owner),
                "conversationId": cid,
            })
            continue
        owner, cid = bindings[ref]
        if selected_input is not None and owner["submissionId"] != selected_input:
            continue
        if conversation_id is not None and cid != conversation_id:
            continue
        items.append({
            "requestRef": ref,
            "origin": _axis(request, "origin"),
            "purpose": _axis(request, "purpose"),
            "status": _request_status(
                ref, request, attempts.get(ref, ()),
                _owner_status(inputs, turns, owner), active, records),
            "conversationId": cid,
        })
    result = {"sessionId": identity["sessionId"], "commitSeq": commit_seq,
              "conversations": [row for row in rows if conversation_id is None
                                or row["conversationId"] == conversation_id],
              "requests": items}
    partials = _partials(records, requests, attempts, bindings, runtime,
                         {item["requestRef"] for item in items})
    if partials:
        result["partials"] = partials
    return result


def _active(runtime, name) -> set:
    values = snapshot.runtime_list(runtime, name)
    if any(not isinstance(value, str) or not value for value in values):
        raise ServiceError("invalid-input", 400)
    return set(values)


def _axis(request, field) -> str:
    value = request.get(field)
    if not isinstance(value, str) or not value:
        raise snapshot.corrupt()
    return value


def _bindings(records, inputs, turns, requests, conversations) -> dict:
    """Bind owners without replacing an old lifecycle with the latest id.

    Opening messages prove only a turn/id pair, never its logical key. That
    key still comes from the frozen request owner or a frozen child parent.
    """
    identities = {}
    opening = {}
    ids = set()
    for key, record in conversations.items():
        cid = _axis(record, "conversationId")
        if records.get(key) is not record or cid in ids:
            raise snapshot.corrupt()
        ids.add(cid)
        turn_id = record.get("turnId")
        if turn_id is not None:
            _bind_identity(identities, key, turn_id, cid, turns)
        parent = record.get("parent")
        if parent is not None:
            if not isinstance(parent, dict):
                raise snapshot.corrupt()
            parent_key = parent.get("conversationKey")
            if not isinstance(parent_key, str) or parent_key not in conversations:
                raise snapshot.corrupt()
            parent_record = conversations[parent_key]
            parent_generation = (parent_record.get("generation")
                                 if parent_record.get("parent") is not None else 0)
            generation = record.get("generation")
            if (key == _MAIN or type(generation) is not int
                    or type(parent_generation) is not int
                    or generation != parent_generation + 1):
                raise snapshot.corrupt()
            _bind_identity(identities, parent_key, parent.get("turnId"),
                           parent.get("conversationId"), turns)
    for key, message in records.items():
        if not key.startswith("message:"):
            continue
        cid, separator, ordinal = key[len("message:"):].rpartition(":")
        if separator and ordinal == "1":
            if not isinstance(message, dict) or message.get("index") != 1:
                raise snapshot.corrupt()
            turn_id = message.get("turnId")
            if turn_id is not None:
                opening.setdefault(turn_id, set()).add(cid)
    result = {}
    for ref, request in requests.items():
        if request.get("origin") == "manual-compaction":
            snapshot.manual_owner(records, ref, request)
            continue
        owner = snapshot.owner(requests, request)
        snapshot.check_recall_owner(records, requests, request, owner)
        _owner_status(inputs, turns, owner)
        key = owner["conversationKey"]
        turn_id = owner["turnId"]
        if key is None:
            result[ref] = owner, None
            continue
        if key not in conversations or turn_id is None:
            raise snapshot.corrupt()
        if key == _MAIN:
            cid = conversations[key]["conversationId"]
            admitted = inputs[owner["submissionId"]]
            if admitted.get("turnId") != turn_id:
                raise snapshot.corrupt()
        else:
            turn = turns[turn_id]
            if turn.get("requestId") != owner["submissionId"]:
                raise snapshot.corrupt()
            cid = identities.get((key, turn_id))
            if cid is None:
                # Only roots can replace their turn under one logical key.
                if (not key.startswith(_INVESTIGATION)
                        or conversations[key].get("parent") is not None):
                    raise snapshot.corrupt()
                candidates = opening.get(turn_id, set())
                if len(candidates) != 1:
                    raise snapshot.corrupt()
                cid = next(iter(candidates))
                if any(other["conversationId"] == cid
                       for other in conversations.values()):
                    raise snapshot.corrupt()
                _bind_identity(identities, key, turn_id, cid, turns)
            if opening.get(turn_id, {cid}) != {cid}:
                raise snapshot.corrupt()
        result[ref] = owner, cid
    # Frozen parents must agree with current identities when they still exist.
    for (key, turn_id), cid in identities.items():
        current = conversations[key]
        if key == _MAIN:
            if current["conversationId"] != cid:
                raise snapshot.corrupt()
        elif current.get("turnId") == turn_id:
            if current["conversationId"] != cid:
                raise snapshot.corrupt()
        elif (not key.startswith(_INVESTIGATION)
              or current.get("parent") is not None
              or opening.get(turn_id) != {cid}):
            raise snapshot.corrupt()
    return result


def _bind_identity(index, key, turn_id, cid, turns) -> None:
    if (not isinstance(key, str) or not isinstance(cid, str) or not cid
            or not isinstance(turn_id, str) or turn_id not in turns):
        raise snapshot.corrupt()
    if any((other_turn == turn_id and (other_key != key or other_cid != cid))
           or (other_cid == cid and other_key != key)
           for (other_key, other_turn), other_cid in index.items()):
        raise snapshot.corrupt()
    known = index.setdefault((key, turn_id), cid)
    if known != cid:
        raise snapshot.corrupt()


def _loop_input(records, inputs) -> str | None:
    if records["session"].get("kind") != "loop" or not inputs:
        return None
    loop = records.get("loop")
    if not isinstance(loop, dict):
        raise snapshot.corrupt()
    active = loop.get("active")
    if active is not None:
        if active not in inputs:
            raise snapshot.corrupt()
        return active
    # The original round ordinal, rather than key order or latest checkpoint,
    # identifies the most recently admitted input, including a failed round.
    rounds = []
    for request_id, record in inputs.items():
        number = record.get("round")
        if type(number) is not int or number < 1:
            raise snapshot.corrupt()
        rounds.append((number, request_id))
    if len({number for number, _ in rounds}) != len(rounds):
        raise snapshot.corrupt()
    return max(rounds)[1]


def _visible_conversations(conversations, turns, selected_input) -> dict:
    if selected_input is None:
        return conversations
    visible = {}
    for key, record in conversations.items():
        turn = turns.get(record.get("turnId"))
        if turn is None:
            raise snapshot.corrupt()
        if turn.get("requestId") == selected_input:
            visible[key] = record
    return visible


def _main_turn(records, inputs, turns, conversations) -> dict | None:
    excluded = {row.get("turnId") for key, row in conversations.items()
                if key != _MAIN}
    included = []
    # Preserve first-insertion order of the fixed path; lexicographic turn or
    # input ids do not encode admission order.
    for key in records:
        if not key.startswith(snapshot.INPUT_PREFIX):
            continue
        record = inputs[records[key]["requestId"]]
        turn_id = record.get("turnId")
        if turn_id is None or turn_id in excluded:
            continue
        turn = turns.get(turn_id)
        if turn is None:
            raise snapshot.corrupt()
        if turn not in included:
            included.append(turn)
    return next((turn for turn in included
                 if turn.get("status") in (*_OPEN, "blocked")),
                included[-1] if included else None)


def _conversation(key, record, records, inputs, turns, requests, attempts,
                  calls, bindings, active, active_calls, active_turns) -> dict:
    parent = record.get("parent")
    if key == _MAIN:
        turn = _main_turn(records, inputs, turns,
                          snapshot.conversations(records))
    else:
        turn = turns.get(record.get("turnId"))
        if turn is None:
            raise snapshot.corrupt()
    generation = record.get("generation") if parent is not None else 0
    if (type(generation) is not int or generation < 0
            or (parent is not None and generation < 1)):
        raise snapshot.corrupt()
    turn_id = turn["turnId"] if turn is not None else None
    status = _conversation_status(turn, active_turns)
    refs = [ref for ref, (owner, _) in bindings.items()
            if turn_id is not None and owner["turnId"] == turn_id]
    turn_calls = [call for call in calls.values()
                  if turn_id is not None and call.get("turnId") == turn_id]
    activity = "idle"
    if turn is not None and status not in _TERMINAL:
        if any(ref in active and _request_status(
                ref, requests[ref], attempts.get(ref, ()),
                _owner_status(inputs, turns, bindings[ref][0]), active,
                records) == "running" for ref in refs):
            activity = "model"
        elif any(call["callRef"] in active_calls
                 and call.get("status") == "running"
                 and call.get("dispatchStarted") is not False
                 and not _coordination_wait(call) for call in turn_calls):
            activity = "tool"
        else:
            activity = "waiting"
    timed = ([turn] if turn is not None else [])
    for ref in refs:
        timed.extend([requests[ref], *attempts.get(ref, ())])
    timed.extend(turn_calls)
    timed.extend(message for journal_key, message in records.items()
                 if journal_key.startswith("message:")
                 and isinstance(message, dict) and turn_id is not None
                 and message.get("turnId") == turn_id)
    row = {"conversationId": record["conversationId"],
           "parentConversationId": parent["conversationId"] if parent else None,
           "turnId": turn_id, "generation": generation, "status": status,
           "activity": activity,
           "modelCalls": sum(len(attempts.get(ref, ())) for ref in refs),
           "toolCalls": len(turn_calls), "lastEventAt": _last_event(timed)}
    if key.startswith(_INVESTIGATION) and parent is None:
        row["investigationRef"] = key
    return row


def _conversation_status(turn, active_turns) -> str:
    if turn is None:
        return "idle"
    status = turn.get("status")
    if status in _TERMINAL or status == "blocked":
        return status
    if status not in _OPEN:
        raise snapshot.corrupt()
    return "working" if turn["turnId"] in active_turns else "blocked"


def _coordination_wait(call) -> bool:
    """Use admitted inline metadata, never raw args or an artifact read."""
    prepared = call.get("prepared")
    if not isinstance(prepared, dict):
        return False
    return ((call.get("name") == "conversation_observe"
             and prepared.get("wait") is True)
            or (call.get("name") == "conversation_message"
                and prepared.get("mode") == "ask"))


def _last_event(records) -> str | None:
    times = []
    for record in records:
        for field in _TIME_FIELDS:
            value = record.get(field)
            if value is None:
                continue
            times.append((_timestamp(value), value))
    return max(times)[1] if times else None


def _timestamp(value) -> datetime:
    """Validate a saved instant without inventing or normalizing its value."""
    if not isinstance(value, str):
        raise snapshot.corrupt()
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            raise ValueError
    except ValueError:
        raise snapshot.corrupt() from None
    return parsed


def _manual_status(records, request, attempts, owner) -> str:
    """Status of a manual summary follows its operation, not an input."""
    operation = records.get("compaction-op:" + owner["operationId"])
    if not isinstance(operation, dict):
        raise snapshot.corrupt()
    if operation.get("status") == "cancelled":
        return "cancelled"
    if request.get("result") is not None or any(
            attempt.get("status") == "succeeded" for attempt in attempts):
        return "completed"
    if operation.get("status") == "failed":
        return "failed"
    if not attempts:
        return "pending"
    latest = attempts[-1].get("status")
    if latest == "failed":
        return "failed"
    if latest == "pending":
        return "running" if operation.get("status") in ("pending", "blocked") else "unknown"
    raise snapshot.corrupt()


def _owner_status(inputs, turns, owner) -> str:
    record = inputs.get(owner["submissionId"])
    if record is None or record.get("status") not in INPUT_STATUSES:
        raise snapshot.corrupt()
    turn_id = owner["turnId"]
    if turn_id is None:
        return record["status"]
    turn = turns.get(turn_id)
    if turn is None or not isinstance(turn.get("status"), str):
        raise snapshot.corrupt()
    return turn["status"]


def _request_status(ref, request, attempts, owner_status, active,
                    records) -> str:
    if request.get("result") is not None or any(
            attempt.get("status") == "succeeded" for attempt in attempts):
        return "completed"
    if owner_status in _STOPPED:
        return "cancelled"
    if not attempts:
        return "pending"
    latest = attempts[-1]
    number = latest.get("number")
    # A cancelled attempt, or the interrupt decision for that ordinal, is not
    # still running. Its observed usage stays on the attempt record.
    if (latest.get("status") == "cancelled"
            or records.get("interrupt:%s:%s" % (ref, number)) is not None):
        return "cancelled"
    if latest.get("status") == "failed":
        return "failed"
    if latest.get("status") != "pending":
        raise snapshot.corrupt()
    return "running" if _pending_active(ref, owner_status, active) else "unknown"


def _pending_active(ref, owner_status, active) -> bool:
    """A pending dispatch is live only while its original owner is unfinished."""
    return owner_status not in (*_TERMINAL, *_STOPPED) and ref in active


def _partials(records, requests, attempts, bindings, runtime, visible) -> list:
    """Bind the process-held preview drafts to their committed identities.

    Retention is the holding handle's own qualification — the runtime list
    already names only drafts its process decided to keep — so this
    projection checks the original attempt identity and the committed owner
    identity, not dispatch liveness or request/owner lifecycle.
    """
    entries = []
    for preview in snapshot.runtime_list(runtime, "partials"):
        if not isinstance(preview, dict):
            raise ServiceError("invalid-input", 400)
        ref = preview.get("requestRef")
        number = preview.get("attempt")
        blocks = preview.get("blocks")
        if (not isinstance(ref, str) or type(number) is not int or number < 1
                or not isinstance(blocks, list)):
            raise ServiceError("invalid-input", 400)
        if ref not in visible or ref not in bindings:
            continue
        owner, cid = bindings[ref]
        items = attempts.get(ref, ())
        if (not items or items[-1]["number"] != number
                or items[-1].get("status") == "cancelled"):
            continue
        if records.get("interrupt:%s:%s" % (ref, number)) is not None:
            continue
        if any(field in preview and preview[field] != committed
               for field, committed in (("conversationId", cid),
                                        ("turnId", owner["turnId"]))):
            continue
        entries.append({"requestRef": ref, "attempt": number,
                        "conversationId": cid, "turnId": owner["turnId"],
                        "blocks": clone(blocks)})
    return entries
