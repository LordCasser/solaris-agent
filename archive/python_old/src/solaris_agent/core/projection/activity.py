"""Read-only activity projections from the current Journal snapshot."""
import hashlib

from ...errors import ServiceError


def snapshot_records(stored):
    current = stored.records.get("current")
    if current:
        return stored.journal.records.indexes.view(current["head"]), stored.journal.seq
    return stored.records, stored.journal.seq


def _conversation_status(stored, conversation):
    turn = conversation.get("turn")
    if not turn:
        return "idle"
    terminal = turn.get("terminal")
    if terminal:
        return terminal["status"] if terminal["status"] in ("completed", "failed", "cancelled") else "failed"
    if turn.get("stop"):
        return "blocked"
    task = _task_for_conversation(stored, conversation)
    if task and not task.done():
        return "working"
    return "blocked"


def _task_for_conversation(stored, conversation):
    if conversation.get("parent"):
        return stored.child_jobs.get(conversation["key"])
    return stored.job or stored.triggering


def _conversation_activity(stored, records, conversation):
    turn = conversation.get("turn")
    if not turn or turn.get("terminal"):
        return "idle"
    if turn.get("request"):
        return "model"
    if turn.get("batch"):
        calls = [records.get("call:" + ref) for ref in turn["batch"]]
        if any(call and not call.get("outcome") for call in calls):
            return "tool"
    return "waiting"


def _last_event_times(records, conversations):
    by_key = {value["key"]: value for value in conversations}
    times = {key: [] for key in by_key}
    requests = {value.get("requestRef"): value for key, value in records.items()
                if key.startswith("request:")}
    attempts_by_ref = {}
    conversations_by_submission = {}
    for conversation in conversations:
        if conversation.get("ownerSubmissionId"):
            conversations_by_submission.setdefault(conversation["ownerSubmissionId"], []).append(conversation["key"])
    for key, value in records.items():
        if key.startswith("input:"):
            for conversation_key in conversations_by_submission.get(value.get("submissionId"), ()):
                times[conversation_key].extend(t for t in (value.get("acceptedAt"), value.get("terminalAt")) if type(t) is int)
        elif key.startswith("call:") and value.get("conversationKey") in by_key:
            if type(value.get("terminalAt")) is int:
                times[value["conversationKey"]].append(value["terminalAt"])
        elif key.startswith("attempt:"):
            attempts_by_ref.setdefault(value.get("requestRef"), []).append(value)
    origins = {}
    def conversation_for(request_ref, seen=None):
        if request_ref in origins:
            return origins[request_ref]
        request = requests.get(request_ref)
        if not request:
            return None
        key = request.get("owner", {}).get("conversationKey")
        if key in by_key:
            origins[request_ref] = key
            return key
        source = request.get("summaryFor")
        seen = set() if seen is None else seen
        if source and source not in seen:
            seen.add(source)
            key = conversation_for(source, seen)
            origins[request_ref] = key
            return key
        origins[request_ref] = None
        return None
    for request_ref, attempts in attempts_by_ref.items():
        key = conversation_for(request_ref)
        if key:
            times[key].extend(attempt["recordedAt"] for attempt in attempts if type(attempt.get("recordedAt")) is int)
    for conversation in conversations:
        terminal_at = conversation.get("turn", {}).get("terminalAt")
        if type(terminal_at) is int:
            times[conversation["key"]].append(terminal_at)
    return {key: max(values) if values else None for key, values in times.items()}


def _task_for_request(stored, records, request):
    owner = request.get("owner", {})
    item = next((value for key, value in records.items()
                 if key.startswith("input:") and value.get("submissionId") == owner.get("submissionId")), None)
    if not item or item.get("terminal") or item.get("stop"):
        return False
    if owner.get("conversationKey"):
        conversation = records.get("conversation:" + owner["conversationKey"])
        if (not conversation or conversation.get("turn", {}).get("id") != owner.get("turnId")
                or conversation.get("turn", {}).get("terminal") or conversation.get("turn", {}).get("stop")):
            return False
    elif stored.current() and stored.current().get("submissionId") != owner.get("submissionId"):
        return False
    if owner.get("conversationKey") == "main":
        task = stored.job
    elif owner.get("conversationKey"):
        conversation = records.get("conversation:" + owner["conversationKey"])
        task = _task_for_conversation(stored, conversation) if conversation else None
    else:
        task = stored.job or stored.triggering
    return bool(stored.ready and task and not task.done())


def _origin_conversation(records, request, seen=None):
    owner = request.get("owner", {})
    key = owner.get("conversationKey")
    if key and "conversation:" + key in records:
        return records["conversation:" + key]
    ref = request.get("summaryFor")
    if ref:
        seen = set() if seen is None else seen
        if ref in seen:
            raise ServiceError("corrupt-session", 503)
        seen.add(ref)
        source = next((item for key, item in records.items()
                       if key.startswith("request:") and item.get("requestRef") == ref), None)
        return _origin_conversation(records, source, seen) if source else None
    return None


def _loop_submission(records):
    loop = records.get("loop", {})
    request_id = loop.get("active")
    if request_id is None and loop.get("first"):
        candidates = [value for key, value in records.items()
                     if key.startswith("input:") and value.get("submissionId")]
        latest = max(candidates, key=lambda value: value.get("scheduledAt", value.get("acceptedAt", 0)),
                     default=None)
        request_id = latest.get("requestId") if latest else None
    item = records.get("input:" + request_id) if isinstance(request_id, str) else None
    return item.get("submissionId") if item else None


def _request_status(stored, records, request, attempts, requests_by_ref, attempts_by_ref):
    owner = request.get("owner", {})
    item = next((value for key, value in records.items()
                 if key.startswith("input:") and value.get("submissionId") == owner.get("submissionId")), None)
    if request.get("result") or attempts and attempts[-1].get("outcome") == "result":
        return "completed"
    if request.get("replacedBy"):
        replacement = requests_by_ref.get(request["replacedBy"])
        if replacement:
            replacement_attempts = sorted(attempts_by_ref.get(replacement["requestRef"], ()),
                                          key=lambda item: item["number"])
            return _request_status(stored, records, replacement, replacement_attempts,
                                   requests_by_ref, attempts_by_ref)
    stop = request.get("stop") or (item or {}).get("stop")
    if stop:
        return "cancelled" if stop.get("status") == "cancelled" else "failed"
    if attempts:
        latest = attempts[-1]
        if latest.get("outcome") == "error" and not latest.get("retryable"):
            return "failed"
        return "running" if _task_for_request(stored, records, request) else "unknown"
    return "pending"


def project(stored, records, commit_seq, conversation_id=None):
    if conversation_id is not None and (not isinstance(conversation_id, str) or not conversation_id):
        raise ServiceError("invalid-activity-scope")
    loop_submission = _loop_submission(records) if stored.init["kind"] == "loop" else None
    if stored.init["kind"] == "loop" and loop_submission is None:
        return dict(sessionId=stored.init["sessionId"], commitSeq=commit_seq, conversations=[], requests=[])
    conversations = [value for key, value in records.items() if key.startswith("conversation:")
                     and (loop_submission is None or value.get("ownerSubmissionId") == loop_submission)]
    by_key = {value["key"]: value for value in conversations}
    by_id = {value["id"]: value for value in conversations}
    if conversation_id is not None and conversation_id not in by_id:
        raise ServiceError("conversation-not-found", 404)
    if conversation_id is not None:
        conversations = [by_id[conversation_id]]

    last_event_at = _last_event_times(records, conversations)
    items = []
    for conversation in conversations:
        turn = conversation.get("turn", {})
        parent = conversation.get("parent")
        items.append(dict(
            conversationId=conversation["id"],
            # 会话 key（委派子会话形如 child:<turnId>:<key>）：观测面据此把
            # 子会话映射回 planner 决策里的 direction（key ↔ capability/summary）。
            key=conversation.get("key"),
            parentConversationId=parent.get("conversationId") if parent else None,
            turnId=turn.get("id"), generation=conversation.get("generation", 0),
            status=_conversation_status(stored, conversation),
            activity=_conversation_activity(stored, records, conversation),
            modelCalls=turn.get("modelCalls", 0), toolCalls=turn.get("toolCalls", 0),
            lastEventAt=last_event_at[conversation["key"]],
        ))

    attempts_by_ref = {}
    requests_by_ref = {}
    for key, request in records.items():
        if key.startswith("request:"):
            requests_by_ref[request["requestRef"]] = request
    for key, attempt in records.items():
        if key.startswith("attempt:"):
            attempts_by_ref.setdefault(attempt["requestRef"], []).append(attempt)
    requests = []
    for key, request in records.items():
        if not key.startswith("request:"):
            continue
        if loop_submission is not None and request.get("owner", {}).get("submissionId") != loop_submission:
            continue
        conversation = _origin_conversation(records, request)
        cid = conversation["id"] if conversation else None
        if conversation_id is not None and cid != conversation_id:
            continue
        attempts = sorted(attempts_by_ref.get(request["requestRef"], ()), key=lambda item: item["number"])
        requests.append(dict(requestRef=request["requestRef"], purpose=request["purpose"],
                             status=_request_status(stored, records, request, attempts,
                                                    requests_by_ref, attempts_by_ref),
                             conversationId=cid))
    return dict(sessionId=stored.init["sessionId"], commitSeq=commit_seq,
                conversations=items, requests=requests)


def tool_events(stored, records, commit_seq, conversation_id=None):
    loop_submission = _loop_submission(records) if stored.init["kind"] == "loop" else None
    if stored.init["kind"] == "loop" and loop_submission is None:
        return {}
    conversations = {value["key"]: value for key, value in records.items()
                     if key.startswith("conversation:") and
                     (loop_submission is None or value.get("ownerSubmissionId") == loop_submission)}
    result = {}
    for key, call in records.items():
        if not key.startswith("call:"):
            continue
        if loop_submission is not None and call.get("submissionId") != loop_submission:
            continue
        conversation = conversations.get(call["conversationKey"])
        if conversation is None or conversation_id is not None and conversation["id"] != conversation_id:
            continue
        if call.get("evidence", {}).get("isError") is True:
            status = "failed"
        elif call.get("outcome"):
            status = {"succeeded": "completed", "failed": "failed", "not-executed": "not-executed",
                      "cancelled": "cancelled", "unknown": "unknown"}.get(call.get("factStatus"), "failed")
        elif not call.get("attempts"):
            status = "not-executed"
        else:
            task = _task_for_conversation(stored, conversation)
            turn = conversation.get("turn", {})
            active_owner = (turn.get("id") == call.get("turnId") and not turn.get("terminal")
                            and not turn.get("stop"))
            status = "running" if active_owner and stored.ready and task and not task.done() else "unknown"
        raw_arguments = call.get("rawArguments")
        args_digest = hashlib.sha256(raw_arguments.encode("utf-8")).hexdigest() if isinstance(raw_arguments, str) else None
        result[call["callRef"]] = dict(type="tool", sessionId=stored.init["sessionId"],
            commitSeq=commit_seq, conversationId=conversation["id"], turnId=call["turnId"],
            callRef=call["callRef"], name=call["name"], status=status, startedAt=call.get("startedAt"),
            endedAt=call.get("terminalAt"), argsDigest=args_digest)
    return result
