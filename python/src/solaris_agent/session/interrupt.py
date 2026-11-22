"""Persistent invalidation of one started interactive main answer."""

from ..core.conversation import RECORD_KEY, append_messages
from ..core.conversation.main import message_key
from ..core.surface import snapshot
from ..errors import ServiceError
from ..util.time import expired, now, parse
from .status import OPEN_TURNS
from .submission import Submission

NOTICE = "本轮回答采样已被打断。"


def latest_answer(session, turn_id):
    records = session._journal.records
    for key in reversed(records):
        if not key.startswith("request:"):
            continue
        ref, request = key[8:], records[key]
        owner = request.get("owner", {})
        if (request.get("origin") == "interactive-turn"
                and request.get("purpose") == "answer"
                and owner.get("turnId") == turn_id
                and owner.get("conversationKey") == RECORD_KEY):
            return ref, request
    return None


def last_input(session, turn_id):
    return next((item for item in reversed(session._inputs.values())
                 if item.get("turnId") == turn_id and "interrupt" in item), None)


def candidate(session, turn_id):
    answer = latest_answer(session, turn_id)
    if answer is None or "result" in answer[1]:
        return None
    ref = answer[0]
    records = session._journal.records
    attempts = snapshot.attempts(records).get(ref, ())
    if not attempts or attempts[-1].get("status") != "pending":
        return None
    number = attempts[-1]["number"]
    observed = session._attempt_observations.get((ref, number))
    if (observed is None or not observed.started
            or f"interrupt:{ref}:{number}" in records):
        return None
    return {"requestRef": ref, "attempt": number}


def admit(session, record, entry_branch, captured, at):
    request_id, turn_id = record["requestId"], record["turnId"]
    branch = session._journal.records["current"]["branchId"]
    if branch != entry_branch or branch != record["branchId"]:
        raise ServiceError("stale-branch", 409)
    turn = session._turns.get(turn_id)
    owner = session._inputs.get(turn["requestId"]) if turn else None
    if owner is None or owner.get("turnId") != turn_id:
        raise ServiceError("turn-not-found", 404)
    if owner["branchId"] != branch or any(
            item.get("branchId") == branch and item.get("turnId") != turn_id
            and session._turns.get(item.get("turnId"), {}).get("status") in OPEN_TURNS
            for item in session._inputs.values()):
        raise ServiceError("turn-mismatch", 409)
    deadline = session._effective_record(owner).get("deadlineAt")
    if (turn["status"] not in OPEN_TURNS or session._stopped_turn(turn)
            or deadline and parse(deadline) <= parse(at)):
        raise ServiceError("turn-finished", 409)
    if (session._closing or turn["status"] != "running" or captured is None
            or candidate(session, turn_id) != captured):
        raise ServiceError("no-interruptible-answer", 409)
    ref, number = captured["requestRef"], captured["attempt"]
    record.update(status="pending", interrupt=captured)
    index = session.conversation["messageCount"]
    decision = {**captured, "index": index, "requestId": request_id,
                "branchId": branch, "turnId": turn_id}
    observed = session._attempt_observations[(ref, number)]
    batch = [{"id": "input:" + request_id, "value": record},
             {"id": f"interrupt:{ref}:{number}", "value": decision},
             {"id": f"attempt:{ref}:{number}", "value": observed.freeze(
                 session._attempt_record(ref, number))}]
    append_messages(batch, session.conversation, [{"role": "system",
                    "kind": "interrupt", "content": NOTICE, "turnId": turn_id,
                    "requestId": request_id}])
    try:
        session._append(batch)
    except ServiceError:
        # An acknowledgement can be lost after Journal published this exact batch.
        if session._journal.records.get(f"interrupt:{ref}:{number}") != decision:
            raise
    session._apply_batch(batch)
    submission = Submission(request_id)
    session._submissions[request_id] = submission
    observed.interrupt()
    return submission


def settle(session, ref, number):
    """Commit only this invalidated attempt, including its drain-time usage."""
    if f"interrupt:{ref}:{number}" not in session._journal.records:
        return False
    at = now()
    attempt = session._attempt_record(ref, number)
    if not session._closing and attempt["status"] == "pending":
        terminal = session._freeze_attempt(ref, {**attempt, "status": "cancelled",
                                                 "finishedAt": at})
        session._append([{"id": f"attempt:{ref}:{number}", "value": terminal}])
        session._seal_attempt(ref, terminal)
    return True


def resume_position(session, submission, record, correction):
    """Resolve the committed continuation after the recovery execute gate."""
    if session._recovering is None or session._closing:
        return False
    turn_id = record["turnId"]
    turn = session._turns[turn_id]
    if turn["status"] != "running":
        session._recovering = None
        return False
    deadline_passed = expired(session._effective_record(record).get("deadlineAt"))
    if session._recovering is None or session._closing or session._turns[turn_id]["status"] != "running":
        return False
    if session._stopped_turn(turn) or deadline_passed:
        session._recovering = None
        old = correction["interrupt"]
        settle(session, old["requestRef"], old["attempt"])
        session._fail_input(submission, record, "deadline", interrupted=True)
        return True
    old = correction["interrupt"]
    answer = latest_answer(session, turn_id)
    if answer is None:
        raise ServiceError("corrupt-session", 503)
    ref, request = answer
    session._recovering = None
    settle(session, old["requestRef"], old["attempt"])
    if session._closing or session._turns[turn_id]["status"] != "running":
        return False
    if ref != old["requestRef"]:
        attempts = snapshot.attempts(session._journal.records).get(ref, ())
        if attempts and ("result" not in request or any(
                item.get("responseRef") == ref for item in session._messages)):
            session._fail_input(submission, record, "result-unknown", interrupted=True)
            return True
    from ..core.conversation.delegation import child
    child.resume_after_restart(session, turn_id)
    frozen = None if ref == old["requestRef"] else answer
    claimed = turn.get("resumeAfterInterrupt") == correction["requestId"]
    session._drive(submission, record, resume_ref=(frozen, claimed))
    return True


def validate(session):
    journal = session._journal
    slots, inputs, notices = set(), set(), set()
    for key, decision in journal.records.items():
        if key.startswith("message:") and isinstance(decision, dict) and decision.get("kind") == "interrupt":
            index = decision.get("index")
            if type(index) is not int or key != message_key(session.conversation["conversationId"], index):
                raise ServiceError("corrupt-session", 503)
            notices.add(index)
        if not key.startswith("interrupt:"):
            continue
        if not isinstance(decision, dict):
            raise ServiceError("corrupt-session", 503)
        ref, number = decision.get("requestRef"), decision.get("attempt")
        index, rid = decision.get("index"), decision.get("requestId")
        if (not isinstance(ref, str) or type(number) is not int or number < 1
                or type(index) is not int or not 0 <= index < len(session._messages)
                or not isinstance(rid, str) or key != f"interrupt:{ref}:{number}"):
            raise ServiceError("corrupt-session", 503)
        item = session._inputs.get(rid, {})
        turn_id = item.get("turnId")
        slot = session._messages[index]
        request = journal.records.get("request:" + ref)
        attempt = session._attempt_record(ref, number)
        if not isinstance(request, dict) or not isinstance(attempt, dict):
            raise ServiceError("corrupt-session", 503)
        owner = request.get("owner")
        birth = journal.versions("input:" + rid)
        seq = journal.first_commit_seq(key)
        if (not isinstance(owner, dict)
                or item.get("interrupt") != {"requestRef": ref, "attempt": number}
                or not isinstance(turn_id, str) or decision.get("turnId") != turn_id
                or item.get("branchId") != decision.get("branchId")
                or attempt.get("number") != number or attempt.get("status") not in ("pending", "cancelled")
                or request.get("origin") != "interactive-turn" or request.get("purpose") != "answer"
                or "result" in request or owner.get("turnId") != turn_id
                or owner.get("conversationKey") != RECORD_KEY
                or owner.get("submissionId") != session._turns.get(turn_id, {}).get("requestId")
                or not birth or birth[0][0] != seq or birth[0][1].get("status") != "pending"
                or any(birth[0][1].get(field) != item.get(field)
                       for field in ("requestId", "turnId", "branchId", "interrupt"))
                or journal.first_commit_seq(message_key(session.conversation["conversationId"], index)) != seq
                or slot.get("kind") != "interrupt" or slot.get("role") != "system"
                or slot.get("requestId") != rid or slot.get("turnId") != turn_id
                or slot.get("content") != NOTICE or index in slots or rid in inputs):
            raise ServiceError("corrupt-session", 503)
        inputs.add(rid)
        slots.add(index)
    if (slots != notices
            or any(("interrupt" in item or item["status"] == "pending") and rid not in inputs
                   for rid, item in session._inputs.items())):
        raise ServiceError("corrupt-session", 503)
