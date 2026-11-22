"""Explicit recovery for interrupted recall synthesis (design section 5).

Row 1 (declared, not dispatched) and row 3 (pending attempt) are not resumed
here: existing settlement closes them with no extra sample. Row 2 completes
the one frozen request. Row 4 pairs a saved candidate or definite failure
once, without searching or sampling again. Row 5 is already paired and is
skipped so the receipt is only reread.
"""

import json

from ..core.execution.compaction import _conversation_carrier
from ..core.model.request import parse_recall_link
from ..core.recall.synthesis import (build_recall_receipt,
                                     validate_synthesis_result)
from ..core.surface import snapshot
from ..core.tool import receipt
from ..errors import ServiceError
from ..util.time import expired
from .recall import (_history_of, _identity_of, execute_synthesis_attempt,
                     resolve_candidates)


def _corrupt():
    return ServiceError("corrupt-session", 503)


def unfinished_recalls(session, request_id) -> list:
    """Row 2 and row 4 positions owned by one input."""
    records = session._journal.records
    found = []
    for key, value in records.items():
        if (not key.startswith("request:") or not isinstance(value, dict)
                or value.get("purpose") != "recall"):
            continue
        owner = value.get("owner")
        if not isinstance(owner, dict) or owner.get("submissionId") != request_id:
            continue
        recall_ref = key[len("request:"):]
        link = parse_recall_link(value.get("recallFor"))
        call = records.get("call:" + link["callRef"])
        if not isinstance(call, dict):
            raise _corrupt()
        if call.get("status") != "running":
            continue
        if call.get("dispatchStarted") is False:
            continue
        conversation_key = owner.get("conversationKey")
        if not isinstance(conversation_key, str) or not conversation_key:
            raise _corrupt()
        conversation = records.get(conversation_key)
        if (not isinstance(conversation, dict)
                or not isinstance(conversation.get("conversationId"), str)):
            raise _corrupt()
        if _receipted(records, conversation["conversationId"], link["callRef"]):
            continue
        answer = records.get("request:" + link["answerRef"])
        if not isinstance(answer, dict) or answer.get("purpose") != "answer":
            raise _corrupt()
        attempts = snapshot.attempts(records).get(recall_ref, [])
        if len(attempts) > 1:
            raise _corrupt()
        position = {
            "recall_ref": recall_ref,
            "request": value,
            "link": link,
            "answer": answer,
            "call": call,
            "conversation_key": conversation_key,
        }
        if not attempts:
            position["stage"] = "frozen"
            found.append(position)
            continue
        only = attempts[0]
        status = only.get("status")
        if status == "pending":
            continue
        if status == "succeeded":
            position["stage"] = "candidate"
            position["attempt"] = only
            found.append(position)
            continue
        if status == "failed":
            code = (only.get("error") or {}).get("code")
            if code in (None, "stop-unknown", "deadline", "cancelled"):
                continue
            position["stage"] = "failed-definite"
            position["attempt"] = only
            found.append(position)
    return found


def interrupted_recall(session):
    """The recovering input's resumable recall, unless stop or deadline won."""
    pending = session._recovering
    if pending is None:
        return None
    submission, record = pending
    if (session._stopped_terminal(record) is not None
            or expired(record.get("deadlineAt"))):
        return None
    positions = [item for item in unfinished_recalls(session, record["requestId"])
                 if _continuable(session, item["conversation_key"])]
    if not positions:
        return None
    return submission, record, positions


async def resume_interrupted_recall(session, record, positions) -> str:
    """Pair every open row 2 or row 4 call once. Returns paired or blocked."""
    session._ensure_child_carriers()
    for position in positions:
        if session._closing or session._input_settled(record["requestId"]):
            return "stopped"
        if expired(record.get("deadlineAt")):
            raise ServiceError("deadline")
        call = session._journal.records.get("call:" + position["link"]["callRef"])
        if not isinstance(call, dict) or call.get("status") != "running":
            continue
        carrier = _conversation_carrier(session, position["answer"])
        try:
            content, recall_ref = await _one(session, carrier, record, position)
        except ServiceError as error:
            if error.code == "cancelled":
                return "stopped"
            if error.code == "authorization-unavailable":
                return "blocked"
            if error.code == "forbidden":
                _pair_failure(carrier, record, position, "forbidden")
            raise
        if session._closing or session._input_settled(record["requestId"]):
            return "stopped"
        if expired(record.get("deadlineAt")):
            raise ServiceError("deadline")
        _pair_success(carrier, record, position, content, recall_ref)
    return "paired"


async def _one(session, carrier, record, position) -> tuple:
    bound = _history_of(session, position["answer"], position["link"]["answerRef"])
    identity = _identity_of(session, bound)
    selected = resolve_candidates(bound, identity, position["link"]["candidates"])
    if position["stage"] == "frozen":
        return await execute_synthesis_attempt(
            carrier, record, position["recall_ref"], position["request"],
            position["link"], bound, selected)
    session._check("read")
    from .recall import _authorize_item

    for item in selected:
        _authorize_item(session, bound, item)
    session._check("execute", model=position["request"]["model"])
    if session._closing or session._input_settled(record["requestId"]):
        raise ServiceError("cancelled")
    if expired(record.get("deadlineAt")):
        raise ServiceError("deadline")
    candidate = None
    if position["stage"] == "candidate":
        candidate = validate_synthesis_result(
            _saved_result(position["attempt"]),
            {item["ref"] for item in selected})
    _result, content = build_recall_receipt(
        position["link"]["status"], selected, position["link"]["query"],
        position["link"]["cap"], position["link"]["next"], candidate)
    return content, position["recall_ref"]


def _saved_result(attempt) -> dict:
    stop = attempt.get("stop")
    if stop not in ("stop", "tools", "length"):
        raise _corrupt()
    text = attempt.get("text")
    return {"stop": stop, "text": text if isinstance(text, str) else "",
            "toolCalls": []}


def _declared(carrier, call_ref) -> dict:
    """The assistant declaration that owns one call, including its provider id."""
    for message in carrier._messages:
        if message.get("role") != "assistant":
            continue
        for entry in message.get("toolCalls") or ():
            if isinstance(entry, dict) and entry.get("callRef") == call_ref:
                return entry
    raise _corrupt()


def _pair_success(carrier, _record, position, content, recall_ref) -> None:
    call_ref = position["link"]["callRef"]
    if not isinstance(content, str):
        raise ServiceError("internal-error", 500)
    try:
        page = json.loads(content)
    except (ValueError, TypeError):
        raise ServiceError("internal-error", 500) from None
    if len(content.encode("utf-8")) > position["link"]["cap"]:
        raise ServiceError("context-budget")
    current = carrier._calls.get(call_ref)
    if current is None or current.get("status") != "running":
        return
    declared = _declared(carrier, call_ref)
    terminal = {**current, "status": "succeeded", "evidence": {"value": page},
                "recallRequestRef": recall_ref}
    receipt.commit(carrier, terminal, receipt.tool_value(
        current["turnId"], declared, content, False))
    receipt.close_recovered_tail(
        carrier, current["turnId"], current["requestId"], call_ref)


def _pair_failure(carrier, _record, position, code) -> None:
    call_ref = position["link"]["callRef"]
    current = carrier._calls.get(call_ref)
    if current is None or current.get("status") != "running":
        return
    declared = _declared(carrier, call_ref)
    receipt.commit_closed(
        carrier, current, "failed", code, None, declared, current["turnId"])
    receipt.close_recovered_tail(
        carrier, current["turnId"], current["requestId"], call_ref)


def _receipted(records, conversation_id, call_ref) -> bool:
    prefix = "message:" + conversation_id + ":"
    for key, value in records.items():
        if not key.startswith(prefix) or not isinstance(value, dict):
            continue
        if value.get("role") == "tool" and value.get("callRef") == call_ref:
            return True
    return False


def _continuable(session, key) -> bool:
    from ..core.conversation.main import RECORD_KEY

    if key == RECORD_KEY:
        return session.interactive
    if key in getattr(session, "_children", {}):
        return True
    return key in getattr(session, "_investigations", {})


async def continue_after_recall(session, submission, record, positions) -> None:
    """Continue each conversation whose recall call was just paired."""
    from ..core.conversation.delegation import child as delegation_child
    from ..core.conversation.main import RECORD_KEY
    from ..core.execution.interactive import run_turn
    from ..core.execution.workflow import investigation
    from .workflow import WorkflowContext

    keys = []
    for position in positions:
        if position["conversation_key"] not in keys:
            keys.append(position["conversation_key"])
    for key in keys:
        if session._closing or session._input_settled(record["requestId"]):
            return
        if key in session._children:
            carrier = session._children[key]
            if carrier.conversation.get("status") != "working":
                continue
            delegation_child.resume_after_restart(session, carrier.turn_id)
            await delegation_child.drive(session, carrier)
    for key in keys:
        if session._closing or session._input_settled(record["requestId"]):
            return
        if session._is_blocked_checkpoint(
                session._inputs.get(record["requestId"], record)):
            return
        if session.interactive and key == RECORD_KEY:
            turn = session._turns.get(record.get("turnId"))
            if turn is None or turn["status"] != "running":
                continue
            delegation_child.resume_after_restart(session, turn["turnId"])
            session._active = record["requestId"]
            try:
                await run_turn(session, submission,
                               session._inputs[record["requestId"]])
            finally:
                if session._active == record["requestId"]:
                    session._active = None
            continue
        if key in session._investigations:
            carrier = session._investigations[key]
            delegation_child.resume_after_restart(session, carrier.turn_id)
            context = WorkflowContext(session, submission, record)
            run = investigation.InvestigationRun(carrier, context._execution_check)
            try:
                await investigation.drive(
                    session, submission, record, run, context._revoke)
            finally:
                context._revoke()
