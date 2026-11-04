"""Conversation investigation loop and model history."""
from ...config import clone
from ...errors import ServiceError
from .._state import change, now, uid
from ..context import model_messages, physical_prefix_count
from . import _delegation as delegates


MISSING_END_FEEDBACK = "Runtime feedback: The investigation is not complete because end was not called. Continue using the existing evidence and call end alone with arguments matching its schema when ready. Do not repeat completed tool calls merely to finish."


def model_history(stored, c, *, prefix=None):
    history = dict(id=c["id"], count=c["messageCount"], ref=c["historyRef"])
    if stored.records.get("current"):
        history.update(branchId=stored.records["current"]["branchId"], head=stored.records["current"]["head"])
    if c.get("notes"):
        history["notes"] = clone(c["notes"])
    if c.get("compaction"):
        history["compaction"] = c["compaction"]
    if prefix is not None:
        history["configurationPrefix"] = clone(prefix)
        history["replacePrefixCount"] = physical_prefix_count(stored.records, history)
    return history


async def investigate(stored, conversation_key, request_id, epoch):
    c = stored.records["conversation:" + conversation_key]
    token = delegates.execution.set((stored, conversation_key, c["turn"]["id"]))
    try:
        for child in delegates.children(stored, c):
            delegates.start(stored, child, request_id, epoch)
        await stored._investigate(conversation_key, request_id, epoch)
    finally:
        delegates.execution.reset(token)


async def _investigate(stored, conversation_key, request_id, epoch):
    key = "conversation:" + conversation_key
    limits = stored.execution_config(stored.input(request_id))["limits"]
    while stored.live(epoch, request_id):
        c = stored.records[key]
        if c["turn"].get("terminal"):
            return
        if not await stored.execution_allowed(epoch, request_id, deadline_at=c["turn"]["deadlineAt"]):
            return
        if now() >= c["turn"]["deadlineAt"]:
            await stored.save_stop(request_id, "cancelled", "deadline", epoch)
            return
        execution = stored.execution_config(stored.input(request_id))
        role = execution["configurations"][c["configurationKey"]]
        if await delegates.consume(stored, conversation_key, request_id, epoch):
            continue
        if c["turn"].get("batch"):
            batch = c["turn"]["batch"]
            exclusive_error = (stored.init["kind"] in ("workflow", "loop") or c.get("parent")) and len(batch) > 1 and any(stored.records["call:"+ref]["name"] == "end" for ref in batch)
            for ref in batch:
                if exclusive_error:
                    await stored.tool_message(ref, "Tool error: end-exclusive-batch.", "failed", request_id, epoch, "end-exclusive-batch", "not-executed")
                else:
                    await stored.execute_tool(ref, request_id, epoch)
                if not stored.live(epoch, request_id):
                    return
            c = clone(stored.records[key])
            if any(not stored.records["call:"+ref].get("outcome") for ref in c["turn"]["batch"]):
                raise ServiceError("unclosed-tool-batch")
            end = next((stored.records["call:"+ref] for ref in c["turn"]["batch"] if stored.records["call:"+ref]["name"] == "end" and stored.records["call:"+ref].get("outcome") == "completed"), None)
            del c["turn"]["batch"]
            if end:
                await delegates.wait(stored, c, delegates.children(stored, c), request_id, epoch, finish=True)
                if not await stored.tool_allowed(end, request_id, epoch):
                    if stored.live(epoch, request_id):
                        raise ServiceError("tool-permission-denied")
                    return
                async with stored.storage:
                    if not stored.live(epoch, request_id):
                        return
                    if now() >= c["turn"]["deadlineAt"]:
                        await stored._save_stop(request_id, "cancelled", "deadline")
                        return
                    c = clone(stored.records[key])
                    c["turn"].pop("batch", None)
                    if not delegates.pending(stored, c):
                        c["turn"].update(terminal={"status": "completed", "callRef": end["callRef"]}, terminalAt=now())
                    await stored._active_commit(epoch, request_id, lambda: [change(key, c)])
                if c["turn"].get("terminal"):
                    return
                continue
            await stored.active_commit(epoch, request_id, lambda: [change(key, c)])
            continue
        if not c["turn"].get("request"):
            if c["turn"]["modelCalls"] >= limits["maxModelCalls"]:
                raise ServiceError("model-call-limit")
            owner = dict(conversationKey=conversation_key, turnId=c["turn"]["id"], configurationKey=c["configurationKey"],
                         deadlineAt=c["turn"]["deadlineAt"], submissionId=stored.input(request_id)["submissionId"])
            history = stored.model_history(c)
            selected_model_tools = stored.turn_tools(c, stored.input(request_id))
            if stored.init["kind"] == "interactive" and conversation_key == "main":
                prefix = model_messages(execution, role, selected_model_tools)
                if execution.get("delegation"):
                    prefix[0]["content"] += f"\n\nYour conversation ID is {c['id']}; generation {c.get('generation', 0)}."
                history = stored.model_history(c, prefix=prefix)
            request, appended = stored.prepare_request(role, history, owner, selected_model_tools, execution)
            if stored.init["kind"] == "interactive" and conversation_key == "main":
                request["messageId"] = uid()
            request_key = "request:" + request["requestRef"]
            await stored.active_commit(epoch, request_id, lambda: [change(request_key, request), *appended,
                change(key, {**c, "turn": {**c["turn"], "modelCalls": c["turn"]["modelCalls"]+1, "request": request_key}})])
            continue
        result = await stored.sample(c["turn"]["request"], role, request_id, epoch)
        if not result:
            return
        if (stored.init["kind"] in ("workflow", "loop") or c.get("parent")) and result["stop"] == "stop" and not result.get("toolCalls"):
            turn_id = c["turn"]["id"]
            request_key = stored.records[key]["turn"].get("request")
            if not await stored.execution_allowed(epoch, request_id, role["model"], c["turn"]["deadlineAt"]):
                return
            async with stored.storage:
                c = clone(stored.records[key])
                if (not stored.live(epoch, request_id) or c["turn"]["id"] != turn_id
                        or c["turn"].get("request") != request_key or c["turn"].get("terminal")
                        or stored.records[request_key].get("result") != result):
                    return
                if now() >= c["turn"]["deadlineAt"]:
                    await stored._save_stop(request_id, "cancelled", "deadline")
                    return
                del c["turn"]["request"]
                has_reasoning = any(block["type"] == "reasoning" for block in result["blocks"])
                messages = ([{"role": "assistant", "content": result["text"], "blocks": clone(result["blocks"]),
                              **({"responseRef": stored.records[request_key]["requestRef"]}
                                 if stored.records[request_key].get("resultBody") else {})}]
                            if result["text"].strip() or has_reasoning else [])
                messages.append({"role": "system", "content": MISSING_END_FEEDBACK})
                await stored._active_commit(epoch, request_id, lambda: stored.conversation_changes(c, messages))
            continue
        if not await stored.execution_allowed(epoch, request_id, role["model"], c["turn"]["deadlineAt"]):
            return
        c = clone(stored.records[key])
        request_record = stored.records[c["turn"]["request"]]
        message_id = request_record.get("messageId")
        has_response_body = bool(request_record.get("resultBody"))
        response_ref = request_record["requestRef"] if has_response_body else None
        c["turn"].pop("request")
        if result["stop"] == "length":
            raise ServiceError("truncated-output")
        message = dict(role="assistant", content=result["text"], blocks=clone(result["blocks"]))
        if has_response_body:
            message["responseRef"] = response_ref
        if message_id:
            message["messageId"] = message_id
        if result["stop"] == "stop":
            if not result["text"].strip() or result.get("toolCalls"):
                raise ServiceError("invalid-output")
            await delegates.wait(stored, c, delegates.children(stored, c), request_id, epoch, finish=True)
            if delegates.pending(stored, c):
                await stored.active_commit(epoch, request_id, lambda: [change(key, c)])
                continue
            async with stored.storage:
                if not stored.live(epoch, request_id):
                    return
                c = clone(stored.records[key])
                c["turn"].pop("request", None)
                if delegates.pending(stored, c):
                    await stored._active_commit(epoch, request_id, lambda: [change(key, c)])
                    continue
                terminal = {"status": "completed", "text": result["text"]}
                if response_ref:
                    terminal["responseRef"] = response_ref
                c["turn"].update(terminal=terminal, terminalAt=now())
                changes = stored.conversation_changes(c, [message])
                if stored.init["kind"] == "interactive" and conversation_key == "main":
                    input_terminal = {"status": "completed", "output": result["text"]}
                    if response_ref:
                        input_terminal["responseRef"] = response_ref
                    changes.append(change("input:" + request_id, {**stored.input(request_id),
                                                                    "terminal": input_terminal,
                                                                    "terminalAt": now()}))
                await stored._active_commit(epoch, request_id, lambda: changes)
            return
        calls = result.get("toolCalls", [])
        if (not calls or len(calls) > 64 or len({v["id"] for v in calls}) != len(calls)
                or any(not v.get("id") or not v.get("name") or not isinstance(v.get("arguments"), str) for v in calls)):
            raise ServiceError("invalid-tool-calls")
        batch = [dict(callRef=uid(), conversationKey=conversation_key, turnId=c["turn"]["id"],
                      submissionId=stored.input(request_id)["submissionId"], responseRef=response_ref,
                      providerCallId=v["id"], name=v["name"], rawArguments=v["arguments"],
                      deadlineAt=c["turn"]["deadlineAt"] if v["name"] in (*delegates.SYSTEM_TOOLS, "end") else min(c["turn"]["deadlineAt"], now()+limits["toolTimeoutMs"]), attempts=0) for v in calls]
        c["turn"]["batch"] = [b["callRef"] for b in batch]
        c["turn"]["toolCalls"] += len(batch)
        message["toolCalls"] = calls
        await stored.active_commit(epoch, request_id, lambda: [*stored.conversation_changes(c, [message]), *[change("call:" + v["callRef"], v) for v in batch]])
        if c["turn"]["toolCalls"] > limits["maxToolCalls"]:
            raise ServiceError("tool-call-limit")
