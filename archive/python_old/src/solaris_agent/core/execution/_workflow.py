"""Workflow-kind execution and WorkflowContext behavior."""
from ...config import clone, identifier
from ...errors import ServiceError
from .._state import change, invoke, now, uid
from ..context import model_messages


async def workflow(stored, request_id, epoch):
    from .. import WorkflowContext
    definition = stored.server._channels[stored.init["channel"]]
    workflow_key = "workflow:" + stored.input(request_id)["submissionId"]
    while await stored.execution_allowed(epoch, request_id):
        workflow = stored.records[workflow_key]
        if "candidate" in workflow:
            await stored.complete(workflow["candidate"], request_id, epoch)
            return
        active = workflow.get("active")
        if active:
            if active["kind"] == "conversation":
                await stored.investigate(active["key"], request_id, epoch)
            else:
                request = stored.records[active["ref"]]
                execution = stored.execution_config(stored.input(request_id))
                result = await stored.sample(active["ref"], execution["configurations"][request["owner"]["configurationKey"]], request_id, epoch)
                if result and (result["stop"] != "stop" or result.get("toolCalls")):
                    raise ServiceError("truncated-output" if result["stop"] == "length" else "unexpected-tool-call")
        if not await stored.execution_allowed(epoch, request_id):
            return
        context = WorkflowContext(stored, workflow_key, request_id, epoch)
        try:
            await stored.bounded(invoke(definition.advance, clone(stored.records[workflow_key]["checkpoint"]), context), stored.input(request_id)["deadlineAt"]-now())
        finally:
            context._open = False
        if not stored.live(epoch, request_id):
            return
        if not context._changed and (not context._requested or context._settled()):
            raise ServiceError("workflow-no-progress")


def fact_value_projection(stored, call, field):
    from ..projection.facts import value_projection
    return value_projection(stored, call, "arguments" if field == "prepared" else field)


# WorkflowContext behavior; the class in __init__.py only delegates.

def context__check(context):
    if not context._open or context._changed or not context._stored.live(context._epoch, context._request_id) or context._stored.records[context._key]["revision"] != context._revision:
        raise ServiceError("stale-invocation", 503)


async def context__authorized(context):
    context._check()
    if not await context._stored.execution_allowed(context._epoch, context._request_id):
        raise ServiceError("stale-invocation", 503)
    context._check()


def context__settled(context):
    active = context._stored.records[context._key].get("active")
    if not active:
        return True
    record = context._stored.records[active["ref"]]
    return context._observed and bool(record.get("result") if active["kind"] == "request" else record["turn"].get("terminal"))


async def context_request(context, key, configuration_key, material):
    return await context._obtain("request", key, configuration_key, material, context.deadline_at)


async def context_investigate(context, key, configuration_key, material, deadline_at=None):
    return await context._obtain("conversation", key, configuration_key, material, context.deadline_at if deadline_at is None else deadline_at)


async def context__obtain(context, kind, key, configuration_key, material, deadline):
    await context._authorized()
    identifier(key, "request")
    if len(key) > 64 or not isinstance(material, str) or not material.strip() or type(deadline) is not int:
        raise ServiceError("invalid-workflow-call")
    stored = context._stored
    input_record = stored.input(context._request_id)
    execution = stored.execution_config(input_record)
    configuration_value = execution["configurations"].get(configuration_key)
    if not configuration_value:
        raise ServiceError("invalid-workflow-call")
    if kind == "conversation" and "end" not in configuration_value:
        raise ServiceError("missing-end-schema")
    prefix = stored.input(context._request_id)["submissionId"] + ":" + key
    ref = ("request:w:" if kind == "request" else "conversation:") + prefix
    other = ("conversation:" if kind == "request" else "request:w:") + prefix
    if other in stored.records:
        raise ServiceError("workflow-key-conflict")
    active = stored.records[context._key].get("active")
    if active and active["ref"] != ref:
        raise ServiceError("workflow-active-call")
    deadline = min(deadline, context.deadline_at)
    existing = stored.records.get(ref)
    if existing:
        owner = existing["owner"] if kind == "request" else existing
        original_deadline = owner["deadlineAt"] if kind == "request" else existing["turn"]["deadlineAt"]
        if (owner["configurationKey"], owner["material"], owner["revision"], original_deadline) != (configuration_key, material, context._revision, deadline):
            raise ServiceError("workflow-key-conflict")
        context._requested = True
        result = existing.get("result") if kind == "request" else existing["turn"].get("terminal")
        if result and result.get("status", "completed") == "completed":
            context._observed = True
            if kind == "conversation":
                call = stored.records["call:" + result["callRef"]]
                return {"status": "completed", "ref": ref, "callRef": call["callRef"], "candidate": stored.fact_value_projection(call, "evidence")}
            return {"status": "completed", "ref": ref, "text": result["text"]}
        return {"status": "working", "ref": ref}
    if not await stored.execution_allowed(context._epoch, context._request_id, configuration_value["model"]):
        raise ServiceError("stale-invocation", 503)
    try:
        tools = await stored.effective_tools(configuration_value, item=input_record, configuration_key=configuration_key) if kind == "conversation" else []
    except ServiceError as error:
        if kind == "conversation" and error.code == "authorization-unavailable":
            await stored.block(error.code, context._epoch, context._request_id)
        raise
    await context._authorized()
    if now() >= deadline:
        await stored.save_stop(context._request_id, "cancelled", "deadline", context._epoch)
        raise ServiceError("deadline")
    if kind == "request":
        record, messages = stored.prepare_request(configuration_value, model_messages(execution, configuration_value, material=material), dict(configurationKey=configuration_key, material=material, revision=context._revision, deadlineAt=deadline, submissionId=input_record["submissionId"]), configuration=execution)
    else:
        record = dict(id=uid(), key=prefix, configurationKey=configuration_key, material=material, revision=context._revision,
                      ownerSubmissionId=input_record["submissionId"], tools=tools, messageCount=0, generation=0,
                      turn={"id": uid(), "requestId": context._request_id, "deadlineAt": deadline, "modelCalls": 0, "toolCalls": 0})
        messages = model_messages(execution, configuration_value, tools, material)
        if execution.get("delegation"):
            messages[0]["content"] += f"\n\nYour conversation ID is {record['id']}; generation 0."
        entries = stored.conversation_changes(record, messages)
        record, messages = entries[0]["value"], entries[1:]
    async with stored.storage:
        context._check()
        if stored.records[context._key].get("active") or ref in stored.records or other in stored.records:
            raise ServiceError("workflow-active-call")
        await stored._active_commit(context._epoch, context._request_id, lambda: [change(ref, record), *messages, change(context._key, {**stored.records[context._key], "active": {"kind": kind, "ref": ref, "key": prefix}})])
        context._requested = True
    return {"status": "working", "ref": ref}


async def context_tool_facts(context, investigation_ref, **options):
    from .. import Session
    context._check()
    result = await Session(context._stored, context._stored.init["owner"]).tool_facts(investigation_ref, request_id=context._request_id, **options)
    context._check()
    return result


async def context_read_tool_value(context, investigation_ref, call_ref, field, **options):
    from .. import Session
    context._check()
    result = await Session(context._stored, context._stored.init["owner"]).read_tool_value(investigation_ref, call_ref, field, request_id=context._request_id, **options)
    context._check()
    return result


async def context_save(context, checkpoint):
    await context._authorized()
    if context._changed or not context._settled():
        raise ServiceError("workflow-unsettled")
    stored = context._stored
    if context._revision >= stored.execution_config(stored.input(context._request_id))["limits"]["maxTransitions"]:
        raise ServiceError("workflow-transition-limit")
    checkpoint = clone(checkpoint)
    definition = stored.server._channels[stored.init["channel"]]
    progress = clone(definition.progress(clone(checkpoint))) if definition.progress else None
    async with stored.storage:
        context._check()
        if not context._settled():
            raise ServiceError("workflow-unsettled")
        await stored._active_commit(context._epoch, context._request_id, lambda: [change(context._key, dict(checkpoint=checkpoint, progress=progress, revision=context._revision+1))], context._check)
        context._changed = True


async def context_finish(context, candidate):
    await context._authorized()
    if context._changed or not context._settled() or not isinstance(candidate, str):
        raise ServiceError("workflow-unsettled")
    async with context._stored.storage:
        context._check()
        if not context._settled():
            raise ServiceError("workflow-unsettled")
        workflow = {k: v for k, v in context._stored.records[context._key].items() if k != "active"}
        workflow["candidate"] = candidate
        await context._stored._active_commit(context._epoch, context._request_id, lambda: [change(context._key, workflow)])
        context._changed = True
