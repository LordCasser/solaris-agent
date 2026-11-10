"""Generation-kind execution: request sampling through parsed completion."""
from ...config import clone
from ...errors import ServiceError
from .._state import change, now
from ..context import model_messages


async def generation(stored, request_id, epoch):
    if not await stored.execution_allowed(epoch, request_id):
        return
    item = stored.input(request_id)
    execution = stored.execution_config(item)
    role = execution["configurations"]["generate"]
    key = "request:g:" + item["submissionId"]
    if key not in stored.records:
        request, appended = stored.prepare_request(role, model_messages(execution, role, material=item["rendered"]), dict(deadlineAt=item["deadlineAt"], submissionId=item["submissionId"]), configuration=execution)
        await stored.active_commit(epoch, request_id, lambda: [change(key, request), *appended])
    result = await stored.sample(key, role, request_id, epoch)
    if result and await stored.execution_allowed(epoch, request_id):
        if result["stop"] != "stop" or result.get("toolCalls"):
            raise ServiceError("truncated-output" if result["stop"] == "length" else "unexpected-tool-call")
        await stored.complete(result["text"], request_id, epoch)


async def complete(stored, text, request_id, epoch):
    definition = stored.server._channels[stored.init["channel"]]
    try:
        output = clone(definition.read_output(text, clone(stored.input(request_id)["parsed"])))
    except Exception:
        raise ServiceError("invalid-output") from None
    if not await stored.execution_allowed(epoch, request_id):
        return
    changes = [change("input:" + request_id, {**stored.input(request_id), "terminal": {"status": "completed", "output": output}, "terminalAt": now()})]
    stored.finish_round(changes)
    await stored.active_commit(epoch, request_id, lambda: changes)
