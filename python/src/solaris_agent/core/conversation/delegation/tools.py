"""Delegation system tools: argument checks, authorization, and dispatch."""

from ....errors import ServiceError
from ...tool import arguments, dispatch, receipt
from . import cancel_child, child, message, observe, receipts, wait_graph
from .specs import ALL

# 这些失败属于整个输入或存储本身,沿原执行链传播,不降级为单工具回执。
_PASSTHROUGH = ("deadline", "authorization-unavailable", "corrupt-session",
                "storage-failed", "session-closed", "invalid-change",
                "invalid-json", "record-too-large", "model-call-limit",
                "model-limit")


async def run_tool(carrier, record, call) -> None:
    """Authorize, validate, and execute one coordination system call."""
    spec = ALL[call["name"]]
    session = carrier.session if hasattr(carrier, "session") else carrier
    plan = None
    if call["name"] == "conversation_message":
        try:
            prepared = arguments.prepare(call["arguments"], spec["parameters"])
            if (set(prepared) - set(spec["parameters"]["properties"])
                    or not 1 <= len(prepared["content"]) <= message._CONTENT_LIMIT
                    or ("artifactRef" in prepared and (prepared["mode"] != "send"
                        or not isinstance(prepared["artifactRef"], str)
                        or not message._P1_REF.fullmatch(prepared["artifactRef"])))):
                raise ServiceError("invalid-arguments")
            if prepared["mode"] == "send":
                plan = message.prepare_send(session, carrier, record, prepared)
        except ServiceError as error:
            if error.code in _PASSTHROUGH:
                raise
            receipts.fail(carrier, record, call, error)
            return
    try:
        dispatch.authorize(carrier, "execute",
                           {"name": call["name"], "arguments": call["arguments"]},
                           [])
    except ServiceError as error:
        if error.code == "forbidden":
            receipts.reject(carrier, record, call, "forbidden")
            return
        raise
    staged = []
    try:
        if call["name"] != "conversation_message":
            prepared = arguments.prepare(call["arguments"], spec["parameters"])
        if set(prepared) - set(spec["parameters"].get("properties", {})):
            raise ServiceError("invalid-arguments")
        # Observe owns its wait admission: entering this generic route does
        # not mean wait=true, that targets exist, or that the wait may block.
        existing = carrier._calls.get(call["callRef"])
        if existing is not None and existing.get("dispatchStarted") is False:
            if session._input_settled(record["requestId"]):
                receipts.reject(carrier, record, call,
                                session._settled_code(record["requestId"]))
                return
            if call["name"] != "conversation_observe":
                receipt.open_running(carrier, call, record, prepared)
        dispatch.check_execution(carrier)
        if session._closing or session._input_settled(record["requestId"]):
            return
        with carrier._track_tool(call["callRef"]):
            value = await _dispatch(session, carrier, record, call, prepared, staged, plan)
    except ServiceError as error:
        if error.code in _PASSTHROUGH:
            raise
        receipts.fail(carrier, record, call, error)
        return
    adopt = None
    sources = None
    if isinstance(value, message.AskReceipt):
        sources = value.sources
        value = value.value
    if isinstance(value, child.PendingChild):
        adopt = value.adopt
        value = value.receipt
    receipts.succeed(carrier, record, call, prepared, value, staged, adopt=adopt,
                     sources=sources)
    if _accepted_send(call, prepared):
        wait_graph.notify(session)


def _accepted_send(call, prepared) -> bool:
    """Whether this call just registered a next-step message for its target.

    Only a committed success reaches here, so the inbox fact exists. The
    wakeup asks a suspended observe to re-read committed facts; it neither
    advances the target nor consumes the message, which stays pending until
    the receiver's own boundary claims it.
    """
    return (call["name"] == "conversation_message"
            and prepared.get("mode") == "send")


async def _dispatch(session, carrier, record, call, prepared, staged, plan):
    """Route one prepared coordination call to its handler."""
    name = call["name"]
    if name == "conversation_create":
        return child.create(session, carrier, record, call, prepared, staged)
    if name == "conversation_observe":
        return await observe.run(session, carrier, record, call, prepared, staged)
    if name == "conversation_cancel":
        return await cancel_child.run(session, carrier, record, call, prepared)
    return await message.run(session, carrier, record, call, prepared, staged, plan)
