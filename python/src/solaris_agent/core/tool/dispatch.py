"""Per-call tool authorization and host execution dispatch."""

import inspect

from ...errors import ServiceError
from ...util.json_copy import clone


def authorize(carrier, action, tool, sources) -> None:
    """Check one tool action with the host callback.

    `True` allows the action, `False` denies it (`forbidden`, the call is
    never dispatched), and any other value means the current decision is
    unavailable: the caller blocks the whole loop instead of failing it.
    """
    access = {"action": action, "channel": carrier.channel.name,
              "sessionId": carrier.session_id, "principal": carrier.principal,
              "tool": tool, "sources": list(sources)}
    allowed = carrier.authorize(access)
    if allowed is True:
        return
    if allowed is False:
        raise ServiceError("forbidden")
    raise ServiceError("authorization-unavailable")


def tool_context(carrier, record, call, prepared) -> dict:
    """One call's execution context: identity facts only.

    A plain fact dict, not an extension point: deadlines, stop signals and
    concurrency permits stay with the execution layer and are not exposed.
    """
    return {"callRef": call["callRef"], "name": call["name"],
            "arguments": clone(prepared), "sessionId": carrier.session_id,
            "channel": carrier.channel.name,
            "conversationId": carrier.conversation["conversationId"],
            "turnId": record["turnId"], "requestId": record["requestId"],
            "principal": clone(carrier.principal)}

async def execute(definition, context):
    """Run one host execute callback; sync and async callbacks both work."""
    result = definition.execute(context)
    if inspect.isawaitable(result):
        result = await result
    return result
