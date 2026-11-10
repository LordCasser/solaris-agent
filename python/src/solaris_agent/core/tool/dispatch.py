"""Per-call tool authorization and host execution dispatch."""

import inspect

from ...errors import ServiceError
from ...util.json_copy import clone


def check_execution(carrier) -> None:
    """Consume a workflow run's captured qualification, when it has one.

    Main turns and their ordinary children keep the existing owner. A
    workflow investigation or descendant run view captures this extra port.
    """
    qualify = getattr(carrier, "qualify", None)
    if qualify is not None:
        qualify()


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
    configurationKey, generation and parentConversationId come from the
    current conversation record and do not replace authorization.
    """
    conversation = carrier.conversation
    parent = conversation.get("parent")
    configuration = conversation.get("configuration")
    if not isinstance(configuration, str):
        configuration = conversation.get("target")
    return {"callRef": call["callRef"], "name": call["name"],
            "arguments": clone(prepared), "sessionId": carrier.session_id,
            "channel": carrier.channel.name,
            "conversationId": conversation["conversationId"],
            "turnId": record["turnId"], "requestId": record["requestId"],
            "principal": clone(carrier.principal),
            "configurationKey": (configuration
                                 if isinstance(configuration, str) else None),
            "generation": (conversation["generation"]
                           if parent is not None else 0),
            "parentConversationId": (parent["conversationId"]
                                     if parent else None)}

async def execute(definition, context, *, qualify=None):
    """Run the host callback; qualify before awaiting a returned coroutine."""
    result = definition.execute(context)
    if qualify is not None:
        try:
            qualify()
        except BaseException:
            if inspect.iscoroutine(result):
                result.close()
            raise
    if inspect.isawaitable(result):
        result = await result
    return result
