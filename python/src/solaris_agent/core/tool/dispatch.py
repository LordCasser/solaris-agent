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


def copy_submitter(value):
    """An independent `{namespace, id}`, or None when the value is not trusted.

    The shape is the one admission froze on `input:<id>`: a plain object of
    exactly two non-empty strings. Anything else, including a missing field
    on an older record, is not a submitter.
    """
    if type(value) is not dict or set(value) != {"namespace", "id"}:
        return None
    namespace = value["namespace"]
    identifier = value["id"]
    if (type(namespace) is not str or type(identifier) is not str
            or not namespace or not identifier):
        return None
    return {"namespace": namespace, "id": identifier}


def request_submitter(carrier, request):
    """The identity named by one frozen request, copied from its input.

    The request stores `submitterInputId` only. The identity stays on
    `input:<id>.submitter` and is read here, never from a model result.
    """
    if not isinstance(request, dict):
        return None
    input_id = request.get("submitterInputId")
    if not isinstance(input_id, str) or not input_id:
        return None
    session = getattr(carrier, "session", carrier)
    records = getattr(getattr(session, "_journal", None), "records", None)
    item = records.get("input:" + input_id) if isinstance(records, dict) else None
    if not isinstance(item, dict) or item.get("requestId") != input_id:
        return None
    return copy_submitter(item.get("submitter"))


def authorize(carrier, action, tool, sources, *, submitter=None) -> None:
    """Check one tool action with the host callback.

    `True` allows the action, `False` denies it (`forbidden`, the call is
    never dispatched), and any other value means the current decision is
    unavailable: the caller blocks the whole loop instead of failing it.
    An execute decision may carry its own copy of the frozen input's
    submitter. That copy is the only case that also clones `tool`: the
    callback can mutate its access without changing the arguments this call
    will dispatch. Read and every call that omits the submitter keep the
    original tool object.
    """
    copied = None
    if action == "execute" and submitter is not None:
        copied = copy_submitter(submitter)
    access = {"action": action, "channel": carrier.channel.name,
              "sessionId": carrier.session_id, "principal": carrier.principal,
              "tool": clone(tool) if copied is not None else tool,
              "sources": list(sources)}
    if copied is not None:
        access["submitter"] = copied
    allowed = carrier.authorize(access)
    if allowed is True:
        return
    if allowed is False:
        raise ServiceError("forbidden")
    raise ServiceError("authorization-unavailable")


def tool_context(carrier, record, call, prepared, *, submitter=None) -> dict:
    """One call's execution context: identity facts only.

    A plain fact dict, not an extension point: deadlines, stop signals and
    concurrency permits stay with the execution layer and are not exposed.
    configurationKey, generation and parentConversationId come from the
    current conversation record and do not replace authorization. `submitter`
    is a separate copy of the frozen input's identity, omitted when this
    call has none.
    """
    conversation = carrier.conversation
    parent = conversation.get("parent")
    configuration = conversation.get("configuration")
    if not isinstance(configuration, str):
        configuration = conversation.get("target")
    context = {"callRef": call["callRef"], "name": call["name"],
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
    copied = None if submitter is None else copy_submitter(submitter)
    if copied is not None:
        context["submitter"] = copied
    return context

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
