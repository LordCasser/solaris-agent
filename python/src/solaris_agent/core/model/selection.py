"""Copy one admitted input's fixed selection onto the request about to freeze.

The input record holds the resolved values. Dispatch reads that copy for the
model, output budget, ordinary tools, instruction preset and ``skill:``
sources. It does not read the session's current explicit layer. Material an
internal message relayed into this history keeps its sources on its own entry,
so the frozen request carries both sets.
"""

from ...errors import ServiceError
from ..context import init_message
from ..conversation.main import RECORD_KEY
from .route import route_selected


class _Source:
    """Model key and sampling ceiling for one frozen request."""

    def __init__(self, model, sampling):
        self.model = model
        self.sampling = sampling


def selector_of(conversation) -> str | None:
    """The configuration selector of one conversation record, if it has one."""
    if not isinstance(conversation, dict):
        return None
    if conversation.get("key") == RECORD_KEY:
        return "main"
    name = conversation.get("configuration")
    if isinstance(name, str) and name:
        return name
    target = conversation.get("target")
    if isinstance(target, str) and target:
        return "delegate:" + target
    return None


def skill_sources(record) -> list | None:
    """``skill:<id>`` copied from the input, or None when it selected none."""
    selection = _selection(record)
    if selection is None:
        return None
    knowledge = selection.get("knowledge")
    if not isinstance(knowledge, list) or not knowledge:
        return None
    if any(not isinstance(item, str) or not item for item in knowledge):
        raise ServiceError("corrupt-session", 503)
    return ["skill:" + item for item in knowledge]


def selected_tools(record, selector) -> list | None:
    """Ordinary tool names fixed for one selector, or None when it set none."""
    choice = _choice(record, selector)
    if choice is None or "tools" not in choice:
        return None
    names = choice["tools"]
    if (not isinstance(names, list)
            or any(not isinstance(name, str) for name in names)):
        raise ServiceError("corrupt-session", 503)
    return list(names)


def checked_sources(sources) -> list:
    """Validate and copy one frozen source list; absent means none."""
    if sources is None:
        return []
    if (not isinstance(sources, list)
            or any(not isinstance(item, str) or not item for item in sources)
            or len(set(sources)) != len(sources)):
        raise ServiceError("corrupt-session", 503)
    return list(sources)


def unique_sources(sources) -> list:
    """Deduplicate one source list, keeping the first occurrence order."""
    found = []
    seen = set()
    for source in sources:
        if source not in seen:
            seen.add(source)
            found.append(source)
    return found


def relayed_sources(messages) -> list:
    """Material sources of the internal messages one history already adopted.

    Only a consumed internal message carries `sources`; an ordinary user
    input never does. The copy travels with the text so a later request keeps
    checking the material that message relayed — it is a reference, not an
    authorization the message granted.
    """
    if not isinstance(messages, (list, tuple)):
        return []
    found = []
    for message in messages:
        if not isinstance(message, dict) or message.get("role") != "user":
            continue
        found.extend(checked_sources(message.get("sources")))
    return unique_sources(found)


def attach_sources(request, record, messages=()) -> None:
    """Copy selected skill and relayed message sources onto a request.

    The skills come from the input's own selection, the rest from the internal
    messages this history consumed. Empty stays omitted.
    """
    sources = unique_sources([*(skill_sources(record) or ()),
                              *relayed_sources(messages)])
    if sources:
        request["sources"] = sources


def apply_selection(session, record, selector, source, entry, messages,
                    specs=None, tools=(), *, provider):
    """Return the binding, messages and specs this input already selected.

    A record written before selections existed keeps the caller's provider
    and entry. An explicit model is the complete key: the returned provider
    and entry are the one pair that key names in the session's current bound
    range, not the caller's provider with another provider's entry. Instruction
    text is resolved from the deployment preset table; only the preset id is
    stored on the input. ``main`` and ``generate`` replace the request's
    system prefix. Other conversations keep the prefix written when they were
    created, because that text also carries their completion contract.
    """
    choice = _choice(record, selector)
    if choice is None:
        return source, entry, provider, messages, specs
    model = choice.get("model", source.model)
    if not isinstance(model, str) or not model:
        raise ServiceError("corrupt-session", 503)
    sampling = dict(source.sampling)
    if "maxOutputTokens" in choice:
        output = choice["maxOutputTokens"]
        if type(output) is not int:
            raise ServiceError("corrupt-session", 503)
        sampling["maxOutputTokens"] = output
    if "model" in choice:
        provider, entry = route_selected(session, model)
    messages = _prefix(session, selector, choice, messages)
    if specs is not None and "tools" in choice:
        specs = _narrow(specs, tools, choice["tools"])
    return _Source(model, sampling), entry, provider, messages, specs


def _selection(record):
    if not isinstance(record, dict) or "selection" not in record:
        return None
    selection = record["selection"]
    if not isinstance(selection, dict):
        raise ServiceError("corrupt-session", 503)
    return selection


def _choice(record, selector):
    selection = _selection(record)
    if selection is None or not isinstance(selector, str):
        return None
    conversations = selection.get("conversations")
    if not isinstance(conversations, dict) or selector not in conversations:
        return None
    choice = conversations[selector]
    if not isinstance(choice, dict):
        raise ServiceError("corrupt-session", 503)
    return choice


def _prefix(session, selector, choice, messages):
    if selector not in ("main", "generate") or "instructions" not in choice:
        return messages
    preset_id = choice["instructions"]
    if not isinstance(preset_id, str) or not preset_id:
        raise ServiceError("corrupt-session", 503)
    presets = getattr(session.channel, "instruction_presets", None)
    table = presets.get(selector) if isinstance(presets, dict) else None
    text = table.get(preset_id) if isinstance(table, dict) else None
    if not isinstance(text, str) or not messages:
        return messages
    if messages[0].get("role") != "system":
        return messages
    return [{**messages[0], "content": init_message(text)}, *messages[1:]]


def _narrow(specs, tools, names):
    if (not isinstance(names, list)
            or any(not isinstance(name, str) for name in names)):
        raise ServiceError("corrupt-session", 503)
    ordinary = {getattr(tool, "name", None) for tool in tools}
    allowed = set(names)
    return [spec for spec in specs
            if spec.get("name") not in ordinary or spec.get("name") in allowed]
