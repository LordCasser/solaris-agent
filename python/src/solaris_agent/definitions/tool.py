"""Public tool definition: host-declared name, schema, callbacks, and sources."""

import re

from ..errors import ServiceError
from ..util.json_copy import clone

_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}")
RESERVED_NAMES = ("end", "read_artifact", "recall", "search_tools",
                  "conversation_create", "conversation_observe",
                  "conversation_cancel", "conversation_message",
                  "search_skills", "load_skill")


def read_deferred_names(value):
    """Freeze one ``deferredTools`` list; omission and ``[]`` both show all.

    The list names ordinary tools whose schemas stay hidden until a directory
    search. Duplicates, malformed names and system reserved names are
    `invalid-channel` here. Whether each name is registered and inside the
    position's static ceiling is an assembly check: this reader does not see
    the registry.
    """
    if value is None:
        return None
    if not isinstance(value, (list, tuple)) or any(
            not isinstance(item, str) or _NAME.fullmatch(item) is None
            for item in value):
        raise ServiceError("invalid-channel")
    if not value:
        return None
    if len(set(value)) != len(value):
        raise ServiceError("invalid-channel")
    for name in value:
        if name in RESERVED_NAMES:
            raise ServiceError("invalid-channel")
    return list(value)


def read_recall(value):
    """Freeze an optional compacted-history recall declaration.

    ``None`` keeps evidence-only recall. Generation refuses the key itself;
    the other channels store ``{"synthesis": bool}`` and do not sample it
    in this segment.
    """
    if value is None:
        return None
    synthesis = value.get("synthesis") if isinstance(value, dict) else None
    if (not isinstance(value, dict) or set(value) != {"synthesis"}
            or type(synthesis) is not bool):
        raise ServiceError("invalid-channel")
    return {"synthesis": synthesis}


class ToolDefinition:
    """Frozen host declaration of one executable tool.

    The spec fields describe the tool to the registry and the model; the
    callbacks stay in memory and are never persisted.
    """

    def __init__(self, name, description, parameters, parse, execute, to_model,
                 sources, replay):
        self.name = name
        self.description = description
        self.parameters = parameters
        self.parse = parse
        self.execute = execute
        self.to_model = to_model
        self.sources = sources
        self.replay = replay


def _sources(sources) -> list:
    """Freeze the declared material-source list; empty and unique strings."""
    if sources is None:
        return []
    items = list(sources) if isinstance(sources, (list, tuple)) else None
    if (items is None or any(not isinstance(item, str) or not item for item in items)
            or len(set(items)) != len(items)):
        raise ServiceError("invalid-tool")
    return items


def define_tool(*, name, description, parameters, execute, parse=None, to_model=None,
                sources=None, replay="unsafe"):
    """Validate and freeze one host tool declaration.

    `parse` converts validated raw arguments (JSON value) into the execution
    snapshot, `to_model` projects the saved evidence copy into model-visible
    text, and `replay` declares whether a repeated dispatch of the same call
    is externally safe. That declaration decides the call's pre-dispatch
    fact: an `unsafe` call is committed as `running` before it leaves this
    process. A `safe` one stays unrecorded until its host callback is
    entered, and a crash before that entry leaves it not-executed.
    """
    if not isinstance(name, str) or _NAME.fullmatch(name) is None:
        raise ServiceError("invalid-tool")
    if name in RESERVED_NAMES:
        raise ServiceError("reserved-tool-name")
    if not isinstance(description, str) or not description:
        raise ServiceError("invalid-tool")
    if not isinstance(parameters, dict) or parameters.get("type") != "object":
        raise ServiceError("invalid-tool")
    if not callable(execute):
        raise ServiceError("invalid-tool")
    if parse is not None and not callable(parse):
        raise ServiceError("invalid-tool")
    if to_model is not None and not callable(to_model):
        raise ServiceError("invalid-tool")
    if replay not in ("safe", "unsafe"):
        raise ServiceError("invalid-tool")
    return ToolDefinition(name, description, clone(parameters), parse, execute,
                          to_model, _sources(sources), replay)
