"""Server-level tool registry and per-channel effective tool resolution."""

from ...definitions.tool import ToolDefinition
from ...errors import ServiceError
from ...util.json_copy import clone
from . import end, read_artifact


def build_registry(registered_tools) -> dict:
    """Validate the server-level registration; names must be unique."""
    if registered_tools is None:
        return {}
    if not isinstance(registered_tools, (list, tuple)):
        raise ServiceError("invalid-tool")
    registry = {}
    for tool in registered_tools:
        if not isinstance(tool, ToolDefinition) or tool.name in registry:
            raise ServiceError("invalid-tool")
        registry[tool.name] = tool
    return registry


def channel_tools(channel, registry) -> list:
    """Resolve one channel's declared tool names.

    The declared list is the channel's upper bound; every name must be
    registered at the server level, otherwise assembly fails with
    `invalid-channel`. System tools are injected per scenario, never declared.
    Interactive `channel.tools` is already that ceiling: omission and an
    explicit empty list are normalized by the channel declaration itself.
    """
    tools = []
    for name in channel.tools:
        tool = registry.get(name)
        if tool is None:
            raise ServiceError("invalid-channel")
        tools.append(tool)
    return tools


def resolve_conversation_tools(declared, registry, ceiling=None, *,
                               reject_unknown=True) -> list:
    """Resolve one conversation declaration onto its inheritable face.

    `declared is None` inherits the ceiling, or every registered user tool
    when the channel has no ceiling (workflow and loop). `[]` selects no
    user tools. An explicit list keeps declaration order and drops names
    outside the ceiling. Assembly rejects an unregistered name with
    `invalid-channel`; refresh drops a name the registry no longer lists
    instead of refusing the refresh. System tools are not resolved here.
    """
    if ceiling is None:
        inheritable = list(registry.values())
    else:
        inheritable = [registry[tool.name] for tool in ceiling
                       if tool.name in registry]
    if declared is None:
        return inheritable
    allowed = {tool.name: tool for tool in inheritable}
    resolved = []
    for name in declared:
        tool = registry.get(name)
        if tool is None:
            if reject_unknown:
                raise ServiceError("invalid-channel")
            continue
        chosen = allowed.get(name)
        if chosen is not None:
            resolved.append(chosen)
    return resolved


def request_specs(tools, end_spec=None, system=None) -> list:
    """Project the effective user tools plus the injected system tools.

    `end_spec` replaces the default end schema when a scenario locks its own
    completion contract (a workflow investigation's declared end schema); a
    scenario with an end contract gets the system tools even without user
    tools, because its completion is only reachable through `end`. `system`
    carries additional injected system tool specs (the delegation
    coordination tools of a channel that declared delegation targets).
    """
    specs = [{"name": tool.name, "description": tool.description,
              "parameters": clone(tool.parameters)} for tool in tools]
    if system is not None:
        specs.extend(system)
    if specs or end_spec is not None:
        specs.append(read_artifact.SPEC)
        specs.append(end_spec if end_spec is not None else end.SPEC)
    return specs
