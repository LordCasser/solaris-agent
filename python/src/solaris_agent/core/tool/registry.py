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
    """
    tools = []
    for name in channel.tools:
        tool = registry.get(name)
        if tool is None:
            raise ServiceError("invalid-channel")
        tools.append(tool)
    return tools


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
