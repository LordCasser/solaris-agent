"""Public interactive channel definition: main-conversation declaration."""

import copy

from ..errors import ServiceError
from .configuration import (capture_declaration, capture_instruction_presets,
                            capture_knowledge, freeze_surface,
                            keep_discoverable)
from .delegation import parse_delegation
from .generation_channel import _NAME, _sampling
from .provider import split_model
from .tool import read_deferred_names, read_recall


class InteractiveChannel:
    """Deployment declaration of the main conversation with a followUp queue.

    `instructions` is frozen into the conversation's persistent prefix message;
    `tools` names the channel's user-tool upper bound (resolved against the
    server registration at assembly); `deferred_tools` names registered
    ordinary tools whose schemas stay hidden behind the directory search
    (omission and an empty list show every selected tool); `limits.timeoutMs`
    bounds each admitted input from its own admission, `limits.maxQueuedInputs`
    bounds the FIFO followUp queue, `limits.maxModelCalls` supplies the host
    ceiling for a configurable shared tree quota, `limits.maxToolCalls`
    bounds one turn's tool calls, and
    `limits.maxConcurrentTools` declares the per-conversation tool-batch
    ceiling (default 1).
    `delegation` declares the supervised child targets the main
    conversation may create through the conversation_create system tool.
    The turn completes on a normal assistant reply; this channel has no
    `read_output` hook.
    """

    def __init__(self, name, version, model, instructions, sampling, limits, tools,
                 delegation, *, deferred_tools=None, configuration=None):
        self.kind = "interactive"
        self.name = name
        self.version = version
        self.model = model
        self.instructions = instructions
        self.sampling = sampling
        self.limits = limits
        self.tools = tools
        self.deferred_tools = deferred_tools
        self.delegation = delegation
        self.configuration = configuration


def _limits(limits) -> dict:
    """Freeze the declared execution limits: deadline, queue and tool budgets."""
    allowed = {"timeoutMs", "maxQueuedInputs", "maxToolCalls",
               "maxConcurrentTools", "maxModelCalls"}
    if limits is None:
        return {}
    if not isinstance(limits, dict) or set(limits) - allowed:
        raise ServiceError("invalid-limits")
    limit = 2**53 - 1
    for value in limits.values():
        if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= limit:
            raise ServiceError("invalid-limits")
    return copy.deepcopy(dict(limits))


def _tools(names) -> list:
    """Freeze the declared user-tool names: unique valid identifiers."""
    if names is None:
        return []
    items = list(names) if isinstance(names, (list, tuple)) else None
    if (items is None or not items
            or any(not isinstance(name, str) or _NAME.fullmatch(name) is None
                   for name in items)
            or len(set(items)) != len(items)):
        raise ServiceError("invalid-channel")
    return copy.deepcopy(items)


def define_interactive_channel(*, name, version, model, instructions,
                               sampling=None, limits=None, tools=None,
                               deferred_tools=None, delegation=None,
                               configuration=None,
                               recall=None) -> InteractiveChannel:
    """Validate and freeze one interactive channel declaration."""
    if not isinstance(name, str) or _NAME.fullmatch(name) is None:
        raise ServiceError("invalid-channel-id")
    if not isinstance(version, str) or not version:
        raise ServiceError("invalid-channel")
    split_model(model)
    if not isinstance(instructions, str):
        raise ServiceError("invalid-instructions")
    frozen = None if delegation is None else parse_delegation(delegation)
    frozen_recall = read_recall(recall)
    frozen_deferred = read_deferred_names(deferred_tools)
    channel = InteractiveChannel(name, version, model, instructions,
                                 _sampling(sampling), _limits(limits),
                                 _tools(tools), frozen,
                                 deferred_tools=frozen_deferred)
    if frozen_recall is not None:
        channel.recall = frozen_recall
    channel.instruction_presets = capture_instruction_presets(configuration)
    channel.configuration_declaration = capture_declaration(configuration)
    channel.configuration = freeze_surface(channel, configuration)
    channel.knowledge_directory, channel.knowledge_ids = capture_knowledge(
        configuration)
    keep_discoverable(channel, configuration)
    return channel
