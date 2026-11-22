"""Public workflow channel definition: configurations plus program callbacks."""

import copy

from ..errors import ServiceError
from .configuration import (WorkflowConfiguration, capture_declaration,
                            capture_instruction_presets, capture_knowledge,
                            freeze_configuration, freeze_surface,
                            keep_discoverable)
from .delegation import parse_delegation
from .tool import read_recall
from .generation_channel import _NAME, _positive

__all__ = ["WorkflowChannel", "WorkflowConfiguration", "define_workflow_channel"]


class WorkflowChannel:
    """Deployment declaration of one program-driven workflow channel.

    `limits.maxModelCalls` bounds the model rounds of one investigation and
    `limits.maxToolCalls` bounds its tool calls, while
    `limits.maxConcurrentTools` declares the per-conversation batch ceiling
    (default 1). `limits.timeoutMs` is the input deadline measured from that
    input's own admission, including an explicit continuation; omitting it
    leaves the input without `deadlineAt`. The budgets are optional and a
    workflow declaring none of them stays unbounded until the program
    finishes or the host stops the session.
    `delegation` declares supervised child targets the channel's investigations
    may create through the
    conversation_create system tool.
    """

    def __init__(self, name, version, execute, initial, advance, read_output,
                 delegation, limits, *, progress=None, configuration=None):
        self.kind = "workflow"
        self.name = name
        self.version = version
        self.execute = execute
        self.initial = initial
        self.advance = advance
        self.read_output = read_output
        self.progress = progress
        self.limits = limits
        self.delegation = delegation
        self.configuration = configuration


def _limits(limits) -> dict:
    """Freeze investigation budgets, the tool-batch ceiling, and the deadline.

    The correction loop that feeds a missing `end` back to the model and the
    loop where `end` is never allowed both stay bounded only if a ceiling
    exists, so a declared budget is what makes the contract's "耗尽额度"
    reachable instead of an unbounded model call loop. `timeoutMs` uses the
    same positive safe-integer rule as a loop round; `0` is not a deadline.
    """
    allowed = {"timeoutMs", "maxModelCalls", "maxToolCalls",
               "maxConcurrentTools"}
    if limits is None:
        return {}
    if not isinstance(limits, dict) or set(limits) - allowed:
        raise ServiceError("invalid-limits")
    for value in limits.values():
        _positive(value, "invalid-limits")
    return copy.deepcopy(dict(limits))


def _execute(execute) -> dict:
    """Freeze the declared execute block; at least one configuration."""
    if not isinstance(execute, dict):
        raise ServiceError("invalid-channel")
    configurations = execute.get("configurations")
    if not isinstance(configurations, dict) or not configurations:
        raise ServiceError("invalid-channel")
    frozen = {}
    for name, value in configurations.items():
        if not isinstance(name, str) or _NAME.fullmatch(name) is None:
            raise ServiceError("invalid-channel")
        frozen[name] = freeze_configuration(name, value)
    return {"configurations": frozen}


def define_workflow_channel(*, name, version, execute, initial, advance,
                            read_output=None, delegation=None,
                            limits=None, progress=None,
                            configuration=None,
                            recall=None) -> WorkflowChannel:
    """Validate and freeze one workflow channel declaration.

    `initial` parses the admitted input into the workflow state, `advance`
    drives one phase per invocation through the WorkflowContext handle, and
    the optional `read_output` validates the finished output against the
    state before the input completes. The checkpoint handed to `advance`
    carries `state` (parsed once by `initial`, never rewritten afterwards)
    and `saved` (each `save` appends the phase result as the next
    sequentially keyed entry, rather than updating `state`), plus the
    stable-key `investigations`/`requests` maps and a `revision` counter.
    `limits` optionally bounds each investigation's model rounds and tool
    calls, its tool-batch concurrency, and the input deadline (`timeoutMs`,
    counted from that input's admission). `progress(checkpoint)` optionally
    declares a synchronous JSON business projection. Declaration retains it
    without calling or checking its result.
    """
    if not isinstance(name, str) or _NAME.fullmatch(name) is None:
        raise ServiceError("invalid-channel-id")
    if not isinstance(version, str) or not version:
        raise ServiceError("invalid-channel")
    if not callable(initial) or not callable(advance):
        raise ServiceError("invalid-channel")
    if read_output is not None and not callable(read_output):
        raise ServiceError("invalid-read-output")
    if progress is not None and not callable(progress):
        raise ServiceError("invalid-progress")
    frozen = None if delegation is None else parse_delegation(delegation)
    frozen_recall = read_recall(recall)
    channel = WorkflowChannel(name, version, _execute(execute), initial, advance,
                              read_output, frozen, _limits(limits),
                              progress=progress)
    if frozen_recall is not None:
        channel.recall = frozen_recall
    channel.instruction_presets = capture_instruction_presets(configuration)
    channel.configuration_declaration = capture_declaration(configuration)
    channel.configuration = freeze_surface(channel, configuration)
    channel.knowledge_directory, channel.knowledge_ids = capture_knowledge(
        configuration)
    keep_discoverable(channel, configuration)
    return channel
