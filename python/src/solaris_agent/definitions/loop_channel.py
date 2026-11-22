"""Public loop channel definition: fixed-interval rounds over workflow configs."""

import copy

from ..errors import ServiceError
from .configuration import (capture_declaration, capture_instruction_presets,
                            capture_knowledge, freeze_surface,
                            keep_discoverable)
from .delegation import parse_delegation
from .tool import read_recall
from .generation_channel import _NAME, _positive
from .workflow_channel import _execute

__all__ = ["LoopChannel", "define_loop_channel"]

_ROUND_LIMITS = {"timeoutMs", "maxModelCalls", "maxToolCalls",
                 "maxConcurrentTools"}


class LoopChannel:
    """Deployment declaration of one fixed-interval loop channel.

    A loop session admits one fixed external input and then runs one
    workflow round per point of `intervalMs` counted from that admission.
    `initial` parses the fixed input into each round's state, `advance` drives
    one round through the workflow context, and the optional `read_output`
    checks a round's output. Rounds share nothing but the input: each one owns
    its submission, its checkpoint, and its conversation tree.
    """

    def __init__(self, name, version, interval_ms, execute, initial, advance,
                 read_output, delegation, limits, *, progress=None,
                 configuration=None):
        self.kind = "loop"
        self.name = name
        self.version = version
        self.interval_ms = interval_ms
        self.execute = execute
        self.initial = initial
        self.advance = advance
        self.read_output = read_output
        self.progress = progress
        self.delegation = delegation
        self.limits = limits
        self.configuration = configuration


def _round_limits(limits) -> dict:
    """Freeze the declared round budgets.

    `timeoutMs` bounds one round from its admission; `maxModelCalls` and
    `maxToolCalls` bound one round's investigations; `maxConcurrentTools`
    declares the per-conversation batch ceiling (default 1). Queueing,
    interruption, or manual compaction declarations belong to other channels
    and are
    rejected here instead of silently ignored.
    """
    if limits is None:
        return {}
    if not isinstance(limits, dict) or set(limits) - _ROUND_LIMITS:
        raise ServiceError("invalid-limits")
    for value in limits.values():
        _positive(value, "invalid-limits")
    return copy.deepcopy(dict(limits))


def define_loop_channel(*, name, version, interval_ms, execute, initial, advance,
                        read_output=None, delegation=None, limits=None,
                        progress=None, configuration=None,
                        recall=None) -> LoopChannel:
    """Validate and freeze one fixed-interval loop channel declaration.

    `progress(checkpoint)` optionally declares a synchronous JSON business
    projection. Declaration retains it without calling or checking its result.
    """
    if not isinstance(name, str) or _NAME.fullmatch(name) is None:
        raise ServiceError("invalid-channel-id")
    if not isinstance(version, str) or not version:
        raise ServiceError("invalid-channel")
    _positive(interval_ms, "invalid-channel")
    if not callable(initial) or not callable(advance):
        raise ServiceError("invalid-channel")
    if read_output is not None and not callable(read_output):
        raise ServiceError("invalid-read-output")
    if progress is not None and not callable(progress):
        raise ServiceError("invalid-progress")
    frozen = None if delegation is None else parse_delegation(delegation)
    frozen_recall = read_recall(recall)
    channel = LoopChannel(name, version, interval_ms, _execute(execute), initial,
                          advance, read_output, frozen, _round_limits(limits),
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
