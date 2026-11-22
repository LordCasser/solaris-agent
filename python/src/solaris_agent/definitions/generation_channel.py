"""Public generation channel definition: declarative config plus output validator."""

import copy
import re

from ..errors import ServiceError
from .provider import split_model

_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}")


class GenerationChannel:
    """Deployment declaration of a no-tool single-shot channel."""

    def __init__(self, name, version, model, instructions, sampling, limits,
                 read_output, *, configuration=None):
        self.kind = "generation"
        self.name = name
        self.version = version
        self.model = model
        self.instructions = instructions
        self.sampling = sampling
        self.limits = limits
        self.read_output = read_output
        self.configuration = configuration


def _positive(value, code) -> None:
    """Require one safe positive integer, reporting the declaring field's code."""
    limit = 2**53 - 1
    if isinstance(value, bool) or not isinstance(value, int) or value < 1 or value > limit:
        raise ServiceError(code)


def _sampling(sampling) -> dict:
    if sampling is None:
        return {}
    if not isinstance(sampling, dict) or set(sampling) - {"maxOutputTokens"}:
        raise ServiceError("invalid-sampling")
    if "maxOutputTokens" in sampling:
        _positive(sampling["maxOutputTokens"], "invalid-sampling")
    return copy.deepcopy(dict(sampling))


def _limits(limits) -> dict:
    """Freeze the declared execution limits; the deadline starts at submit."""
    if limits is None:
        return {}
    if not isinstance(limits, dict) or set(limits) - {"timeoutMs"}:
        raise ServiceError("invalid-limits")
    if "timeoutMs" in limits:
        _positive(limits["timeoutMs"], "invalid-limits")
    return copy.deepcopy(dict(limits))


def define_generation_channel(*, name, version, model, instructions,
                              sampling=None, limits=None, read_output=None,
                              configuration=None,
                              recall=None) -> GenerationChannel:
    """Validate and freeze one generation channel declaration."""
    if recall is not None:
        raise ServiceError("invalid-channel")
    if not isinstance(name, str) or _NAME.fullmatch(name) is None:
        raise ServiceError("invalid-channel-id")
    if not isinstance(version, str) or not version:
        raise ServiceError("invalid-channel")
    split_model(model)
    if not isinstance(instructions, str):
        raise ServiceError("invalid-instructions")
    if read_output is not None and not callable(read_output):
        raise ServiceError("invalid-read-output")
    frozen_sampling = _sampling(sampling)
    frozen_limits = _limits(limits)
    channel = GenerationChannel(name, version, model, instructions,
                                frozen_sampling, frozen_limits, read_output)
    # Local import: configuration already imports this module's validators.
    from .configuration import (capture_declaration, capture_instruction_presets,
                                capture_knowledge, freeze_surface,
                                keep_discoverable)
    channel.instruction_presets = capture_instruction_presets(configuration)
    channel.configuration_declaration = capture_declaration(configuration)
    channel.configuration = freeze_surface(channel, configuration)
    channel.knowledge_directory, channel.knowledge_ids = capture_knowledge(
        configuration)
    keep_discoverable(channel, configuration)
    return channel
