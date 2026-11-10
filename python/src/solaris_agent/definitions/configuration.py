"""Shared freeze of one named conversation configuration declaration."""

import copy

from ..errors import ServiceError
from .generation_channel import _NAME, _sampling
from .provider import split_model

CONFIGURATION_FIELDS = {"model", "instructions", "sampling", "tools", "end"}


class WorkflowConfiguration:
    """One frozen named sampling configuration.

    `model` and `sampling` feed request freezing exactly like a channel; a
    configuration carrying `end` also serves conversations with a completion
    contract (investigations, delegation children), whose tool loop offers
    `tools` plus the injected system tools.
    """

    def __init__(self, name, model, instructions, sampling, tools, end):
        self.name = name
        self.model = model
        self.instructions = instructions
        self.sampling = sampling
        self.tools = tools
        self.end = end


def freeze_configuration(name, value) -> WorkflowConfiguration:
    """Validate and freeze one named configuration declaration."""
    if not isinstance(value, dict) or set(value) - CONFIGURATION_FIELDS:
        raise ServiceError("invalid-channel")
    split_model(value.get("model"))
    if not isinstance(value.get("instructions"), str):
        raise ServiceError("invalid-instructions")
    end = value.get("end")
    if end is not None and (not isinstance(end, dict) or end.get("type") != "object"):
        raise ServiceError("invalid-channel")
    names = value.get("tools")
    items = list(names) if isinstance(names, (list, tuple)) else []
    if any(not isinstance(item, str) or _NAME.fullmatch(item) is None
           for item in items) or len(set(items)) != len(items):
        raise ServiceError("invalid-channel")
    sampling = _sampling(value.get("sampling"))
    frozen_end = None if end is None else copy.deepcopy(end)
    return WorkflowConfiguration(name, value["model"], value["instructions"],
                                 sampling, items, frozen_end)
