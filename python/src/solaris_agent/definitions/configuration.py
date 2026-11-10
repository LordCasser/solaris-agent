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


_SURFACE_FIELDS = {"conversations", "limits", "delegation", "knowledge"}
_CONVERSATION_FIELDS = {"instructions", "model", "maxOutputTokens", "tools"}
_DELEGATION_FIELDS = {"maxGeneration", "maxChildren", "targets"}
_LIMIT_FIELDS = {
    "generation": frozenset({"timeoutMs"}),
    "interactive": frozenset({"timeoutMs", "maxModelCalls", "maxToolCalls"}),
    "workflow": frozenset(
        {"timeoutMs", "maxModelCalls", "maxToolCalls", "maxTransitions"}),
    "loop": frozenset(
        {"timeoutMs", "maxModelCalls", "maxToolCalls", "maxTransitions"}),
}
_SAFE_INT = 2**53 - 1


def _invalid() -> ServiceError:
    return ServiceError("invalid-configuration")


def _safe_int(value, floor: int) -> bool:
    """True for a safe integer at or above `floor`; bool is not an integer."""
    return (not isinstance(value, bool) and isinstance(value, int)
            and floor <= value <= _SAFE_INT)


def _bounds(value, *, floor: int, ceiling: int) -> dict:
    """Freeze one inclusive range whose max is the host ceiling.

    The frozen default is that ceiling, so the range has to contain it.
    Combined with "max must not exceed the ceiling", max equals the host
    value and min sits at or below it.
    """
    if not isinstance(value, dict) or set(value) != {"min", "max"}:
        raise _invalid()
    low, high = value["min"], value["max"]
    if (not _safe_int(low, floor) or not _safe_int(high, floor)
            or low > ceiling or high != ceiling):
        raise _invalid()
    return {"min": low, "max": high}


def _model_list(value, host: str) -> list:
    """Freeze a non-empty exact model list that still contains the host model."""
    if (not isinstance(value, list) or not value
            or len(set(value)) != len(value)):
        raise _invalid()
    for model in value:
        if not isinstance(model, str):
            raise _invalid()
        try:
            split_model(model)
        except ServiceError:
            raise _invalid() from None
    if host not in value:
        raise _invalid()
    return list(value)


def _name_list(value, allowed: list) -> list:
    """Freeze a unique subset of one host name list, preserving its order."""
    if (not isinstance(value, list) or len(set(value)) != len(value)
            or any(not isinstance(name, str) or not name for name in value)
            or not set(value) <= set(allowed)):
        raise _invalid()
    return list(value)


def _instructions(value) -> dict:
    """Project named presets to `{label}` only. Private text is dropped."""
    if not isinstance(value, dict) or not value:
        raise _invalid()
    projected = {}
    for preset_id, preset in value.items():
        if not isinstance(preset_id, str) or not preset_id:
            raise _invalid()
        if (not isinstance(preset, dict) or set(preset) - {"label", "value"}
                or not isinstance(preset.get("value"), str)):
            raise _invalid()
        label = preset_id
        if "label" in preset:
            if not isinstance(preset["label"], str):
                raise _invalid()
            label = preset["label"]
        projected[preset_id] = {"label": label}
    return projected


def _positions(channel) -> dict:
    """Host sampling positions a configuration selector may name.

    generation uses `generate`, interactive uses `main`, and workflow/loop
    use each `execute.configurations` name. Declared delegation targets are
    `delegate:<name>`. Each position carries the host model, its sampling
    output cap (when the host set one), and the ordinary-tool ceiling.
    Generation has no tool ceiling: opening `tools` there is rejected.
    """
    positions = {}
    if channel.kind == "generation":
        positions["generate"] = (channel.model,
                                 channel.sampling.get("maxOutputTokens"),
                                 None)
    elif channel.kind == "interactive":
        positions["main"] = (channel.model,
                             channel.sampling.get("maxOutputTokens"),
                             list(channel.tools))
    else:
        for name, config in channel.execute["configurations"].items():
            positions[name] = (config.model,
                               config.sampling.get("maxOutputTokens"),
                               list(config.tools))
    delegation = getattr(channel, "delegation", None)
    if delegation is not None:
        for name, config in delegation.targets.items():
            positions["delegate:" + name] = (
                config.model, config.sampling.get("maxOutputTokens"),
                list(config.tools))
    return positions


def _conversations(channel, declared) -> tuple:
    if not isinstance(declared, dict):
        raise _invalid()
    positions = _positions(channel)
    if set(declared) - set(positions):
        raise _invalid()
    options, values = {}, {}
    for selector, choice in declared.items():
        if not isinstance(choice, dict) or set(choice) - _CONVERSATION_FIELDS:
            raise _invalid()
        model, output_cap, tools = positions[selector]
        projected, selected = {}, {}
        if "instructions" in choice:
            projected["instructions"] = _instructions(choice["instructions"])
        if "model" in choice:
            projected["model"] = _model_list(choice["model"], model)
            selected["model"] = model
        if "maxOutputTokens" in choice:
            if output_cap is None:
                raise _invalid()
            projected["maxOutputTokens"] = _bounds(
                choice["maxOutputTokens"], floor=1, ceiling=output_cap)
            selected["maxOutputTokens"] = output_cap
        if "tools" in choice:
            if tools is None:
                raise _invalid()
            projected["tools"] = _name_list(choice["tools"], tools)
            selected["tools"] = list(tools)
        if projected:
            options[selector] = projected
            values[selector] = selected
    return options, values


def _limits(channel, declared) -> tuple:
    allowed = _LIMIT_FIELDS.get(channel.kind)
    if (allowed is None or not isinstance(declared, dict)
            or set(declared) - allowed):
        raise _invalid()
    options, values = {}, {}
    for name, bounds in declared.items():
        ceiling = channel.limits.get(name)
        if ceiling is None:
            raise _invalid()
        options[name] = _bounds(bounds, floor=1, ceiling=ceiling)
        values[name] = ceiling
    return options, values


def _delegation(channel, declared) -> tuple:
    delegation = getattr(channel, "delegation", None)
    if (delegation is None or not isinstance(declared, dict)
            or set(declared) - _DELEGATION_FIELDS):
        raise _invalid()
    options, values = {}, {}
    if "maxGeneration" in declared:
        ceiling = delegation.max_generation
        options["maxGeneration"] = _bounds(
            declared["maxGeneration"], floor=0, ceiling=ceiling)
        values["maxGeneration"] = ceiling
    if "maxChildren" in declared:
        ceiling = delegation.max_children
        options["maxChildren"] = _bounds(
            declared["maxChildren"], floor=1, ceiling=ceiling)
        values["maxChildren"] = ceiling
    if "targets" in declared:
        names = list(delegation.targets)
        options["targets"] = _name_list(declared["targets"], names)
        values["targets"] = names
    return options, values


def _knowledge(declared) -> tuple:
    """Project knowledge to its id list. The directory is host-private.

    Existence of those ids is a session-init scan (D4) and is not checked
    here. Omitting `ids` freezes an empty public directory instead of
    discovering the tree.
    """
    if (not isinstance(declared, dict) or set(declared) - {"directory", "ids"}
            or not isinstance(declared.get("directory"), str)
            or not declared["directory"]):
        raise _invalid()
    identifiers = declared.get("ids", [])
    if (not isinstance(identifiers, list)
            or len(set(identifiers)) != len(identifiers)
            or any(not isinstance(item, str) or not item
                   for item in identifiers)):
        raise _invalid()
    return list(identifiers), []


def freeze_surface(channel, declaration):
    """Validate one public configuration surface and freeze its read snapshot.

    `None` means the channel opens nothing. A declaration is copied into
    `{options, values}`: instruction presets keep only `label`, knowledge
    keeps only ids, and every opened field's value is the host default
    captured from this channel. The returned dict shares nothing with the
    caller's object. Shape, unknown fields, unknown selectors, and a range
    that cannot contain the host default raise `invalid-configuration`.
    """
    if declaration is None:
        return None
    if not isinstance(declaration, dict) or set(declaration) - _SURFACE_FIELDS:
        raise _invalid()
    options, values = {}, {}
    if "conversations" in declaration:
        conv_options, conv_values = _conversations(
            channel, declaration["conversations"])
        if conv_options:
            options["conversations"] = conv_options
            values["conversations"] = conv_values
    if "limits" in declaration:
        limit_options, limit_values = _limits(channel, declaration["limits"])
        if limit_options:
            options["limits"] = limit_options
            values["limits"] = limit_values
    if "delegation" in declaration:
        deleg_options, deleg_values = _delegation(
            channel, declaration["delegation"])
        if deleg_options:
            options["delegation"] = deleg_options
            values["delegation"] = deleg_values
    if "knowledge" in declaration:
        options["knowledge"], values["knowledge"] = _knowledge(
            declaration["knowledge"])
    return {"options": options, "values": values}
