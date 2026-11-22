"""Shared freeze of one named conversation configuration declaration."""

import copy

from ..errors import ServiceError
from .generation_channel import _NAME, _sampling
from .provider import split_model
from .tool import read_deferred_names

CONFIGURATION_FIELDS = {"model", "instructions", "sampling", "tools",
                        "deferredTools", "end"}


class WorkflowConfiguration:
    """One frozen named sampling configuration.

    `model` and `sampling` feed request freezing exactly like a channel; a
    configuration carrying `end` also serves conversations with a completion
    contract (investigations, delegation children), whose tool loop offers
    `tools` plus the injected system tools.

    `tools` stays three-valued. `None` means the field was omitted and the
    conversation inherits its ceiling. `[]` is an explicit empty selection
    and disables user tools. A non-empty list is an explicit selection.
    Assembly resolves those states; this object only freezes the declaration.
    `deferred_tools` names ordinary tools whose schemas stay hidden behind
    the directory search; omission and an empty list show the effective
    tools. It is a host declaration: it never enters the public configuration
    surface.
    """

    def __init__(self, name, model, instructions, sampling, tools, end,
                 deferred_tools=None):
        self.name = name
        self.model = model
        self.instructions = instructions
        self.sampling = sampling
        self.tools = tools
        self.end = end
        self.deferred_tools = deferred_tools


def _tool_declaration(value):
    """Freeze conversation `tools`: None inherits, a list is explicit.

    A missing field and an explicit null both omit the declaration. Any
    other non-list is not a selection. The returned list shares nothing
    with the caller's.
    """
    if "tools" not in value or value["tools"] is None:
        return None
    names = value["tools"]
    if not isinstance(names, (list, tuple)):
        raise ServiceError("invalid-channel")
    items = list(names)
    if any(not isinstance(item, str) or _NAME.fullmatch(item) is None
           for item in items) or len(set(items)) != len(items):
        raise ServiceError("invalid-channel")
    return items


def _deferred_declaration(value):
    """Freeze conversation ``deferredTools``: None and [] show everything.

    The shared `read_deferred_names` decides the shape, uniqueness and
    reserved names; registration and the position ceiling stay assembly
    checks.
    """
    if "deferredTools" not in value or value["deferredTools"] is None:
        return None
    return read_deferred_names(value["deferredTools"])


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
    items = _tool_declaration(value)
    deferred = _deferred_declaration(value)
    sampling = _sampling(value.get("sampling"))
    frozen_end = None if end is None else copy.deepcopy(end)
    return WorkflowConfiguration(name, value["model"], value["instructions"],
                                 sampling, items, frozen_end, deferred)


_SURFACE_FIELDS = {"conversations", "limits", "delegation", "knowledge",
                    "discoverableSkills"}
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


def _names(value) -> list:
    """Freeze one name list: unique, non-empty strings."""
    if (not isinstance(value, list) or len(set(value)) != len(value)
            or any(not isinstance(name, str) or not name for name in value)):
        raise _invalid()
    return list(value)


def _name_list(value, allowed: list) -> list:
    """Freeze a unique subset of one host name list, preserving its order."""
    names = _names(value)
    if not set(names) <= set(allowed):
        raise _invalid()
    return names


def _tool_option(declared, face, assembled: bool) -> list:
    """Names one public `tools` option opens, never beyond the tool face.

    At declaration time the face is the conversation's own ceiling, so
    opening a name outside it is a declaration error. After assembly the
    face is what the conversation really has: the registry and the channel
    ceiling have already narrowed the declaration, and the host's open list
    keeps the names that face still holds.
    """
    if not assembled:
        return _name_list(declared, face)
    allowed = set(face)
    return [name for name in _names(declared) if name in allowed]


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


#: Tool ceiling of a conversation that omitted `tools`: the face it inherits
#: is resolved by assembly, so the declaration-time surface keeps no `tools`
#: option for that selector and the assembly rebuild provides it.
_DEFERRED = object()


def _tool_ceiling(tools):
    """Names a public selector may narrow; `_DEFERRED` when tools were omitted.

    An omitted conversation declaration inherits a face that is not known
    until assembly, so the declaration-time surface cannot project `tools`
    on it. None means the position has no user tools at all.
    """
    if tools is None:
        return _DEFERRED
    return list(tools)


def _tool_face(effective, selector, declared):
    """The tool ceiling one configuration position resolves to.

    Without an effective map this is the declaration-time view: the
    conversation's own ceiling, or `_DEFERRED` when it omitted `tools`.
    Assembly passes the user tools it resolved for each selector, which
    replaces that ceiling with the face the conversation really has.
    """
    if effective is None:
        return _tool_ceiling(declared)
    return effective.get(selector, _DEFERRED)


def _positions(channel, effective) -> dict:
    """Host sampling positions a configuration selector may name.

    generation uses `generate`, interactive uses `main`, and workflow/loop
    use each `execute.configurations` name. Declared delegation targets are
    `delegate:<name>`. Each position carries the host model, its sampling
    output cap (when the host set one), and the tool ceiling `_tool_face`
    resolves. Generation has no user tools at all.
    """
    positions = {}
    if channel.kind == "generation":
        positions["generate"] = (channel.model,
                                 channel.sampling.get("maxOutputTokens"),
                                 None)
    elif channel.kind == "interactive":
        positions["main"] = (channel.model,
                             channel.sampling.get("maxOutputTokens"),
                             _tool_face(effective, "main", channel.tools))
    else:
        for name, config in channel.execute["configurations"].items():
            positions[name] = (config.model,
                               config.sampling.get("maxOutputTokens"),
                               _tool_face(effective, name, config.tools))
    delegation = getattr(channel, "delegation", None)
    if delegation is not None:
        for name, config in delegation.targets.items():
            selector = "delegate:" + name
            positions[selector] = (
                config.model, config.sampling.get("maxOutputTokens"),
                _tool_face(effective, selector, config.tools))
    return positions


def _conversations(channel, declared, effective) -> tuple:
    if not isinstance(declared, dict):
        raise _invalid()
    positions = _positions(channel, effective)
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
        if "tools" in choice and tools is not _DEFERRED:
            if tools is None:
                raise _invalid()
            projected["tools"] = _tool_option(
                choice["tools"], tools, assembled=effective is not None)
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


def capture_knowledge(declaration):
    """Keep the host directory and whether ``ids`` was omitted.

    ``None`` for the id list means the field was omitted; session init then
    opens every discovered id. A list is the declared catalog. This does not
    read the directory. Callers use it after ``freeze_surface`` has accepted
    the shape.
    """
    if not isinstance(declaration, dict) or "knowledge" not in declaration:
        return None, None
    declared = declaration["knowledge"]
    if not isinstance(declared, dict):
        return None, None
    directory = declared.get("directory")
    if not isinstance(directory, str) or not directory:
        return None, None
    if "ids" not in declared:
        return directory, None
    identifiers = declared["ids"]
    if not isinstance(identifiers, list):
        return directory, None
    return directory, list(identifiers)


#: Default catalog budget when a discoverable declaration omits its own.
DEFAULT_CATALOG_BUDGET = 512

_DISCOVERABLE_KEYS = {"directory", "entries", "catalogBudgetTokens"}
_ENTRY_KEYS = {"id", "description", "whenToUse"}


def _required_text(value) -> str:
    """A non-empty string. Whitespace alone is blank metadata."""
    if not isinstance(value, str) or not value.strip():
        raise _invalid()
    return value


def capture_discoverable(declaration):
    """Freeze one discoverable declaration. ``None`` means discovery stays off.

    The directory is not read here. A second directory beside `knowledge`, a
    blank entry, a duplicate id, or a budget that is not a positive safe
    integer is `invalid-configuration`. Metadata is copied as the host wrote
    it. Returns ``(entries, directory, catalogBudgetTokens)``.
    """
    if not isinstance(declaration, dict) or "discoverableSkills" not in declaration:
        return None
    declared = declaration["discoverableSkills"]
    if (not isinstance(declared, dict)
            or set(declared) - _DISCOVERABLE_KEYS
            or "entries" not in declared):
        raise _invalid()
    has_knowledge = "knowledge" in declaration
    directory = None
    if has_knowledge:
        if "directory" in declared:
            raise _invalid()
    else:
        declared_directory = declared.get("directory")
        if not isinstance(declared_directory, str) or not declared_directory:
            raise _invalid()
        directory = declared_directory
    items = declared["entries"]
    if not isinstance(items, list):
        raise _invalid()
    entries = []
    seen = set()
    for item in items:
        if (not isinstance(item, dict) or set(item) != _ENTRY_KEYS):
            raise _invalid()
        entry = {"id": _required_text(item["id"]),
                 "description": _required_text(item["description"]),
                 "whenToUse": _required_text(item["whenToUse"])}
        if entry["id"] in seen:
            raise _invalid()
        seen.add(entry["id"])
        entries.append(entry)
    budget = DEFAULT_CATALOG_BUDGET
    if "catalogBudgetTokens" in declared:
        tokens = declared["catalogBudgetTokens"]
        if (isinstance(tokens, bool) or not isinstance(tokens, int)
                or tokens < 1 or tokens > _SAFE_INT):
            raise _invalid()
        budget = tokens
    return {"entries": entries, "directory": directory,
            "catalogBudgetTokens": budget}


def keep_discoverable(channel, declaration) -> None:
    """Store a captured discoverable declaration on a channel. No scan."""
    captured = capture_discoverable(declaration)
    if captured is None:
        return
    channel.discoverable_entries = captured["entries"]
    channel.catalog_budget_tokens = captured["catalogBudgetTokens"]
    if captured["directory"] is not None:
        channel.discoverable_directory = captured["directory"]


def _knowledge(declared) -> tuple:
    """Project knowledge to its id list. The directory is host-private.

    Existence of those ids is checked when a new session scans the
    directory, not here. Omitting `ids` leaves the public list empty until
    that scan replaces it with the ids it actually found.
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


def capture_declaration(declaration):
    """Keep the host's configuration declaration for the assembly rebuild.

    The definition-time surface is a preview: it cannot resolve a
    conversation that omitted `tools`, and it does not know the registry.
    `create_agent_server` freezes the adopted channel's surface again from
    this copy over the effective tool faces. A later edit of the host's dict
    therefore cannot replace an adopted declaration.
    """
    return None if declaration is None else copy.deepcopy(declaration)


def freeze_surface(channel, declaration, effective=None):
    """Validate one public configuration surface and freeze its read snapshot.

    `None` means the channel opens nothing. A declaration is copied into
    `{options, values}`: instruction presets keep only `label`, knowledge
    keeps only ids, and every opened field's value is the host default
    captured from this channel. The returned dict shares nothing with the
    caller's object. Shape, unknown fields, unknown selectors, and a range
    that cannot contain the host default raise `invalid-configuration`.

    `effective` maps a conversation selector to the user tool names the
    assembled conversation really has. `create_agent_server` passes it once
    every binding is resolved, because a conversation that omitted `tools`
    inherits a face only assembly knows, and an explicit list is narrowed by
    the registry and the channel ceiling. Each `tools` option then stays
    within that face and its host default becomes the face itself. Without
    the map — the definition-time call — a position keeps its declared
    ceiling, and a conversation that omitted `tools` keeps no `tools` option
    until assembly.
    """
    if declaration is None:
        return None
    if not isinstance(declaration, dict) or set(declaration) - _SURFACE_FIELDS:
        raise _invalid()
    options, values = {}, {}
    if "conversations" in declaration:
        conv_options, conv_values = _conversations(
            channel, declaration["conversations"], effective)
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
    if "discoverableSkills" in declaration:
        captured = capture_discoverable(declaration)
        if captured is None:
            raise _invalid()
        identifiers = [entry["id"] for entry in captured["entries"]]
        options["discoverableSkills"] = identifiers
        values["discoverableSkills"] = list(identifiers)
    return {"options": options, "values": values}


# Journal id of the sparse explicit layer. The public view is derived: missing
# fields are filled from the creation snapshot, and this record never stores
# that filled view or the declaration. A branched session also keeps the
# branch's current layer at `configuration:<branchId>`, so a rebind can clear
# it without moving the branch head; ancestor reads still use EXPLICIT_KEY,
# whose commit seq is the timeline node that carried it.
EXPLICIT_KEY = "configuration"


def branch_explicit_id(branch_id: str) -> str:
    """Journal id of one branch's current explicit layer."""
    return EXPLICIT_KEY + ":" + branch_id
# Frozen requests reserve no extra headroom yet (`core/model/request.py`).
_HEADROOM_TOKENS = 0


def capture_instruction_presets(declaration) -> dict:
    """Private preset text keyed by selector, kept off the public snapshot.

    The journal stores only the preset id. Dispatch resolves that id against
    the deployment's preset table, which is this channel, not the explicit
    layer. A missing or empty declaration captures nothing.
    """
    if not isinstance(declaration, dict):
        return {}
    conversations = declaration.get("conversations")
    if not isinstance(conversations, dict):
        return {}
    captured = {}
    for selector, choice in conversations.items():
        if not isinstance(choice, dict):
            continue
        presets = choice.get("instructions")
        if not isinstance(presets, dict):
            continue
        texts = {}
        for preset_id, preset in presets.items():
            if isinstance(preset, dict) and isinstance(preset.get("value"), str):
                texts[preset_id] = preset["value"]
        if texts:
            captured[selector] = texts
    return captured


def resolve_selection(defaults, explicit) -> dict:
    """Copy the filled selection fixed for one admission.

    Host defaults overlaid by the explicit layer: instructions preset, model,
    maxOutputTokens, tools, limits, delegation, and knowledge. The result
    shares nothing with either argument and is not a pointer at the live layer.
    """
    return project_values(defaults, explicit)


def stored_limit(selection, name):
    """One limit copied onto an input, or None when that input did not fix it."""
    if not isinstance(selection, dict):
        return None
    limits = selection.get("limits")
    if isinstance(limits, dict) and name in limits:
        return limits[name]
    return None


def project_values(defaults, explicit) -> dict:
    """Fill one explicit layer over the host defaults.

    Dict sections merge one level down (a conversation selector or a limit
    name). Every other value, including lists, replaces the default. The
    result shares nothing with either argument.
    """
    if not isinstance(explicit, dict):
        raise ServiceError("corrupt-session")
    merged = clone_surface(defaults)
    for key, value in explicit.items():
        current = merged.get(key)
        if isinstance(value, dict) and isinstance(current, dict):
            for name, selected in value.items():
                base = current.get(name)
                if isinstance(selected, dict) and isinstance(base, dict):
                    current[name] = {**base, **clone_surface(selected)}
                else:
                    current[name] = clone_surface(selected)
        else:
            merged[key] = clone_surface(value)
    return merged


def clone_surface(value):
    """Independent JSON copy, including strings and numbers."""
    return copy.deepcopy(value)


def accept_explicit(options, defaults, values, *, models, hosts, output_caps):
    """Validate one full replacement of the sparse explicit layer.

    Shape is decided entirely here: unknown fields, null, duplicate array
    items, types, ranges, undeclared selectors, and a model/output pair that
    cannot fit the selected model's output limit or the fixed headroom inside
    its context window. Any of those raise `invalid-configuration` and the
    caller must not have written. `{}` is the empty layer, which the caller
    stores to restore host defaults. The returned object is safe to persist
    and shares nothing with `values`.
    """
    if not isinstance(values, dict):
        raise _invalid()
    _no_null(values)
    if not values:
        return {}
    if not isinstance(options, dict) or set(values) - set(options):
        raise _invalid()
    explicit = {}
    if "conversations" in values:
        explicit["conversations"] = _explicit_conversations(
            values["conversations"], options["conversations"], defaults,
            models, hosts, output_caps)
    if "limits" in values:
        explicit["limits"] = _explicit_limits(
            values["limits"], options["limits"])
    if "delegation" in values:
        explicit["delegation"] = _explicit_delegation(
            values["delegation"], options["delegation"])
    if "knowledge" in values:
        explicit["knowledge"] = _unique_strings(
            values["knowledge"], options["knowledge"])
    # Membership is reported only after the caller can read the id. Shape is
    # decided here; the session compares the list with the options afterward.
    if "discoverableSkills" in values:
        explicit["discoverableSkills"] = _exact_strings(
            values["discoverableSkills"])
    return explicit


def _exact_strings(value) -> list:
    """A list of unique non-empty strings, with no membership check."""
    if (not isinstance(value, list)
            or any(not isinstance(item, str) or not item for item in value)
            or len(set(value)) != len(value)):
        raise _invalid()
    return list(value)


def _no_null(value) -> None:
    if value is None:
        raise _invalid()
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                raise _invalid()
            _no_null(item)
        return
    if isinstance(value, list):
        for item in value:
            _no_null(item)
        return
    if isinstance(value, (str, bool, int, float)):
        return
    raise _invalid()


def _ranged(value, bounds) -> int:
    if not isinstance(bounds, dict):
        raise _invalid()
    low, high = bounds.get("min"), bounds.get("max")
    if (not _safe_int(low, 0) or not _safe_int(high, 0)
            or not _safe_int(value, 0) or value < low or value > high):
        raise _invalid()
    return value


def _unique_strings(value, allowed) -> list:
    if (not isinstance(value, list) or not isinstance(allowed, list)
            or any(not isinstance(item, str) or not item for item in value)
            or len(set(value)) != len(value) or not set(value) <= set(allowed)):
        raise _invalid()
    return list(value)


def _explicit_conversations(declared, option, defaults, models, hosts,
                            output_caps) -> dict:
    if (not isinstance(declared, dict) or not declared
            or not isinstance(option, dict) or set(declared) - set(option)):
        raise _invalid()
    selected = {}
    for selector, choice in declared.items():
        selected[selector] = _explicit_conversation(
            selector, choice, option[selector], defaults, models, hosts,
            output_caps)
    return selected


def _explicit_conversation(selector, choice, option, defaults, models, hosts,
                           output_caps) -> dict:
    if (not isinstance(choice, dict) or not choice
            or not isinstance(option, dict) or set(choice) - set(option)):
        raise _invalid()
    stored = {}
    if "instructions" in choice:
        preset = choice["instructions"]
        presets = option["instructions"]
        if (not isinstance(preset, str) or not isinstance(presets, dict)
                or preset not in presets):
            raise _invalid()
        stored["instructions"] = preset
    if "model" in choice:
        model = choice["model"]
        allowed = option["model"]
        if (not isinstance(model, str) or not isinstance(allowed, list)
                or model not in allowed):
            raise _invalid()
        stored["model"] = model
    if "maxOutputTokens" in choice:
        stored["maxOutputTokens"] = _ranged(
            choice["maxOutputTokens"], option["maxOutputTokens"])
    if "tools" in choice:
        stored["tools"] = _unique_strings(choice["tools"], option["tools"])
    if "model" in stored or "maxOutputTokens" in stored:
        _fit_output(selector, stored, defaults, models, hosts, output_caps)
    return stored


def _fit_output(selector, stored, defaults, models, hosts, output_caps) -> None:
    """Reject a pair that is in range but does not fit the selected model."""
    model = stored.get("model")
    if model is None:
        current = {}
        if isinstance(defaults, dict):
            conversations = defaults.get("conversations")
            if isinstance(conversations, dict):
                current = conversations.get(selector) or {}
        if isinstance(current, dict) and isinstance(current.get("model"), str):
            model = current["model"]
        else:
            model = hosts.get(selector)
    entry = models.get(model) if isinstance(model, str) else None
    if not isinstance(entry, dict) or not _safe_int(entry.get("maxOutputTokens"), 1):
        raise _invalid()
    output = stored.get("maxOutputTokens")
    if output is None:
        current = {}
        if isinstance(defaults, dict):
            conversations = defaults.get("conversations")
            if isinstance(conversations, dict):
                current = conversations.get(selector) or {}
        if isinstance(current, dict) and _safe_int(current.get("maxOutputTokens"), 1):
            output = current["maxOutputTokens"]
        elif _safe_int(output_caps.get(selector), 1):
            output = output_caps[selector]
        else:
            output = entry["maxOutputTokens"]
    if output > entry["maxOutputTokens"]:
        raise _invalid()
    context = entry.get("contextTokens")
    if context is not None and (
            not _safe_int(context, 1)
            or output + _HEADROOM_TOKENS >= context):
        raise _invalid()


def _explicit_limits(declared, option) -> dict:
    if (not isinstance(declared, dict) or not declared
            or not isinstance(option, dict) or set(declared) - set(option)):
        raise _invalid()
    return {name: _ranged(value, option[name])
            for name, value in declared.items()}


def _explicit_delegation(declared, option) -> dict:
    if (not isinstance(declared, dict) or not declared
            or not isinstance(option, dict) or set(declared) - set(option)):
        raise _invalid()
    stored = {}
    for name, value in declared.items():
        if name == "targets":
            stored[name] = _unique_strings(value, option[name])
        else:
            stored[name] = _ranged(value, option[name])
    return stored
