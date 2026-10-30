"""Deployment definitions. Only JSON configuration is persisted, never callbacks."""
from dataclasses import dataclass, field
from typing import Any, Callable
import json
import re
from urllib.parse import urlsplit

from .errors import ServiceError


def clone(value: Any) -> Any:
    return json.loads(json.dumps(value, ensure_ascii=False, allow_nan=False))


def execution_config(config: dict, kind: str, item: dict) -> dict:
    """Project the frozen per-input selections over a deployment snapshot."""
    config = clone(config)
    values = item.get("configurationValues", {})
    for selector, selection in values.get("conversations", {}).items():
        configuration = config["configurations"].get(selector)
        if not configuration:
            continue
        if "instructions" in selection:
            configuration["instructions"] = config["configuration"]["conversations"][selector]["instructions"][selection["instructions"]]["value"]
        if "model" in selection:
            provider_id, model_id = model_key(selection["model"])
            configuration["model"] = selection["model"]
            configuration["provider"] = clone(config["configurationModels"][selection["model"]])
            catalog = next(model for model in configuration["provider"]["models"] if model["id"] == model_id)
            configuration["sampling"]["maxOutputTokens"] = min(configuration["sampling"]["maxOutputTokens"], catalog["maxOutputTokens"])
        if "maxOutputTokens" in selection:
            configuration["sampling"]["maxOutputTokens"] = selection["maxOutputTokens"]
    config["limits"].update({key: value for key, value in values.get("limits", {}).items()
                             if key not in ("maxModelCalls", "maxToolCalls")})
    for field, selected in values.get("delegation", {}).items():
        if field in config.get("delegation", {}):
            config["delegation"][field] = selected
    if "knowledge" in values:
        config["knowledge"] = [*config["knowledge"], *[
            dict(source="skill:" + skill_id, text=config["skillContents"][skill_id])
            for skill_id in values["knowledge"]
        ]]
    return config


def binding_snapshot(records, init: dict, binding_id: str | None = None) -> dict:
    if binding_id is None:
        binding_id = records.get("binding", {}).get("id", "initial")
    if binding_id == "initial":
        return {"id": "initial", "implementationHash": init["implementationHash"], "config": init["config"]}
    binding = records.get("binding:" + binding_id)
    if not isinstance(binding, dict) or binding.get("id") != binding_id:
        raise ServiceError("corrupt-session", 503)
    return binding


def identifier(value: str, kind: str = "channel") -> None:
    pattern = r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}" if kind == "channel" else r"[A-Za-z0-9_.-]{1,128}"
    if not isinstance(value, str) or not re.fullmatch(pattern, value) or value in (".", ".."):
        raise ServiceError(f"invalid-{kind}-id")


def session_id(value: str) -> None:
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", value):
        raise ServiceError("invalid-session-id")


def positive(value: int, zero: bool = False) -> None:
    if type(value) is not int or value < (0 if zero else 1) or value > 2**53 - 1:
        raise ServiceError("invalid-limit")


def _keys(value: Any, allowed: set[str]) -> None:
    if not isinstance(value, dict) or set(value) - allowed:
        raise ServiceError("unsupported-configuration")


def _arguments(kwargs: dict, allowed: set[str]) -> None:
    if set(kwargs) - allowed:
        raise ServiceError("unsupported-configuration")


@dataclass(frozen=True)
class Channel:
    kind: str
    config: dict
    parse_input: Callable | None = None
    render_input: Callable | None = None
    read_output: Callable | None = None
    initial: Callable | None = None
    advance: Callable | None = None
    progress: Callable | None = None

    @property
    def name(self) -> str:
        return self.config["name"]


def _channel(kind: str, *, name: str, version: str, instructions: str = "", knowledge=(),
             tools=(), limits=None, generate=None, conversation=None, configurations=None,
             interval_ms=None, delegation=None, parse_input=None, render_input=None, read_output=None,
             initial=None, advance=None, progress=None, configuration=None) -> Channel:
    identifier(name)
    if not isinstance(version, str) or not version:
        raise ServiceError("invalid-channel")
    if not isinstance(instructions, str):
        raise ServiceError("invalid-instructions")
    if kind == "generation" and (tools or generate is None or read_output is None):
        raise ServiceError("invalid-channel")
    if kind in ("workflow", "loop") and (initial is None or advance is None or read_output is None):
        raise ServiceError("invalid-workflow")
    if kind == "interactive" and (conversation is None or parse_input or read_output or initial or advance):
        raise ServiceError("invalid-channel")
    if kind == "loop":
        positive(interval_ms)
    config = dict(name=name, version=version, instructions=instructions, knowledge=list(knowledge),
                  tools=list(tools), limits=limits or {})
    if configuration is not None:
        config["configuration"] = clone(configuration)
    if len(set(tools)) != len(tools):
        raise ServiceError("invalid-tools")
    for tool in tools:
        identifier(tool)
        if tool in ("end", "conversation_create", "conversation_observe", "conversation_cancel", "conversation_message"):
            raise ServiceError("reserved-tool-name")
    if not isinstance(knowledge, (list, tuple)):
        raise ServiceError("invalid-knowledge")
    for item in knowledge:
        _keys(item, {"source", "text"})
        if not isinstance(item.get("source"), str) or not item["source"] or not isinstance(item.get("text"), str):
            raise ServiceError("invalid-knowledge")
    config["configurations"] = ({"generate": generate} if kind == "generation" else
                                 {"main": conversation} if kind == "interactive" else
                                 configurations or {})
    if delegation is not None:
        _keys(delegation, {"targets", "maxGeneration", "maxChildren"})
        positive(delegation.get("maxGeneration"), True)
        positive(delegation.get("maxChildren"))
        if not isinstance(delegation.get("targets"), dict):
            raise ServiceError("invalid-delegation")
        for target, target_configuration in delegation["targets"].items():
            identifier(target)
            if "end" not in target_configuration:
                raise ServiceError("missing-end-schema")
        config["delegation"] = delegation
    if interval_ms is not None:
        config["intervalMs"] = interval_ms
    allowed = {"timeoutMs", "requestTimeoutMs", "maxAttempts", "headroomTokens"}
    if kind != "generation":
        allowed |= {"maxModelCalls", "maxToolCalls", "maxToolAttempts", "toolTimeoutMs"}
        allowed.add("maxQueuedInputs" if kind == "interactive" else "maxTransitions")
    _keys(config["limits"], allowed)
    for key, value in config["limits"].items():
        positive(value, key == "headroomTokens")
    for configuration_value in [*config["configurations"].values(), *(delegation or {}).get("targets", {}).values()]:
        _keys(configuration_value, {"model", "instructions", "sampling", "context", "tools", "end"})
        model = configuration_value.get("model")
        model_key(model)
        if not isinstance(configuration_value.get("instructions"), str):
            raise ServiceError("invalid-model")
        sampling = configuration_value.get("sampling")
        _keys(sampling, {"maxOutputTokens"})
        positive(sampling.get("maxOutputTokens"))
        context = configuration_value.get("context") or {}
        _keys(context, {"headroomTokens", "keepRecentTokens"})
        for key, value in context.items():
            if key not in ("headroomTokens", "keepRecentTokens"):
                raise ServiceError("unsupported-configuration")
            positive(value, key == "headroomTokens")
        if "end" in configuration_value:
            from jsonschema import Draft202012Validator
            if kind == "generation" or kind == "interactive" and configuration_value is config["configurations"]["main"] or not isinstance(configuration_value["end"], dict) or configuration_value["end"].get("type") != "object":
                raise ServiceError("invalid-end-schema")
            try:
                Draft202012Validator.check_schema(configuration_value["end"])
            except Exception:
                raise ServiceError("invalid-end-schema") from None
        selected = configuration_value.get("tools", [])
        if (kind == "generation" and selected) or len(set(selected)) != len(selected):
            raise ServiceError("tool-outside-channel")
        for name in selected:
            identifier(name)
    if configuration is not None:
        _validate_configuration_declaration(configuration, kind, config)
    return Channel(kind, clone(config), parse_input, render_input, read_output, initial, advance, progress)


def _validate_configuration_declaration(declaration, kind, config):
    invalid = ServiceError("invalid-configuration")
    if not isinstance(declaration, dict) or set(declaration) - {"conversations", "limits", "delegation", "knowledge"}:
        raise invalid
    conversations = declaration.get("conversations", {})
    declared_configurations = {"generate"} if kind == "generation" else set(config["configurations"])
    if kind != "generation" and config.get("delegation"):
        declared_configurations.update("delegate:" + target for target in config["delegation"]["targets"])
    if not isinstance(conversations, dict) or set(conversations) - declared_configurations:
        raise invalid
    for selector, options in conversations.items():
        if selector == "generate":
            configuration_value = config["configurations"]["generate"]
        elif selector in config["configurations"]:
            configuration_value = config["configurations"][selector]
        else:
            configuration_value = config["delegation"]["targets"][selector.removeprefix("delegate:")]
        if not isinstance(options, dict) or set(options) - {"instructions", "model", "maxOutputTokens", "tools"}:
            raise invalid
        if kind == "generation" and "tools" in options:
            raise invalid
        if "instructions" in options:
            presets = options["instructions"]
            if not isinstance(presets, dict) or not presets:
                raise invalid
            for key, preset in presets.items():
                if not isinstance(key, str) or not key or not isinstance(preset, dict) or set(preset) - {"label", "value"} or not isinstance(preset.get("value"), str) or ("label" in preset and not isinstance(preset["label"], str)):
                    raise invalid
        if "model" in options:
            models = options["model"]
            if not isinstance(models, list) or not models or any(not isinstance(model, str) for model in models) or len(set(models)) != len(models):
                raise invalid
            for model in models:
                try:
                    model_key(model)
                except ServiceError:
                    raise invalid from None
        if "maxOutputTokens" in options:
            bounds = options["maxOutputTokens"]
            if not isinstance(bounds, dict) or set(bounds) != {"min", "max"} or type(bounds["min"]) is not int or type(bounds["max"]) is not int or bounds["min"] < 1 or bounds["max"] < bounds["min"] or bounds["max"] > 2**53 - 1:
                raise invalid
        if "tools" in options:
            available = options["tools"]
            effective_tools = set(configuration_value.get("tools", config["tools"])) & set(config["tools"])
            if not isinstance(available, list) or any(not isinstance(name, str) for name in available) or len(set(available)) != len(available) or not set(available) <= effective_tools:
                raise invalid
    allowed_limits = {"timeoutMs"} if kind == "generation" else {"timeoutMs", "maxModelCalls", "maxToolCalls", "maxTransitions"}
    if kind == "interactive":
        allowed_limits.remove("maxTransitions")
    limits = declaration.get("limits", {})
    if not isinstance(limits, dict) or set(limits) - allowed_limits:
        raise invalid
    limit_ceilings = {"timeoutMs": 120000, "maxModelCalls": 12, "maxToolCalls": 24, "maxTransitions": 32}
    limit_ceilings.update(config["limits"])
    for key, bounds in limits.items():
        if not isinstance(bounds, dict) or set(bounds) != {"min", "max"} or type(bounds["min"]) is not int or type(bounds["max"]) is not int or bounds["min"] < 1 or bounds["max"] < bounds["min"] or bounds["max"] > limit_ceilings[key]:
            raise invalid
    delegation_options = declaration.get("delegation", {})
    if "delegation" in declaration:
        if not config.get("delegation") or not isinstance(delegation_options, dict) or set(delegation_options) - {"maxGeneration", "maxChildren", "targets"}:
            raise invalid
        for key in ("maxGeneration", "maxChildren"):
            if key in delegation_options:
                bounds = delegation_options[key]
                ceiling = config["delegation"][key]
                minimum = 0 if key == "maxGeneration" else 1
                if not isinstance(bounds, dict) or set(bounds) != {"min", "max"} or type(bounds["min"]) is not int or type(bounds["max"]) is not int or bounds["min"] < minimum or bounds["max"] < bounds["min"] or bounds["max"] > ceiling:
                    raise invalid
        if "targets" in delegation_options and (not isinstance(delegation_options["targets"], list) or any(not isinstance(name, str) for name in delegation_options["targets"]) or len(set(delegation_options["targets"])) != len(delegation_options["targets"]) or not set(delegation_options["targets"]) <= set(config["delegation"]["targets"])):
            raise invalid
    if "knowledge" in declaration:
        knowledge = declaration["knowledge"]
        if not isinstance(knowledge, dict) or set(knowledge) - {"directory", "ids"} or not isinstance(knowledge.get("directory"), str) or not knowledge["directory"] or ("ids" in knowledge and (not isinstance(knowledge["ids"], list) or any(not isinstance(item, str) or not item for item in knowledge["ids"]) or len(set(knowledge["ids"])) != len(knowledge["ids"]))):
            raise invalid


def define_generation_channel(**kwargs) -> Channel:
    _arguments(kwargs, {"name", "version", "instructions", "knowledge", "limits", "generate", "parse_input", "render_input", "read_output", "configuration"})
    return _channel("generation", **kwargs)


def define_workflow_channel(**kwargs) -> Channel:
    _arguments(kwargs, {"name", "version", "instructions", "knowledge", "tools", "limits", "delegation", "parse_input", "read_output", "configurations", "initial", "advance", "progress", "configuration"})
    return _channel("workflow", **kwargs)


def define_interactive_channel(**kwargs) -> Channel:
    _arguments(kwargs, {"name", "version", "instructions", "knowledge", "tools", "limits", "delegation", "conversation", "configuration"})
    return _channel("interactive", **kwargs)


def define_loop_channel(**kwargs) -> Channel:
    _arguments(kwargs, {"name", "version", "instructions", "knowledge", "tools", "limits", "delegation", "parse_input", "read_output", "configurations", "initial", "advance", "progress", "interval_ms", "configuration"})
    return _channel("loop", **kwargs)


def model_key(value):
    if not isinstance(value, str) or "/" not in value:
        raise ServiceError("invalid-model")
    provider, model = value.split("/", 1)
    if not provider or not model:
        raise ServiceError("invalid-model")
    return provider, model


def validate_provider(provider: dict) -> dict:
    _keys(provider, {"id", "type", "baseUrl", "auth", "models", "outputLimitField"})
    if not isinstance(provider.get("id"), str) or not provider["id"] or "/" in provider["id"]:
        raise ServiceError("invalid-provider-id")
    try:
        url = urlsplit(provider["baseUrl"])
        url.port
    except ValueError:
        raise ServiceError("invalid-provider-url") from None
    if provider.get("type") != "chat-completions":
        raise ServiceError("unsupported-provider")
    if (url.scheme not in ("http", "https") or not url.hostname or url.username or url.password
            or url.query or url.fragment):
        raise ServiceError("invalid-provider-url")
    _keys(provider["auth"], {"scheme", "credentialRef"})
    if (provider["auth"]["scheme"] not in ("bearer", "x-api-key")
            or not isinstance(provider["auth"]["credentialRef"], str) or not provider["auth"]["credentialRef"]):
        raise ServiceError("invalid-auth")
    if provider.get("outputLimitField", "max_completion_tokens") not in ("max_tokens", "max_completion_tokens"):
        raise ServiceError("invalid-output-limit-field")
    if not provider["models"] or len({m["id"] for m in provider["models"]}) != len(provider["models"]):
        raise ServiceError("invalid-models")
    for model in provider["models"]:
        _keys(model, {"id", "wireModelId", "contextTokens", "maxOutputTokens"})
        if not isinstance(model.get("id"), str) or not model["id"]:
            raise ServiceError("invalid-model")
        if "wireModelId" in model and (not isinstance(model["wireModelId"], str) or not model["wireModelId"]):
            raise ServiceError("invalid-model")
        positive(model["contextTokens"])
        positive(model["maxOutputTokens"])
    return clone(provider)
