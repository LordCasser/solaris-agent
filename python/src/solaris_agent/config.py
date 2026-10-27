"""Deployment definitions. Only JSON configuration is persisted, never callbacks."""
from dataclasses import dataclass, field
from typing import Any, Callable
import json
import re
from urllib.parse import urlsplit

from .errors import ServiceError


def clone(value: Any) -> Any:
    return json.loads(json.dumps(value, ensure_ascii=False, allow_nan=False))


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
             tools=(), limits=None, generate=None, conversation=None, roles=None,
             interval_ms=None, delegation=None, parse_input=None, render_input=None, read_output=None,
             initial=None, advance=None, progress=None) -> Channel:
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
    if generate is not None:
        config["generate"] = generate
    config["roles"] = {"main": conversation} if kind == "interactive" else (roles or {})
    if delegation is not None:
        _keys(delegation, {"targets", "maxGeneration", "maxChildren"})
        positive(delegation.get("maxGeneration"), True)
        positive(delegation.get("maxChildren"))
        if not isinstance(delegation.get("targets"), dict):
            raise ServiceError("invalid-delegation")
        for target, role in delegation["targets"].items():
            identifier(target)
            if "end" not in role:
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
    for role in ([generate] if kind == "generation" else [*config["roles"].values(), *(delegation or {}).get("targets", {}).values()]):
        _keys(role, {"model", "instructions", "sampling", "context", "tools", "modelTools", "end"})
        model = role.get("model")
        model_key(model)
        if not isinstance(role.get("instructions"), str):
            raise ServiceError("invalid-model")
        sampling = role.get("sampling")
        _keys(sampling, {"maxOutputTokens"})
        positive(sampling.get("maxOutputTokens"))
        context = role.get("context") or {}
        _keys(context, {"headroomTokens", "keepRecentTokens"})
        for key, value in context.items():
            if key not in ("headroomTokens", "keepRecentTokens"):
                raise ServiceError("unsupported-configuration")
            positive(value, key == "headroomTokens")
        if "end" in role:
            from jsonschema import Draft202012Validator
            if kind == "generation" or kind == "interactive" and role is config["roles"]["main"] or not isinstance(role["end"], dict) or role["end"].get("type") != "object":
                raise ServiceError("invalid-end-schema")
            try:
                Draft202012Validator.check_schema(role["end"])
            except Exception:
                raise ServiceError("invalid-end-schema") from None
        selected = role.get("tools", [])
        visible = role.get("modelTools", selected)
        if (kind == "generation" and (selected or visible)) or not set(visible) <= set(selected) <= set(tools):
            raise ServiceError("tool-outside-channel")
    return Channel(kind, clone(config), parse_input, render_input, read_output, initial, advance, progress)


def define_generation_channel(**kwargs) -> Channel:
    _arguments(kwargs, {"name", "version", "instructions", "knowledge", "limits", "generate", "parse_input", "render_input", "read_output"})
    return _channel("generation", **kwargs)


def define_workflow_channel(**kwargs) -> Channel:
    _arguments(kwargs, {"name", "version", "instructions", "knowledge", "tools", "limits", "delegation", "parse_input", "read_output", "roles", "initial", "advance", "progress"})
    return _channel("workflow", **kwargs)


def define_interactive_channel(**kwargs) -> Channel:
    _arguments(kwargs, {"name", "version", "instructions", "knowledge", "tools", "limits", "delegation", "conversation"})
    return _channel("interactive", **kwargs)


def define_loop_channel(**kwargs) -> Channel:
    _arguments(kwargs, {"name", "version", "instructions", "knowledge", "tools", "limits", "delegation", "parse_input", "read_output", "roles", "initial", "advance", "progress", "interval_ms"})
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
