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
             interval_ms=None, parse_input=None, render_input=None, read_output=None,
             initial=None, advance=None, progress=None) -> Channel:
    identifier(name)
    if not isinstance(version, str) or not version:
        raise ServiceError("invalid-channel")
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
    for item in knowledge:
        if not item.get("source") or not isinstance(item.get("text"), str):
            raise ServiceError("invalid-knowledge")
    if generate is not None:
        config["generate"] = generate
    config["roles"] = {"main": conversation} if kind == "interactive" else (roles or {})
    if interval_ms is not None:
        config["intervalMs"] = interval_ms
    allowed = {"timeoutMs", "requestTimeoutMs", "maxAttempts", "headroomTokens"}
    if kind != "generation":
        allowed |= {"maxModelCalls", "maxToolCalls", "maxToolAttempts", "toolTimeoutMs"}
        allowed.add("maxQueuedInputs" if kind == "interactive" else "maxTransitions")
    if set(config["limits"]) - allowed:
        raise ServiceError("unsupported-configuration")
    for key, value in config["limits"].items():
        positive(value, key == "headroomTokens")
    for role in ([generate] if kind == "generation" else config["roles"].values()):
        if set(role) - {"model", "instructions", "sampling", "context", "tools", "modelTools"}:
            raise ServiceError("unsupported-configuration")
        positive(role["sampling"]["maxOutputTokens"])
        for key, value in role.get("context", {}).items():
            if key not in ("headroomTokens", "keepRecentTokens"):
                raise ServiceError("unsupported-configuration")
            positive(value, key == "headroomTokens")
        selected = role.get("tools", [])
        visible = role.get("modelTools", selected)
        if (kind == "generation" and (selected or visible)) or not set(visible) <= set(selected) <= set(tools):
            raise ServiceError("tool-outside-channel")
    return Channel(kind, clone(config), parse_input, render_input, read_output, initial, advance, progress)


def define_generation_channel(**kwargs) -> Channel:
    return _channel("generation", **kwargs)


def define_workflow_channel(**kwargs) -> Channel:
    return _channel("workflow", **kwargs)


def define_interactive_channel(**kwargs) -> Channel:
    return _channel("interactive", **kwargs)


def define_loop_channel(**kwargs) -> Channel:
    return _channel("loop", **kwargs)


def validate_endpoint(endpoint: dict) -> dict:
    identifier(endpoint["id"])
    url = urlsplit(endpoint["baseUrl"])
    if (endpoint.get("type") != "chat-completions" or url.scheme not in ("http", "https")
            or not url.hostname or url.username or url.password or url.query or url.fragment):
        raise ServiceError("invalid-endpoint")
    if endpoint["auth"]["scheme"] not in ("bearer", "x-api-key") or not endpoint["auth"]["credentialRef"]:
        raise ServiceError("invalid-auth")
    if endpoint.get("outputLimitField", "max_completion_tokens") not in ("max_tokens", "max_completion_tokens"):
        raise ServiceError("invalid-output-limit-field")
    if not endpoint["models"] or len({m["id"] for m in endpoint["models"]}) != len(endpoint["models"]):
        raise ServiceError("invalid-models")
    for model in endpoint["models"]:
        positive(model["contextTokens"])
        positive(model["maxOutputTokens"])
    return clone(endpoint)
