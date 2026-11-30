"""Public domain tool declaration with optional usagePrompt, background, and HITL approvalPolicy."""

from dataclasses import dataclass
import re
from typing import Any, Callable

from ..errors import ServiceError
from ..util.json_copy import clone
from .config_options import is_json_object, only_keys, optional_positive_int

TOOL_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")

RESERVED_TOOL_NAMES: tuple[str, ...] = (
    "submit_turn_output",
    "read_artifact",
    "recall_context",
    "search_tools",
    "search_skills",
    "load_skill",
    "conversation_spawn",
    "conversation_observe",
    "conversation_ask",
    "conversation_send",
    "conversation_cancel",
    "background_task",
    "ask_user",
    "task_board",
    "conversation_consulted",
    "conversation_inbox_delivery",
    "compacted_context_anchor",
    "completion_output_required",
    "completion_settle_feedback",
    "task_board_notice",
)

COLLABORATION_TOOL_NAMES: tuple[str, ...] = (
    "conversation_spawn",
    "conversation_observe",
    "conversation_ask",
    "conversation_send",
    "conversation_cancel",
)

DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS = 15_000
DEFAULT_TOOL_MAX_LIFETIME_MS = 1_800_000


@dataclass(frozen=True)
class ToolDefinition:
    """Frozen tool definition registered on an AgentServer."""

    name: str
    description: str
    parameters: dict[str, Any]
    execute: Callable[..., Any]
    replay: str = "unsafe"
    idempotent: bool = False
    system: str | None = None
    usage_prompt: str | None = None
    parse: Callable[[Any], Any] | None = None
    to_model: Callable[[Any], str] | None = None
    to_model_parts: Callable[[Any], list[dict[str, Any]]] | None = None
    background: dict[str, Any] | None = None
    approval_policy: Any = None


def read_deferred_names(value: Any, code: str = "invalid-profile") -> tuple[str, ...] | None:
    """Validate and freeze a deferred_tools name list."""
    if value is None:
        return None
    if not isinstance(value, (list, tuple)):
        raise ServiceError(code)
    if len(value) == 0:
        return None
    seen: set[str] = set()
    out: list[str] = []
    for item in value:
        if not isinstance(item, str) or TOOL_NAME.fullmatch(item) is None:
            raise ServiceError(code)
        if item in seen or item in RESERVED_TOOL_NAMES:
            raise ServiceError(code)
        seen.add(item)
        out.append(item)
    return tuple(out)


def _read_background(value: Any) -> dict[str, Any] | None:
    if value is None:
        return None
    if not is_json_object(value):
        raise ServiceError("invalid-tool")
    only_keys(
        value,
        {"foregroundTimeoutMs", "maxLifetimeMs", "allowDetach", "kind",
         "foreground_timeout_ms", "max_lifetime_ms", "allow_detach"},
        "invalid-tool",
    )
    fg = value.get("foregroundTimeoutMs", value.get("foreground_timeout_ms"))
    life = value.get("maxLifetimeMs", value.get("max_lifetime_ms"))
    detach = value.get("allowDetach", value.get("allow_detach"))
    kind = value.get("kind")

    fg_ms = optional_positive_int(fg, "invalid-tool", minimum=100, maximum=60_000)
    life_ms = optional_positive_int(life, "invalid-tool", minimum=1_000, maximum=7_200_000)
    if detach is not None and type(detach) is not bool:
        raise ServiceError("invalid-tool")
    if kind is not None and kind != "service":
        raise ServiceError("invalid-tool")
    effective_fg = DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS if fg_ms is None else fg_ms
    effective_life = DEFAULT_TOOL_MAX_LIFETIME_MS if life_ms is None else life_ms
    if effective_fg >= effective_life:
        raise ServiceError("invalid-tool")
    result: dict[str, Any] = {}
    if fg_ms is not None:
        result["foregroundTimeoutMs"] = fg_ms
    if life_ms is not None:
        result["maxLifetimeMs"] = life_ms
    if detach is not None:
        result["allowDetach"] = detach
    if kind is not None:
        result["kind"] = kind
    return result


def define_tool(
    *,
    name: str,
    description: str,
    parameters: dict[str, Any],
    execute: Callable[..., Any],
    usage_prompt: str | None = None,
    parse: Callable[[Any], Any] | None = None,
    to_model: Callable[[Any], str] | None = None,
    to_model_parts: Callable[[Any], list[dict[str, Any]]] | None = None,
    replay: str | None = None,
    idempotent: bool | None = None,
    background: dict[str, Any] | None = None,
    approval_policy: Any = None,
) -> ToolDefinition:
    """Validate and freeze one domain tool declaration."""
    if not isinstance(name, str) or TOOL_NAME.fullmatch(name) is None:
        raise ServiceError("invalid-tool")
    if name in RESERVED_TOOL_NAMES:
        raise ServiceError("reserved-tool-name")
    if not isinstance(description, str) or not description:
        raise ServiceError("invalid-tool")
    if not is_json_object(parameters) or parameters.get("type") != "object":
        raise ServiceError("invalid-tool")
    if usage_prompt is not None and (not isinstance(usage_prompt, str) or not usage_prompt.strip()):
        raise ServiceError("invalid-tool")
    if parse is not None and not callable(parse):
        raise ServiceError("invalid-tool")
    if not callable(execute):
        raise ServiceError("invalid-tool")
    if to_model is not None and not callable(to_model):
        raise ServiceError("invalid-tool")
    if to_model_parts is not None and not callable(to_model_parts):
        raise ServiceError("invalid-tool")
    if replay is not None and replay not in ("safe", "unsafe"):
        raise ServiceError("invalid-tool")
    if idempotent is not None and type(idempotent) is not bool:
        raise ServiceError("invalid-tool")
    if (
        approval_policy is not None
        and approval_policy not in ("never", "always")
        and not callable(approval_policy)
    ):
        raise ServiceError("invalid-tool")

    is_idempotent = (idempotent is True) or (replay == "safe")
    effective_replay = "safe" if is_idempotent else "unsafe"
    parsed_bg = _read_background(background)

    return ToolDefinition(
        name=name,
        description=description,
        parameters=clone(parameters),
        execute=execute,
        replay=effective_replay,
        idempotent=is_idempotent,
        usage_prompt=usage_prompt.strip() if usage_prompt is not None else None,
        parse=parse,
        to_model=to_model,
        to_model_parts=to_model_parts,
        background=parsed_bg,
        approval_policy=approval_policy,
    )
