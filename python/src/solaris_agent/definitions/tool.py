"""Public domain tool declaration with neutral taxonomy metadata, background, and HITL approvalPolicy."""

from dataclasses import dataclass
import hashlib
import json
import re
from typing import Any, Callable, Literal

from ..errors import ServiceError
from ..util.json_copy import clone
from .config_options import is_json_object, only_keys, optional_positive_int

TOOL_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")
TOOL_KIND = re.compile(r"^[a-z][a-z0-9_.-]{0,63}$")
TOOL_GROUP = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")
DEFAULT_TOOL_GROUP = "default"
DEFAULT_TOOL_KIND = "custom"
VALID_TOOL_DELIVERIES: tuple[str, ...] = ("eager", "deferred")

ToolDelivery = Literal["eager", "deferred"]

RESERVED_TOOL_NAMES: tuple[str, ...] = (
    "submit_turn_output",
    "read_artifact",
    "recall_context",
    "search_tools",
    "search_skills",
    "load_skill",
    "conversation_spawn",
    "conversation_configure",
    "conversation_observe",
    "conversation_ask",
    "conversation_delegate",
    "conversation_send",
    "conversation_cancel",
    "conversation_terminate",
    "background_task",
    "ask_user",
    "task_board",
    "conversation_consulted",
    "conversation_inbox_delivery",
    "delegation_assigned",
    "delegation_settled",
    "compacted_context_anchor",
    "route_handoff",
    "tool_scheduling_results",
    "strict_mode_nudge",
    "task_board_settle_reminder",
    "completion_output_required",
    "completion_gate_reminder",
    "completion_settle_feedback",
    "task_board_notice",
    "tool_changes_notice",
)

LAYER7_NOTICE_NAMES: frozenset[str] = frozenset({
    "task_board_notice",
    "tool_changes_notice",
})

COLLABORATION_TOOL_NAMES: tuple[str, ...] = (
    "conversation_spawn",
    "conversation_configure",
    "conversation_cancel",
    "conversation_terminate",
    "conversation_observe",
    "conversation_ask",
    "conversation_delegate",
    "conversation_send",
)

DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS = 15_000
DEFAULT_TOOL_MAX_LIFETIME_MS = 1_800_000


def is_reserved_tool_name(name: str) -> bool:
    """Return True when ``name`` collides with a built-in tool/event or the reserved ``conversation_*`` namespace."""
    return isinstance(name, str) and (name in RESERVED_TOOL_NAMES or name.startswith("conversation_"))


def is_valid_group_pattern(pattern: Any) -> bool:
    """Validate a ``Profile.toolPool.groups`` pattern: ``'*'``, exact groupId, or ``'<prefix>*'``."""
    if not isinstance(pattern, str) or not pattern:
        return False
    if pattern == "*":
        return True
    if "*" in pattern:
        if not pattern.endswith("*") or pattern.count("*") != 1:
            return False
        prefix = pattern[:-1]
        return bool(prefix) and TOOL_GROUP.fullmatch(prefix) is not None
    return TOOL_GROUP.fullmatch(pattern) is not None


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
    kind: str | None = None
    group: str | None = None
    delivery: ToolDelivery | None = None


@dataclass(frozen=True)
class ToolGroupUpdate:
    """Declarative dynamic tool group payload accepted by ``create_agent_server`` and ``update_surface``."""

    tools: tuple[ToolDefinition, ...] | list[ToolDefinition]
    kind: str | None = None
    delivery: ToolDelivery | None = None
    enabled: bool = True


def tool_descriptor(tdef: ToolDefinition) -> dict[str, Any]:
    """Build deterministic pure-data descriptor for hashing and surface equality."""
    t_pol = tdef.approval_policy
    return {
        "name": tdef.name,
        "description": tdef.description,
        "parameters": tdef.parameters,
        "usagePrompt": tdef.usage_prompt,
        "replay": tdef.replay,
        "idempotent": tdef.idempotent,
        "background": tdef.background,
        "approvalPolicy": (
            t_pol if isinstance(t_pol, str) else ("dynamic" if t_pol is not None else "never")
        ),
        "kind": tdef.kind if tdef.kind is not None else DEFAULT_TOOL_KIND,
        "group": tdef.group if tdef.group is not None else DEFAULT_TOOL_GROUP,
        "delivery": tdef.delivery,
        **({"hasToModelParts": True} if getattr(tdef, "to_model_parts", None) is not None else {}),
    }


def tool_fingerprint(tdef: ToolDefinition) -> str:
    """Compute canonical SHA-256 fingerprint of a tool's observable contract (excluding closure identity)."""
    raw = json.dumps(
        tool_descriptor(tdef),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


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
        if item in seen or is_reserved_tool_name(item):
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
    kind: str | None = None,
    group: str | None = None,
    delivery: ToolDelivery | None = None,
) -> ToolDefinition:
    """Validate and freeze one domain tool declaration."""
    if not isinstance(name, str) or TOOL_NAME.fullmatch(name) is None:
        raise ServiceError("invalid-tool")
    if is_reserved_tool_name(name):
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
    if kind is not None:
        if not isinstance(kind, str) or TOOL_KIND.fullmatch(kind) is None:
            raise ServiceError("invalid-tool", 400, {"field": "kind", "kind": kind})
    if group is not None:
        if not isinstance(group, str) or TOOL_GROUP.fullmatch(group) is None:
            raise ServiceError("invalid-tool", 400, {"field": "group", "group": group})
    if delivery is not None:
        if not isinstance(delivery, str) or delivery not in VALID_TOOL_DELIVERIES:
            raise ServiceError("invalid-tool", 400, {"field": "delivery", "delivery": delivery})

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
        kind=kind,
        group=group,
        delivery=delivery,
    )
