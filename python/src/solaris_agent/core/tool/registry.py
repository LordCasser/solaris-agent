"""Built-in runtime tool definitions and capability-gated per-conversation tool assembly."""

from typing import Any

from ...definitions.tool import ToolDefinition
from .ask_user import ASK_USER_TOOL_NAME, build_ask_user_tool
from .background import BACKGROUND_TASK_TOOL_NAME, build_background_task_tool
from .scheduling_schema import project_scheduling_schema
from .submit_turn_output import SUBMIT_TURN_OUTPUT_NAME, build_submit_turn_output_tool
from .task_board import TASK_BOARD_TOOL_NAME, build_task_board_tool


def build_read_artifact_tool() -> ToolDefinition:
    return ToolDefinition(
        name="read_artifact",
        description="Read a character slice from a previously persisted tool call output artifact (pass callRef or handed-off artifactRef).",
        parameters={
            "type": "object",
            "required": ["callRef"],
            "properties": {
                "callRef": {"type": "string", "minLength": 1},
                "offset": {"type": "integer", "minimum": 0},
                "limit": {"type": "integer", "minimum": 1, "maximum": 32000},
            },
        },
        execute=lambda _a, _c: None,
        replay="safe",
        idempotent=True,
        system="read-artifact",
    )


def build_recall_context_tool() -> ToolDefinition:
    return ToolDefinition(
        name="recall_context",
        description=(
            "Recover verbatim or synthesized details from previously compacted context units "
            "identified by startUnitId and endUnitId."
        ),
        parameters={
            "type": "object",
            "required": ["startUnitId", "endUnitId"],
            "properties": {
                "startUnitId": {"type": "string", "minLength": 1},
                "endUnitId": {"type": "string", "minLength": 1},
                "question": {"type": "string"},
            },
        },
        execute=lambda _a, _c: None,
        replay="safe",
        idempotent=True,
        system="recall",
    )


def build_search_tools_tool() -> ToolDefinition:
    return ToolDefinition(
        name="search_tools",
        description="Search deferred domain tools available on this conversation and activate matching ones.",
        parameters={
            "type": "object",
            "required": ["query"],
            "properties": {
                "query": {"type": "string"},
                "limit": {"type": "integer", "minimum": 1, "maximum": 20},
            },
        },
        execute=lambda _a, _c: None,
        replay="safe",
        idempotent=True,
        system="search-tools",
    )


def build_search_skills_tool() -> ToolDefinition:
    return ToolDefinition(
        name="search_skills",
        description="Search the discoverable skills catalog for relevant operational guidance.",
        parameters={
            "type": "object",
            "required": ["query"],
            "properties": {
                "query": {"type": "string"},
                "limit": {"type": "integer", "minimum": 1, "maximum": 20},
            },
        },
        execute=lambda _a, _c: None,
        replay="safe",
        idempotent=True,
        system="skill-search",
    )


def build_load_skill_tool() -> ToolDefinition:
    return ToolDefinition(
        name="load_skill",
        description="Load a declared skill's full Markdown instructions into this conversation's active context.",
        parameters={
            "type": "object",
            "required": ["skillId"],
            "properties": {
                "skillId": {"type": "string", "minLength": 1},
            },
        },
        execute=lambda _a, _c: None,
        replay="safe",
        idempotent=True,
        system="skill-load",
    )


def build_conversation_spawn_tool() -> ToolDefinition:
    return ToolDefinition(
        name="conversation_spawn",
        description="Spawn a supervised child conversation under an allowed profile.",
        parameters={
            "type": "object",
            "additionalProperties": False,
            "required": ["profileId"],
            "properties": {
                "profileId": {"type": "string", "minLength": 1},
                "conversationId": {"type": "string", "minLength": 1},
                "retention": {"type": "string", "enum": ["persistent", "ephemeral"]},
                "initialMessage": {"type": "string"},
                "tools": {"type": "array", "items": {"type": "string"}},
                "model": {"type": "string"},
                "instructions": {"type": "string"},
            },
        },
        execute=lambda _a, _c: None,
        replay="unsafe",
        idempotent=False,
        system="conversation",
    )


def build_conversation_observe_tool() -> ToolDefinition:
    return ToolDefinition(
        name="conversation_observe",
        description="Inspect target conversations immediately (wait=false) or suspend zero-slot waiting for settlement/messages (wait=true).",
        parameters={
            "type": "object",
            "properties": {
                "conversationIds": {"type": "array", "items": {"type": "string"}},
                "wait": {"type": "boolean"},
                "timeoutMs": {"type": "integer", "minimum": 1},
            },
        },
        execute=lambda _a, _c: None,
        replay="safe",
        idempotent=True,
        system="conversation",
    )


def build_conversation_ask_tool() -> ToolDefinition:
    return ToolDefinition(
        name="conversation_ask",
        description="Ask a read-only question against another conversation's closed context via sideband without interrupting it.",
        parameters={
            "type": "object",
            "required": ["targetId", "question"],
            "properties": {
                "targetId": {"type": "string", "minLength": 1},
                "question": {"type": "string", "minLength": 1},
                "model": {"type": "string"},
                "effort": {"type": "string"},
            },
        },
        execute=lambda _a, _c: None,
        replay="safe",
        idempotent=True,
        system="conversation",
    )


def build_conversation_send_tool() -> ToolDefinition:
    return ToolDefinition(
        name="conversation_send",
        description="Deliver a durable message to another conversation's inbox and optionally auto-wake idle persistent targets.",
        parameters={
            "type": "object",
            "required": ["targetId", "content"],
            "properties": {
                "targetId": {"type": "string", "minLength": 1},
                "content": {"type": "string", "minLength": 1},
                "autoWake": {"type": "boolean"},
                "wakeMode": {"type": "string", "enum": ["followUp", "steer"]},
                "artifactRefs": {"type": "array", "items": {"type": "string"}},
            },
        },
        execute=lambda _a, _c: None,
        replay="unsafe",
        idempotent=False,
        system="conversation",
    )


def build_conversation_cancel_tool() -> ToolDefinition:
    return ToolDefinition(
        name="conversation_cancel",
        description="Cancel a strict descendant conversation and its subtree.",
        parameters={
            "type": "object",
            "required": ["targetId"],
            "properties": {
                "targetId": {"type": "string", "minLength": 1},
            },
        },
        execute=lambda _a, _c: None,
        replay="unsafe",
        idempotent=False,
        system="conversation",
    )


def assemble_conversation_tools(
    *,
    profile: Any,
    conv_record: dict[str, Any],
    registered_tools: dict[str, ToolDefinition],
    has_compaction_view: bool = False,
    has_inbox_artifacts: bool = False,
) -> dict[str, Any]:
    """Assemble exact capability-gated active ToolDefinitions and wire declarations.

    Returns dict with:
      - ``tools``: ordered ``list[ToolDefinition]``
      - ``by_name``: ``dict[str, ToolDefinition]``
      - ``wire_tools``: ``list[dict]`` ready for model payload
      - ``flags``: dict of capability booleans for Layer 4a system prompt parity!
    """
    active_binding = conv_record["activeBinding"]
    birth_set = set(conv_record.get("birthTools") or [])
    deferred_set = set(profile.deferred_tools or ())
    discovered_set = set(conv_record.get("discoveredTools") or ())

    # Active domain tools: subset of birthTools, excluding undiscovered deferredTools!
    requested_domain = list(active_binding.get("tools", conv_record.get("birthTools") or []))
    domain_defs: list[ToolDefinition] = []
    hidden_deferred: list[str] = []
    for name in requested_domain:
        if name not in birth_set:
            continue
        tdef = registered_tools.get(name)
        if tdef is None:
            continue
        if name in deferred_set and name not in discovered_set:
            hidden_deferred.append(name)
            continue
        domain_defs.append(tdef)

    builtin_defs: list[ToolDefinition] = []

    # 1. submit_turn_output (strict / collaborative)
    comp_policy = profile.completion
    has_submit_output = comp_policy.get("mode") in ("strict", "collaborative")
    if has_submit_output:
        builtin_defs.append(build_submit_turn_output_tool(comp_policy["outputSchema"]))

    # Delegation / collaboration capability flags computed early so read_artifact can inspect can_comm!
    deleg = profile.delegation
    can_spawn = (
        deleg is not None
        and conv_record.get("remainingDepth", 0) > 0
        and deleg.get("maxActiveChildren", 0) > 0
        and bool(deleg.get("allowedProfiles"))
    )
    can_comm = bool(deleg is not None and (deleg.get("allowCommunication") is True or can_spawn))
    has_delegation = can_spawn or can_comm

    # 2. read_artifact (whenever domain tools, deferred tools, cross-conversation communication, or inbox artifacts exist)
    if domain_defs or hidden_deferred or can_comm or has_inbox_artifacts:
        builtin_defs.append(build_read_artifact_tool())

    # 3. recall_context (strictly mounted ONLY after at least one compacted span exists on this branch!)
    if has_compaction_view:
        builtin_defs.append(build_recall_context_tool())

    # 4. search_tools (strictly gated on birthTools ∩ deferredTools being non-empty!)
    eligible_deferred = [n for n in requested_domain if n in birth_set and n in deferred_set and n in registered_tools]
    if eligible_deferred:
        builtin_defs.append(build_search_tools_tool())

    # 5. skills tools
    knowledge = profile.knowledge or {}
    if knowledge.get("discoverableSkills"):
        builtin_defs.append(build_search_skills_tool())
    if knowledge.get("onDemandSkills") or knowledge.get("discoverableSkills"):
        builtin_defs.append(build_load_skill_tool())

    # 6. Delegation / collaboration tools (only when enabled!)
    if can_spawn:
        builtin_defs.append(build_conversation_spawn_tool())
        builtin_defs.append(build_conversation_cancel_tool())
    if can_comm:
        builtin_defs.append(build_conversation_observe_tool())
        builtin_defs.append(build_conversation_ask_tool())
        builtin_defs.append(build_conversation_send_tool())

    # 7. background_task (mounted when profile.background is enabled or any background-eligible tool is active!)
    has_bg_tool = bool(profile.background) or any(
        isinstance(t.background, dict)
        for t in domain_defs
    )
    if has_bg_tool:
        builtin_defs.append(build_background_task_tool())

    # 8. ask_user (strictly gated by activeBinding.allowAskUser!)
    has_ask_user = active_binding.get("allowAskUser") is True
    if has_ask_user:
        builtin_defs.append(build_ask_user_tool())

    # 9. task_board (strictly gated on profile.task_board being enabled; zero overhead when disabled!)
    has_task_board = profile.task_board is not None
    if has_task_board:
        builtin_defs.append(build_task_board_tool())

    all_defs = [*domain_defs, *builtin_defs]
    by_name = {t.name: t for t in all_defs}
    wire_tools = [
        {
            "name": t.name,
            "description": t.description,
            "parameters": project_scheduling_schema(t.parameters),
        }
        for t in all_defs
    ]

    sched_cfg = profile.tool_scheduling
    scheduling_limit = (
        int(sched_cfg.get("maxConcurrentTools", 8)) if isinstance(sched_cfg, dict) else None
    )

    return {
        "tools": all_defs,
        "by_name": by_name,
        "wire_tools": wire_tools,
        "hidden_deferred": hidden_deferred,
        "flags": {
            "has_submit_output": has_submit_output,
            "has_delegation": has_delegation,
            "can_spawn": can_spawn,
            "can_comm": can_comm,
            "has_ask_user": has_ask_user,
            "has_background_task": has_bg_tool,
            "has_task_board": has_task_board,
            "scheduling_limit": scheduling_limit,
        },
    }
