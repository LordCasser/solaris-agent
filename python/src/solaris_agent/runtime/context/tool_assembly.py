"""Built-in runtime tool definitions and capability-gated per-conversation tool assembly."""

from typing import Any

from ...definitions.tool import ToolDefinition
from ...records.conversation import CONVERSATION_PREFIX
from ...surface.discovery import MAX_SEARCH_TOOLS_LIMIT, render_deferred_tool_catalog
from ...surface.skills import resolve_skill_disclosure
from ...surface.snapshot import HostSurfaceSnapshot
from ...surface.tool_pool import resolve_conversation_tool_states
from ..interaction import ASK_USER_TOOL_NAME, build_ask_user_tool
from ..scheduler.background import BACKGROUND_TASK_TOOL_NAME, build_background_task_tool
from ..taskboard import TASK_BOARD_TOOL_NAME, build_task_board_tool
from ..tools.submit_turn_output import SUBMIT_TURN_OUTPUT_NAME, build_submit_turn_output_tool


def build_read_artifact_tool() -> ToolDefinition:
    return ToolDefinition(
        name="read_artifact",
        description=(
            "Read a UTF-8 byte-aligned page from a persisted artifact referenced by p1.<sha256> or <sha256>. "
            "The default and maximum page size scales dynamically with the active model's context window "
            "(explicit limit values above the active page limit are safely clamped)."
        ),
        parameters={
            "type": "object",
            "additionalProperties": False,
            "required": ["artifactRef"],
            "properties": {
                "artifactRef": {"type": "string", "minLength": 1},
                "offset": {"type": "integer", "minimum": 0},
                "limit": {"type": "integer", "minimum": 1},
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
            "Pure local deterministic recall over compacted conversation history (zero LLM calls). "
            "Use exactly one mode: "
            "(1) Search compacted units by keywords/identifiers or '*': { query, cursor?, limit? }; "
            "(2) Inspect closed units in order: { startUnitId, endUnitId?, detail?, limit? }; "
            "(3) Read any message or assistant tool-call arguments by UTF-8 byte slice: { messageIndex, callId?, offset?, limit? }."
        ),
        parameters={
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "query": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Search compacted units by keywords, identifiers, or '*' to list. Mutually exclusive with startUnitId and messageIndex.",
                },
                "cursor": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Watermark pagination cursor returned by a previous search call (valid with query only).",
                },
                "startUnitId": {
                    "type": "string",
                    "minLength": 1,
                    "description": "First unit ID (u_<N> or c_<N>) to inspect in order. Mutually exclusive with query and messageIndex.",
                },
                "endUnitId": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Optional inclusive end unit ID (u_<N> or c_<N>, defaults to startUnitId; valid with startUnitId only).",
                },
                "detail": {
                    "type": "string",
                    "enum": ["compact", "full"],
                    "description": "Detail level for range inspection: 'compact' (default, folds large payloads with resumeOffset) or 'full' (valid with startUnitId only).",
                },
                "messageIndex": {
                    "type": "integer",
                    "minimum": 0,
                    "description": "0-based physical message index for lossless UTF-8 byte slicing. Mutually exclusive with query and startUnitId.",
                },
                "callId": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Optional tool callId on an assistant message to slice its authoritative rawArguments (valid with messageIndex only).",
                },
                "offset": {
                    "type": "integer",
                    "minimum": 0,
                    "description": "0-based UTF-8 byte offset for messageIndex slicing (default 0; valid with messageIndex only).",
                },
                "limit": {
                    "type": "integer",
                    "minimum": 1,
                    "description": "Page limit: hits for query (default 8, max 20), units for startUnitId (default 8, max 20), or max bytes for messageIndex.",
                },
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
        description=(
            "Discover deferred domain tools with {query, group?, limit?}, or admit tools by exact canonical name "
            "with {names}. A case-sensitive full name or an unambiguous exact short name also admits one tool. "
            "Admitted tools expose their schemas and usage prompts in the next model request; call active tools directly."
        ),
        parameters={
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "query": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Keywords, exact tool name, or * to list. Omit when using names.",
                },
                "group": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Exact group ID filter (valid with query only).",
                },
                "limit": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": MAX_SEARCH_TOOLS_LIMIT,
                    "description": "Maximum discovery results to return (1-20, default 10; valid with query only).",
                },
                "names": {
                    "type": "array",
                    "minItems": 1,
                    "maxItems": MAX_SEARCH_TOOLS_LIMIT,
                    "items": {"type": "string", "minLength": 1},
                    "description": "Exact canonical deferred tool names to admit in order. Do not combine with query, group, or limit.",
                },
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
        description="Search the on-demand skills catalog for relevant operational guidance (use query='*' to list).",
        parameters={
            "type": "object",
            "additionalProperties": False,
            "required": ["query"],
            "properties": {
                "query": {"type": "string", "minLength": 1},
                "prefix": {"type": "string", "minLength": 1},
                "limit": {"type": "integer", "minimum": 1},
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
        description="Load an allowed skill's full Markdown instructions and relative resource inventory as a tool receipt.",
        parameters={
            "type": "object",
            "additionalProperties": False,
            "required": ["id"],
            "properties": {
                "id": {"type": "string", "minLength": 1},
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
        description="Spawn a supervised child conversation under an allowed profile (provide prompt to atomically start its first delegated turn).",
        parameters={
            "type": "object",
            "additionalProperties": False,
            "required": ["profileId"],
            "properties": {
                "profileId": {"type": "string", "minLength": 1},
                "conversationId": {"type": "string", "minLength": 1},
                "prompt": {"type": "string", "minLength": 1},
                "retention": {"type": "string", "enum": ["persistent", "ephemeral"]},
                "remainingDepth": {"type": "integer", "minimum": 0},
                "tools": {"type": "array", "items": {"type": "string"}},
                "skills": {"type": "array", "items": {"type": "string"}, "maxItems": 64},
                "allowAskUser": {"type": "boolean"},
                "model": {"type": "string", "minLength": 1},
                "effort": {"type": ["string", "null"]},
            },
        },
        execute=lambda _a, _c: None,
        replay="unsafe",
        idempotent=False,
        system="conversation",
    )


def build_conversation_configure_tool() -> ToolDefinition:
    return ToolDefinition(
        name="conversation_configure",
        description=(
            "Update a strict descendant conversation's model or reasoning effort at a safe boundary "
            "(applies immediately on idle/paused without waking; queues cleanly for active targets)."
        ),
        parameters={
            "type": "object",
            "additionalProperties": False,
            "required": ["targetId"],
            "properties": {
                "targetId": {"type": "string", "minLength": 1},
                "model": {"type": "string", "minLength": 1},
                "effort": {"type": ["string", "null"]},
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


def build_conversation_delegate_tool() -> ToolDefinition:
    return ToolDefinition(
        name="conversation_delegate",
        description=(
            "Formally delegate a dedicated turn to an open conversation (queues if busy without colliding "
            "with inbox, tracks settlement via delegationRef, and reports back automatically upon completion)."
        ),
        parameters={
            "type": "object",
            "additionalProperties": False,
            "required": ["targetId", "prompt"],
            "properties": {
                "targetId": {"type": "string", "minLength": 1},
                "prompt": {"type": "string", "minLength": 1},
                "artifactRefs": {"type": "array", "items": {"type": "string"}},
            },
        },
        execute=lambda _a, _c: None,
        replay="unsafe",
        idempotent=False,
        system="conversation",
    )


def build_conversation_send_tool() -> ToolDefinition:
    return ToolDefinition(
        name="conversation_send",
        description="Deliver an informational message to another conversation's inbox and optionally auto-wake idle persistent targets.",
        parameters={
            "type": "object",
            "additionalProperties": False,
            "required": ["targetId", "content"],
            "properties": {
                "targetId": {"type": "string", "minLength": 1},
                "content": {"type": "string", "minLength": 1},
                "autoWake": {"type": "boolean"},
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


def build_conversation_terminate_tool() -> ToolDefinition:
    return ToolDefinition(
        name="conversation_terminate",
        description=(
            "Permanently terminate a strict descendant conversation and its subtree, "
            "releasing its open child slot while keeping its history readable via conversation_ask."
        ),
        parameters={
            "type": "object",
            "additionalProperties": False,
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


def _has_any_descendants_in_memory(journal: Any, conversation_id: str) -> bool:
    """O(N_convs) zero-pread active-branch check for at least one child (including closed) of ``conversation_id``."""
    if journal is None or not conversation_id:
        return False
    sec = getattr(journal, "secondary_meta", None)
    keys = (
        sec.active_conversation_keys
        if sec is not None
        else (k for k in journal.records if k.startswith(CONVERSATION_PREFIX))
    )
    for key in keys:
        val = journal.records.get(key)
        if isinstance(val, dict) and val.get("parentId") == conversation_id:
            return True
    return False


def assemble_conversation_tools(
    *,
    profile: Any,
    conv_record: dict[str, Any],
    surface: HostSurfaceSnapshot,
    memory_overrides: dict[str, dict[str, str]] | None = None,
    session_overrides: dict[str, dict[str, str]] | None = None,
    journal: Any = None,
    has_compaction_view: bool = False,
    has_inbox_artifacts: bool = False,
    has_own_persisted_artifacts: bool = False,
    has_active_background_tasks: bool = False,
    has_any_descendants: bool | None = None,
) -> dict[str, Any]:
    """Assemble exact 4-segment capability-gated active ToolDefinitions and wire declarations.

    Outbound 4-segment deterministic order:
      1. Non-deferred static core tools (Profile.tools declaration order)
      2. Built-in system tools (fixed constant order)
      3. Eager dynamic group tools ((group, name) ASCII order)
      4. Admitted deferred tools (Journal physical commitSeq order)
    """
    active_binding = conv_record["activeBinding"]
    resolved = resolve_conversation_tool_states(
        surface=surface,
        profile=profile,
        conv_record=conv_record,
        memory_overrides=memory_overrides or {"toolGroups": {}, "tools": {}},
        session_overrides=session_overrides or {"toolGroups": {}, "tools": {}},
        journal=journal,
    )

    eager_core: list[ToolDefinition] = resolved["eager_core"]
    eager_dynamic: list[ToolDefinition] = resolved["eager_dynamic"]
    admitted_deferred: list[ToolDefinition] = resolved["admitted_deferred"]
    deferred_pool: list[ToolDefinition] = resolved["deferred_pool"]
    hidden_deferred: list[ToolDefinition] = resolved["hidden_deferred"]
    active_domain_defs: list[ToolDefinition] = [*eager_core, *eager_dynamic, *admitted_deferred]

    # Segment 2: Built-in system tools in exact fixed constant order
    builtin_defs: list[ToolDefinition] = []

    # 1. submit_turn_output (strict / collaborative)
    comp_policy = profile.completion
    has_submit_output = comp_policy.get("mode") in ("strict", "collaborative")
    if has_submit_output:
        builtin_defs.append(build_submit_turn_output_tool(comp_policy["outputSchema"]))

    # Delegation / collaboration capability flags computed early so read_artifact can inspect can_comm.
    # Monotonic sticky mounting: requires profile.delegation != None (never leaks onto non-delegated profiles).
    deleg = profile.delegation
    has_delegation_cfg = deleg is not None
    can_spawn = (
        has_delegation_cfg
        and conv_record.get("remainingDepth", 0) > 0
        and deleg.get("maxOpenChildren", 0) > 0
        and bool(deleg.get("allowedProfiles"))
    )
    if has_any_descendants is None:
        eff_has_descendants = (
            _has_any_descendants_in_memory(journal, conv_record.get("conversationId", ""))
            if has_delegation_cfg
            else False
        )
    else:
        eff_has_descendants = bool(has_any_descendants)
    can_manage_children = has_delegation_cfg and (can_spawn or eff_has_descendants)
    can_configure = (
        has_delegation_cfg
        and deleg.get("allowConfigure") is True
        and (can_spawn or eff_has_descendants)
    )
    can_comm = has_delegation_cfg and (deleg.get("allowCommunication") is True or can_manage_children)
    has_delegation = can_spawn or can_manage_children or can_comm

    # search_tools gate: discovery='always' keeps tools & system[0] prefix constant across async MCP arrival!
    discovery_mode = (profile.tool_pool or {}).get("discovery", "auto")
    deferred_catalog_text = render_deferred_tool_catalog(deferred_pool, discovery_mode)
    has_search_tools = deferred_catalog_text is not None

    # Skills progressive disclosure (computed early so read_artifact mounts when load_skill is mounted)
    skill_disclosure = resolve_skill_disclosure(
        profile=profile,
        loaded_skill_ids=active_binding.get("loadedSkills") or (),
        surface=surface,
    )
    has_load_skill = bool(skill_disclosure["mount_load_skill"])
    has_search_skills = bool(skill_disclosure["mount_search_skills"])

    # 2. read_artifact (full unified predicate across domain tools, skills, comm, compaction, and own/inbox artifacts)
    if (
        active_domain_defs
        or deferred_pool
        or has_search_tools
        or can_comm
        or has_load_skill
        or has_compaction_view
        or has_inbox_artifacts
        or has_own_persisted_artifacts
    ):
        builtin_defs.append(build_read_artifact_tool())

    # 3. recall_context (strictly mounted ONLY after at least one compacted span exists on this branch)
    if has_compaction_view:
        builtin_defs.append(build_recall_context_tool())

    # 4. search_tools
    if has_search_tools:
        builtin_defs.append(build_search_tools_tool())

    # 5. skills tools (non-silent two-stage progressive disclosure; both mounted from Turn 1 in search mode)
    if has_search_skills:
        builtin_defs.append(build_search_skills_tool())
    if has_load_skill:
        builtin_defs.append(build_load_skill_tool())

    # 6. Delegation / collaboration tools (exact Segment 2 order: spawn -> configure -> cancel -> terminate -> observe -> ask -> delegate -> send)
    if can_spawn:
        builtin_defs.append(build_conversation_spawn_tool())
    if can_configure:
        builtin_defs.append(build_conversation_configure_tool())
    if can_manage_children:
        builtin_defs.append(build_conversation_cancel_tool())
        builtin_defs.append(build_conversation_terminate_tool())
    if can_comm:
        builtin_defs.append(build_conversation_observe_tool())
        builtin_defs.append(build_conversation_ask_tool())
        builtin_defs.append(build_conversation_delegate_tool())
        builtin_defs.append(build_conversation_send_tool())

    # 7. background_task (kept mounted while active background tasks exist even if originating group is disabled!)
    has_bg_tool = (
        (profile.background is not None)
        or any(isinstance(t.background, dict) for t in active_domain_defs)
        or has_active_background_tasks
    )
    if has_bg_tool:
        builtin_defs.append(build_background_task_tool())

    # 8. ask_user (strictly gated by activeBinding.allowAskUser)
    has_ask_user = active_binding.get("allowAskUser") is True
    if has_ask_user:
        builtin_defs.append(build_ask_user_tool())

    # 9. task_board (strictly gated on profile.task_board being enabled)
    has_task_board = profile.task_board is not None
    if has_task_board:
        builtin_defs.append(build_task_board_tool())

    # Exact 4-segment outbound order: [Segment 1] -> [Segment 2] -> [Segment 3] -> [Segment 4]
    all_defs = [*eager_core, *builtin_defs, *eager_dynamic, *admitted_deferred]
    by_name = {t.name: t for t in all_defs}
    wire_tools = [
        {
            "name": t.name,
            "description": t.description,
            "parameters": t.parameters,
        }
        for t in all_defs
    ]
    tool_fingerprints = {
        t.name: surface.tool_fingerprints[t.name]
        for t in active_domain_defs
        if t.name in surface.tool_fingerprints
    }

    sched_cfg = profile.tool_scheduling
    scheduling_limit = (
        int(sched_cfg.get("maxConcurrentTools", 8)) if isinstance(sched_cfg, dict) else None
    )

    return {
        "tools": all_defs,
        "domain_tools": active_domain_defs,
        "builtin_tools": builtin_defs,
        "by_name": by_name,
        "wire_tools": wire_tools,
        "deferred_pool": deferred_pool,
        "hidden_deferred": [t.name for t in hidden_deferred],
        "announced_tool_pool": resolved["announced_tool_pool"],
        "registered_entries": resolved["entries"],
        "tool_fingerprints": tool_fingerprints,
        "skill_disclosure": skill_disclosure,
        "deferred_catalog_text": deferred_catalog_text,
        "flags": {
            "has_submit_output": has_submit_output,
            "has_delegation": has_delegation,
            "can_spawn": can_spawn,
            "can_configure": can_configure,
            "can_manage_children": can_manage_children,
            "can_comm": can_comm,
            "has_ask_user": has_ask_user,
            "has_background_task": has_bg_tool,
            "has_task_board": has_task_board,
            "has_recall_context": has_compaction_view,
            "has_search_tools": has_search_tools,
            "has_load_skill": has_load_skill,
            "has_search_skills": has_search_skills,
            "scheduling_limit": scheduling_limit,
        },
    }
