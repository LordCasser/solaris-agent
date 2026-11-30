"""Immutable versioned HostSurfaceSnapshot, ToolPool/pattern algebra, 3-layer override resolution, and <tool_changes>."""

import contextvars
from dataclasses import dataclass, replace
import hashlib
import json
from typing import Any, Literal, Sequence

from ..definitions.profile import ProfileDefinition
from ..definitions.provider import split_model, validate_provider
from ..definitions.tool import (
    DEFAULT_TOOL_GROUP,
    DEFAULT_TOOL_KIND,
    RESERVED_TOOL_NAMES,
    TOOL_GROUP,
    TOOL_KIND,
    TOOL_NAME,
    ToolDefinition,
    ToolDelivery,
    ToolGroupUpdate,
    VALID_TOOL_DELIVERIES,
    is_valid_group_pattern,
    tool_descriptor,
    tool_fingerprint,
)
from ..errors import ServiceError
from ..records import timeline
from ..records.conversation import load_conversation_messages
from ..util.json_copy import clone


def lookup_catalog_model(
    providers: dict[str, dict[str, Any]],
    model_key: str,
) -> tuple[dict[str, Any], dict[str, Any]]:
    provider_id, model_id = split_model(model_key)
    provider = providers.get(provider_id)
    if provider is None:
        raise ServiceError("unknown-provider", details={"provider": provider_id})
    for entry in provider["models"]:
        if entry["id"] == model_id:
            return provider, entry
    raise ServiceError("invalid-model", details={"model": model_key})

MAX_TOOL_CHANGES_BYTES = 2048

# Task-local guard tracking session IDs whose commit_lock is currently held by this asyncio task.
# Any reentrant call to `server.update_surface` or `session.set_overrides` while holding a
# commit_lock immediately fails fast with `409 reentrant-surface-update` instead of deadlocking.
IN_COMMIT_LOCK_SESSIONS: contextvars.ContextVar[frozenset[str]] = contextvars.ContextVar(
    "_solaris_in_commit_lock_sessions",
    default=frozenset(),
)

VALID_OVERRIDE_STATES: frozenset[str] = frozenset({"disabled", "enabled", "inherit"})


@dataclass(frozen=True)
class ToolGroupState:
    """Normalized immutable state of one dynamic tool group (group != 'default')."""

    group: str
    kind: str
    delivery: ToolDelivery | None
    enabled: bool
    tools: tuple[ToolDefinition, ...]
    tool_names: tuple[str, ...]


@dataclass(frozen=True)
class HostSurfaceSnapshot:
    """Immutable versioned catalog snapshot owned by AgentServer."""

    generation: int
    providers: dict[str, dict[str, Any]]
    profiles: dict[str, ProfileDefinition]
    default_profile_id: str
    startup_mcp_tools: dict[str, ToolDefinition]
    static_core_tools: dict[str, ToolDefinition]
    core_tools: dict[str, ToolDefinition]
    tool_groups: dict[str, ToolGroupState]
    all_tools: dict[str, ToolDefinition]
    tool_fingerprints: dict[str, str]
    workspace_instructions: str | None
    canonical_descriptor: dict[str, Any]


# ==================== Group Pattern Algebra ====================


def match_group_pattern(pattern: str, group_id: str) -> bool:
    if pattern == "*":
        return True
    if pattern.endswith("*"):
        return group_id.startswith(pattern[:-1])
    return group_id == pattern


def match_any_group_pattern(patterns: Sequence[str], group_id: str) -> bool:
    return any(match_group_pattern(p, group_id) for p in patterns)


def _intersect_two_patterns(a: str, b: str) -> str | None:
    if a == "*":
        return b
    if b == "*":
        return a
    a_wild = a.endswith("*")
    b_wild = b.endswith("*")
    if a_wild and b_wild:
        ap, bp = a[:-1], b[:-1]
        if ap.startswith(bp):
            return a
        if bp.startswith(ap):
            return b
        return None
    if a_wild:
        return b if b.startswith(a[:-1]) else None
    if b_wild:
        return a if a.startswith(b[:-1]) else None
    return a if a == b else None


def _pattern_covers(broader: str, narrower: str) -> bool:
    if broader == "*":
        return True
    if broader.endswith("*"):
        bp = broader[:-1]
        if narrower == "*":
            return False
        if narrower.endswith("*"):
            return narrower[:-1].startswith(bp)
        return narrower.startswith(bp)
    return broader == narrower


def intersect_group_patterns(a: Sequence[str], b: Sequence[str]) -> list[str]:
    """Exact cross-language canonical prefix intersection algebra for ``toolPool.groups``."""
    raw: set[str] = set()
    for pa in a:
        for pb in b:
            inter = _intersect_two_patterns(pa, pb)
            if inter is not None:
                raw.add(inter)
    if not raw:
        return []
    minimal = [
        item
        for item in raw
        if not any(other != item and _pattern_covers(other, item) for other in raw)
    ]
    minimal.sort()
    return minimal


# ==================== Snapshot Construction & Validation ====================


def _normalize_group_update(group_id: str, raw: Any) -> ToolGroupState:
    if not isinstance(group_id, str) or TOOL_GROUP.fullmatch(group_id) is None or group_id == DEFAULT_TOOL_GROUP:
        raise ServiceError("invalid-tool", 400, {"group": group_id})

    if isinstance(raw, ToolGroupUpdate):
        raw_tools = raw.tools
        group_kind = raw.kind
        group_delivery = raw.delivery
        group_enabled = raw.enabled
    elif isinstance(raw, dict):
        extra = set(raw) - {"tools", "kind", "delivery", "enabled"}
        if extra or "tools" not in raw:
            raise ServiceError("invalid-tool", 400, {"group": group_id, "unknownFields": sorted(extra)})
        raw_tools = raw["tools"]
        group_kind = raw.get("kind")
        group_delivery = raw.get("delivery")
        group_enabled = raw.get("enabled", True)
    else:
        raise ServiceError("invalid-tool", 400, {"group": group_id})

    if not isinstance(raw_tools, (list, tuple)):
        raise ServiceError("invalid-tool", 400, {"group": group_id, "field": "tools"})
    if type(group_enabled) is not bool:
        raise ServiceError("invalid-tool", 400, {"group": group_id, "field": "enabled"})
    if group_delivery is not None and (
        not isinstance(group_delivery, str) or group_delivery not in VALID_TOOL_DELIVERIES
    ):
        raise ServiceError("invalid-tool", 400, {"group": group_id, "field": "delivery"})
    if group_kind is not None and (not isinstance(group_kind, str) or TOOL_KIND.fullmatch(group_kind) is None):
        raise ServiceError("invalid-tool", 400, {"group": group_id, "field": "kind"})

    validated_tools: list[ToolDefinition] = []
    explicit_kinds: set[str] = set()
    seen_names: set[str] = set()

    for tdef in raw_tools:
        if not isinstance(tdef, ToolDefinition):
            raise ServiceError("invalid-tool", 400, {"group": group_id})
        if tdef.name in RESERVED_TOOL_NAMES:
            raise ServiceError("reserved-tool-name", 400, {"tool": tdef.name})
        if tdef.group is not None and tdef.group != group_id:
            raise ServiceError(
                "invalid-tool",
                400,
                {"group": group_id, "tool": tdef.name, "toolGroup": tdef.group},
            )
        if tdef.name in seen_names:
            raise ServiceError(
                "tool-name-conflict",
                409,
                {"tool": tdef.name, "existingGroup": group_id, "incomingGroup": group_id},
            )
        seen_names.add(tdef.name)
        if tdef.kind is not None:
            if TOOL_KIND.fullmatch(tdef.kind) is None:
                raise ServiceError("invalid-tool", 400, {"tool": tdef.name, "kind": tdef.kind})
            explicit_kinds.add(tdef.kind)
        validated_tools.append(tdef)

    if group_kind is not None:
        for k in explicit_kinds:
            if k != group_kind:
                raise ServiceError(
                    "invalid-tool",
                    400,
                    {"group": group_id, "groupKind": group_kind, "toolKind": k},
                )
        resolved_kind = group_kind
    else:
        if len(explicit_kinds) == 0:
            resolved_kind = DEFAULT_TOOL_KIND
        elif len(explicit_kinds) == 1:
            resolved_kind = next(iter(explicit_kinds))
        else:
            raise ServiceError(
                "invalid-tool",
                400,
                {"group": group_id, "reason": "mixed-tool-kinds", "kinds": sorted(explicit_kinds)},
            )

    norm_tools = tuple(
        t if (t.kind == resolved_kind and t.group == group_id) else replace(t, kind=resolved_kind, group=group_id)
        for t in validated_tools
    )
    return ToolGroupState(
        group=group_id,
        kind=resolved_kind,
        delivery=group_delivery,
        enabled=group_enabled,
        tools=norm_tools,
        tool_names=tuple(t.name for t in norm_tools),
    )


def _profile_canonical_descriptor(prof: ProfileDefinition) -> dict[str, Any]:
    completion = dict(prof.completion)
    if "validate" in completion:
        completion = {k: v for k, v in completion.items() if k != "validate"}
        completion["hasValidate"] = True
    if "onBeforeSettle" in completion:
        completion = {k: v for k, v in completion.items() if k != "onBeforeSettle"}
        completion["hasSettlePolicy"] = True
    if "settlePresets" in completion:
        presets_raw = completion["settlePresets"]
        completion = {k: v for k, v in completion.items() if k != "settlePresets"}
        completion["settlePresetNames"] = (
            sorted(presets_raw.keys()) if isinstance(presets_raw, dict) else []
        )

    hitl = None
    if isinstance(prof.human_interaction, dict):
        hitl = {k: v for k, v in prof.human_interaction.items() if k != "approvalPolicy"}
        if "approvalPolicy" in prof.human_interaction:
            pol = prof.human_interaction["approvalPolicy"]
            hitl["approvalPolicy"] = pol if isinstance(pol, str) else "dynamic"

    return {
        "id": prof.id,
        "instructions": prof.instructions,
        "instructionPresets": prof.instruction_presets,
        "models": prof.models,
        "tools": list(prof.tools),
        "deferredTools": list(prof.deferred_tools) if prof.deferred_tools else None,
        "toolPool": prof.tool_pool,
        "completion": completion,
        "retention": prof.retention,
        "delegation": prof.delegation,
        "toolScheduling": prof.tool_scheduling,
        "background": prof.background,
        "humanInteraction": hitl,
        "knowledge": prof.knowledge,
        "context": prof.context,
        "limits": prof.limits,
        "taskBoard": prof.task_board,
    }


def _build_canonical_descriptor(
    *,
    default_profile_id: str,
    workspace_instructions: str | None,
    providers: dict[str, dict[str, Any]],
    profiles: dict[str, ProfileDefinition],
    core_tools: dict[str, ToolDefinition],
    tool_groups: dict[str, ToolGroupState],
) -> dict[str, Any]:
    return {
        "defaultProfileId": default_profile_id,
        "workspaceInstructions": workspace_instructions,
        "providers": {pid: clone(providers[pid]) for pid in sorted(providers)},
        "profiles": {pid: _profile_canonical_descriptor(profiles[pid]) for pid in sorted(profiles)},
        "coreTools": {name: tool_descriptor(core_tools[name]) for name in sorted(core_tools)},
        "toolGroups": {
            gid: {
                "group": grp.group,
                "kind": grp.kind,
                "delivery": grp.delivery,
                "enabled": grp.enabled,
                "tools": [tool_descriptor(t) for t in sorted(grp.tools, key=lambda x: x.name)],
            }
            for gid, grp in sorted(tool_groups.items())
        },
    }


def build_surface_snapshot(
    *,
    generation: int,
    providers: Sequence[dict[str, Any]],
    profiles: Sequence[ProfileDefinition],
    default_profile_id: str | None = None,
    startup_mcp_tools: dict[str, ToolDefinition] | None = None,
    registered_tools: Sequence[ToolDefinition] = (),
    existing_tool_groups: dict[str, ToolGroupState] | None = None,
    tool_groups_patch: dict[str, Any] | None = None,
    workspace_instructions: str | None = None,
    allow_group_deletion: bool = False,
) -> HostSurfaceSnapshot:
    """Validate and construct a frozen immutable ``HostSurfaceSnapshot``."""
    if not isinstance(profiles, (list, tuple)) or not profiles:
        raise ServiceError("invalid-profile", 400, {"reason": "profiles-required"})
    if not isinstance(providers, (list, tuple)) or not providers:
        raise ServiceError("invalid-provider", 400, {"reason": "providers-required"})
    if workspace_instructions is not None and not isinstance(workspace_instructions, str):
        raise ServiceError("invalid-instructions", 400, {"field": "workspaceInstructions"})

    # 1. Validate providers
    provider_map: dict[str, dict[str, Any]] = {}
    for raw_prov in providers:
        prov = validate_provider(raw_prov)
        pid = prov["id"]
        if pid in provider_map:
            raise ServiceError("invalid-provider", 400, {"duplicate": pid})
        provider_map[pid] = prov

    # 2. Core tools = startup_mcp_tools ∪ registered_tools (strictly group='default')
    mcp_core: dict[str, ToolDefinition] = {}
    for name, tdef in (startup_mcp_tools or {}).items():
        if name in RESERVED_TOOL_NAMES:
            raise ServiceError("reserved-tool-name", 400, {"tool": name})
        if name in mcp_core:
            raise ServiceError(
                "tool-name-conflict",
                409,
                {"tool": name, "existingGroup": DEFAULT_TOOL_GROUP, "incomingGroup": DEFAULT_TOOL_GROUP},
            )
        eff_kind = tdef.kind if tdef.kind is not None else "mcp"
        mcp_core[name] = (
            tdef
            if (tdef.kind == eff_kind and tdef.group == DEFAULT_TOOL_GROUP)
            else replace(tdef, kind=eff_kind, group=DEFAULT_TOOL_GROUP)
        )

    static_core: dict[str, ToolDefinition] = {}
    if not isinstance(registered_tools, (list, tuple)):
        raise ServiceError("invalid-tool", 400, {"field": "registeredTools"})
    for tdef in registered_tools:
        if not isinstance(tdef, ToolDefinition):
            raise ServiceError("invalid-tool", 400)
        if tdef.name in RESERVED_TOOL_NAMES:
            raise ServiceError("reserved-tool-name", 400, {"tool": tdef.name})
        if tdef.group is not None and tdef.group != DEFAULT_TOOL_GROUP:
            raise ServiceError(
                "invalid-tool",
                400,
                {"tool": tdef.name, "group": tdef.group, "reason": "core-tool-must-be-default-group"},
            )
        if tdef.name in mcp_core or tdef.name in static_core:
            raise ServiceError(
                "tool-name-conflict",
                409,
                {"tool": tdef.name, "existingGroup": DEFAULT_TOOL_GROUP, "incomingGroup": DEFAULT_TOOL_GROUP},
            )
        eff_static_kind = tdef.kind if tdef.kind is not None else DEFAULT_TOOL_KIND
        static_core[tdef.name] = (
            tdef
            if (tdef.kind == eff_static_kind and tdef.group == DEFAULT_TOOL_GROUP)
            else replace(tdef, kind=eff_static_kind, group=DEFAULT_TOOL_GROUP)
        )

    core_tools: dict[str, ToolDefinition] = {**mcp_core, **static_core}

    # 3. Dynamic tool groups (merge existing + patch; check cross-group collisions)
    candidate_groups: dict[str, ToolGroupState] = dict(existing_tool_groups or {})
    incoming_group_ids: list[str] = []
    if tool_groups_patch is not None:
        if not isinstance(tool_groups_patch, dict):
            raise ServiceError("invalid-tool", 400, {"field": "toolGroups"})
        for gid, gval in tool_groups_patch.items():
            if not isinstance(gid, str) or TOOL_GROUP.fullmatch(gid) is None or gid == DEFAULT_TOOL_GROUP:
                raise ServiceError("invalid-tool", 400, {"group": gid})
            if gval is None:
                if not allow_group_deletion:
                    raise ServiceError("invalid-tool", 400, {"group": gid})
                candidate_groups.pop(gid, None)
            else:
                candidate_groups[gid] = _normalize_group_update(gid, gval)
                incoming_group_ids.append(gid)

    # Check collisions: existing unchanged groups first, then incoming groups so error reports exact existingGroup/incomingGroup.
    incoming_set = set(incoming_group_ids)
    seen_owner: dict[str, str] = {name: DEFAULT_TOOL_GROUP for name in core_tools}
    all_tools: dict[str, ToolDefinition] = dict(core_tools)

    unchanged_gids = [gid for gid in sorted(candidate_groups) if gid not in incoming_set]
    ordered_gids = [*unchanged_gids, *sorted(incoming_set)]
    for gid in ordered_gids:
        grp = candidate_groups[gid]
        for tdef in grp.tools:
            if tdef.name in seen_owner:
                raise ServiceError(
                    "tool-name-conflict",
                    409,
                    {
                        "tool": tdef.name,
                        "existingGroup": seen_owner[tdef.name],
                        "incomingGroup": gid,
                    },
                )
            seen_owner[tdef.name] = gid
            all_tools[tdef.name] = tdef

    # 4. Validate profiles & cross-references (Profile.tools / deferredTools / serialTools MUST be core tools!)
    profile_map: dict[str, ProfileDefinition] = {}
    for prof in profiles:
        if not isinstance(prof, ProfileDefinition):
            raise ServiceError("invalid-profile", 400)
        if prof.id in profile_map:
            raise ServiceError("invalid-profile", 400, {"duplicate": prof.id})
        profile_map[prof.id] = prof

    eff_default_profile_id = default_profile_id if default_profile_id is not None else profiles[0].id
    if not isinstance(eff_default_profile_id, str) or eff_default_profile_id not in profile_map:
        raise ServiceError("invalid-profile", 400, {"field": "defaultProfileId", "profileId": eff_default_profile_id})

    for prof in profile_map.values():
        # Validate toolPool patterns (guards direct ProfileDefinition construction too)
        tp = prof.tool_pool
        if not isinstance(tp, dict) or tp.get("mode") not in ("locked", "dynamic"):
            raise ServiceError("invalid-profile", 400, {"profile": prof.id, "field": "toolPool"})
        for pat in tp.get("groups") or ():
            if not is_valid_group_pattern(pat):
                raise ServiceError("invalid-profile", 400, {"profile": prof.id, "pattern": pat})

        # Validate default + allowed + compaction models exist in provider catalog
        check_models = [prof.models["default"], *(prof.models.get("allowed") or ())]
        comp_model = ((prof.context or {}).get("compaction") or {}).get("model")
        if comp_model:
            check_models.append(comp_model)
        for mkey in check_models:
            _, entry = lookup_catalog_model(provider_map, mkey)
            max_out = prof.models.get("maxOutputTokens")
            if max_out is not None and max_out > entry["maxOutputTokens"]:
                raise ServiceError("invalid-profile", 400, {"field": "models.maxOutputTokens"})

        def_effort = prof.models.get("defaultEffort")
        if def_effort is not None:
            _, def_entry = lookup_catalog_model(provider_map, prof.models["default"])
            supported = def_entry.get("reasoningEfforts")
            if not supported or def_effort not in supported:
                raise ServiceError("effort-not-allowed", 400, {"effort": def_effort})

        # Strictly enforce Profile.tools, deferredTools, and toolScheduling.serialTools reference ONLY core tools!
        for tname in prof.tools:
            if tname not in core_tools:
                raise ServiceError("tool-not-registered", 400, {"profileId": prof.id, "tool": tname})
        profile_tool_set = set(prof.tools)
        for tname in prof.deferred_tools or ():
            if tname not in core_tools:
                raise ServiceError("tool-not-registered", 400, {"profileId": prof.id, "tool": tname})
            if tname not in profile_tool_set:
                raise ServiceError("invalid-profile", 400, {"field": "deferredTools", "tool": tname})
        for tname in (prof.tool_scheduling or {}).get("serialTools") or ():
            if tname not in core_tools:
                raise ServiceError("tool-not-registered", 400, {"profileId": prof.id, "tool": tname})
            if tname not in profile_tool_set:
                raise ServiceError("invalid-profile", 400, {"field": "toolScheduling.serialTools", "tool": tname})

        # Validate delegation allowedProfiles exist
        if isinstance(prof.delegation, dict):
            for target_pid in prof.delegation.get("allowedProfiles") or ():
                if target_pid not in profile_map:
                    raise ServiceError("unknown-profile", 400, {"profile": prof.id, "target": target_pid})

    tool_fingerprints = {name: tool_fingerprint(tdef) for name, tdef in all_tools.items()}
    canonical_desc = _build_canonical_descriptor(
        default_profile_id=eff_default_profile_id,
        workspace_instructions=workspace_instructions,
        providers=provider_map,
        profiles=profile_map,
        core_tools=core_tools,
        tool_groups=candidate_groups,
    )

    return HostSurfaceSnapshot(
        generation=generation,
        providers=provider_map,
        profiles=profile_map,
        default_profile_id=eff_default_profile_id,
        startup_mcp_tools=mcp_core,
        static_core_tools=static_core,
        core_tools=core_tools,
        tool_groups=candidate_groups,
        all_tools=all_tools,
        tool_fingerprints=tool_fingerprints,
        workspace_instructions=workspace_instructions,
        canonical_descriptor=canonical_desc,
    )


def _same_policy(a: Any, b: Any) -> bool:
    if callable(a) or callable(b):
        return a is b
    return a == b


def surface_descriptors_equal(old: HostSurfaceSnapshot, new: HostSurfaceSnapshot) -> bool:
    return old.canonical_descriptor == new.canonical_descriptor


def surface_callables_equal(old: HostSurfaceSnapshot, new: HostSurfaceSnapshot) -> bool:
    """Compare identity (``is``) of EVERY executable callable across tools and profiles."""
    if set(old.all_tools) != set(new.all_tools):
        return False
    for name, old_t in old.all_tools.items():
        new_t = new.all_tools[name]
        if (
            old_t.execute is not new_t.execute
            or old_t.parse is not new_t.parse
            or old_t.to_model is not new_t.to_model
            or old_t.to_model_parts is not new_t.to_model_parts
            or not _same_policy(old_t.approval_policy, new_t.approval_policy)
        ):
            return False

    if set(old.profiles) != set(new.profiles):
        return False
    for pid, old_p in old.profiles.items():
        new_p = new.profiles[pid]
        if old_p.completion.get("validate") is not new_p.completion.get("validate"):
            return False
        if old_p.completion.get("onBeforeSettle") is not new_p.completion.get("onBeforeSettle"):
            return False
        old_presets = old_p.completion.get("settlePresets") or {}
        new_presets = new_p.completion.get("settlePresets") or {}
        if set(old_presets) != set(new_presets):
            return False
        for k, fn in old_presets.items():
            if fn is not new_presets[k]:
                return False
        old_hitl_pol = (old_p.human_interaction or {}).get("approvalPolicy")
        new_hitl_pol = (new_p.human_interaction or {}).get("approvalPolicy")
        if not _same_policy(old_hitl_pol, new_hitl_pol):
            return False

    return True


def retired_tool_definitions(old: HostSurfaceSnapshot, new: HostSurfaceSnapshot) -> list[ToolDefinition]:
    """Return old ToolDefinition instances that were removed or replaced (by schema or closure)."""
    retired: list[ToolDefinition] = []
    for name, old_t in old.all_tools.items():
        new_t = new.all_tools.get(name)
        if new_t is None:
            retired.append(old_t)
            continue
        if (
            old_t.group != new_t.group
            or old.tool_fingerprints.get(name) != new.tool_fingerprints.get(name)
            or old_t.execute is not new_t.execute
            or old_t.parse is not new_t.parse
            or old_t.to_model is not new_t.to_model
            or old_t.to_model_parts is not new_t.to_model_parts
            or not _same_policy(old_t.approval_policy, new_t.approval_policy)
        ):
            retired.append(old_t)
    return retired


def compose_turn_surface(
    pinned_core: HostSurfaceSnapshot,
    live_surface: HostSurfaceSnapshot,
) -> HostSurfaceSnapshot:
    """Combine turn-pinned core surface with live dynamic toolGroups for mid-turn BoundaryCommit.

    If a pinned core tool also exists in ``live_surface.core_tools`` with an identical
    ``tool_fingerprint``, adopt the live ``ToolDefinition`` so same-schema closure refreshes
    (``execute`` / ``parse`` / ``to_model`` / ``to_model_parts`` / ``approval_policy``) take
    effect seamlessly without fingerprint mismatch.
    """
    if pinned_core is live_surface:
        return pinned_core
    merged_core: dict[str, ToolDefinition] = {}
    for name, pinned_tdef in pinned_core.core_tools.items():
        live_tdef = live_surface.core_tools.get(name)
        if (
            live_tdef is not None
            and live_surface.tool_fingerprints.get(name) == pinned_core.tool_fingerprints.get(name)
        ):
            merged_core[name] = live_tdef
        else:
            merged_core[name] = pinned_tdef

    merged_groups: dict[str, ToolGroupState] = {}
    all_tools: dict[str, ToolDefinition] = dict(merged_core)
    fingerprints: dict[str, str] = {
        name: pinned_core.tool_fingerprints[name] for name in merged_core
    }
    for gid, grp in live_surface.tool_groups.items():
        kept_tools = tuple(t for t in grp.tools if t.name not in merged_core)
        merged_groups[gid] = ToolGroupState(
            group=grp.group,
            kind=grp.kind,
            delivery=grp.delivery,
            enabled=grp.enabled,
            tools=kept_tools,
            tool_names=tuple(t.name for t in kept_tools),
        )
        for t in kept_tools:
            all_tools[t.name] = t
            fingerprints[t.name] = live_surface.tool_fingerprints[t.name]

    return HostSurfaceSnapshot(
        generation=live_surface.generation,
        providers=pinned_core.providers,
        profiles=pinned_core.profiles,
        default_profile_id=pinned_core.default_profile_id,
        startup_mcp_tools=pinned_core.startup_mcp_tools,
        static_core_tools=pinned_core.static_core_tools,
        core_tools=merged_core,
        tool_groups=merged_groups,
        all_tools=all_tools,
        tool_fingerprints=fingerprints,
        workspace_instructions=pinned_core.workspace_instructions,
        canonical_descriptor=pinned_core.canonical_descriptor,
    )


# ==================== ToolPool Boundary & Delegation Convergence ====================


def profile_cap_tools(profile: ProfileDefinition, surface: HostSurfaceSnapshot) -> list[str]:
    """All registered tools reachable by ``profile`` under ``surface`` (core + matching dynamic groups)."""
    out: list[str] = []
    seen: set[str] = set()
    for name in profile.tools:
        if name in surface.core_tools and name not in seen:
            seen.add(name)
            out.append(name)
    patterns = profile.tool_pool.get("groups") or ()
    for gid in sorted(surface.tool_groups):
        if not match_any_group_pattern(patterns, gid):
            continue
        for t in sorted(surface.tool_groups[gid].tools, key=lambda x: x.name):
            if t.name not in seen:
                seen.add(t.name)
                out.append(t.name)
    return out


def initial_root_tool_pool(profile: ProfileDefinition, surface: HostSurfaceSnapshot) -> dict[str, Any]:
    """Construct root Conversation ``toolPool`` from ``profile.tool_pool.mode`` (default locked)."""
    if profile.tool_pool.get("mode") == "dynamic":
        # Symmetric root dynamic conversation: omit allowedTools & allowedGroups to follow Profile live.
        return {"mode": "dynamic"}
    return {"mode": "locked", "tools": profile_cap_tools(profile, surface)}


def parent_static_boundary(parent_conv: dict[str, Any], surface: HostSurfaceSnapshot) -> list[str]:
    tp = parent_conv["toolPool"]
    if tp["mode"] == "locked":
        return [n for n in tp["tools"] if n in surface.core_tools]
    allowed_tools = tp.get("allowedTools")
    if allowed_tools is None:
        parent_profile = surface.profiles.get(parent_conv["profileKey"])
        allowed_tools = list(parent_profile.tools) if parent_profile is not None else []
    return [n for n in allowed_tools if n in surface.core_tools]


def parent_group_patterns(parent_conv: dict[str, Any], surface: HostSurfaceSnapshot) -> list[str]:
    tp = parent_conv["toolPool"]
    if tp["mode"] == "locked":
        return []
    allowed_groups = tp.get("allowedGroups")
    if allowed_groups is None:
        parent_profile = surface.profiles.get(parent_conv["profileKey"])
        allowed_groups = list(parent_profile.tool_pool.get("groups") or ()) if parent_profile is not None else []
    return list(allowed_groups)


def pool_boundary_tool_names(
    conv_record: dict[str, Any],
    profile: ProfileDefinition | None,
    surface: HostSurfaceSnapshot,
) -> set[str]:
    """Tool names within ``conv_record.toolPool`` boundary WITHOUT overrides or activeBinding narrowing."""
    tp = conv_record["toolPool"]
    if tp["mode"] == "locked":
        return {n for n in tp["tools"] if n in surface.all_tools}
    allowed_tools = tp.get("allowedTools")
    if allowed_tools is None:
        allowed_tools = list(profile.tools) if profile is not None else []
    allowed_groups = tp.get("allowedGroups")
    if allowed_groups is None:
        allowed_groups = list(profile.tool_pool.get("groups") or ()) if profile is not None else []
    names = {n for n in allowed_tools if n in surface.core_tools}
    for gid, grp in surface.tool_groups.items():
        if match_any_group_pattern(allowed_groups, gid):
            for t in grp.tools:
                names.add(t.name)
    return names


def derive_child_tool_pool(
    *,
    parent_conv: dict[str, Any] | None,
    child_profile: ProfileDefinition,
    surface: HostSurfaceSnapshot,
    requested_tools: Sequence[str] | None = None,
) -> dict[str, Any]:
    """Derive monotonic child ``ConversationToolPool`` strictly from parent boundary (never overrides/narrowing)."""
    if parent_conv is None:
        base_cap = profile_cap_tools(child_profile, surface)
        if requested_tools is not None:
            cap_set = set(base_cap)
            for t in requested_tools:
                if t not in cap_set:
                    raise ServiceError("tool-not-allowed", 400, {"tool": t})
            return {"mode": "locked", "tools": list(dict.fromkeys(requested_tools))}
        return initial_root_tool_pool(child_profile, surface)

    parent_tp = parent_conv["toolPool"]
    parent_prof = surface.profiles.get(parent_conv["profileKey"])
    parent_boundary = pool_boundary_tool_names(parent_conv, parent_prof, surface)
    child_cap = profile_cap_tools(child_profile, surface)

    if (
        parent_tp["mode"] == "locked"
        or child_profile.tool_pool.get("mode") == "locked"
        or requested_tools is not None
    ):
        intersected = [n for n in child_cap if n in parent_boundary]
        if requested_tools is not None:
            allowed_set = set(intersected)
            for t in requested_tools:
                if t not in allowed_set:
                    raise ServiceError("tool-not-allowed", 400, {"tool": t})
            return {"mode": "locked", "tools": list(dict.fromkeys(requested_tools))}
        return {"mode": "locked", "tools": intersected}

    # dynamic parent + dynamic child profile + no explicit tools narrowing -> materialize BOTH!
    p_static_set = set(parent_static_boundary(parent_conv, surface))
    allowed_tools = [n for n in child_profile.tools if n in p_static_set]
    p_groups = parent_group_patterns(parent_conv, surface)
    c_groups = list(child_profile.tool_pool.get("groups") or ())
    allowed_groups = intersect_group_patterns(p_groups, c_groups)
    return {
        "mode": "dynamic",
        "allowedTools": allowed_tools,
        "allowedGroups": allowed_groups,
    }


# ==================== 3-Layer Override Resolution & Delivery ====================


def validate_overrides_patch(patch: Any) -> tuple[dict[str, str], dict[str, str]]:
    """Validate ``set_overrides(patch)`` rejecting reserved tool names & 'default' group with 400 invalid-override."""
    if not isinstance(patch, dict):
        raise ServiceError("invalid-override", 400)
    extra = set(patch) - {"toolGroups", "tool_groups", "tools"}
    if extra:
        raise ServiceError("invalid-override", 400, {"unknownFields": sorted(extra)})
    if "toolGroups" in patch and "tool_groups" in patch:
        raise ServiceError("invalid-override", 400, {"field": "toolGroups"})

    raw_groups = patch.get("toolGroups", patch.get("tool_groups"))
    parsed_groups: dict[str, str] = {}
    if raw_groups is not None:
        if not isinstance(raw_groups, dict):
            raise ServiceError("invalid-override", 400, {"field": "toolGroups"})
        for gid, state in raw_groups.items():
            if (
                not isinstance(gid, str)
                or TOOL_GROUP.fullmatch(gid) is None
                or gid == DEFAULT_TOOL_GROUP
            ):
                raise ServiceError("invalid-override", 400, {"group": gid})
            if not isinstance(state, str) or state not in VALID_OVERRIDE_STATES:
                raise ServiceError("invalid-override", 400, {"group": gid, "state": state})
            parsed_groups[gid] = state

    raw_tools = patch.get("tools")
    parsed_tools: dict[str, str] = {}
    if raw_tools is not None:
        if not isinstance(raw_tools, dict):
            raise ServiceError("invalid-override", 400, {"field": "tools"})
        for tname, state in raw_tools.items():
            if (
                not isinstance(tname, str)
                or TOOL_NAME.fullmatch(tname) is None
                or tname in RESERVED_TOOL_NAMES
            ):
                raise ServiceError("invalid-override", 400, {"tool": tname})
            if not isinstance(state, str) or state not in VALID_OVERRIDE_STATES:
                raise ServiceError("invalid-override", 400, {"tool": tname, "state": state})
            parsed_tools[tname] = state

    return parsed_groups, parsed_tools


def effective_delivery(
    tdef: ToolDefinition,
    profile: ProfileDefinition,
    surface: HostSurfaceSnapshot,
) -> ToolDelivery:
    """Single deterministic delivery precedence: Profile.deferredTools -> tool.delivery -> group.delivery -> default."""
    if profile.deferred_tools and tdef.name in profile.deferred_tools:
        return "deferred"
    if tdef.delivery is not None:
        return tdef.delivery
    if tdef.group != DEFAULT_TOOL_GROUP and tdef.group is not None:
        grp = surface.tool_groups.get(tdef.group)
        if grp is not None and grp.delivery is not None:
            return grp.delivery
        return profile.tool_pool.get("dynamicDelivery", "deferred")
    return "eager"


def derive_admitted_deferred_tools(
    journal: Any,
    conversation_id: str,
    effective_deferred_set: set[str],
) -> list[str]:
    """Pure derivation of admitted deferred tools in Journal physical ``commitSeq`` (then declaration) order."""
    if not effective_deferred_set:
        return []

    records = journal.records
    idx = timeline.checked_timeline(records)
    vis = timeline.visible(idx)
    visible_seqs: set[int] | None = None
    if vis is not None and vis["nodes"]:
        visible_seqs = {idx["nodes"][nid]["seq"] for nid in vis["nodes"]}

    # Build declaration-order map (msg_index, call_pos) for tie-breaking calls within the same commit batch.
    decl_order: dict[str, tuple[int, int]] = {}
    for msg in load_conversation_messages(records, conversation_id):
        if msg.get("role") == "assistant" and msg.get("toolCalls"):
            m_idx = int(msg.get("index", 0))
            for pos, tc in enumerate(msg["toolCalls"]):
                cref = tc.get("callRef")
                if isinstance(cref, str) and cref:
                    decl_order[cref] = (m_idx, pos)

    admitted_events: list[tuple[int, int, int, list[str]]] = []
    for key, val in records.items():
        if not key.startswith("call:") or not isinstance(val, dict):
            continue
        if (
            val.get("conversationId") != conversation_id
            or val.get("name") != "search_tools"
            or val.get("status") != "succeeded"
        ):
            continue
        names: list[str] = []
        disc = val.get("discovery")
        if isinstance(disc, dict) and isinstance(disc.get("admitted"), list):
            names = [n for n in disc["admitted"] if isinstance(n, str)]
        else:
            ev = val.get("evidence")
            if isinstance(ev, dict) and isinstance(ev.get("value"), dict):
                raw_adm = ev["value"].get("admitted")
                if isinstance(raw_adm, list):
                    names = [n for n in raw_adm if isinstance(n, str)]
        if not names:
            continue

        # Find earliest physical commitSeq on the visible branch where this call became succeeded.
        commit_seq = journal.seq
        for seq, ver in journal.versions(key):
            if visible_seqs is not None and seq not in visible_seqs:
                continue
            if isinstance(ver, dict) and ver.get("status") == "succeeded":
                commit_seq = seq
                break
        cref = val.get("callRef", "")
        m_idx, pos = decl_order.get(cref, (10**9, 10**9))
        admitted_events.append((commit_seq, m_idx, pos, names))

    admitted_events.sort(key=lambda item: (item[0], item[1], item[2]))
    ordered: list[str] = []
    seen: set[str] = set()
    for _, _, _, names in admitted_events:
        for n in names:
            if n in effective_deferred_set and n not in seen:
                seen.add(n)
                ordered.append(n)
    return ordered


def _resolve_group_override_state(
    group_id: str,
    *,
    surface: HostSurfaceSnapshot,
    tp_mode: str,
    allowed_groups: Sequence[str],
    memory_overrides: dict[str, dict[str, str]],
    session_overrides: dict[str, dict[str, str]],
) -> tuple[bool, str | None, str]:
    """Return ``(enabled, disabled_by['session'|'server'|None], override_scope['memory'|'session'|'none'])``."""
    if group_id == DEFAULT_TOOL_GROUP:
        return True, None, "none"

    grp = surface.tool_groups.get(group_id)
    server_enabled = bool(grp.enabled) if grp is not None else False

    mem_groups = memory_overrides.get("toolGroups") or {}
    sess_groups = session_overrides.get("toolGroups") or {}
    if group_id in mem_groups:
        ov_g, g_scope = mem_groups[group_id], "memory"
    elif group_id in sess_groups:
        ov_g, g_scope = sess_groups[group_id], "session"
    else:
        ov_g, g_scope = None, "none"

    if ov_g == "disabled":
        return False, "session", g_scope
    if ov_g == "enabled":
        if tp_mode == "dynamic" and match_any_group_pattern(allowed_groups, group_id):
            return True, None, g_scope
        # locked mode (or non-matching group) CANNOT enable a server-disabled group
        if server_enabled:
            return True, None, g_scope
        return False, "server", "none"
    if server_enabled:
        return True, None, "none"
    return False, "server", "none"


def resolve_conversation_tool_states(
    *,
    surface: HostSurfaceSnapshot,
    profile: ProfileDefinition,
    conv_record: dict[str, Any],
    memory_overrides: dict[str, dict[str, str]],
    session_overrides: dict[str, dict[str, str]],
    journal: Any = None,
) -> dict[str, Any]:
    """Unified 3-layer resolution of all registered tools for one conversation.

    Returns:
      - ``entries``: deterministic list of resolved registered tool status dicts (for ``list_tools``)
      - ``eager_core``: Segment 1 tools in ``Profile.tools`` declaration order
      - ``eager_dynamic``: Segment 3 tools in ``(group, name)`` ASCII order
      - ``admitted_deferred``: Segment 4 tools in Journal physical ``commitSeq`` order
      - ``deferred_pool``: list of all effective deferred ToolDefinitions (both admitted and hidden)
      - ``hidden_deferred``: list of effective deferred ToolDefinitions NOT yet admitted
      - ``available_domain_names``: set of all effective domain tool names (active + deferred)
      - ``announced_tool_pool``: lightweight ``{standalone, groups}`` snapshot for ``<tool_changes>``
      - ``group_states``: map of in-pool dynamic group -> ``(in_server, effective_enabled)``
    """
    tp = conv_record["toolPool"]
    tp_mode = tp["mode"]
    active_binding = conv_record["activeBinding"]
    binding_tools_opt = active_binding.get("tools")
    binding_tools_set = set(binding_tools_opt) if isinstance(binding_tools_opt, list) else None

    if tp_mode == "locked":
        locked_set = set(tp["tools"])
        allowed_groups: list[str] = []
        static_allowed_set: set[str] = set()
    else:
        locked_set = set()
        raw_at = tp.get("allowedTools")
        static_allowed_set = set(profile.tools if raw_at is None else raw_at)
        raw_ag = tp.get("allowedGroups")
        allowed_groups = list(profile.tool_pool.get("groups") or () if raw_ag is None else raw_ag)

    mem_tools = memory_overrides.get("tools") or {}
    sess_tools = session_overrides.get("tools") or {}

    # Pass 1: classify every registered tool up to enabled/narrowed/deferred (before admission).
    preliminary: dict[str, dict[str, Any]] = {}
    effective_deferred_set: set[str] = set()
    group_cache: dict[str, tuple[bool, str | None, str]] = {}

    for tname, tdef in surface.all_tools.items():
        grp_id = tdef.group or DEFAULT_TOOL_GROUP
        if tp_mode == "locked":
            in_pool = tname in locked_set
        elif grp_id == DEFAULT_TOOL_GROUP:
            in_pool = tname in static_allowed_set
        else:
            in_pool = match_any_group_pattern(allowed_groups, grp_id)

        eff_deliv = effective_delivery(tdef, profile, surface)

        if not in_pool:
            preliminary[tname] = {
                "tool": tdef,
                "delivery": eff_deliv,
                "status": "outside_pool",
                "overrideScope": "none",
                "available": False,
            }
            continue

        if grp_id not in group_cache:
            group_cache[grp_id] = _resolve_group_override_state(
                grp_id,
                surface=surface,
                tp_mode=tp_mode,
                allowed_groups=allowed_groups,
                memory_overrides=memory_overrides,
                session_overrides=session_overrides,
            )
        g_on, g_dis_by, g_scope = group_cache[grp_id]

        if not g_on:
            status = "disabled_by_session" if g_dis_by == "session" else "disabled_by_server"
            preliminary[tname] = {
                "tool": tdef,
                "delivery": eff_deliv,
                "status": status,
                "overrideScope": g_scope if g_dis_by == "session" else "none",
                "available": False,
            }
            continue

        # Group is ON; check tool-level override (tool 'enabled' cancels lower tool 'disabled').
        if tname in mem_tools:
            ov_t, t_scope = mem_tools[tname], "memory"
        elif tname in sess_tools:
            ov_t, t_scope = sess_tools[tname], "session"
        else:
            ov_t, t_scope = None, "none"

        if ov_t == "disabled":
            preliminary[tname] = {
                "tool": tdef,
                "delivery": eff_deliv,
                "status": "disabled_by_session",
                "overrideScope": t_scope,
                "available": False,
            }
            continue

        deciding_scope = g_scope if g_scope != "none" else t_scope
        if binding_tools_set is not None and tname not in binding_tools_set:
            preliminary[tname] = {
                "tool": tdef,
                "delivery": eff_deliv,
                "status": "narrowed_by_binding",
                "overrideScope": deciding_scope,
                "available": False,
            }
            continue

        if eff_deliv == "deferred":
            effective_deferred_set.add(tname)

        preliminary[tname] = {
            "tool": tdef,
            "delivery": eff_deliv,
            "status": "deferred" if eff_deliv == "deferred" else "active",
            "overrideScope": deciding_scope,
            "available": True,
        }

    # Pass 2: pure derivation of admitted deferred tools in physical Journal commitSeq order.
    admitted_order = (
        derive_admitted_deferred_tools(journal, conv_record["conversationId"], effective_deferred_set)
        if journal is not None
        else []
    )
    admitted_set = set(admitted_order)

    # Finalize statuses & 4-segment buckets
    for name in admitted_order:
        if name in preliminary and preliminary[name]["available"]:
            preliminary[name]["status"] = "active"

    # Segment 1: non-deferred core tools in Profile.tools declaration order (plus any extra locked core tools)
    eager_core: list[ToolDefinition] = []
    eager_core_seen: set[str] = set()
    core_order = list(profile.tools)
    if tp_mode == "locked":
        for n in tp["tools"]:
            if n not in core_order:
                core_order.append(n)
    for name in core_order:
        info = preliminary.get(name)
        if (
            info is not None
            and info["available"]
            and (info["tool"].group or DEFAULT_TOOL_GROUP) == DEFAULT_TOOL_GROUP
            and info["delivery"] == "eager"
            and name not in eager_core_seen
        ):
            eager_core_seen.add(name)
            eager_core.append(info["tool"])

    # Segment 3: eager dynamic group tools in (group, name) ASCII order
    eager_dynamic: list[ToolDefinition] = [
        info["tool"]
        for info in sorted(
            (
                i
                for i in preliminary.values()
                if i["available"]
                and (i["tool"].group or DEFAULT_TOOL_GROUP) != DEFAULT_TOOL_GROUP
                and i["delivery"] == "eager"
            ),
            key=lambda i: (i["tool"].group or "", i["tool"].name),
        )
    ]

    # Segment 4: admitted deferred tools (core + dynamic) in physical commitSeq order
    admitted_deferred: list[ToolDefinition] = [
        preliminary[name]["tool"]
        for name in admitted_order
        if name in preliminary and preliminary[name]["available"]
    ]

    deferred_pool: list[ToolDefinition] = [
        info["tool"]
        for info in sorted(
            (
                i
                for i in preliminary.values()
                if i["available"] and i["delivery"] == "deferred"
            ),
            key=lambda i: (0 if (i["tool"].group or DEFAULT_TOOL_GROUP) == DEFAULT_TOOL_GROUP else 1, i["tool"].group or "", i["tool"].name),
        )
    ]
    hidden_deferred = [t for t in deferred_pool if t.name not in admitted_set]

    available_domain_names = {n for n, i in preliminary.items() if i["available"]}

    # Lightweight announcedToolPool snapshot for Layer 7 <tool_changes>
    standalone_names: list[str] = []
    groups_map: dict[str, list[str]] = {}
    for name in sorted(available_domain_names):
        tdef = surface.all_tools[name]
        gid = tdef.group or DEFAULT_TOOL_GROUP
        if gid == DEFAULT_TOOL_GROUP:
            standalone_names.append(name)
        else:
            groups_map.setdefault(gid, []).append(name)

    announced_tool_pool: dict[str, Any] = {
        "standalone": standalone_names,
        "groups": {
            gid: {
                "kind": surface.tool_groups[gid].kind if gid in surface.tool_groups else DEFAULT_TOOL_KIND,
                "tools": sorted(tnames),
            }
            for gid, tnames in sorted(groups_map.items())
        },
    }

    # Build deterministic list_tools entries for registered tools
    entries: list[dict[str, Any]] = []
    for tname, info in sorted(
        preliminary.items(),
        key=lambda kv: (
            0 if (kv[1]["tool"].group or DEFAULT_TOOL_GROUP) == DEFAULT_TOOL_GROUP else 1,
            kv[1]["tool"].group or DEFAULT_TOOL_GROUP,
            kv[0],
        ),
    ):
        tdef = info["tool"]
        entries.append({
            "name": tdef.name,
            "owner": "registered",
            "kind": tdef.kind if tdef.kind is not None else DEFAULT_TOOL_KIND,
            "group": tdef.group if tdef.group is not None else DEFAULT_TOOL_GROUP,
            "delivery": info["delivery"],
            "description": tdef.description,
            "fingerprint": surface.tool_fingerprints[tdef.name],
            "status": info["status"],
            "overrideScope": info["overrideScope"],
            "admitted": bool(info["delivery"] == "deferred" and tdef.name in admitted_set),
        })

    # Per-group state summary for `tools_changed` WatchStream diff
    in_pool_groups: dict[str, bool] = {}
    for gid, grp in surface.tool_groups.items():
        if tp_mode == "dynamic":
            if match_any_group_pattern(allowed_groups, gid):
                g_on, _, _ = group_cache.get(
                    gid,
                    _resolve_group_override_state(
                        gid,
                        surface=surface,
                        tp_mode=tp_mode,
                        allowed_groups=allowed_groups,
                        memory_overrides=memory_overrides,
                        session_overrides=session_overrides,
                    ),
                )
                in_pool_groups[gid] = g_on
        else:
            if any(t.name in locked_set for t in grp.tools):
                g_on, _, _ = group_cache.get(
                    gid,
                    _resolve_group_override_state(
                        gid,
                        surface=surface,
                        tp_mode=tp_mode,
                        allowed_groups=allowed_groups,
                        memory_overrides=memory_overrides,
                        session_overrides=session_overrides,
                    ),
                )
                in_pool_groups[gid] = g_on

    return {
        "entries": entries,
        "eager_core": eager_core,
        "eager_dynamic": eager_dynamic,
        "admitted_deferred": admitted_deferred,
        "deferred_pool": deferred_pool,
        "hidden_deferred": hidden_deferred,
        "available_domain_names": available_domain_names,
        "announced_tool_pool": announced_tool_pool,
        "in_pool_groups": in_pool_groups,
    }


def recheck_domain_tool_dispatch(
    *,
    surface: HostSurfaceSnapshot,
    conv_record: dict[str, Any],
    memory_overrides: dict[str, dict[str, str]],
    session_overrides: dict[str, dict[str, str]],
    tool_name: str,
    expected_fingerprint: str | None,
) -> tuple[ToolDefinition | None, str | None, str | None]:
    """Single atomic 3-point pre-dispatch re-check guarding Points 1, 2, and 3.

    Returns ``(live_tool_def, None, None)`` when allowed, or
    ``(None, 'tool-disabled' | 'tool-changed', message)`` when blocked.
    """
    profile = surface.profiles.get(conv_record["profileKey"])
    tdef = surface.all_tools.get(tool_name)
    if profile is None or tdef is None:
        return None, "tool-disabled", f"Tool '{tool_name}' is no longer registered or enabled."

    resolved = resolve_conversation_tool_states(
        surface=surface,
        profile=profile,
        conv_record=conv_record,
        memory_overrides=memory_overrides,
        session_overrides=session_overrides,
        journal=None,
    )
    if tool_name not in resolved["available_domain_names"]:
        return None, "tool-disabled", f"Tool '{tool_name}' has been disabled or removed before dispatch."

    current_fp = surface.tool_fingerprints.get(tool_name)
    if expected_fingerprint is not None and current_fp != expected_fingerprint:
        return None, "tool-changed", f"Tool '{tool_name}' definition changed before dispatch."

    return tdef, None, None


# ==================== Layer 7 <tool_changes> Notice ====================


def _escape_xml(text: str) -> str:
    return (
        text.replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
    )


def find_last_announced_tool_pool(
    records: dict[str, Any],
    conversation_id: str,
) -> dict[str, Any] | None:
    """Return ``announcedToolPool`` of the latest durably committed ``purpose='turn'`` request on this branch."""
    msgs = load_conversation_messages(records, conversation_id)
    for msg in reversed(msgs):
        if msg.get("role") != "assistant" or msg.get("synthetic") is True:
            continue
        resp_ref = msg.get("responseRef")
        if not isinstance(resp_ref, str) or not resp_ref:
            continue
        req = records.get(f"request:{resp_ref}")
        if (
            isinstance(req, dict)
            and req.get("purpose") == "turn"
            and isinstance(req.get("result"), dict)
            and isinstance(req.get("announcedToolPool"), dict)
        ):
            return req["announcedToolPool"]
    return None


def _utf8_len(text: str) -> int:
    return len(text.encode("utf-8"))


def _format_section_line(prefix: str, items: list[str], budget_bytes: int) -> str | None:
    """Format one ``<prefix>: a, b, ...`` line within ``budget_bytes``, truncating ONLY at entry boundaries."""
    if not items:
        return None
    full = f"{prefix}: {', '.join(items)}"
    if _utf8_len(full) <= budget_bytes:
        return full

    # Try fitting k whole entries + `, ... and N more`
    for k in range(len(items) - 1, 0, -1):
        rem = len(items) - k
        candidate = f"{prefix}: {', '.join(items[:k])}, ... and {rem} more"
        if _utf8_len(candidate) <= budget_bytes:
            return candidate

    fallback = f"{prefix}: ... and {len(items)} more"
    if _utf8_len(fallback) <= budget_bytes:
        return fallback
    return None


def compute_tool_changes_notice(
    *,
    prev_announced: dict[str, Any] | None,
    curr_announced: dict[str, Any],
    has_search_tools: bool,
) -> dict[str, Any] | None:
    """Compute bounded (<= 2048 UTF-8 bytes) Layer 7 ``<tool_changes>`` notice vs last committed turn."""
    if prev_announced is None:
        return None

    prev_standalone = set(prev_announced.get("standalone") or ())
    curr_standalone = set(curr_announced.get("standalone") or ())
    prev_groups: dict[str, dict[str, Any]] = prev_announced.get("groups") or {}
    curr_groups: dict[str, dict[str, Any]] = curr_announced.get("groups") or {}

    added_groups = [
        f"{_escape_xml(g)} [{_escape_xml(str(curr_groups[g].get('kind', DEFAULT_TOOL_KIND)))}]"
        for g in sorted(curr_groups)
        if g not in prev_groups
    ]
    removed_groups = [
        f"{_escape_xml(g)} [{_escape_xml(str(prev_groups[g].get('kind', DEFAULT_TOOL_KIND)))}]"
        for g in sorted(prev_groups)
        if g not in curr_groups
    ]

    added_tools_raw: set[str] = set(curr_standalone - prev_standalone)
    removed_tools_raw: set[str] = set(prev_standalone - curr_standalone)

    for g in sorted(set(prev_groups) & set(curr_groups)):
        p_tools = set(prev_groups[g].get("tools") or ())
        c_tools = set(curr_groups[g].get("tools") or ())
        added_tools_raw.update(c_tools - p_tools)
        removed_tools_raw.update(p_tools - c_tools)

    added_tools = [_escape_xml(n) for n in sorted(added_tools_raw)]
    removed_tools = [_escape_xml(n) for n in sorted(removed_tools_raw)]

    sections: list[tuple[str, list[str]]] = []
    if added_groups:
        sections.append(("Added groups", added_groups))
    if removed_groups:
        sections.append(("Removed groups", removed_groups))
    if added_tools:
        sections.append(("Added tools", added_tools))
    if removed_tools:
        sections.append(("Removed tools", removed_tools))

    if not sections:
        return None

    hint_line = (
        "Use search_tools to discover and load deferred tools on demand."
        if has_search_tools
        else None
    )

    # First check full untruncated payload
    full_lines = [f"{prefix}: {', '.join(items)}" for prefix, items in sections]
    if hint_line is not None:
        full_lines.append(hint_line)
    full_xml = "<tool_changes>\n" + "\n".join(full_lines) + "\n</tool_changes>"
    if _utf8_len(full_xml) <= MAX_TOOL_CHANGES_BYTES:
        xml = full_xml
    else:
        overhead = _utf8_len("<tool_changes>\n\n</tool_changes>")
        if hint_line is not None:
            overhead += _utf8_len(hint_line) + 1
        remaining = MAX_TOOL_CHANGES_BYTES - overhead
        emitted_lines: list[str] = []
        for idx, (prefix, items) in enumerate(sections):
            sep = 1 if emitted_lines else 0
            avail = remaining - sep
            if avail <= 0:
                break
            # Reserve small slice for subsequent sections so earlier massive lists don't starve later lines
            later_count = len(sections) - idx - 1
            min_reserve_per_later = 48
            budget_here = min(
                max(48, avail - (later_count * min_reserve_per_later)),
                avail,
            )
            line = _format_section_line(prefix, items, budget_here)
            if line is None:
                continue
            cost = _utf8_len(line) + sep
            if cost <= remaining:
                emitted_lines.append(line)
                remaining -= cost
        if hint_line is not None:
            emitted_lines.append(hint_line)
        xml = "<tool_changes>\n" + "\n".join(emitted_lines) + "\n</tool_changes>"

    digest = hashlib.sha256(xml.encode("utf-8")).hexdigest()[:12]
    return {
        "name": "tool_changes_notice",
        "callId": f"syn_tools_{digest}",
        "arguments": {"kind": "tool_changes"},
        "content": xml,
    }


def diff_tools_changed_event(
    *,
    conversation_id: str,
    generation: int,
    overrides_rev: int,
    before: dict[str, Any],
    after: dict[str, Any],
) -> dict[str, Any] | None:
    """Compute WatchStream 14th event ``tools_changed`` for one conversation, or ``None`` if unchanged."""
    b_groups: dict[str, bool] = before["in_pool_groups"]
    a_groups: dict[str, bool] = after["in_pool_groups"]
    b_tools: set[str] = before["available_domain_names"]
    a_tools: set[str] = after["available_domain_names"]

    added_groups = sorted(g for g, on in a_groups.items() if g not in b_groups and on)
    removed_groups = sorted(g for g, on in b_groups.items() if g not in a_groups and on)
    disabled_groups = sorted(g for g in (set(b_groups) & set(a_groups)) if b_groups[g] and not a_groups[g])
    enabled_groups = sorted(g for g in (set(b_groups) & set(a_groups)) if not b_groups[g] and a_groups[g])
    added_tools = sorted(a_tools - b_tools)
    removed_tools = sorted(b_tools - a_tools)

    if not (
        added_groups
        or removed_groups
        or disabled_groups
        or enabled_groups
        or added_tools
        or removed_tools
    ):
        return None

    return {
        "type": "tools_changed",
        "conversationId": conversation_id,
        "generation": generation,
        "overridesRev": overrides_rev,
        "addedGroups": added_groups,
        "removedGroups": removed_groups,
        "disabledGroups": disabled_groups,
        "enabledGroups": enabled_groups,
        "addedTools": added_tools,
        "removedTools": removed_tools,
    }
