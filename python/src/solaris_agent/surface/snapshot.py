"""Immutable versioned HostSurfaceSnapshot, ToolGroupState, validation, diff, and canonical equality."""

import contextvars
import copy
import dataclasses
from dataclasses import dataclass, replace
from typing import Any, Sequence

from ..definitions.profile import (
    DEFAULT_BACKGROUND_TRIGGER_RATIO,
    DEFAULT_BLOCKING_LIMIT_RATIO,
    DEFAULT_RECALL_MAX_PAGE_BYTES,
    DEFAULT_RECALL_SPINE_MAX_BYTES,
    DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO,
    MAX_TOOL_OUTPUT_BYTES,
    ProfileDefinition,
    read_context,
    read_delegation,
    read_limits,
    resolve_model_retry,
)
from ..definitions.provider import (
    default_output_limit_field,
    split_model,
    validate_provider,
)
from ..definitions.skill import (
    SkillDefinition,
    is_valid_skill_id,
    is_valid_skill_pattern,
    is_valid_skill_prefix,
    normalize_skill_definition,
    skill_canonical_descriptor,
    skill_summary,
)
from ..definitions.tool import (
    DEFAULT_TOOL_GROUP,
    DEFAULT_TOOL_KIND,
    RESERVED_TOOL_NAMES,
    TOOL_GROUP,
    TOOL_KIND,
    ToolDefinition,
    ToolDelivery,
    ToolGroupUpdate,
    VALID_TOOL_DELIVERIES,
    is_reserved_tool_name,
    is_valid_group_pattern,
    tool_descriptor,
    tool_fingerprint,
)
from ..errors import ServiceError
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


# Task-local guard tracking session IDs whose commit_lock is currently held by this asyncio task.
# Any reentrant call to `server.update_surface` or `session.set_overrides` while holding a
# commit_lock immediately fails fast with `409 reentrant-surface-update` instead of deadlocking.
IN_COMMIT_LOCK_SESSIONS: contextvars.ContextVar[frozenset[str]] = contextvars.ContextVar(
    "_solaris_in_commit_lock_sessions",
    default=frozenset(),
)


def clone_preserving_callables(value: Any) -> Any:
    """Deep-clone nested dicts/lists/tuples/dataclasses while preserving callable references."""
    if value is None or isinstance(value, (bool, int, float, str, bytes)):
        return value
    if callable(value):
        return value
    if isinstance(value, dict):
        return {k: clone_preserving_callables(v) for k, v in value.items()}
    if isinstance(value, list):
        return [clone_preserving_callables(v) for v in value]
    if isinstance(value, tuple):
        return tuple(clone_preserving_callables(v) for v in value)
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        kwargs = {
            f.name: clone_preserving_callables(getattr(value, f.name))
            for f in dataclasses.fields(value)
            if f.init
        }
        return type(value)(**kwargs)
    return copy.deepcopy(value)


class _FrozenDict(dict[Any, Any]):
    """Lightweight read-only dict view (``isinstance(..., dict)`` and C ``json.dumps`` compatible)."""

    __slots__ = ()

    def _readonly(self, *args: Any, **kwargs: Any) -> Any:
        raise TypeError("model_defaults snapshot is read-only; call .copy() for a mutable copy")

    __setitem__ = _readonly
    __delitem__ = _readonly
    clear = _readonly
    pop = _readonly
    popitem = _readonly
    setdefault = _readonly
    update = _readonly
    __ior__ = _readonly

    def copy(self) -> dict[Any, Any]:
        return _thaw(self)

    def __copy__(self) -> dict[Any, Any]:
        return _thaw(self)

    def __deepcopy__(self, memo: dict[int, Any]) -> dict[Any, Any]:
        return _thaw(self)


class _FrozenList(list[Any]):
    """Lightweight read-only list view (``isinstance(..., list)`` and C ``json.dumps`` compatible)."""

    __slots__ = ()

    def _readonly(self, *args: Any, **kwargs: Any) -> Any:
        raise TypeError("model_defaults snapshot is read-only; call .copy() for a mutable copy")

    __setitem__ = _readonly
    __delitem__ = _readonly
    append = _readonly
    clear = _readonly
    extend = _readonly
    insert = _readonly
    pop = _readonly
    remove = _readonly
    reverse = _readonly
    sort = _readonly
    __iadd__ = _readonly
    __imul__ = _readonly

    def copy(self) -> list[Any]:
        return _thaw(self)

    def __copy__(self) -> list[Any]:
        return _thaw(self)

    def __deepcopy__(self, memo: dict[int, Any]) -> list[Any]:
        return _thaw(self)


def _freeze(value: Any) -> Any:
    """Recursively freeze dicts/lists into read-only ``_FrozenDict`` / ``_FrozenList`` views."""
    if isinstance(value, dict):
        return _FrozenDict((k, _freeze(v)) for k, v in value.items())
    if isinstance(value, list):
        return _FrozenList(_freeze(v) for v in value)
    return value


def _thaw(value: Any) -> Any:
    """Recursively convert frozen or plain dicts/lists into fresh mutable plain ``dict`` / ``list`` copies."""
    if isinstance(value, dict):
        return {k: _thaw(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_thaw(v) for v in value]
    return value


@dataclass(frozen=True)
class ToolGroupState:
    """Normalized immutable state of one dynamic tool group (group != 'default')."""

    group: str
    kind: str
    delivery: ToolDelivery | None
    enabled: bool
    tools: tuple[ToolDefinition, ...]
    tool_names: tuple[str, ...]


def resolve_fallback_effort(profile: Any, target_entry: dict[str, Any]) -> str | None:
    """3-tier built-in fallback effort rule (used ONLY for ``binding_fallback`` and ``model_defaults().profiles[*].fallbackEffort``):

    1. ``profile.models.defaultEffort`` if configured and supported by ``target_entry``;
    2. else the sole entry ``supported[0]`` if ``len(supported) == 1``;
    3. else ``None`` (omit ``effort`` on the wire and defer to the upstream LLM service default).
    """
    supported = list(target_entry.get("reasoningEfforts") or ())
    def_effort = profile.models.get("defaultEffort") if profile is not None else None
    if isinstance(def_effort, str) and def_effort in supported:
        return def_effort
    if len(supported) == 1:
        return supported[0]
    return None


def _build_model_defaults_snapshot(
    *,
    generation: int,
    default_profile_id: str,
    providers: dict[str, dict[str, Any]],
    profiles: dict[str, ProfileDefinition],
) -> dict[str, Any]:
    """Precompute O(providers + models + profiles) zero-secret ``model_defaults`` snapshot for one generation."""
    models_out: dict[str, dict[str, Any]] = {}
    catalog_entries: dict[str, dict[str, Any]] = {}
    for prov_id in sorted(providers):
        prov = providers[prov_id]
        prov_type = prov["type"]
        for entry in sorted(prov["models"], key=lambda e: e["id"]):
            mkey = f"{prov_id}/{entry['id']}"
            catalog_entries[mkey] = entry
            raw_override_type = entry.get("type")
            protocol = (
                raw_override_type
                if isinstance(raw_override_type, str) and raw_override_type
                else prov_type
            )
            models_out[mkey] = {
                "model": mkey,
                "providerId": prov_id,
                "protocol": protocol,
                "contextTokens": int(entry["contextTokens"]),
                "maxOutputTokens": int(entry["maxOutputTokens"]),
                "reasoningEfforts": list(entry.get("reasoningEfforts") or ()),
                "inputModalities": list(entry.get("inputModalities") or ("text",)),
            }

    profiles_out: dict[str, dict[str, Any]] = {}
    for prof_id in sorted(profiles):
        prof = profiles[prof_id]
        default_model = prof.models["default"]
        raw_allowed = prof.models.get("allowed")
        allowed_models = list(raw_allowed) if raw_allowed is not None else [default_model]
        raw_def_eff = prof.models.get("defaultEffort")
        default_effort = raw_def_eff if isinstance(raw_def_eff, str) and raw_def_eff else None
        raw_def_max = prof.models.get("maxOutputTokens")
        default_max_out = int(raw_def_max) if type(raw_def_max) is int else None
        default_entry = catalog_entries.get(default_model)
        fb_effort = (
            resolve_fallback_effort(prof, default_entry)
            if default_entry is not None
            else None
        )
        profiles_out[prof_id] = {
            "profileId": prof_id,
            "defaultModel": default_model,
            "defaultEffort": default_effort,
            "fallbackEffort": fb_effort,
            "defaultMaxOutputTokens": default_max_out,
            "allowedModels": allowed_models,
        }

    return _freeze({
        "generation": int(generation),
        "defaultProfileId": default_profile_id,
        "profiles": profiles_out,
        "models": models_out,
    })


def clone_model_defaults_snapshot(snap: dict[str, Any]) -> dict[str, Any]:
    """Return a thawed plain mutable copy of a precomputed ``model_defaults`` snapshot."""
    return {
        "generation": snap["generation"],
        "defaultProfileId": snap["defaultProfileId"],
        "profiles": {
            pid: {
                "profileId": p["profileId"],
                "defaultModel": p["defaultModel"],
                "defaultEffort": p["defaultEffort"],
                "fallbackEffort": p["fallbackEffort"],
                "defaultMaxOutputTokens": p["defaultMaxOutputTokens"],
                "allowedModels": list(p["allowedModels"]),
            }
            for pid, p in snap["profiles"].items()
        },
        "models": {
            mkey: {
                "model": m["model"],
                "providerId": m["providerId"],
                "protocol": m["protocol"],
                "contextTokens": m["contextTokens"],
                "maxOutputTokens": m["maxOutputTokens"],
                "reasoningEfforts": list(m["reasoningEfforts"]),
                "inputModalities": list(m["inputModalities"]),
            }
            for mkey, m in snap["models"].items()
        },
    }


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
    skills: dict[str, SkillDefinition]
    skill_digests: dict[str, tuple[str, int]]
    workspace_instructions: str | None
    canonical_descriptor: dict[str, Any]
    model_defaults: dict[str, Any]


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
        if is_reserved_tool_name(tdef.name):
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
        (
            t_cloned
            if (t_cloned.kind == resolved_kind and t_cloned.group == group_id)
            else replace(t_cloned, kind=resolved_kind, group=group_id)
        )
        for t in validated_tools
        for t_cloned in (clone_preserving_callables(t),)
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

    canonical_limits = dict(read_limits(prof.limits))
    canonical_limits["modelRetry"] = resolve_model_retry(canonical_limits)

    canonical_context: dict[str, Any] = dict(read_context(prof.context) or {})
    canonical_context.setdefault("toolOutputContextRatio", DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO)
    canonical_context.setdefault("maxToolOutputBytes", MAX_TOOL_OUTPUT_BYTES)
    canonical_recall = dict(canonical_context.get("recall") or {})
    canonical_recall.setdefault("maxPageBytes", DEFAULT_RECALL_MAX_PAGE_BYTES)
    canonical_recall.setdefault("spineMaxBytes", DEFAULT_RECALL_SPINE_MAX_BYTES)
    canonical_context["recall"] = canonical_recall
    if isinstance(canonical_context.get("compaction"), dict):
        canonical_comp = dict(canonical_context["compaction"])
        canonical_comp.setdefault("backgroundTriggerRatio", DEFAULT_BACKGROUND_TRIGGER_RATIO)
        canonical_comp.setdefault("blockingLimitRatio", DEFAULT_BLOCKING_LIMIT_RATIO)
        canonical_comp.setdefault("toolsMode", "inherit")
        canonical_context["compaction"] = canonical_comp

    canonical_delegation = None
    if isinstance(prof.delegation, dict):
        canonical_delegation = dict(prof.delegation)
        canonical_delegation.setdefault("allowConfigure", False)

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
        "delegation": canonical_delegation,
        "toolScheduling": prof.tool_scheduling,
        "background": prof.background,
        "humanInteraction": hitl,
        "knowledge": prof.knowledge,
        "context": canonical_context,
        "limits": canonical_limits,
        "taskBoard": prof.task_board,
    }


def _canonical_auth(auth: dict[str, Any]) -> dict[str, Any]:
    scheme = auth["scheme"]
    header = (
        "authorization"
        if scheme == "bearer"
        else auth.get("header", "x-api-key").lower()
    )
    return {
        "scheme": scheme,
        "header": header,
        "credentialRef": auth["credentialRef"],
    }


def _canonical_endpoint(endpoint: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    if "url" in endpoint:
        out["url"] = endpoint["url"]
    if "query" in endpoint:
        out["query"] = dict(endpoint["query"])
    if "headers" in endpoint:
        out["headers"] = {k.lower(): v for k, v in endpoint["headers"].items()}
    return out


def _provider_canonical_descriptor(provider: dict[str, Any]) -> dict[str, Any]:
    ptype = provider.get("type", "chat-completions")
    out: dict[str, Any] = {
        "id": provider["id"],
        "type": ptype,
        "outputLimitField": provider.get(
            "outputLimitField", default_output_limit_field(ptype)
        ),
        "auth": _canonical_auth(provider["auth"]),
    }
    if "baseUrl" in provider:
        out["baseUrl"] = provider["baseUrl"]
    if "endpoint" in provider:
        out["endpoint"] = _canonical_endpoint(provider["endpoint"])
    models_out: list[dict[str, Any]] = []
    for entry in provider["models"]:
        m_out: dict[str, Any] = {}
        for k, v in entry.items():
            if k == "auth":
                m_out["auth"] = _canonical_auth(v)
            elif k == "endpoint":
                m_out["endpoint"] = _canonical_endpoint(v)
            else:
                m_out[k] = clone(v)
        models_out.append(m_out)
    out["models"] = models_out
    return out


def _build_canonical_descriptor(
    *,
    default_profile_id: str,
    workspace_instructions: str | None,
    providers: dict[str, dict[str, Any]],
    profiles: dict[str, ProfileDefinition],
    core_tools: dict[str, ToolDefinition],
    tool_groups: dict[str, ToolGroupState],
    skills: dict[str, SkillDefinition],
    skill_digests: dict[str, tuple[str, int]],
) -> dict[str, Any]:
    return {
        "defaultProfileId": default_profile_id,
        "workspaceInstructions": workspace_instructions,
        "providers": {
            pid: _provider_canonical_descriptor(providers[pid])
            for pid in sorted(providers)
        },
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
        "skills": [
            skill_canonical_descriptor(skills[sid], skill_digests[sid][0], skill_digests[sid][1])
            for sid in sorted(skills)
        ],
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
    skills: Sequence[Any] = (),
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

    provider_map: dict[str, dict[str, Any]] = {}
    for raw_prov in providers:
        prov = validate_provider(raw_prov)
        pid = prov["id"]
        if pid in provider_map:
            raise ServiceError("invalid-provider", 400, {"duplicate": pid})
        provider_map[pid] = prov

    mcp_core: dict[str, ToolDefinition] = {}
    for name, tdef in (startup_mcp_tools or {}).items():
        if is_reserved_tool_name(name):
            raise ServiceError("reserved-tool-name", 400, {"tool": name})
        if name in mcp_core:
            raise ServiceError(
                "tool-name-conflict",
                409,
                {"tool": name, "existingGroup": DEFAULT_TOOL_GROUP, "incomingGroup": DEFAULT_TOOL_GROUP},
            )
        t_cloned = clone_preserving_callables(tdef)
        eff_kind = t_cloned.kind if t_cloned.kind is not None else "mcp"
        mcp_core[name] = (
            t_cloned
            if (t_cloned.kind == eff_kind and t_cloned.group == DEFAULT_TOOL_GROUP)
            else replace(t_cloned, kind=eff_kind, group=DEFAULT_TOOL_GROUP)
        )

    static_core: dict[str, ToolDefinition] = {}
    if not isinstance(registered_tools, (list, tuple)):
        raise ServiceError("invalid-tool", 400, {"field": "registeredTools"})
    for tdef in registered_tools:
        if not isinstance(tdef, ToolDefinition):
            raise ServiceError("invalid-tool", 400)
        if is_reserved_tool_name(tdef.name):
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
        t_cloned = clone_preserving_callables(tdef)
        eff_static_kind = t_cloned.kind if t_cloned.kind is not None else DEFAULT_TOOL_KIND
        static_core[t_cloned.name] = (
            t_cloned
            if (t_cloned.kind == eff_static_kind and t_cloned.group == DEFAULT_TOOL_GROUP)
            else replace(t_cloned, kind=eff_static_kind, group=DEFAULT_TOOL_GROUP)
        )

    core_tools: dict[str, ToolDefinition] = {**mcp_core, **static_core}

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

    if not isinstance(skills, (list, tuple)):
        raise ServiceError("invalid-skill", 400, {"field": "skills"})
    skill_map: dict[str, SkillDefinition] = {}
    skill_digests: dict[str, tuple[str, int]] = {}
    for raw_skill in skills:
        clean_sk, sha_hex, nbytes = normalize_skill_definition(raw_skill)
        if clean_sk.id in skill_map:
            raise ServiceError("invalid-skill", 400, {"duplicate": clean_sk.id})
        skill_map[clean_sk.id] = clean_sk
        skill_digests[clean_sk.id] = (sha_hex, nbytes)

    profile_map: dict[str, ProfileDefinition] = {}
    for prof in profiles:
        if not isinstance(prof, ProfileDefinition):
            raise ServiceError("invalid-profile", 400)
        if prof.id in profile_map:
            raise ServiceError("invalid-profile", 400, {"duplicate": prof.id})
        prof = clone_preserving_callables(prof)
        validated_limits = read_limits(prof.limits)
        validated_context = read_context(prof.context)
        validated_delegation = read_delegation(prof.delegation)
        if (
            validated_limits != prof.limits
            or validated_context != prof.context
            or validated_delegation != prof.delegation
        ):
            prof = replace(
                prof,
                limits=validated_limits,
                context=validated_context,
                delegation=validated_delegation,
            )
        profile_map[prof.id] = prof

    eff_default_profile_id = default_profile_id if default_profile_id is not None else profiles[0].id
    if not isinstance(eff_default_profile_id, str) or eff_default_profile_id not in profile_map:
        raise ServiceError("invalid-profile", 400, {"field": "defaultProfileId", "profileId": eff_default_profile_id})

    for prof in profile_map.values():
        tp = prof.tool_pool
        if not isinstance(tp, dict) or tp.get("mode") not in ("locked", "dynamic"):
            raise ServiceError("invalid-profile", 400, {"profile": prof.id, "field": "toolPool"})
        for pat in tp.get("groups") or ():
            if not is_valid_group_pattern(pat):
                raise ServiceError("invalid-profile", 400, {"profile": prof.id, "pattern": pat})

        _, def_entry = lookup_catalog_model(provider_map, prof.models["default"])
        max_out = prof.models.get("maxOutputTokens")
        if max_out is not None and max_out > def_entry["maxOutputTokens"]:
            raise ServiceError(
                "invalid-profile",
                400,
                {"field": "models.maxOutputTokens", "limit": def_entry["maxOutputTokens"]},
            )

        for mkey in prof.models.get("allowed") or ():
            lookup_catalog_model(provider_map, mkey)

        def_effort = prof.models.get("defaultEffort")
        if def_effort is not None:
            supported = list(def_entry.get("reasoningEfforts") or ())
            if def_effort not in supported:
                raise ServiceError(
                    "effort-not-allowed",
                    400,
                    {
                        "effort": def_effort,
                        "model": prof.models["default"],
                        "supportedEfforts": supported,
                    },
                )

        comp_cfg = (prof.context or {}).get("compaction")
        if isinstance(comp_cfg, dict):
            comp_model = comp_cfg.get("model")
            comp_target_key = (
                comp_model if isinstance(comp_model, str) and comp_model else prof.models["default"]
            )
            _, comp_entry = lookup_catalog_model(provider_map, comp_target_key)
            comp_max_out = comp_cfg.get("maxOutputTokens")
            if comp_max_out is not None and comp_max_out > comp_entry["maxOutputTokens"]:
                raise ServiceError(
                    "invalid-profile",
                    400,
                    {
                        "field": "context.compaction.maxOutputTokens",
                        "model": comp_target_key,
                        "maxOutputTokens": comp_max_out,
                        "limit": comp_entry["maxOutputTokens"],
                    },
                )
            comp_effort = comp_cfg.get("effort")
            if comp_effort is not None:
                comp_supported = list(comp_entry.get("reasoningEfforts") or ())
                if comp_effort not in comp_supported:
                    raise ServiceError(
                        "invalid-profile",
                        400,
                        {
                            "field": "context.compaction.effort",
                            "model": comp_target_key,
                            "effort": comp_effort,
                            "supportedEfforts": comp_supported,
                        },
                    )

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

        if isinstance(prof.delegation, dict):
            for target_pid in prof.delegation.get("allowedProfiles") or ():
                if target_pid not in profile_map:
                    raise ServiceError("unknown-profile", 400, {"profile": prof.id, "target": target_pid})

        if isinstance(prof.knowledge, dict):
            for sid in prof.knowledge.get("defaultSkills") or ():
                if not is_valid_skill_id(sid):
                    raise ServiceError("invalid-skill-id", 400, {"profileId": prof.id, "skillId": sid})
            for pat in prof.knowledge.get("allowedSkills") or ():
                if not is_valid_skill_pattern(pat):
                    raise ServiceError("invalid-profile", 400, {"profileId": prof.id, "pattern": pat})

    tool_fingerprints = {name: tool_fingerprint(tdef) for name, tdef in all_tools.items()}
    canonical_desc = _build_canonical_descriptor(
        default_profile_id=eff_default_profile_id,
        workspace_instructions=workspace_instructions,
        providers=provider_map,
        profiles=profile_map,
        core_tools=core_tools,
        tool_groups=candidate_groups,
        skills=skill_map,
        skill_digests=skill_digests,
    )

    model_defaults_snap = _build_model_defaults_snapshot(
        generation=generation,
        default_profile_id=eff_default_profile_id,
        providers=provider_map,
        profiles=profile_map,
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
        skills=skill_map,
        skill_digests=skill_digests,
        workspace_instructions=workspace_instructions,
        canonical_descriptor=canonical_desc,
        model_defaults=model_defaults_snap,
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

    composed_model_defaults = (
        pinned_core.model_defaults
        if live_surface.generation == pinned_core.generation
        else {**pinned_core.model_defaults, "generation": int(live_surface.generation)}
    )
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
        skills=pinned_core.skills,
        skill_digests=pinned_core.skill_digests,
        workspace_instructions=pinned_core.workspace_instructions,
        canonical_descriptor=pinned_core.canonical_descriptor,
        model_defaults=composed_model_defaults,
    )


def list_registered_skills(
    surface: HostSurfaceSnapshot,
    filter: dict[str, Any] | None = None,
    *,
    prefix: str | None = None,
) -> list[dict[str, Any]]:
    """Read-only summary listing of server-registered skills (sorted by id, omitting body & host paths)."""
    if filter is not None:
        if not isinstance(filter, dict):
            raise ServiceError("invalid-input", 400, {"field": "filter"})
        extra = set(filter) - {"prefix"}
        if extra:
            raise ServiceError("invalid-input", 400, {"unknownFields": sorted(extra)})
        if prefix is None and "prefix" in filter:
            prefix = filter["prefix"]
    if prefix is not None and not is_valid_skill_prefix(prefix):
        raise ServiceError("invalid-skill-id", 400, {"field": "prefix", "prefix": prefix})

    out: list[dict[str, Any]] = []
    for sid in sorted(surface.skills):
        if prefix is not None and not sid.startswith(prefix):
            continue
        sha_hex, nbytes = surface.skill_digests[sid]
        out.append(skill_summary(surface.skills[sid], sha_hex, nbytes))
    return out
