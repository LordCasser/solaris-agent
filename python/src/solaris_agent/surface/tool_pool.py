"""ToolPool boundary algebra, 3-layer override resolution, 6-status views, 4-segment ordering, and <tool_changes>."""

import hashlib
from typing import Any, Sequence

from ..definitions.profile import ProfileDefinition
from ..definitions.tool import (
    DEFAULT_TOOL_GROUP,
    DEFAULT_TOOL_KIND,
    RESERVED_TOOL_NAMES,
    TOOL_GROUP,
    TOOL_NAME,
    ToolDefinition,
    ToolDelivery,
)
from ..errors import ServiceError
from ..records import timeline
from ..records.conversation import load_conversation_messages
from .snapshot import HostSurfaceSnapshot

MAX_TOOL_CHANGES_BYTES = 2048
VALID_OVERRIDE_STATES: frozenset[str] = frozenset({"disabled", "enabled", "inherit"})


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

    sec = getattr(journal, "secondary_meta", None)
    if sec is not None:
        decl_order: dict[str, tuple[int, int]] = {}
        conv_map = sec.active_conv_messages.get(conversation_id) or {}
        for m_idx in sec.active_sorted_message_indices(conversation_id):
            m_meta = conv_map[m_idx][1]
            if m_meta.get("role") == "assistant":
                refs = m_meta.get("assistantToolCallRefs")
                if refs:
                    for pos, cref in enumerate(refs):
                        decl_order[cref] = (m_idx, pos)

        admitted_events: list[tuple[int, int, int, int, list[str]]] = []
        for cref, (latest_seq, c_meta) in sec.active_calls.items():
            if (
                c_meta.get("conversationId") != conversation_id
                or not c_meta.get("isAdmittedSearchTools")
            ):
                continue
            names = c_meta.get("admittedToolNames") or []
            if not names:
                continue
            commit_seq = latest_seq
            change_index = int(c_meta.get("changeIndex", 0))
            for seq in sec.version_seqs.get(f"call:{cref}") or ():
                if visible_seqs is not None and seq not in visible_seqs:
                    continue
                ver_meta = sec.calls_meta_at.get((cref, seq))
                if ver_meta is not None and ver_meta.get("status") == "succeeded":
                    commit_seq = seq
                    change_index = int(ver_meta.get("changeIndex", 0))
                    break
            m_idx, pos = decl_order.get(cref, (10**9, 10**9))
            admitted_events.append((commit_seq, m_idx, pos, change_index, names))

        admitted_events.sort(key=lambda item: (item[0], item[1], item[2], item[3]))
        ordered: list[str] = []
        seen: set[str] = set()
        for _, _, _, _, names in admitted_events:
            for n in names:
                if n in effective_deferred_set and n not in seen:
                    seen.add(n)
                    ordered.append(n)
        return ordered

    decl_order = {}
    for msg in load_conversation_messages(records, conversation_id):
        if msg.get("role") == "assistant" and msg.get("toolCalls"):
            m_idx = int(msg.get("index", 0))
            for pos, tc in enumerate(msg["toolCalls"]):
                cref = tc.get("callRef")
                if isinstance(cref, str) and cref:
                    decl_order[cref] = (m_idx, pos)

    admitted_events_fallback: list[tuple[int, int, int, list[str]]] = []
    for key in records:
        if not key.startswith("call:"):
            continue
        val = records.get(key)
        if not isinstance(val, dict):
            continue
        if (
            val.get("conversationId") != conversation_id
            or val.get("name") != "search_tools"
            or val.get("status") != "succeeded"
        ):
            continue
        names = []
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

        commit_seq = journal.seq
        for seq, ver in journal.versions(key):
            if visible_seqs is not None and seq not in visible_seqs:
                continue
            if isinstance(ver, dict) and ver.get("status") == "succeeded":
                commit_seq = seq
                break
        cref = val.get("callRef", "")
        m_idx, pos = decl_order.get(cref, (10**9, 10**9))
        admitted_events_fallback.append((commit_seq, m_idx, pos, names))

    admitted_events_fallback.sort(key=lambda item: (item[0], item[1], item[2]))
    ordered = []
    seen = set()
    for _, _, _, names in admitted_events_fallback:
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
    """Unified 3-layer resolution of all registered tools for one conversation."""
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

    admitted_order = (
        derive_admitted_deferred_tools(journal, conv_record["conversationId"], effective_deferred_set)
        if journal is not None
        else []
    )
    admitted_set = set(admitted_order)

    for name in admitted_order:
        if name in preliminary and preliminary[name]["available"]:
            preliminary[name]["status"] = "active"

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
    """Single atomic 3-point pre-dispatch re-check guarding Points 1, 2, and 3."""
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
    journal = getattr(records, "_journal", None)
    sec = getattr(journal, "secondary_meta", None) if journal is not None else None
    if sec is not None and hasattr(journal, "read_request_announced_tool_pool"):
        conv_map = sec.active_conv_messages.get(conversation_id)
        if not conv_map:
            return None
        for m_idx in reversed(sec.active_sorted_message_indices(conversation_id)):
            m_meta = conv_map[m_idx][1]
            if m_meta.get("role") != "assistant" or m_meta.get("synthetic") is True:
                continue
            resp_ref = m_meta.get("responseRef")
            if not isinstance(resp_ref, str) or not resp_ref:
                continue
            req_entry = sec.requests_latest.get(resp_ref)
            if req_entry is None:
                continue
            req_meta = req_entry[1]
            if (
                req_meta.get("purpose") == "turn"
                and req_meta.get("hasResult") is True
                and req_meta.get("hasAnnouncedToolPool") is True
            ):
                pool = journal.read_request_announced_tool_pool(resp_ref)
                if isinstance(pool, dict):
                    return pool
        return None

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


def list_registered_surface_tools(
    surface: HostSurfaceSnapshot,
    filter: dict[str, Any] | None = None,
    *,
    owner: str | None = None,
    kind: str | None = None,
    group: str | None = None,
) -> list[dict[str, Any]]:
    """Read-only enumeration of registered tools in ``surface`` (for ``AgentServer.list_tools``)."""
    if filter is not None:
        if not isinstance(filter, dict):
            raise ServiceError("invalid-input", 400, {"field": "filter"})
        extra = set(filter) - {"owner", "kind", "group"}
        if extra:
            raise ServiceError("invalid-input", 400, {"unknownFields": sorted(extra)})
        if owner is None:
            owner = filter.get("owner")
        if kind is None:
            kind = filter.get("kind")
        if group is None:
            group = filter.get("group")

    if owner == "system":
        return []
    if owner is not None and owner != "registered":
        raise ServiceError("invalid-input", 400, {"field": "owner", "owner": owner})

    out: list[dict[str, Any]] = []
    for tdef in sorted(
        surface.all_tools.values(),
        key=lambda t: (
            0 if (t.group or DEFAULT_TOOL_GROUP) == DEFAULT_TOOL_GROUP else 1,
            t.group or DEFAULT_TOOL_GROUP,
            t.name,
        ),
    ):
        t_kind = tdef.kind if tdef.kind is not None else DEFAULT_TOOL_KIND
        t_group = tdef.group if tdef.group is not None else DEFAULT_TOOL_GROUP
        if kind is not None and t_kind != kind:
            continue
        if group is not None and t_group != group:
            continue
        if t_group == DEFAULT_TOOL_GROUP:
            enabled = True
            delivery = tdef.delivery if tdef.delivery is not None else "eager"
        else:
            grp_state = surface.tool_groups[t_group]
            enabled = grp_state.enabled
            delivery = (
                tdef.delivery
                if tdef.delivery is not None
                else (grp_state.delivery if grp_state.delivery is not None else "deferred")
            )
        out.append({
            "name": tdef.name,
            "owner": "registered",
            "kind": t_kind,
            "group": t_group,
            "delivery": delivery,
            "enabled": enabled,
            "description": tdef.description,
            "fingerprint": surface.tool_fingerprints[tdef.name],
        })
    return out
