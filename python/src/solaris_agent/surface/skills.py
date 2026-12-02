"""In-memory Agent Skills selection, progressive disclosure, search, and canonical WatchStream diffing."""

import math
from typing import Any, Sequence

from ..definitions.skill import (
    DEFAULT_SKILL_CATALOG_BUDGET_TOKENS,
    is_valid_skill_prefix,
    match_any_skill_pattern,
    skill_canonical_descriptor,
)
from ..errors import ServiceError

DEFAULT_CATALOG_BUDGET_TOKENS = DEFAULT_SKILL_CATALOG_BUDGET_TOKENS
DEFAULT_SEARCH_SKILLS_LIMIT = 16
MAX_SEARCH_SKILLS_LIMIT = 50


def resolve_profile_allowed_skill_ids(
    profile: Any,
    server_skills: dict[str, Any],
) -> list[str]:
    """Compute sorted effective allowed skill IDs: ``(defaultSkills ∩ catalog) ∪ { s.id ∈ catalog | matchesAny(allowedSkills) }``."""
    knowledge = getattr(profile, "knowledge", None)
    if not isinstance(knowledge, dict) or not server_skills:
        return []
    matched: set[str] = set()
    for sid in knowledge.get("defaultSkills") or ():
        if sid in server_skills:
            matched.add(sid)
    patterns = knowledge.get("allowedSkills") or ()
    if patterns:
        for sid in server_skills:
            if match_any_skill_pattern(sid, patterns):
                matched.add(sid)
    return sorted(matched)


def resolve_profile_default_skill_ids(
    profile: Any,
    server_skills: dict[str, Any],
) -> list[str]:
    """Compute effective default skill IDs in declaration order: ``[id ∈ defaultSkills | id ∈ catalog]``."""
    knowledge = getattr(profile, "knowledge", None)
    if not isinstance(knowledge, dict) or not server_skills:
        return []
    seen: set[str] = set()
    out: list[str] = []
    for sid in knowledge.get("defaultSkills") or ():
        if sid in server_skills and sid not in seen:
            seen.add(sid)
            out.append(sid)
    return out


def load_active_skills(
    loaded_skill_ids: Sequence[str],
    *,
    profile: Any,
    surface: Any,
) -> list[dict[str, str]]:
    """Render Layer 3 Prefix skills from ``activeBinding['loadedSkills']`` filtered by ``catalog ∩ effectiveAllowed``."""
    if not loaded_skill_ids or profile is None or surface is None:
        return []
    server_skills = getattr(surface, "skills", None)
    if not isinstance(server_skills, dict) or not server_skills:
        return []
    allowed_set = set(resolve_profile_allowed_skill_ids(profile, server_skills))
    if not allowed_set:
        return []
    seen: set[str] = set()
    out: list[dict[str, str]] = []
    for sid in loaded_skill_ids:
        if not isinstance(sid, str) or sid in seen:
            continue
        seen.add(sid)
        if sid in allowed_set and sid in server_skills:
            out.append({"id": sid, "content": server_skills[sid].body})
    return out


def resolve_skill_disclosure(
    *,
    profile: Any,
    loaded_skill_ids: Sequence[str],
    surface: Any,
) -> dict[str, Any]:
    """Deterministic non-silent two-stage progressive disclosure over ``onDemandEntries = profileAllowed \\ loadedSkills``."""
    empty = {
        "mode": "none",
        "catalog_text": None,
        "mount_load_skill": False,
        "mount_search_skills": False,
        "on_demand_ids": (),
    }
    if profile is None or surface is None:
        return empty
    server_skills = getattr(surface, "skills", None)
    knowledge = getattr(profile, "knowledge", None)
    if not isinstance(server_skills, dict) or not isinstance(knowledge, dict) or not server_skills:
        return empty

    loaded_set = {s for s in loaded_skill_ids if isinstance(s, str)}
    allowed_ids = resolve_profile_allowed_skill_ids(profile, server_skills)
    on_demand_ids = tuple(
        sorted(sid for sid in allowed_ids if sid not in loaded_set and sid in server_skills)
    )
    if not on_demand_ids:
        return empty

    inline_lines = ["<available_skills>"]
    for sid in on_demand_ids:
        sdef = server_skills[sid]
        when = sdef.when_to_use
        if isinstance(when, str) and when:
            inline_lines.append(f"- {sid}: {sdef.description} (when: {when})")
        else:
            inline_lines.append(f"- {sid}: {sdef.description}")
    inline_lines.append("</available_skills>")
    inline_text = "\n".join(inline_lines)

    disclosure = knowledge.get("disclosure", "auto")
    budget_tokens = (
        knowledge["catalogBudgetTokens"]
        if "catalogBudgetTokens" in knowledge
        else DEFAULT_CATALOG_BUDGET_TOKENS
    )
    est_tokens = math.ceil(len(inline_text.encode("utf-8")) / 3)

    use_inline = (
        disclosure == "inline"
        or (disclosure == "auto" and (budget_tokens is None or est_tokens <= budget_tokens))
    )
    if use_inline:
        return {
            "mode": "inline",
            "catalog_text": inline_text,
            "mount_load_skill": True,
            "mount_search_skills": False,
            "on_demand_ids": on_demand_ids,
        }

    # Non-silent search mode: top-level '/' namespace counts ("(root)" for flat IDs)
    ns_counts: dict[str, int] = {}
    for sid in on_demand_ids:
        ns = f"{sid.split('/', 1)[0]}/*" if "/" in sid else "(root)"
        ns_counts[ns] = ns_counts.get(ns, 0) + 1
    ns_summary = ", ".join(f"{ns} ({ns_counts[ns]})" for ns in sorted(ns_counts))
    search_text = (
        f'<available_skills mode="search" total="{len(on_demand_ids)}">\n'
        f"Namespaces: {ns_summary}\n"
        "Use `search_skills({ query, prefix?, limit? })` to discover relevant skills "
        "and `load_skill({ id })` to read one.\n"
        "</available_skills>"
    )
    return {
        "mode": "search",
        "catalog_text": search_text,
        "mount_load_skill": True,
        "mount_search_skills": True,
        "on_demand_ids": on_demand_ids,
    }


def search_surface_skills(
    *,
    profile: Any,
    loaded_skill_ids: Sequence[str],
    surface: Any,
    query: Any,
    prefix: Any = None,
    limit: Any = DEFAULT_SEARCH_SKILLS_LIMIT,
) -> dict[str, Any]:
    """Search ``onDemandEntries`` in the live/pinned ``HostSurfaceSnapshot`` with query, prefix, and clamped limit."""
    if not isinstance(query, str) or not query.strip():
        raise ServiceError("invalid-arguments", 400, {"field": "query"})
    if prefix is not None and not is_valid_skill_prefix(prefix):
        raise ServiceError("invalid-arguments", 400, {"field": "prefix"})
    if type(limit) is not int or limit < 1:
        raise ServiceError("invalid-arguments", 400, {"field": "limit"})

    eff_limit = min(limit, MAX_SEARCH_SKILLS_LIMIT)
    clean_query = query.strip()

    disc = resolve_skill_disclosure(
        profile=profile,
        loaded_skill_ids=loaded_skill_ids,
        surface=surface,
    )
    on_demand_ids: tuple[str, ...] = disc["on_demand_ids"]
    server_skills = getattr(surface, "skills", None) or {}

    candidates: list[tuple[str, Any]] = []
    for sid in on_demand_ids:
        if prefix is not None and not sid.startswith(prefix):
            continue
        sdef = server_skills.get(sid)
        if sdef is not None:
            candidates.append((sid, sdef))

    scored: list[tuple[int, str, Any]] = []
    if clean_query == "*":
        for sid, sdef in candidates:
            scored.append((1, sid, sdef))
    else:
        q_lower = clean_query.lower()
        tokens = [t for t in q_lower.split() if t]
        for sid, sdef in candidates:
            eff_name = sdef.name if sdef.name is not None else sid.rsplit("/", 1)[-1]
            id_low = sid.lower()
            name_low = eff_name.lower()
            desc_low = sdef.description.lower()
            when_low = (sdef.when_to_use or "").lower()
            compat_low = (sdef.compatibility or "").lower()
            meta_low = " ".join(f"{k} {v}" for k, v in (sdef.metadata or {}).items()).lower()
            hay = f"{id_low} {name_low} {desc_low} {when_low} {compat_low} {meta_low}"
            score = 0
            for tok in tokens:
                if tok in id_low or tok in name_low:
                    score += 3
                elif tok in desc_low or tok in when_low:
                    score += 2
                elif tok in hay:
                    score += 1
            if score > 0:
                scored.append((score, sid, sdef))

    scored.sort(key=lambda item: (-item[0], item[1]))
    matches: list[dict[str, Any]] = []
    for _sc, sid, sdef in scored[:eff_limit]:
        item: dict[str, Any] = {
            "id": sid,
            "name": sdef.name if sdef.name is not None else sid.rsplit("/", 1)[-1],
            "description": sdef.description,
        }
        if sdef.when_to_use:
            item["whenToUse"] = sdef.when_to_use
        matches.append(item)

    result: dict[str, Any] = {
        "query": clean_query,
        "totalMatched": len(scored),
        "matches": matches,
    }
    if prefix is not None:
        result["prefix"] = prefix
    return result


def diff_skills_changed_event(
    *,
    conversation_id: str,
    generation: int,
    old_profile: Any,
    old_surface: Any,
    new_profile: Any,
    new_surface: Any,
) -> dict[str, Any] | None:
    """Compute the canonical ``skills_changed`` WatchStream event for one conversation, or ``None`` if unchanged."""
    old_allowed = resolve_profile_allowed_skill_ids(old_profile, old_surface.skills)
    new_allowed = resolve_profile_allowed_skill_ids(new_profile, new_surface.skills)

    before_map = {
        sid: skill_canonical_descriptor(
            old_surface.skills[sid],
            old_surface.skill_digests[sid][0],
            old_surface.skill_digests[sid][1],
        )
        for sid in old_allowed
        if sid in old_surface.skills
    }
    after_map = {
        sid: skill_canonical_descriptor(
            new_surface.skills[sid],
            new_surface.skill_digests[sid][0],
            new_surface.skill_digests[sid][1],
        )
        for sid in new_allowed
        if sid in new_surface.skills
    }

    added = sorted(sid for sid in after_map if sid not in before_map)
    removed = sorted(sid for sid in before_map if sid not in after_map)
    updated = sorted(
        sid for sid in after_map if sid in before_map and after_map[sid] != before_map[sid]
    )
    if not (added or removed or updated):
        return None
    return {
        "type": "skills_changed",
        "conversationId": conversation_id,
        "generation": generation,
        "addedSkills": added,
        "removedSkills": removed,
        "updatedSkills": updated,
    }
