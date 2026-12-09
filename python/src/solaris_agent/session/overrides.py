"""Session-level 3-layer tool overrides (memory > session > server) and conversation list_tools projection."""

from typing import Any

from ..definitions.tool import tool_fingerprint
from ..errors import ServiceError
from ..records.conversation import (
    CONVERSATION_PREFIX,
    load_compaction_view,
    load_session_overrides,
    session_overrides_change,
)
from ..runtime.collaboration.inbox import load_queued_inbox
from ..runtime.context.tool_assembly import assemble_conversation_tools
from ..runtime.tools.evidence import has_own_persisted_artifacts, has_transferred_artifacts
from ..surface.snapshot import IN_COMMIT_LOCK_SESSIONS
from ..surface.tool_pool import (
    diff_tools_changed_event,
    resolve_conversation_tool_states,
    validate_overrides_patch,
)


def get_session_overrides(session: Any) -> dict[str, Any]:
    """Return current memory, session-journal, and merged effective overrides."""
    session._ensure_open()
    sess_ov = load_session_overrides(session._journal.records)
    mem_ov = session._memory_overrides
    eff_groups = {**(sess_ov.get("toolGroups") or {}), **(mem_ov.get("toolGroups") or {})}
    eff_tools = {**(sess_ov.get("tools") or {}), **(mem_ov.get("tools") or {})}
    return {
        "overridesRev": session._overrides_rev,
        "memory": {
            "toolGroups": dict(mem_ov.get("toolGroups") or {}),
            "tools": dict(mem_ov.get("tools") or {}),
        },
        "session": {
            "toolGroups": dict(sess_ov.get("toolGroups") or {}),
            "tools": dict(sess_ov.get("tools") or {}),
        },
        "effective": {
            "toolGroups": eff_groups,
            "tools": eff_tools,
        },
    }


async def set_session_overrides(
    session: Any,
    patch: dict[str, Any],
    options: dict[str, Any] | None = None,
    *,
    scope: str | None = None,
) -> dict[str, Any]:
    """Update Layer 3 (`scope='memory'`, default) or Layer 2 (`scope='session'`) tool overrides."""
    session._ensure_open()
    eff_scope = scope
    if options is not None:
        if not isinstance(options, dict):
            raise ServiceError("invalid-override", 400, {"field": "options"})
        extra = set(options) - {"scope"}
        if extra:
            raise ServiceError("invalid-override", 400, {"unknownFields": sorted(extra)})
        if eff_scope is None and "scope" in options:
            eff_scope = options["scope"]
    if eff_scope is None:
        eff_scope = "memory"
    if eff_scope not in ("memory", "session"):
        raise ServiceError("invalid-override", 400, {"field": "scope", "scope": eff_scope})

    group_patch, tool_patch = validate_overrides_patch(patch)

    if IN_COMMIT_LOCK_SESSIONS.get():
        raise ServiceError("reentrant-surface-update", 409)

    def _apply() -> dict[str, Any]:
        surf = session._surface
        before_sess_ov = load_session_overrides(session._journal.records)
        before_mem_ov = session._memory_overrides
        wants_tools_watch = session.has_watch_subscribers_for("tools_changed")
        before_states: dict[str, dict[str, Any]] = {}
        if wants_tools_watch:
            for key in session._journal.iter_keys_with_prefix(CONVERSATION_PREFIX):
                val = session._journal.records.get(key)
                if not isinstance(val, dict):
                    continue
                if val.get("lifecycle") == "closed":
                    continue
                prof = surf.profiles.get(val["profileKey"])
                if prof is None:
                    continue
                cid = val["conversationId"]
                before_states[cid] = resolve_conversation_tool_states(
                    surface=surf,
                    profile=prof,
                    conv_record=val,
                    memory_overrides=before_mem_ov,
                    session_overrides=before_sess_ov,
                    journal=None,
                )

        if eff_scope == "memory":
            mg = dict(session._memory_overrides.get("toolGroups") or {})
            mt = dict(session._memory_overrides.get("tools") or {})
            for gid, st in group_patch.items():
                if st == "inherit":
                    mg.pop(gid, None)
                else:
                    mg[gid] = st
            for tname, st in tool_patch.items():
                if st == "inherit":
                    mt.pop(tname, None)
                else:
                    mt[tname] = st
            session._memory_overrides = {"toolGroups": mg, "tools": mt}
            after_sess_ov = before_sess_ov
        else:
            sg = dict(before_sess_ov.get("toolGroups") or {})
            st_map = dict(before_sess_ov.get("tools") or {})
            for gid, st in group_patch.items():
                if st == "inherit":
                    sg.pop(gid, None)
                else:
                    sg[gid] = st
            for tname, st in tool_patch.items():
                if st == "inherit":
                    st_map.pop(tname, None)
                else:
                    st_map[tname] = st
            after_sess_ov = {"toolGroups": sg, "tools": st_map}
            session.commit_changes([session_overrides_change(after_sess_ov)])

        session._overrides_rev += 1
        after_mem_ov = session._memory_overrides

        if wants_tools_watch:
            for key in session._journal.iter_keys_with_prefix(CONVERSATION_PREFIX):
                val = session._journal.records.get(key)
                if not isinstance(val, dict):
                    continue
                if val.get("lifecycle") == "closed":
                    continue
                cid = val["conversationId"]
                before_st = before_states.get(cid)
                prof = surf.profiles.get(val["profileKey"])
                if before_st is None or prof is None:
                    continue
                after_st = resolve_conversation_tool_states(
                    surface=surf,
                    profile=prof,
                    conv_record=val,
                    memory_overrides=after_mem_ov,
                    session_overrides=after_sess_ov,
                    journal=None,
                )
                ev = diff_tools_changed_event(
                    conversation_id=cid,
                    generation=surf.generation,
                    overrides_rev=session._overrides_rev,
                    before=before_st,
                    after=after_st,
                )
                if ev is not None:
                    session.emit_watch(ev)

        return get_session_overrides(session)

    return await session.run_with_commit_lock(_apply)


def list_session_tools(
    session: Any,
    conversation_id: str | None = None,
    filter: dict[str, Any] | None = None,
    *,
    owner: str | None = None,
    kind: str | None = None,
    group: str | None = None,
) -> list[dict[str, Any]]:
    """Enumerate mounted system tools and all registered tools with 6-state resolution for ``conversation_id``."""
    session._ensure_open()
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

    if owner is not None and owner not in ("system", "registered"):
        raise ServiceError("invalid-input", 400, {"field": "owner", "owner": owner})

    cid = conversation_id or session.conversations.foreground().id
    conv = session.get_conversation(cid)
    if conv is None:
        raise ServiceError("conversation-not-found", 404, {"conversationId": cid})
    profile = session.get_profile(conv["profileKey"])
    surf = session._surface
    sess_ov = load_session_overrides(session._journal.records)
    mem_ov = session._memory_overrides
    comp_view = load_compaction_view(session._journal.records, cid)
    has_compaction_view = bool(
        isinstance(comp_view, dict)
        and any(e.get("kind") == "compact" for e in comp_view.get("entries") or ())
    )
    has_inbox_artifacts = has_transferred_artifacts(session._journal.records, cid) or any(
        bool(m.get("artifactRefs"))
        for m in load_queued_inbox(session._journal.records, cid)
    )
    has_own_artifacts = has_own_persisted_artifacts(session._journal.records, cid)
    has_active_bg = session.background_tasks.has_active_for_conversation(cid)

    assembled = assemble_conversation_tools(
        profile=profile,
        conv_record=conv,
        surface=surf,
        memory_overrides=mem_ov,
        session_overrides=sess_ov,
        journal=session._journal,
        has_compaction_view=has_compaction_view,
        has_inbox_artifacts=has_inbox_artifacts,
        has_own_persisted_artifacts=has_own_artifacts,
        has_active_background_tasks=has_active_bg,
    )

    out: list[dict[str, Any]] = []
    if owner in (None, "system"):
        for sys_def in assembled["builtin_tools"]:
            if kind is not None and kind != "system":
                continue
            if group is not None and group != "system":
                continue
            out.append({
                "name": sys_def.name,
                "owner": "system",
                "kind": "system",
                "group": "system",
                "delivery": "eager",
                "status": "active",
                "overrideScope": "none",
                "admitted": False,
                "description": sys_def.description,
                "fingerprint": tool_fingerprint(sys_def),
            })

    if owner in (None, "registered"):
        for entry in assembled["registered_entries"]:
            if kind is not None and entry["kind"] != kind:
                continue
            if group is not None and entry["group"] != group:
                continue
            out.append(entry)

    return out
