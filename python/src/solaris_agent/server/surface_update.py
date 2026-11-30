"""Atomic AgentServer.update_surface orchestration, tool lease draining, and two-phase skill refresh."""

import asyncio
from contextlib import AsyncExitStack
from dataclasses import replace
from pathlib import Path
from typing import Any, Callable

from ..definitions.profile import ProfileDefinition
from ..definitions.tool import DEFAULT_TOOL_GROUP, ToolDefinition, tool_fingerprint
from ..errors import ServiceError
from ..records import binding as binding_rec
from ..records.conversation import (
    CONVERSATION_PREFIX,
    SESSION_META_KEY,
    load_session_overrides,
    parse_pending_directive_key,
)
from ..surface.skills import (
    LoadedSkillSnapshot,
    commit_staged_skill_snapshot,
    scan_skill_snapshot,
    stage_skill_snapshot,
)
from ..surface.snapshot import (
    IN_COMMIT_LOCK_SESSIONS,
    HostSurfaceSnapshot,
    build_surface_snapshot,
    retired_tool_definitions,
    surface_callables_equal,
    surface_descriptors_equal,
)
from ..surface.tool_pool import diff_tools_changed_event, resolve_conversation_tool_states
from ..util.time import now

_UNSET = object()


class ToolLeaseTracker:
    """Tracks active tool executions so ``update_surface().retired`` drains cleanly after swap."""

    def __init__(self) -> None:
        self._active: dict[tuple[Any, ...], int] = {}
        self._waiters: list[tuple[set[tuple[Any, ...]], asyncio.Future[None]]] = []

    @staticmethod
    def lease_key(tdef: ToolDefinition) -> tuple[Any, ...]:
        return (
            tdef.name,
            tdef.group or DEFAULT_TOOL_GROUP,
            id(tdef.execute),
            id(tdef.parse),
            id(tdef.to_model),
            id(tdef.to_model_parts),
            tdef.approval_policy if isinstance(tdef.approval_policy, str) else id(tdef.approval_policy),
            tool_fingerprint(tdef),
        )

    def acquire(self, tdef: ToolDefinition) -> Callable[[], None]:
        tid = self.lease_key(tdef)
        self._active[tid] = self._active.get(tid, 0) + 1
        released = False

        def _release() -> None:
            nonlocal released
            if released:
                return
            released = True
            cur = self._active.get(tid, 0) - 1
            if cur <= 0:
                self._active.pop(tid, None)
            else:
                self._active[tid] = cur
            self._check_waiters()

        return _release

    def _check_waiters(self) -> None:
        if not self._waiters:
            return
        remaining: list[tuple[set[tuple[Any, ...]], asyncio.Future[None]]] = []
        for ids, fut in self._waiters:
            if fut.done():
                continue
            if all(self._active.get(tid, 0) == 0 for tid in ids):
                fut.set_result(None)
            else:
                remaining.append((ids, fut))
        self._waiters = remaining

    def create_retired_future(self, retired_defs: list[ToolDefinition]) -> asyncio.Future[None]:
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[None] = loop.create_future()
        ids = {self.lease_key(t) for t in retired_defs}
        if not ids or all(self._active.get(tid, 0) == 0 for tid in ids):
            fut.set_result(None)
        else:
            self._waiters.append((ids, fut))
        return fut


def validate_open_sessions_referential_integrity(
    old: HostSurfaceSnapshot,
    candidate: HostSurfaceSnapshot,
    open_sessions: list[tuple[str, Any]],
) -> None:
    """Full-branch referential check across ALL open sessions' branches, pending spawns, and queued directives."""
    old_models = {
        f"{pid}/{m['id']}"
        for pid, prov in old.providers.items()
        for m in prov["models"]
    }
    candidate_models = {
        f"{pid}/{m['id']}"
        for pid, prov in candidate.providers.items()
        for m in prov["models"]
    }

    def _model_allowed_in_profile(prof: ProfileDefinition, mkey: str) -> bool:
        allowed = prof.models.get("allowed")
        if allowed is not None:
            return mkey in allowed
        return mkey == prof.models["default"]

    for sid, sess in open_sessions:
        used_profiles: set[str] = set()
        used_profile_models: set[tuple[str, str]] = set()
        conv_profiles: dict[str, set[str]] = {}

        journal = sess.journal
        all_keys = set(journal.records.keys())
        if hasattr(journal, "_versions") and isinstance(journal._versions, dict):
            all_keys.update(journal._versions.keys())

        for key in all_keys:
            if key == SESSION_META_KEY:
                for _seq, val in journal.versions(key):
                    if isinstance(val, dict) and isinstance(val.get("rootProfileId"), str) and val["rootProfileId"]:
                        used_profiles.add(val["rootProfileId"])
            elif key.startswith(CONVERSATION_PREFIX):
                for _seq, val in journal.versions(key):
                    if not isinstance(val, dict):
                        continue
                    cid = val.get("conversationId")
                    pid = val.get("profileKey")
                    if isinstance(pid, str) and pid:
                        used_profiles.add(pid)
                        if isinstance(cid, str) and cid:
                            conv_profiles.setdefault(cid, set()).add(pid)
                    binding = val.get("activeBinding")
                    if isinstance(binding, dict):
                        mkey = binding.get("model")
                        if isinstance(mkey, str) and mkey and isinstance(pid, str) and pid:
                            used_profile_models.add((pid, mkey))

        for _cid, target_pid in getattr(sess, "_pending_spawn_profiles", {}).items():
            if isinstance(target_pid, str) and target_pid:
                used_profiles.add(target_pid)
        for _cid, (target_pid, target_model) in getattr(sess, "_pending_spawn_models", {}).items():
            if isinstance(target_pid, str) and target_pid and isinstance(target_model, str) and target_model:
                used_profile_models.add((target_pid, target_model))

        for key in all_keys:
            parsed_pd = parse_pending_directive_key(key)
            if parsed_pd is None:
                continue
            cid, _req_id = parsed_pd
            live_pd = journal.records.get(key)
            if not isinstance(live_pd, dict) or live_pd.get("status") != "queued":
                continue
            pd_models: list[str] = []
            next_b = live_pd.get("nextBinding")
            if isinstance(next_b, dict) and isinstance(next_b.get("model"), str):
                pd_models.append(next_b["model"])
            for beh in live_pd.get("behaviors") or ():
                if isinstance(beh, dict) and beh.get("type") == "model" and isinstance(beh.get("model"), str):
                    pd_models.append(beh["model"])
            if pd_models:
                live_conv = journal.records.get(f"{CONVERSATION_PREFIX}{cid}")
                pids = set(conv_profiles.get(cid, ()))
                if isinstance(live_conv, dict) and isinstance(live_conv.get("profileKey"), str):
                    pids.add(live_conv["profileKey"])
                for mkey in pd_models:
                    if not pids:
                        if mkey in old_models and mkey not in candidate_models:
                            raise ServiceError("model-in-use", 409, {"sessionId": sid, "model": mkey})
                    else:
                        for pid in pids:
                            used_profile_models.add((pid, mkey))

        for pid in sorted(used_profiles):
            if pid in old.profiles and pid not in candidate.profiles:
                raise ServiceError("surface-in-use", 409, {"sessionId": sid, "profileId": pid})

        for pid, mkey in sorted(used_profile_models):
            if mkey in old_models and mkey not in candidate_models:
                raise ServiceError("model-in-use", 409, {"sessionId": sid, "profileId": pid, "model": mkey})
            old_prof = old.profiles.get(pid)
            new_prof = candidate.profiles.get(pid)
            if old_prof is not None and new_prof is None:
                raise ServiceError("surface-in-use", 409, {"sessionId": sid, "profileId": pid})
            if old_prof is not None and new_prof is not None:
                if _model_allowed_in_profile(old_prof, mkey) and not _model_allowed_in_profile(new_prof, mkey):
                    raise ServiceError("model-in-use", 409, {"sessionId": sid, "profileId": pid, "model": mkey})


async def execute_update_surface(
    server: Any,
    patch: dict[str, Any] | None = None,
    *,
    providers: Any = _UNSET,
    profiles: Any = _UNSET,
    default_profile_id: Any = _UNSET,
    registered_tools: Any = _UNSET,
    tool_groups: Any = _UNSET,
    workspace_instructions: Any = _UNSET,
    refresh_open_session_skills: bool | None = None,
) -> dict[str, Any]:
    """Single atomic hot-update entry with deterministic lock order, reentrancy guard, and two-phase skill refresh."""
    if IN_COMMIT_LOCK_SESSIONS.get():
        raise ServiceError("reentrant-surface-update", 409)
    server._ensure_open()

    if patch is not None:
        if not isinstance(patch, dict):
            raise ServiceError("invalid-configuration", 400, {"field": "patch"})
        allowed_keys = {
            "providers",
            "profiles",
            "defaultProfileId", "default_profile_id",
            "registeredTools", "registered_tools",
            "toolGroups", "tool_groups",
            "workspaceInstructions", "workspace_instructions",
            "refreshOpenSessionSkills", "refresh_open_session_skills",
        }
        extra = set(patch) - allowed_keys
        if extra:
            raise ServiceError("invalid-configuration", 400, {"unknownFields": sorted(extra)})
        for camel, snake in (
            ("defaultProfileId", "default_profile_id"),
            ("registeredTools", "registered_tools"),
            ("toolGroups", "tool_groups"),
            ("workspaceInstructions", "workspace_instructions"),
            ("refreshOpenSessionSkills", "refresh_open_session_skills"),
        ):
            if camel in patch and snake in patch:
                raise ServiceError("invalid-configuration", 400, {"field": camel})

        if providers is _UNSET and "providers" in patch:
            providers = patch["providers"]
        if profiles is _UNSET and "profiles" in patch:
            profiles = patch["profiles"]
        if default_profile_id is _UNSET:
            if "defaultProfileId" in patch:
                default_profile_id = patch["defaultProfileId"]
            elif "default_profile_id" in patch:
                default_profile_id = patch["default_profile_id"]
        if registered_tools is _UNSET:
            if "registeredTools" in patch:
                registered_tools = patch["registeredTools"]
            elif "registered_tools" in patch:
                registered_tools = patch["registered_tools"]
        if tool_groups is _UNSET:
            if "toolGroups" in patch:
                tool_groups = patch["toolGroups"]
            elif "tool_groups" in patch:
                tool_groups = patch["tool_groups"]
        if workspace_instructions is _UNSET:
            if "workspaceInstructions" in patch:
                workspace_instructions = patch["workspaceInstructions"]
            elif "workspace_instructions" in patch:
                workspace_instructions = patch["workspace_instructions"]
        if refresh_open_session_skills is None:
            if "refreshOpenSessionSkills" in patch:
                refresh_open_session_skills = patch["refreshOpenSessionSkills"]
            elif "refresh_open_session_skills" in patch:
                refresh_open_session_skills = patch["refresh_open_session_skills"]

    do_refresh_skills = False if refresh_open_session_skills is None else refresh_open_session_skills
    if type(do_refresh_skills) is not bool:
        raise ServiceError("invalid-configuration", 400, {"field": "refreshOpenSessionSkills"})

    async with server._update_lock:
        server._ensure_open()
        open_list = sorted(
            ((sid, sess) for sid, sess in server._open_sessions.items() if not sess._closed),
            key=lambda item: item[0],
        )
        async with AsyncExitStack() as stack:
            for _sid, sess in open_list:
                await stack.enter_async_context(sess._commit_lock)
            active_sessions = [(sid, sess) for sid, sess in open_list if not sess._closed]

            old = server._surface
            next_providers = list(old.providers.values()) if providers is _UNSET else providers
            next_profiles = list(old.profiles.values()) if profiles is _UNSET else profiles
            next_default_pid = old.default_profile_id if default_profile_id is _UNSET else default_profile_id
            next_static_tools = (
                list(old.static_core_tools.values())
                if registered_tools is _UNSET
                else registered_tools
            )
            next_ws_inst = (
                old.workspace_instructions
                if workspace_instructions is _UNSET
                else workspace_instructions
            )

            candidate = build_surface_snapshot(
                generation=old.generation + 1,
                providers=next_providers,
                profiles=next_profiles,
                default_profile_id=next_default_pid,
                startup_mcp_tools=old.startup_mcp_tools,
                registered_tools=next_static_tools,
                existing_tool_groups=old.tool_groups,
                tool_groups_patch=None if tool_groups is _UNSET else tool_groups,
                workspace_instructions=next_ws_inst,
                allow_group_deletion=True,
            )

            validate_open_sessions_referential_integrity(old, candidate, active_sessions)

            descriptors_eq = surface_descriptors_equal(old, candidate)
            callables_eq = surface_callables_equal(old, candidate) if descriptors_eq else False

            staged_skills: list[tuple[str, Any, Path]] = []
            new_skill_snap: LoadedSkillSnapshot | None = None
            if do_refresh_skills:
                try:
                    new_skill_snap = scan_skill_snapshot(candidate.profiles.values(), strict=True)
                    for sid, sess in active_sessions:
                        if sess.skills_path is not None:
                            tmp_path = stage_skill_snapshot(sess.skills_path, new_skill_snap)
                            staged_skills.append((sid, sess, tmp_path))
                except Exception:
                    for _sid, _sess, tmp_path in staged_skills:
                        try:
                            tmp_path.unlink(missing_ok=True)
                        except OSError:
                            pass
                    raise

            def _commit_staged_skills() -> dict[str, str]:
                failures: dict[str, str] = {}
                assert new_skill_snap is not None
                for sid, sess, tmp_path in staged_skills:
                    try:
                        assert sess.skills_path is not None
                        commit_staged_skill_snapshot(tmp_path, sess.skills_path)
                        sess.skill_snapshot = new_skill_snap
                    except OSError as exc:
                        try:
                            tmp_path.unlink(missing_ok=True)
                        except OSError:
                            pass
                        failures[sid] = str(exc)
                return failures

            if descriptors_eq and callables_eq:
                resolved_fut = server._create_retired_future([])
                result: dict[str, Any] = {
                    "generation": old.generation,
                    "changed": False,
                    "retired": resolved_fut,
                }
                if do_refresh_skills:
                    skill_failures = _commit_staged_skills()
                    result["skillsRefreshed"] = True
                    if skill_failures:
                        result["skillRefreshFailures"] = skill_failures
                return result

            if descriptors_eq and not callables_eq:
                final_snap = replace(candidate, generation=old.generation)
                retired_fut = server._create_retired_future(retired_tool_definitions(old, final_snap))
                server._surface = final_snap
                result = {
                    "generation": old.generation,
                    "changed": False,
                    "retired": retired_fut,
                }
                if do_refresh_skills:
                    skill_failures = _commit_staged_skills()
                    result["skillsRefreshed"] = True
                    if skill_failures:
                        result["skillRefreshFailures"] = skill_failures
                return result

            pre_session_info: dict[str, tuple[bool, str]] = {}
            pre_conv_states: dict[tuple[str, str], dict[str, Any]] = {}
            for sid, sess in active_sessions:
                impl = sess.implementation_info()
                pre_session_info[sid] = (bool(impl["compatible"]), str(impl["availableHash"]))
                sess_ov = load_session_overrides(sess.journal.records)
                mem_ov = sess._memory_overrides
                for key, val in sess.journal.records.items():
                    if not key.startswith(CONVERSATION_PREFIX) or not isinstance(val, dict):
                        continue
                    if val.get("lifecycle") == "closed":
                        continue
                    prof = old.profiles.get(val["profileKey"])
                    if prof is None:
                        continue
                    cid = val["conversationId"]
                    pre_conv_states[(sid, cid)] = resolve_conversation_tool_states(
                        surface=old,
                        profile=prof,
                        conv_record=val,
                        memory_overrides=mem_ov,
                        session_overrides=sess_ov,
                        journal=None,
                    )

            retired_fut = server._create_retired_future(retired_tool_definitions(old, candidate))
            server._surface = candidate

            skill_failures_c: dict[str, str] = {}
            if do_refresh_skills:
                skill_failures_c = _commit_staged_skills()

            binding_failures: dict[str, str] = {}
            stamp = now()
            for sid, sess in active_sessions:
                was_compat, old_hash = pre_session_info[sid]
                if was_compat:
                    new_impl = sess.implementation_info()
                    new_hash = str(new_impl["availableHash"])
                    if new_hash != old_hash:
                        try:
                            sess.journal.append([
                                {"id": binding_rec.BINDING_KEY, "value": binding_rec.record(new_hash, stamp)}
                            ])
                        except Exception as exc:
                            binding_failures[sid] = str(exc)

                sess_ov = load_session_overrides(sess.journal.records)
                mem_ov = sess._memory_overrides
                for key, val in sess.journal.records.items():
                    if not key.startswith(CONVERSATION_PREFIX) or not isinstance(val, dict):
                        continue
                    if val.get("lifecycle") == "closed":
                        continue
                    cid = val["conversationId"]
                    before_st = pre_conv_states.get((sid, cid))
                    prof = candidate.profiles.get(val["profileKey"])
                    if before_st is None or prof is None:
                        continue
                    after_st = resolve_conversation_tool_states(
                        surface=candidate,
                        profile=prof,
                        conv_record=val,
                        memory_overrides=mem_ov,
                        session_overrides=sess_ov,
                        journal=None,
                    )
                    ev = diff_tools_changed_event(
                        conversation_id=cid,
                        generation=candidate.generation,
                        overrides_rev=sess.overrides_rev,
                        before=before_st,
                        after=after_st,
                    )
                    if ev is not None:
                        sess.emit_watch(ev)

            result = {
                "generation": candidate.generation,
                "changed": True,
                "retired": retired_fut,
            }
            if do_refresh_skills:
                result["skillsRefreshed"] = True
                if skill_failures_c:
                    result["skillRefreshFailures"] = skill_failures_c
            if binding_failures:
                result["bindingFailures"] = binding_failures
            return result
