"""Atomic AgentServer.update_surface orchestration, tool lease draining, and WatchStream diffing."""

import asyncio
from contextlib import AsyncExitStack
from dataclasses import replace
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
from ..surface.binding_fallback import (
    DEFAULT_BINDING_FALLBACK,
    BindingFallbackPolicy,
    project_model_defaults,
    raise_for_binding_fallback_failure,
    resolve_binding_with_fallback,
)
from ..surface.implementation import _apply_pd_binding_delta
from ..surface.skills import diff_skills_changed_event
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
    *,
    binding_fallback: BindingFallbackPolicy = DEFAULT_BINDING_FALLBACK,
) -> None:
    """Active-branch, queued pending-directive, and pending-spawn zero-pread referential check.

    Allows retiring profiles/models/presets referenced ONLY on historical frozen branches
    (those frozen branches are validated lazily at ``rewind()`` time).
    In-flight ``pending_spawn`` reservations NEVER invoke ``binding_fallback`` and ALWAYS fail
    closed with ``409 model-in-use`` / ``409 effort-in-use`` when shrunk.
    """
    old_model_efforts: dict[str, list[str]] = {
        f"{pid}/{m['id']}": list(m.get("reasoningEfforts") or ())
        for pid, prov in old.providers.items()
        for m in prov["models"]
    }
    candidate_model_efforts: dict[str, list[str]] = {
        f"{pid}/{m['id']}": list(m.get("reasoningEfforts") or ())
        for pid, prov in candidate.providers.items()
        for m in prov["models"]
    }
    old_models = set(old_model_efforts)
    candidate_models = set(candidate_model_efforts)

    def _model_allowed_in_profile(prof: ProfileDefinition, mkey: str) -> bool:
        allowed = prof.models.get("allowed")
        if allowed is not None:
            return mkey in allowed
        return mkey == prof.models["default"]

    def _allowed_models_of(prof: ProfileDefinition) -> set[str]:
        allowed = prof.models.get("allowed")
        if allowed is not None:
            return set(allowed)
        return {prof.models["default"]}

    # Fast O(1) check: if no profile, provider model, model reasoningEfforts, allowed-model set,
    # instruction preset, or settle preset was removed/narrowed, no open session can fail.
    surface_shrunk = bool(set(old.profiles) - set(candidate.profiles)) or bool(old_models - candidate_models)
    if not surface_shrunk:
        for mkey, old_effs in old_model_efforts.items():
            if mkey in candidate_model_efforts:
                if not set(old_effs).issubset(set(candidate_model_efforts[mkey])):
                    surface_shrunk = True
                    break
    if not surface_shrunk:
        for pid, old_prof in old.profiles.items():
            new_prof = candidate.profiles[pid]
            if not _allowed_models_of(old_prof).issubset(_allowed_models_of(new_prof)):
                surface_shrunk = True
                break
            old_ip = set((old_prof.instruction_presets or {}).keys())
            new_ip = set((new_prof.instruction_presets or {}).keys())
            if not old_ip.issubset(new_ip):
                surface_shrunk = True
                break
            old_sp = set(((old_prof.completion or {}).get("settlePresets") or {}).keys())
            new_sp = set(((new_prof.completion or {}).get("settlePresets") or {}).keys())
            if not old_sp.issubset(new_sp):
                surface_shrunk = True
                break
    if not surface_shrunk:
        return

    candidate_defaults = project_model_defaults(candidate) if callable(binding_fallback) else None
    old_defaults = project_model_defaults(old) if callable(binding_fallback) else None

    def _should_reject_binding_failure(
        *,
        sid: str,
        cid: str,
        pid: str,
        old_binding: dict[str, Any],
        cand_res: dict[str, Any],
        old_phase: str,
    ) -> bool:
        if cand_res["ok"]:
            return False
        if cand_res.get("errorKind") == "invalid-fallback":
            return True
        if pid not in old.profiles:
            return False
        old_res = resolve_binding_with_fallback(
            surface=old,
            policy=binding_fallback,
            phase=old_phase,  # type: ignore[arg-type]
            session_id=sid,
            conversation_id=cid,
            profile_id=pid,
            current_binding=old_binding,
            live_defaults_cache=old_defaults,
        )
        if old_res["ok"]:
            return True
        if cand_res.get("reason") == "model-unavailable" and old_res.get("reason") == "effort-unsupported":
            return True
        return False

    for sid, sess in open_sessions:
        sess_old_phase = "open" if getattr(sess, "_cold_open_drifted", False) else "execution"
        used_profiles: set[str] = set()
        used_profile_inst_presets: set[tuple[str, str]] = set()
        used_profile_settle_presets: set[tuple[str, str]] = set()
        conv_profiles: dict[str, str] = {}
        conv_records: list[tuple[str, str, dict[str, Any]]] = []

        journal = sess._journal
        meta = journal.records.get(SESSION_META_KEY)
        if isinstance(meta, dict) and isinstance(meta.get("rootProfileId"), str) and meta["rootProfileId"]:
            used_profiles.add(meta["rootProfileId"])

        conv_keys = sorted(
            journal.iter_keys_with_prefix(CONVERSATION_PREFIX)
            if hasattr(journal, "iter_keys_with_prefix")
            else [k for k in journal.records if k.startswith(CONVERSATION_PREFIX)]
        )
        for key in conv_keys:
            val = journal.records.get(key)
            if not isinstance(val, dict):
                continue
            cid = val.get("conversationId") or key[len(CONVERSATION_PREFIX):]
            pid = val.get("profileKey")
            if isinstance(pid, str) and pid:
                used_profiles.add(pid)
                if isinstance(cid, str) and cid:
                    conv_profiles[cid] = pid
            binding = val.get("activeBinding")
            if isinstance(binding, dict) and isinstance(pid, str) and pid:
                conv_records.append((cid, pid, binding))
                ipreset = binding.get("instructionPreset")
                if isinstance(ipreset, str) and ipreset:
                    used_profile_inst_presets.add((pid, ipreset))
                spreset = binding.get("settlePreset")
                if isinstance(spreset, str) and spreset:
                    used_profile_settle_presets.add((pid, spreset))

        for _cid, target_pid in getattr(sess, "_pending_spawn_profiles", {}).items():
            if isinstance(target_pid, str) and target_pid:
                used_profiles.add(target_pid)

        queued_pd_keys = (
            journal.iter_queued_pending_directive_keys()
            if hasattr(journal, "iter_queued_pending_directive_keys")
            else [k for k in journal.records if parse_pending_directive_key(k) is not None]
        )
        queued_by_conv: dict[str, list[dict[str, Any]]] = {}
        for key in queued_pd_keys:
            parsed_pd = parse_pending_directive_key(key)
            if parsed_pd is None:
                continue
            cid, _req_id = parsed_pd
            live_pd = journal.records.get(key)
            if not isinstance(live_pd, dict) or live_pd.get("status") != "queued":
                continue
            queued_by_conv.setdefault(cid, []).append(live_pd)
            pid = conv_profiles.get(cid)
            if pid is None:
                live_conv = journal.records.get(f"{CONVERSATION_PREFIX}{cid}")
                if isinstance(live_conv, dict) and isinstance(live_conv.get("profileKey"), str):
                    pid = live_conv["profileKey"]
                    conv_profiles[cid] = pid
            if isinstance(pid, str) and pid:
                next_b = live_pd.get("nextBinding")
                if isinstance(next_b, dict):
                    if isinstance(next_b.get("instructionPreset"), str) and next_b["instructionPreset"]:
                        used_profile_inst_presets.add((pid, next_b["instructionPreset"]))
                    if isinstance(next_b.get("settlePreset"), str) and next_b["settlePreset"]:
                        used_profile_settle_presets.add((pid, next_b["settlePreset"]))
                for beh in live_pd.get("behaviors") or ():
                    if not isinstance(beh, dict):
                        continue
                    btype = beh.get("type")
                    if btype == "instructions" and isinstance(beh.get("preset"), str) and beh["preset"]:
                        used_profile_inst_presets.add((pid, beh["preset"]))
                    elif btype == "settlePolicy" and isinstance(beh.get("preset"), str) and beh["preset"]:
                        used_profile_settle_presets.add((pid, beh["preset"]))

        # 1. Profile, instructionPreset, and settlePreset removals ALWAYS fail with 409 surface-in-use.
        for pid in sorted(used_profiles):
            if pid in old.profiles and pid not in candidate.profiles:
                raise ServiceError("surface-in-use", 409, {"sessionId": sid, "profileId": pid})

        for pid, ipreset in sorted(used_profile_inst_presets):
            old_prof = old.profiles.get(pid)
            new_prof = candidate.profiles.get(pid)
            if old_prof is not None and new_prof is not None:
                if ipreset in (old_prof.instruction_presets or {}) and ipreset not in (
                    new_prof.instruction_presets or {}
                ):
                    raise ServiceError(
                        "surface-in-use",
                        409,
                        {"sessionId": sid, "profileId": pid, "instructionPreset": ipreset},
                    )

        for pid, spreset in sorted(used_profile_settle_presets):
            old_prof = old.profiles.get(pid)
            new_prof = candidate.profiles.get(pid)
            if old_prof is not None and new_prof is not None:
                old_sp = (old_prof.completion or {}).get("settlePresets") or {}
                new_sp = (new_prof.completion or {}).get("settlePresets") or {}
                if spreset in old_sp and spreset not in new_sp:
                    raise ServiceError(
                        "surface-in-use",
                        409,
                        {"sessionId": sid, "profileId": pid, "settlePreset": spreset},
                    )

        # 2. In-flight pending_spawn reservations NEVER invoke binding_fallback.
        pending_spawn_bindings = getattr(sess, "_pending_spawn_bindings", {})
        for spawn_cid, (target_pid, target_model, target_effort) in sorted(pending_spawn_bindings.items()):
            if target_pid in old.profiles and target_pid not in candidate.profiles:
                raise ServiceError("surface-in-use", 409, {"sessionId": sid, "profileId": target_pid})
            if target_model in old_models and target_model not in candidate_models:
                raise ServiceError(
                    "model-in-use",
                    409,
                    {
                        "sessionId": sid,
                        "conversationId": spawn_cid,
                        "profileId": target_pid,
                        "model": target_model,
                    },
                )
            old_prof = old.profiles.get(target_pid)
            new_prof = candidate.profiles.get(target_pid)
            if old_prof is not None and new_prof is not None:
                if _model_allowed_in_profile(old_prof, target_model) and not _model_allowed_in_profile(
                    new_prof, target_model
                ):
                    raise ServiceError(
                        "model-in-use",
                        409,
                        {
                            "sessionId": sid,
                            "conversationId": spawn_cid,
                            "profileId": target_pid,
                            "model": target_model,
                        },
                    )
            if isinstance(target_effort, str) and target_effort:
                cand_effs = candidate_model_efforts.get(target_model, [])
                if target_effort not in cand_effs:
                    raise ServiceError(
                        "effort-in-use",
                        409,
                        {
                            "sessionId": sid,
                            "conversationId": spawn_cid,
                            "profileId": target_pid,
                            "model": target_model,
                            "effort": target_effort,
                            "supportedEfforts": list(cand_effs),
                        },
                    )

        # 3. Persisted active-branch conversation bindings via unified resolve_binding_with_fallback.
        conv_resolved_binding: dict[str, dict[str, Any]] = {}
        conv_raw_binding: dict[str, dict[str, Any]] = {}
        for cid, pid, binding in conv_records:
            conv_raw_binding[cid] = dict(binding)
            if pid not in candidate.profiles:
                continue
            res = resolve_binding_with_fallback(
                surface=candidate,
                policy=binding_fallback,
                phase="surface_update",
                session_id=sid,
                conversation_id=cid,
                profile_id=pid,
                current_binding=binding,
                live_defaults_cache=candidate_defaults,
            )
            if not res["ok"]:
                if _should_reject_binding_failure(
                    sid=sid,
                    cid=cid,
                    pid=pid,
                    old_binding=binding,
                    cand_res=res,
                    old_phase=sess_old_phase,
                ):
                    raise_for_binding_fallback_failure(
                        res,
                        phase="surface_update",
                        session_id=sid,
                        conversation_id=cid,
                        profile_id=pid,
                    )
                conv_resolved_binding[cid] = dict(binding)
                continue
            conv_resolved_binding[cid] = {
                "model": res["model"],
                "effort": res["effort"],
                **({"maxOutputTokens": res["maxOutputTokens"]} if res["maxOutputTokens"] is not None else {}),
            }

        # 4. Queued pending-directive bindings via unified resolve_binding_with_fallback.
        for cid in sorted(queued_by_conv):
            pds = sorted(
                queued_by_conv[cid],
                key=lambda d: (d.get("sequence", 0), d.get("createdAt", ""), d.get("requestId", "")),
            )
            pid = conv_profiles.get(cid)
            if pid is None or pid not in candidate.profiles:
                # Fallback for orphaned queued PD with missing conversation record
                for pd in pds:
                    for beh in pd.get("behaviors") or ():
                        if isinstance(beh, dict) and beh.get("type") == "model" and isinstance(beh.get("model"), str):
                            mkey = beh["model"]
                            if mkey in old_models and mkey not in candidate_models:
                                raise ServiceError("model-in-use", 409, {"sessionId": sid, "model": mkey})
                continue

            prof = candidate.profiles[pid]
            old_prof_for_pd = old.profiles.get(pid)
            proj = dict(conv_resolved_binding.get(cid) or {"model": prof.models["default"]})
            old_proj = dict(
                conv_raw_binding.get(cid)
                or ({"model": old_prof_for_pd.models["default"]} if old_prof_for_pd is not None else {"model": prof.models["default"]})
            )
            for pd in pds:
                next_b = pd.get("nextBinding")
                if isinstance(next_b, dict):
                    nb_res = resolve_binding_with_fallback(
                        surface=candidate,
                        policy=binding_fallback,
                        phase="surface_update",
                        session_id=sid,
                        conversation_id=cid,
                        profile_id=pid,
                        current_binding=next_b,
                        live_defaults_cache=candidate_defaults,
                    )
                    if not nb_res["ok"]:
                        if _should_reject_binding_failure(
                            sid=sid,
                            cid=cid,
                            pid=pid,
                            old_binding=next_b,
                            cand_res=nb_res,
                            old_phase=sess_old_phase,
                        ):
                            raise_for_binding_fallback_failure(
                                nb_res,
                                phase="surface_update",
                                session_id=sid,
                                conversation_id=cid,
                                profile_id=pid,
                            )
                        proj = dict(next_b)
                    else:
                        proj = {
                            "model": nb_res["model"],
                            "effort": nb_res["effort"],
                            **({"maxOutputTokens": nb_res["maxOutputTokens"]} if nb_res["maxOutputTokens"] is not None else {}),
                        }
                    old_proj = dict(next_b)

                behaviors = [b for b in (pd.get("behaviors") or ()) if isinstance(b, dict)]
                if any(b.get("type") in ("model", "effort", "maxOutputTokens") for b in behaviors):
                    proj = _apply_pd_binding_delta(proj, behaviors, candidate.providers)
                    old_proj = _apply_pd_binding_delta(old_proj, behaviors, old.providers)
                    pd_res = resolve_binding_with_fallback(
                        surface=candidate,
                        policy=binding_fallback,
                        phase="surface_update",
                        session_id=sid,
                        conversation_id=cid,
                        profile_id=pid,
                        current_binding=proj,
                        live_defaults_cache=candidate_defaults,
                    )
                    if not pd_res["ok"]:
                        if _should_reject_binding_failure(
                            sid=sid,
                            cid=cid,
                            pid=pid,
                            old_binding=old_proj,
                            cand_res=pd_res,
                            old_phase=sess_old_phase,
                        ):
                            raise_for_binding_fallback_failure(
                                pd_res,
                                phase="surface_update",
                                session_id=sid,
                                conversation_id=cid,
                                profile_id=pid,
                            )
                    else:
                        proj = {
                            "model": pd_res["model"],
                            "effort": pd_res["effort"],
                            **({"maxOutputTokens": pd_res["maxOutputTokens"]} if pd_res["maxOutputTokens"] is not None else {}),
                        }


async def execute_update_surface(
    server: Any,
    patch: dict[str, Any] | None = None,
    *,
    providers: Any = _UNSET,
    profiles: Any = _UNSET,
    default_profile_id: Any = _UNSET,
    registered_tools: Any = _UNSET,
    tool_groups: Any = _UNSET,
    skills: Any = _UNSET,
    workspace_instructions: Any = _UNSET,
    _from_skill_loader: bool = False,
    _on_surface_commit: Callable[[], None] | None = None,
) -> dict[str, Any]:
    """Single atomic hot-update entry with deterministic lock order, reentrancy guard, and canonical WatchStream diffing."""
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
            "skills",
            "workspaceInstructions", "workspace_instructions",
        }
        extra = set(patch) - allowed_keys
        if extra:
            raise ServiceError("invalid-configuration", 400, {"unknownFields": sorted(extra)})
        for camel, snake in (
            ("defaultProfileId", "default_profile_id"),
            ("registeredTools", "registered_tools"),
            ("toolGroups", "tool_groups"),
            ("workspaceInstructions", "workspace_instructions"),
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
        if skills is _UNSET and "skills" in patch:
            skills = patch["skills"]
        if workspace_instructions is _UNSET:
            if "workspaceInstructions" in patch:
                workspace_instructions = patch["workspaceInstructions"]
            elif "workspace_instructions" in patch:
                workspace_instructions = patch["workspace_instructions"]

    if skills is not _UNSET and getattr(server, "_skill_loader", None) is not None and not _from_skill_loader:
        raise ServiceError("skill-loader-managed", 409)

    async with server._state_cond:
        while server._surface_updating or server._opening_sessions > 0:
            await server._state_cond.wait()
        server._ensure_open()
        server._surface_updating = True
    try:
        server._ensure_open()
        if skills is not _UNSET and getattr(server, "_skill_loader", None) is not None and not _from_skill_loader:
            raise ServiceError("skill-loader-managed", 409)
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
            next_skills = list(old.skills.values()) if skills is _UNSET else skills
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
                skills=next_skills,
                workspace_instructions=next_ws_inst,
                allow_group_deletion=True,
            )

            validate_open_sessions_referential_integrity(
                old,
                candidate,
                active_sessions,
                binding_fallback=getattr(server, "_binding_fallback", DEFAULT_BINDING_FALLBACK),
            )

            descriptors_eq = surface_descriptors_equal(old, candidate)
            callables_eq = surface_callables_equal(old, candidate) if descriptors_eq else False

            if descriptors_eq and callables_eq:
                resolved_fut = server._create_retired_future([])
                return {
                    "generation": old.generation,
                    "changed": False,
                    "retired": resolved_fut,
                }

            if descriptors_eq and not callables_eq:
                final_snap = replace(
                    candidate,
                    generation=old.generation,
                    model_defaults=old.model_defaults,
                )
                retired_fut = server._create_retired_future(retired_tool_definitions(old, final_snap))
                server._surface = final_snap
                if _on_surface_commit is not None:
                    _on_surface_commit()
                return {
                    "generation": old.generation,
                    "changed": False,
                    "retired": retired_fut,
                }

            pre_session_info: dict[str, tuple[bool, str]] = {}
            pre_conv_states: dict[tuple[str, str], dict[str, Any]] = {}
            for sid, sess in active_sessions:
                impl = sess.implementation_info()
                pre_session_info[sid] = (bool(impl["compatible"]), str(impl["availableHash"]))
                sess_ov = load_session_overrides(sess._journal.records)
                mem_ov = sess._memory_overrides
                for key in sess._journal.iter_keys_with_prefix(CONVERSATION_PREFIX):
                    val = sess._journal.records.get(key)
                    if not isinstance(val, dict):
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
            if _on_surface_commit is not None:
                _on_surface_commit()

            binding_failures: dict[str, str] = {}
            stamp = now()
            for sid, sess in active_sessions:
                was_compat, old_hash = pre_session_info[sid]
                if was_compat:
                    new_impl = sess.implementation_info(phase="surface_update")
                    new_hash = str(new_impl["availableHash"])
                    if new_hash != old_hash:
                        try:
                            sess._journal.append([
                                {"id": binding_rec.BINDING_KEY, "value": binding_rec.record(new_hash, stamp)}
                            ])
                        except Exception as exc:
                            binding_failures[sid] = str(exc)
                elif getattr(sess, "_cold_open_drifted", False):
                    if sess.implementation_info(phase="open")["compatible"]:
                        sess._cold_open_drifted = False

                wants_tools_watch = sess.has_watch_subscribers_for("tools_changed")
                wants_skills_watch = sess.has_watch_subscribers_for("skills_changed")
                if not wants_tools_watch and not wants_skills_watch:
                    continue

                sess_ov = load_session_overrides(sess._journal.records)
                mem_ov = sess._memory_overrides
                for key in sess._journal.iter_keys_with_prefix(CONVERSATION_PREFIX):
                    val = sess._journal.records.get(key)
                    if not isinstance(val, dict):
                        continue
                    if val.get("lifecycle") == "closed":
                        continue
                    cid = val["conversationId"]
                    old_prof = old.profiles.get(val["profileKey"])
                    prof = candidate.profiles.get(val["profileKey"])
                    before_st = pre_conv_states.get((sid, cid))
                    if wants_tools_watch and before_st is not None and prof is not None:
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

                    if wants_skills_watch and old_prof is not None and prof is not None:
                        sk_ev = diff_skills_changed_event(
                            conversation_id=cid,
                            generation=candidate.generation,
                            old_profile=old_prof,
                            old_surface=old,
                            new_profile=prof,
                            new_surface=candidate,
                        )
                        if sk_ev is not None:
                            sess.emit_watch(sk_ev)

            result: dict[str, Any] = {
                "generation": candidate.generation,
                "changed": True,
                "retired": retired_fut,
            }
            if binding_failures:
                result["bindingFailures"] = binding_failures
            return result
    finally:
        await server._finish_gate_release(clear_surface_updating=True)
