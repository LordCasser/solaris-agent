"""Two-phase short-lock delegated child conversation spawn with lock-free resolve_spawn hook."""

from __future__ import annotations

import asyncio
import inspect
from typing import Any

from ..definitions.config_options import CONVERSATION_ID
from ..definitions.skill import (
    INHERIT_METADATA,
    MAX_SPAWN_SKILLS,
    UNSET_SPAWN_FIELD,
    SpawnResolution,
    is_valid_skill_id,
)
from ..errors import ServiceError
from ..records.conversation import (
    conversation_change,
    find_open_subtree_reparents,
    message_change,
    turn_change,
    validate_conversation_metadata,
)
from ..records.delegation import build_delegation_record, delegation_change
from ..records.task_board import build_initial_task_board, task_board_change
from ..runtime.context.selection import (
    UNSET_BINDING_FIELD,
    resolve_effective_binding,
    resolve_effective_effort,
    resolve_initial_binding,
)
from ..runtime.execution.boundary import CallbackContext
from ..surface.skills import (
    resolve_profile_allowed_skill_ids,
    resolve_profile_default_skill_ids,
)
from ..surface.tool_pool import derive_child_tool_pool
from ..util.ids import new_ref
from ..util.json_copy import clone
from ..util.time import now


class _SpawnAbortSignal(asyncio.Event):
    """Cancellation signal passed to ``resolve_spawn(ctx)`` supporting both ``asyncio.Event`` and ``.aborted``."""

    @property
    def aborted(self) -> bool:
        return self.is_set()


def _profile_allowed_and_default_skills(
    profile: Any,
    surface: Any,
) -> tuple[set[str], list[str]]:
    """Return ``(allowed_skill_ids, default_skill_ids)`` strictly from the live in-memory ``HostSurfaceSnapshot``."""
    allowed = set(resolve_profile_allowed_skill_ids(profile, surface.skills))
    defaults = resolve_profile_default_skill_ids(profile, surface.skills)
    return allowed, defaults


def _dedup_skills(items: list[str] | tuple[str, ...]) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for sid in items:
        if sid not in seen:
            seen.add(sid)
            out.append(sid)
    return out


def _parse_spawn_resolution(raw: Any) -> dict[str, Any]:
    """Strictly parse ``resolve_spawn(ctx)`` return value distinguishing omitted vs explicit ``None`` fields."""
    if raw is None:
        return {
            "inherit_metadata": True,
            "explicit_metadata": None,
            "skills": None,
            "instruction_preset": None,
            "initial_tasks": None,
            "model": UNSET_SPAWN_FIELD,
            "effort": UNSET_SPAWN_FIELD,
            "max_output_tokens": UNSET_SPAWN_FIELD,
        }

    if isinstance(raw, SpawnResolution):
        if raw.metadata is INHERIT_METADATA:
            inherit_meta = True
            explicit_meta = None
        elif raw.metadata is None:
            inherit_meta = False
            explicit_meta = None
        elif isinstance(raw.metadata, dict):
            inherit_meta = False
            explicit_meta = validate_conversation_metadata(raw.metadata)
        else:
            raise ServiceError("invalid-spawn-resolution", 400, {"field": "metadata"})

        skills_val: list[str] | None = None
        if raw.skills is not None:
            if not isinstance(raw.skills, (list, tuple)) or any(not isinstance(s, str) for s in raw.skills):
                raise ServiceError("invalid-spawn-resolution", 400, {"field": "skills"})
            skills_val = list(raw.skills)

        inst_preset = raw.instruction_preset
        if inst_preset is not None and not isinstance(inst_preset, str):
            raise ServiceError("invalid-spawn-resolution", 400, {"field": "instructionPreset"})

        init_tasks = raw.initial_tasks
        if init_tasks is not None and not isinstance(init_tasks, (list, tuple)):
            raise ServiceError("invalid-spawn-resolution", 400, {"field": "initialTasks"})

        res_model: Any = raw.model
        if res_model is not UNSET_SPAWN_FIELD:
            if not isinstance(res_model, str) or not res_model:
                raise ServiceError("invalid-spawn-resolution", 400, {"field": "model"})

        res_effort: Any = raw.effort
        if res_effort is not UNSET_SPAWN_FIELD:
            if res_effort is not None and not isinstance(res_effort, str):
                raise ServiceError("invalid-spawn-resolution", 400, {"field": "effort"})

        res_max_out: Any = raw.max_output_tokens
        if res_max_out is not UNSET_SPAWN_FIELD:
            if res_max_out is not None and type(res_max_out) is not int:
                raise ServiceError("invalid-spawn-resolution", 400, {"field": "maxOutputTokens"})

        return {
            "inherit_metadata": inherit_meta,
            "explicit_metadata": explicit_meta,
            "skills": skills_val,
            "instruction_preset": inst_preset,
            "initial_tasks": list(init_tasks) if init_tasks is not None else None,
            "model": res_model,
            "effort": res_effort,
            "max_output_tokens": res_max_out,
        }

    if not isinstance(raw, dict):
        raise ServiceError("invalid-spawn-resolution", 400, {"reason": "must-be-object-or-none"})

    allowed_keys = {
        "metadata",
        "skills",
        "instructionPreset",
        "instruction_preset",
        "initialTasks",
        "initial_tasks",
        "model",
        "effort",
        "maxOutputTokens",
        "max_output_tokens",
    }
    extra = set(raw) - allowed_keys
    if extra:
        raise ServiceError("invalid-spawn-resolution", 400, {"unknownFields": sorted(extra)})
    if "instructionPreset" in raw and "instruction_preset" in raw:
        raise ServiceError("invalid-spawn-resolution", 400, {"field": "instructionPreset"})
    if "initialTasks" in raw and "initial_tasks" in raw:
        raise ServiceError("invalid-spawn-resolution", 400, {"field": "initialTasks"})
    if "maxOutputTokens" in raw and "max_output_tokens" in raw:
        raise ServiceError("invalid-spawn-resolution", 400, {"field": "maxOutputTokens"})

    if "metadata" not in raw:
        inherit_meta = True
        explicit_meta = None
    elif raw["metadata"] is None:
        inherit_meta = False
        explicit_meta = None
    elif isinstance(raw["metadata"], dict):
        inherit_meta = False
        explicit_meta = validate_conversation_metadata(raw["metadata"])
    else:
        raise ServiceError("invalid-spawn-resolution", 400, {"field": "metadata"})

    skills_val = None
    if "skills" in raw and raw["skills"] is not None:
        raw_skills = raw["skills"]
        if not isinstance(raw_skills, (list, tuple)) or any(not isinstance(s, str) for s in raw_skills):
            raise ServiceError("invalid-spawn-resolution", 400, {"field": "skills"})
        skills_val = list(raw_skills)

    raw_preset = raw.get("instructionPreset") if "instructionPreset" in raw else raw.get("instruction_preset")
    if raw_preset is not None and not isinstance(raw_preset, str):
        raise ServiceError("invalid-spawn-resolution", 400, {"field": "instructionPreset"})

    raw_tasks = raw.get("initialTasks") if "initialTasks" in raw else raw.get("initial_tasks")
    if raw_tasks is not None and not isinstance(raw_tasks, (list, tuple)):
        raise ServiceError("invalid-spawn-resolution", 400, {"field": "initialTasks"})

    if "model" not in raw:
        res_model = UNSET_SPAWN_FIELD
    else:
        res_model = raw["model"]
        if not isinstance(res_model, str) or not res_model:
            raise ServiceError("invalid-spawn-resolution", 400, {"field": "model"})

    if "effort" not in raw:
        res_effort = UNSET_SPAWN_FIELD
    else:
        res_effort = raw["effort"]
        if res_effort is not None and not isinstance(res_effort, str):
            raise ServiceError("invalid-spawn-resolution", 400, {"field": "effort"})

    if "maxOutputTokens" in raw:
        res_max_out = raw["maxOutputTokens"]
        if res_max_out is not None and type(res_max_out) is not int:
            raise ServiceError("invalid-spawn-resolution", 400, {"field": "maxOutputTokens"})
    elif "max_output_tokens" in raw:
        res_max_out = raw["max_output_tokens"]
        if res_max_out is not None and type(res_max_out) is not int:
            raise ServiceError("invalid-spawn-resolution", 400, {"field": "maxOutputTokens"})
    else:
        res_max_out = UNSET_SPAWN_FIELD

    return {
        "inherit_metadata": inherit_meta,
        "explicit_metadata": explicit_meta,
        "skills": skills_val,
        "instruction_preset": raw_preset,
        "initial_tasks": list(raw_tasks) if raw_tasks is not None else None,
        "model": res_model,
        "effort": res_effort,
        "max_output_tokens": res_max_out,
    }


async def spawn_child_conversation(
    session: Any,
    parent_cid: str,
    turn_id: str,
    _call_ref: str,
    args: dict[str, Any],
    *,
    call_cancel: asyncio.Event | None = None,
) -> dict[str, Any]:
    """Two-phase short-lock slot reservation with lock-free ``resolve_spawn`` hook and live Phase-2 re-validation."""
    session.ensure_compatible()

    raw_req_skills = args.get("skills")
    requested_skills: list[str] | None = None
    if raw_req_skills is not None:
        if not isinstance(raw_req_skills, (list, tuple)) or len(raw_req_skills) > MAX_SPAWN_SKILLS:
            raise ServiceError("invalid-arguments", 400, {"field": "skills"})
        dedup_req: list[str] = []
        seen_req: set[str] = set()
        for sid in raw_req_skills:
            if not is_valid_skill_id(sid):
                raise ServiceError("invalid-arguments", 400, {"field": "skills", "skillId": sid})
            if sid not in seen_req:
                seen_req.add(sid)
                dedup_req.append(sid)
        requested_skills = dedup_req

    def _precheck_and_reserve() -> dict[str, Any]:
        if find_open_subtree_reparents(session._journal.records):
            raise ServiceError(
                "invalid-reparent",
                409,
                {"conversationId": parent_cid, "reason": "reparent-recovery-pending"},
            )
        parent = session.get_conversation(parent_cid)
        if parent is None:
            raise ServiceError("conversation-not-found", 404, {"conversationId": parent_cid})
        if parent.get("lifecycle") == "closed" or session.is_closing(parent_cid):
            raise ServiceError("conversation-closed", 409, {"conversationId": parent_cid})
        parent_profile_id = parent["profileKey"]
        parent_profile = session.get_profile(parent_profile_id)
        parent_deleg = parent_profile.delegation
        if parent_deleg is None:
            raise ServiceError("delegation-disabled", 403)

        profile_id = args["profileId"]
        profile = session.get_profile(profile_id)
        allowed_profiles = parent_deleg.get("allowedProfiles") or []
        if profile_id not in allowed_profiles:
            raise ServiceError("profile-not-allowed", 403, {"profileId": profile_id})

        cid = args.get("conversationId") or f"conv_{new_ref()[:12]}"
        if not isinstance(cid, str) or CONVERSATION_ID.fullmatch(cid) is None:
            raise ServiceError("invalid-input", 400, {"conversationId": cid})
        if session.get_conversation(cid) is not None or cid in session._pending_spawn_ids:
            raise ServiceError("conversation-already-exists", 409, {"conversationId": cid})

        eff_retention = args.get("retention") or parent_deleg.get("defaultRetention") or profile.retention
        if eff_retention not in ("persistent", "ephemeral"):
            raise ServiceError("invalid-input", 400, {"retention": eff_retention})

        if parent["remainingDepth"] <= 0:
            raise ServiceError("max-depth-exceeded", 409, {"parentId": parent_cid})

        max_children = parent_deleg.get("maxOpenChildren", 0)
        non_closed = len(session.conversations.children_of(parent_cid, include_closed=False))
        pending_count = session._pending_spawn_counts_by_parent.get(parent_cid, 0)
        if non_closed + pending_count >= max_children:
            raise ServiceError("max-open-children", 409, {"parentId": parent_cid, "limit": max_children})

        surf = session._surface
        derive_child_tool_pool(
            parent_conv=parent,
            child_profile=profile,
            surface=surf,
            requested_tools=args.get("tools"),
        )

        has_req_model = "model" in args
        req_model = args["model"] if has_req_model else None
        has_req_effort = "effort" in args
        req_effort = args["effort"] if has_req_effort else UNSET_BINDING_FIELD
        pre_binding, _, _ = resolve_initial_binding(
            profile,
            surf.providers,
            requested_model=req_model,
            effort=req_effort,
        )

        parent_binding = parent.get("activeBinding") or {}
        parent_model, parent_effort, _ = resolve_effective_binding(
            parent_profile, parent_binding, surf.providers
        )
        parent_pinned = [s for s in (parent_binding.get("loadedSkills") or ()) if isinstance(s, str)]
        parent_visible, _ = _profile_allowed_and_default_skills(parent_profile, surf)
        child_allowed, _ = _profile_allowed_and_default_skills(profile, surf)
        if requested_skills:
            permitted = parent_visible & child_allowed
            for sid in requested_skills:
                if sid not in surf.skills:
                    raise ServiceError("skill-not-registered", 400, {"skillId": sid})
                if sid not in permitted:
                    raise ServiceError(
                        "skill-not-allowed",
                        400,
                        {"skillId": sid, "profileId": profile_id},
                    )

        session._pending_spawn_ids.add(cid)
        session._pending_spawn_counts_by_parent[parent_cid] = pending_count + 1
        session._pending_spawn_profiles[cid] = profile_id
        session._pending_spawn_bindings[cid] = (
            profile_id,
            pre_binding["model"],
            resolve_effective_effort(pre_binding),
        )

        parent_meta = clone(parent["metadata"]) if isinstance(parent.get("metadata"), dict) else None
        parent_inst_preset = (
            parent_binding.get("instructionPreset")
            if isinstance(parent_binding.get("instructionPreset"), str)
            else None
        )
        return {
            "cid": cid,
            "parent_profile_id": parent_profile_id,
            "parent_model": parent_model,
            "parent_effort": parent_effort,
            "parent_meta": parent_meta,
            "parent_pinned": parent_pinned,
            "parent_inst_preset": parent_inst_preset,
        }

    reserved = await session.run_with_commit_lock(_precheck_and_reserve)
    reserved_cid: str = reserved["cid"]
    reservation_released = False

    def _release_reservation_locked() -> None:
        nonlocal reservation_released
        if reservation_released:
            return
        reservation_released = True
        session._pending_spawn_ids.discard(reserved_cid)
        session._pending_spawn_profiles.pop(reserved_cid, None)
        session._pending_spawn_bindings.pop(reserved_cid, None)
        rem_count = session._pending_spawn_counts_by_parent.get(parent_cid, 0) - 1
        if rem_count <= 0:
            session._pending_spawn_counts_by_parent.pop(parent_cid, None)
        else:
            session._pending_spawn_counts_by_parent[parent_cid] = rem_count

    try:
        parent_drv = session.drivers.get(parent_cid)
        cancel_events = [
            ev
            for ev in (
                call_cancel,
                getattr(parent_drv, "_batch_abort_event", None),
                getattr(parent_drv, "_cancel_event", None),
            )
            if ev is not None
        ]
        abort_signal = _SpawnAbortSignal()
        if session._closed or any(ev.is_set() for ev in cancel_events):
            abort_signal.set()
            raise ServiceError("cancelled", 499)

        if session._resolve_spawn is None:
            parsed_res = _parse_spawn_resolution(None)
        else:
            ctx_payload: dict[str, Any] = {
                "sessionId": session.session_id,
                "session_id": session.session_id,
                "parentConversationId": parent_cid,
                "parent_conversation_id": parent_cid,
                "parentProfileId": reserved["parent_profile_id"],
                "parent_profile_id": reserved["parent_profile_id"],
                "parentModel": reserved["parent_model"],
                "parent_model": reserved["parent_model"],
                "parentEffort": reserved["parent_effort"],
                "parent_effort": reserved["parent_effort"],
                "parentMetadata": clone(reserved["parent_meta"]) if reserved["parent_meta"] is not None else None,
                "parent_metadata": clone(reserved["parent_meta"]) if reserved["parent_meta"] is not None else None,
                "parentPinnedSkills": list(reserved["parent_pinned"]),
                "parent_pinned_skills": list(reserved["parent_pinned"]),
                "parentInstructionPreset": reserved["parent_inst_preset"],
                "parent_instruction_preset": reserved["parent_inst_preset"],
                "childConversationId": reserved_cid,
                "child_conversation_id": reserved_cid,
                "profileId": args["profileId"],
                "profile_id": args["profileId"],
                "signal": abort_signal,
            }
            if "model" in args:
                ctx_payload["requestedModel"] = args["model"]
                ctx_payload["requested_model"] = args["model"]
            if "effort" in args:
                ctx_payload["requestedEffort"] = args["effort"]
                ctx_payload["requested_effort"] = args["effort"]
            if requested_skills is not None:
                ctx_payload["requestedSkills"] = list(requested_skills)
                ctx_payload["requested_skills"] = list(requested_skills)
            hook_ctx = CallbackContext(ctx_payload)

            raw_res = session._resolve_spawn(hook_ctx)
            if inspect.isawaitable(raw_res):
                hook_task = asyncio.ensure_future(raw_res)
                watchers = [asyncio.create_task(ev.wait()) for ev in cancel_events]
                try:
                    done, _pending = await asyncio.wait(
                        [hook_task, *watchers],
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    if hook_task not in done:
                        abort_signal.set()
                        hook_task.cancel()
                        await asyncio.gather(hook_task, return_exceptions=True)
                        raise ServiceError("cancelled", 499)
                    raw_res = hook_task.result()
                except asyncio.CancelledError:
                    abort_signal.set()
                    if not hook_task.done():
                        hook_task.cancel()
                        await asyncio.gather(hook_task, return_exceptions=True)
                    raise
                finally:
                    for w in watchers:
                        if not w.done():
                            w.cancel()
                    if watchers:
                        await asyncio.gather(*watchers, return_exceptions=True)
            parsed_res = _parse_spawn_resolution(raw_res)

        def _commit_spawn() -> dict[str, Any]:
            if session._closed or session.is_closing(parent_cid) or any(ev.is_set() for ev in cancel_events):
                raise ServiceError("cancelled", 499)
            if find_open_subtree_reparents(session._journal.records):
                raise ServiceError(
                    "invalid-reparent",
                    409,
                    {"conversationId": parent_cid, "reason": "reparent-recovery-pending"},
                )
            parent = session.get_conversation(parent_cid)
            parent_turn = session._journal.records.get(f"conv:{parent_cid}:turn:{turn_id}")
            live_drv = session.drivers.get(parent_cid)
            if (
                parent is None
                or parent.get("lifecycle") != "active"
                or not isinstance(parent_turn, dict)
                or parent_turn.get("status") != "running"
                or (live_drv is not None and live_drv.is_running and live_drv._active_turn_id != turn_id)
            ):
                raise ServiceError("cancelled", 499)

            if session.get_conversation(reserved_cid) is not None:
                raise ServiceError("conversation-already-exists", 409, {"conversationId": reserved_cid})

            live_parent_pid = parent["profileKey"]
            parent_profile = session.get_profile(live_parent_pid)
            parent_deleg = parent_profile.delegation
            if parent_deleg is None:
                raise ServiceError("delegation-disabled", 403)
            profile_id = args["profileId"]
            profile = session.get_profile(profile_id)
            allowed_profiles = parent_deleg.get("allowedProfiles") or []
            if profile_id not in allowed_profiles:
                raise ServiceError("profile-not-allowed", 403, {"profileId": profile_id})
            if parent["remainingDepth"] <= 0:
                raise ServiceError("max-depth-exceeded", 409, {"parentId": parent_cid})

            max_children = parent_deleg.get("maxOpenChildren", 0)
            non_closed = len(session.conversations.children_of(parent_cid, include_closed=False))
            sibling_pending = max(0, session._pending_spawn_counts_by_parent.get(parent_cid, 1) - 1)
            if non_closed + sibling_pending >= max_children:
                raise ServiceError("max-open-children", 409, {"parentId": parent_cid, "limit": max_children})

            eff_retention = args.get("retention") or parent_deleg.get("defaultRetention") or profile.retention
            if eff_retention not in ("persistent", "ephemeral"):
                raise ServiceError("invalid-input", 400, {"retention": eff_retention})
            depth = parent["depth"] + 1
            own_max_depth = (profile.delegation or {}).get("maxDepth", 0)
            remaining_depth = min(max(0, parent["remainingDepth"] - 1), own_max_depth)
            if "remainingDepth" in args and type(args["remainingDepth"]) is int:
                remaining_depth = min(remaining_depth, max(0, args["remainingDepth"]))

            surf = session._surface
            child_tool_pool = derive_child_tool_pool(
                parent_conv=parent,
                child_profile=profile,
                surface=surf,
                requested_tools=args.get("tools"),
            )

            req_model_p2 = args["model"] if "model" in args else None
            req_effort_p2 = args["effort"] if "effort" in args else UNSET_BINDING_FIELD
            final_model = (
                parsed_res["model"] if parsed_res["model"] is not UNSET_SPAWN_FIELD else req_model_p2
            )
            final_effort = (
                parsed_res["effort"] if parsed_res["effort"] is not UNSET_SPAWN_FIELD else req_effort_p2
            )
            final_max_out = (
                parsed_res["max_output_tokens"]
                if parsed_res["max_output_tokens"] is not UNSET_SPAWN_FIELD
                else UNSET_BINDING_FIELD
            )
            binding_fields, _, _ = resolve_initial_binding(
                profile,
                surf.providers,
                requested_model=final_model,
                effort=final_effort,
                max_output_tokens=final_max_out,
            )

            # Live Phase-2 skill catalog & allowed-set re-validation
            live_parent_binding = parent.get("activeBinding") or {}
            live_parent_pinned = [
                s for s in (live_parent_binding.get("loadedSkills") or ()) if isinstance(s, str)
            ]
            live_parent_visible, _ = _profile_allowed_and_default_skills(parent_profile, surf)
            live_child_allowed, live_child_defaults = _profile_allowed_and_default_skills(profile, surf)

            if requested_skills:
                live_permitted = live_parent_visible & live_child_allowed
                for sid in requested_skills:
                    if sid not in surf.skills:
                        raise ServiceError("skill-not-registered", 400, {"skillId": sid})
                    if sid not in live_permitted:
                        raise ServiceError(
                            "skill-not-allowed",
                            400,
                            {"skillId": sid, "profileId": profile_id},
                        )

            res_skills = parsed_res["skills"]
            if res_skills is not None:
                final_skills: list[str] = []
                seen_f: set[str] = set()
                for sid in res_skills:
                    if not is_valid_skill_id(sid):
                        raise ServiceError("invalid-skill-id", 400, {"skillId": sid})
                    if sid not in surf.skills:
                        raise ServiceError("skill-not-registered", 400, {"skillId": sid})
                    if sid not in live_child_allowed:
                        raise ServiceError(
                            "skill-not-allowed",
                            400,
                            {"skillId": sid, "profileId": profile_id},
                        )
                    if sid not in seen_f:
                        seen_f.add(sid)
                        final_skills.append(sid)
            else:
                inherit_mode = parent_deleg.get("inheritSkills", "none")
                inherited = (
                    [sid for sid in live_parent_pinned if sid in surf.skills and sid in live_child_allowed]
                    if inherit_mode == "intersect"
                    else []
                )
                final_skills = _dedup_skills([
                    *live_child_defaults,
                    *inherited,
                    *(requested_skills or ()),
                ])

            res_preset = parsed_res["instruction_preset"]
            if res_preset is not None:
                if res_preset not in (profile.instruction_presets or {}):
                    raise ServiceError("invalid-instruction-preset", 400, {"preset": res_preset})

            res_tasks = parsed_res["initial_tasks"]
            if profile.task_board is None and res_tasks is not None and len(res_tasks) > 0:
                raise ServiceError(
                    "invalid-input",
                    400,
                    {"field": "initialTasks", "reason": "task-board-disabled"},
                )

            stamp = now()
            board_rec = (
                build_initial_task_board(
                    conversation_id=reserved_cid,
                    initial_tasks=res_tasks,
                    max_items=int(profile.task_board["maxItems"]),
                    commit_seq=session._journal.seq + 1,
                    created_at=stamp,
                )
                if profile.task_board is not None
                else None
            )

            if parsed_res["inherit_metadata"]:
                resolved_metadata = (
                    clone(parent["metadata"]) if isinstance(parent.get("metadata"), dict) else None
                )
            else:
                resolved_metadata = parsed_res["explicit_metadata"]

            profile_allows_ask = bool((profile.human_interaction or {}).get("allowAskUser", False))
            if "allowAskUser" in args and type(args["allowAskUser"]) is bool:
                allow_ask_user = args["allowAskUser"] and profile_allows_ask
            else:
                allow_ask_user = profile_allows_ask

            active_binding: dict[str, Any] = {
                **binding_fields,
                "allowAskUser": allow_ask_user,
                "loadedSkills": final_skills,
            }
            if res_preset is not None:
                active_binding["instructionPreset"] = res_preset
            if profile.limits.get("turnDurationMs") is not None:
                active_binding["turnDurationMs"] = profile.limits["turnDurationMs"]

            branch_id = (session.view().get("branch") or {}).get("branchId") or "main"
            prompt_text = args.get("prompt")
            has_prompt = isinstance(prompt_text, str) and bool(prompt_text.strip())
            child_turn_id = new_ref() if has_prompt else None
            child_req_id = f"spawn_{_call_ref[:12]}" if has_prompt else None

            conv_rec: dict[str, Any] = {
                "conversationId": reserved_cid,
                "parentId": parent_cid,
                "depth": depth,
                "remainingDepth": remaining_depth,
                "profileKey": profile_id,
                "retention": eff_retention,
                "lifecycle": "active" if has_prompt else "idle",
                "activeBranchId": branch_id,
                "toolPool": child_tool_pool,
                "activeBinding": active_binding,
                "stagedEvents": [],
                "messageCount": 1 if has_prompt else 0,
                "createdBy": {
                    "kind": "delegation",
                    "callerId": parent_cid,
                    "turnId": turn_id,
                    "callRef": _call_ref,
                },
                "createdAt": stamp,
                "updatedAt": stamp,
            }
            if child_turn_id is not None:
                conv_rec["activeTurnId"] = child_turn_id
            if resolved_metadata is not None:
                conv_rec["metadata"] = clone(resolved_metadata)

            changes: list[dict[str, Any]] = [conversation_change(conv_rec)]
            if board_rec is not None:
                changes.append(task_board_change(board_rec))
            if has_prompt:
                assert child_turn_id is not None and child_req_id is not None
                changes.append(
                    message_change(
                        reserved_cid,
                        {
                            "index": 0,
                            "role": "user",
                            "content": prompt_text,
                            "turnId": child_turn_id,
                            "requestId": child_req_id,
                            "createdAt": stamp,
                        },
                    )
                )
                changes.append(
                    turn_change({
                        "turnId": child_turn_id,
                        "conversationId": reserved_cid,
                        "requestId": child_req_id,
                        "delegationRef": _call_ref,
                        "status": "running",
                        "createdAt": stamp,
                    })
                )
                changes.append(
                    delegation_change(
                        build_delegation_record(
                            delegation_ref=_call_ref,
                            delegator_conversation_id=parent_cid,
                            delegator_turn_id=turn_id,
                            target_conversation_id=reserved_cid,
                            kind="spawn",
                            status="running",
                            target_turn_id=child_turn_id,
                            created_at=stamp,
                        )
                    )
                )
            binding_ch = session.build_binding_reconciliation_change(changes, stamp=stamp)
            if binding_ch is not None:
                changes.append(binding_ch)

            if has_prompt:
                # Fixed lock order: commit_lock -> wait_graph. Roll back edge if commit fails.
                session.wait_graph.try_register_delegation(parent_cid, reserved_cid, _call_ref)
                try:
                    session.commit_changes(changes)
                except BaseException:
                    session.wait_graph.remove_delegation(_call_ref)
                    raise
                _release_reservation_locked()
                assert child_turn_id is not None and child_req_id is not None
                session._driver_for(reserved_cid).start_turn(
                    turn_id=child_turn_id,
                    request_id=child_req_id,
                    fresh_turn=True,
                )
                return {
                    "record": conv_rec,
                    "turnId": child_turn_id,
                    "delegationRef": _call_ref,
                }

            session.commit_changes(changes)
            _release_reservation_locked()
            return {"record": conv_rec, "turnId": None, "delegationRef": None}

        spawned = await session.run_with_commit_lock(_commit_spawn)
    finally:
        if not reservation_released:
            async def _release_reservation() -> None:
                async with session._commit_lock:
                    _release_reservation_locked()

            await asyncio.shield(_release_reservation())

    session.notify_state_change()
    rec = spawned["record"]
    surf = session._surface
    child_prof = surf.profiles.get(rec["profileKey"])
    eff_model, eff_effort, _ = resolve_effective_binding(
        child_prof, rec.get("activeBinding"), surf.providers
    )
    receipt: dict[str, Any] = {
        "conversationId": rec["conversationId"],
        "parentId": parent_cid,
        "profileId": rec["profileKey"],
        "retention": rec["retention"],
        "lifecycle": rec["lifecycle"],
        "acceptsSend": True,
        "depth": rec["depth"],
        "remainingDepth": rec["remainingDepth"],
        "model": eff_model,
        **({"effort": eff_effort} if eff_effort is not None else {}),
        **({"metadata": clone(rec["metadata"])} if "metadata" in rec else {}),
    }
    if spawned["turnId"] is not None and spawned["delegationRef"] is not None:
        receipt["turnId"] = spawned["turnId"]
        receipt["delegationRef"] = spawned["delegationRef"]
    return receipt
