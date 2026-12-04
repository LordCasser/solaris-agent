"""ConversationRegistry enforcing topology, ToolPool convergence, reparent invariants, and delegated spawn."""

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
    CONVERSATION_PREFIX,
    SESSION_META_KEY,
    conversation_change,
    load_pending_directives,
    maybe_reset_foreground_on_close,
    message_change,
    pending_directive_change,
    session_meta_change,
    subtree_close_change,
    subtree_close_clear_change,
    subtree_close_key,
    turn_change,
    validate_conversation_metadata,
    validate_tool_pool_record,
)
from ..records.delegation import build_delegation_record, delegation_change
from ..records.task_board import build_initial_task_board, task_board_change
from ..runtime.collaboration.settlement import (
    build_close_delegation_settlements,
    commit_bounded_settlement_batches,
)
from ..runtime.context.selection import (
    UNSET_BINDING_FIELD,
    resolve_effective_binding,
    resolve_effective_effort,
    resolve_initial_binding,
    validate_model_for_profile,
)
from ..runtime.execution.boundary import (
    CallbackContext,
    apply_binding_behaviors,
    project_and_validate_binding_with_fallback,
)
from ..surface.binding_fallback import DEFAULT_BINDING_FALLBACK
from ..surface.skills import (
    resolve_profile_allowed_skill_ids,
    resolve_profile_default_skill_ids,
)
from ..surface.tool_pool import derive_child_tool_pool
from ..util.ids import new_ref
from ..util.json_copy import clone
from ..util.time import now
from .conversation import ConversationHandle
from .directive import (
    collect_conversation_stop_settlement_locked,
    drain_one_follow_up,
    settle_conversation_for_stop_locked,
)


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


def _normalize_host_tool_pool(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise ServiceError("invalid-profile", 400, {"field": "toolPool"})
    if "allowedTools" in raw and "allowed_tools" in raw:
        raise ServiceError("invalid-profile", 400, {"field": "toolPool.allowedTools"})
    if "allowedGroups" in raw and "allowed_groups" in raw:
        raise ServiceError("invalid-profile", 400, {"field": "toolPool.allowedGroups"})
    out: dict[str, Any] = {}
    for k, v in raw.items():
        if k == "allowed_tools":
            out["allowedTools"] = v
        elif k == "allowed_groups":
            out["allowedGroups"] = v
        else:
            out[k] = v
    return validate_tool_pool_record(out, code="invalid-profile", status=400)


class ConversationRegistry:
    """Multi-Conversation tree registry enforcing structural safety invariants (Layer 1)."""

    def __init__(self, session: Any) -> None:
        self._session = session

    def get(self, conversation_id: str) -> ConversationHandle | None:
        self._session._ensure_open()
        if self._session.get_conversation(conversation_id) is None:
            return None
        return ConversationHandle(self._session, conversation_id)

    def foreground(self) -> ConversationHandle:
        self._session._ensure_open()
        meta = self._session.records.get(SESSION_META_KEY) or {}
        cid = meta.get("foregroundConversationId") or self._session.root_conversation_id()
        return ConversationHandle(self._session, cid)

    def list(self) -> list[dict[str, Any]]:
        self._session._ensure_open()
        out: list[dict[str, Any]] = []
        for key in self._session.journal.iter_keys_with_prefix(CONVERSATION_PREFIX):
            val = self._session.records.get(key)
            if isinstance(val, dict):
                out.append(clone(val))
        out.sort(key=lambda c: (c.get("createdAt", ""), c["conversationId"]))
        return out

    def children_of(self, parent_id: str, *, include_closed: bool = False) -> list[dict[str, Any]]:
        self._session._ensure_open()
        out: list[dict[str, Any]] = []
        for key in self._session.journal.iter_keys_with_prefix(CONVERSATION_PREFIX):
            val = self._session.records.get(key)
            if isinstance(val, dict):
                if val.get("parentId") == parent_id:
                    if include_closed or val.get("lifecycle") != "closed":
                        out.append(val)
        return out

    def is_descendant(self, ancestor_id: str, target_id: str) -> bool:
        """True iff ``target_id`` is a STRICT descendant of ``ancestor_id``."""
        self._session._ensure_open()
        if ancestor_id == target_id:
            return False
        cur = self._session.get_conversation(target_id)
        seen: set[str] = set()
        while cur is not None:
            pid = cur.get("parentId")
            if pid == ancestor_id:
                return True
            if pid is None or pid in seen:
                return False
            seen.add(pid)
            cur = self._session.get_conversation(pid)
        return False

    def _subtree_nodes(self, root_id: str) -> list[dict[str, Any]]:
        result: list[dict[str, Any]] = []
        queue = [root_id]
        seen: set[str] = set()
        while queue:
            cid = queue.pop(0)
            if cid in seen:
                continue
            seen.add(cid)
            rec = self._session.get_conversation(cid)
            if rec is None:
                continue
            result.append(rec)
            for child in self.children_of(cid, include_closed=True):
                queue.append(child["conversationId"])
        return result

    async def set_foreground(self, conversation_id: str) -> None:
        def _commit() -> None:
            conv = self._session.get_conversation(conversation_id)
            if conv is None:
                raise ServiceError("conversation-not-found", 404, {"conversationId": conversation_id})
            if conv.get("lifecycle") == "closed" or self._session.is_closing(conversation_id):
                raise ServiceError("conversation-closed", 409, {"conversationId": conversation_id})
            meta = clone(self._session.records.get(SESSION_META_KEY) or {})
            meta["foregroundConversationId"] = conversation_id
            meta["updatedAt"] = now()
            self._session.commit_changes([session_meta_change(meta)])

        await self._session.run_with_commit_lock(_commit)

    async def create(
        self,
        *,
        profile_id: str,
        parent_id: str | None = None,
        conversation_id: str | None = None,
        retention: str | None = None,
        tools: list[str] | None = None,
        tool_pool: dict[str, Any] | None = None,
        model: str | None = None,
        effort: Any = UNSET_BINDING_FIELD,
        max_output_tokens: Any = UNSET_BINDING_FIELD,
        instructions: str | None = None,
        instruction_preset: str | None = None,
        skills: list[str] | tuple[str, ...] | None = None,
        metadata: dict[str, Any] | None = None,
        initial_tasks: list[dict[str, Any]] | None = None,
        from_delegation: bool = False,
    ) -> ConversationHandle:
        """Create a new Conversation enforcing ToolPool convergence, skills/presets, remainingDepth, and maxActiveChildren."""
        self._session.ensure_compatible()
        if instructions is not None and instruction_preset is not None:
            raise ServiceError(
                "invalid-input",
                400,
                {"reason": "instructions-and-preset-mutually-exclusive"},
            )
        if instructions is not None and not isinstance(instructions, str):
            raise ServiceError("invalid-instructions", 400)
        validated_metadata = validate_conversation_metadata(metadata)
        validated_custom_pool = (
            _normalize_host_tool_pool(tool_pool)
            if (not from_delegation and tool_pool is not None)
            else None
        )

        def _commit() -> str:
            profile = self._session.get_profile(profile_id)
            if instruction_preset is not None:
                if (
                    not isinstance(instruction_preset, str)
                    or instruction_preset not in (profile.instruction_presets or {})
                ):
                    raise ServiceError("invalid-instruction-preset", 400, {"preset": instruction_preset})
            if profile.task_board is None and initial_tasks is not None:
                if not isinstance(initial_tasks, (list, tuple)) or len(initial_tasks) > 0:
                    raise ServiceError(
                        "invalid-input",
                        400,
                        {"field": "initialTasks", "reason": "task-board-disabled"},
                    )
            cid = conversation_id or f"conv_{new_ref()[:12]}"
            if not isinstance(cid, str) or CONVERSATION_ID.fullmatch(cid) is None:
                raise ServiceError("invalid-input", 400, {"conversationId": cid})
            if self._session.get_conversation(cid) is not None or cid in self._session._pending_spawn_ids:
                raise ServiceError("conversation-already-exists", 409, {"conversationId": cid})

            eff_retention = retention if retention is not None else profile.retention
            if eff_retention not in ("persistent", "ephemeral"):
                raise ServiceError("invalid-input", 400, {"retention": eff_retention})

            depth = 0
            own_max_depth = (profile.delegation or {}).get("maxDepth", 0)
            remaining_depth = own_max_depth
            parent: dict[str, Any] | None = None

            if parent_id is not None:
                parent = self._session.get_conversation(parent_id)
                if parent is None:
                    raise ServiceError("conversation-not-found", 404, {"conversationId": parent_id})
                if parent.get("lifecycle") == "closed" or self._session.is_closing(parent_id):
                    raise ServiceError("conversation-closed", 409, {"conversationId": parent_id})
                parent_profile = self._session.get_profile(parent["profileKey"])
                parent_deleg = parent_profile.delegation

                if from_delegation:
                    if parent_deleg is None:
                        raise ServiceError("delegation-disabled", 403)
                    allowed_profiles = parent_deleg.get("allowedProfiles") or []
                    if profile_id not in allowed_profiles:
                        raise ServiceError("profile-not-allowed", 403, {"profileId": profile_id})
                    if retention is None and parent_deleg.get("defaultRetention"):
                        eff_retention = parent_deleg["defaultRetention"]

                if (from_delegation or parent_deleg is not None) and parent["remainingDepth"] <= 0:
                    raise ServiceError("max-depth-exceeded", 409, {"parentId": parent_id})

                if parent_deleg is not None:
                    max_children = parent_deleg.get("maxActiveChildren", 0)
                    non_closed = len(self.children_of(parent_id, include_closed=False))
                    pending_spawns = self._session._pending_spawn_counts_by_parent.get(parent_id, 0)
                    if non_closed + pending_spawns >= max_children:
                        raise ServiceError("max-active-children", 409, {"parentId": parent_id, "limit": max_children})

                depth = parent["depth"] + 1
                remaining_depth = min(max(0, parent["remainingDepth"] - 1), own_max_depth)

            if validated_custom_pool is not None:
                child_tool_pool = clone(validated_custom_pool)
            else:
                child_tool_pool = derive_child_tool_pool(
                    parent_conv=parent,
                    child_profile=profile,
                    surface=self._session.surface,
                    requested_tools=tools,
                )

            binding_fields, _, _ = resolve_initial_binding(
                profile,
                self._session.providers,
                requested_model=model,
                effort=effort,
                max_output_tokens=max_output_tokens,
            )

            surf = self._session.surface
            allowed_skills, default_skills = _profile_allowed_and_default_skills(profile, surf)
            if skills is None:
                loaded_skills = list(default_skills)
            else:
                if not isinstance(skills, (list, tuple)):
                    raise ServiceError("invalid-input", 400, {"field": "skills"})
                loaded_skills = []
                seen_sk: set[str] = set()
                for sid in skills:
                    if not is_valid_skill_id(sid):
                        raise ServiceError("invalid-skill-id", 400, {"skillId": sid})
                    if sid not in surf.skills:
                        raise ServiceError("skill-not-registered", 400, {"skillId": sid})
                    if sid not in allowed_skills:
                        raise ServiceError("skill-not-allowed", 400, {"skillId": sid, "profileId": profile_id})
                    if sid not in seen_sk:
                        seen_sk.add(sid)
                        loaded_skills.append(sid)

            stamp = now()
            board_rec = (
                build_initial_task_board(
                    conversation_id=cid,
                    initial_tasks=initial_tasks,
                    max_items=int(profile.task_board["maxItems"]),
                    commit_seq=self._session.journal.seq + 1,
                    created_at=stamp,
                )
                if profile.task_board is not None
                else None
            )

            active_binding: dict[str, Any] = {
                **binding_fields,
                "allowAskUser": bool((profile.human_interaction or {}).get("allowAskUser", False)),
                "loadedSkills": loaded_skills,
            }
            if instruction_preset is not None:
                active_binding["instructionPreset"] = instruction_preset
            elif instructions is not None:
                active_binding["instructions"] = instructions
            if profile.limits.get("turnDurationMs") is not None:
                active_binding["turnDurationMs"] = profile.limits["turnDurationMs"]

            branch_id = (self._session.view().get("branch") or {}).get("branchId") or "main"
            conv_rec: dict[str, Any] = {
                "conversationId": cid,
                "parentId": parent_id,
                "depth": depth,
                "remainingDepth": remaining_depth,
                "profileKey": profile_id,
                "retention": eff_retention,
                "lifecycle": "idle",
                "activeBranchId": branch_id,
                "toolPool": child_tool_pool,
                "activeBinding": active_binding,
                "stagedEvents": [],
                "messageCount": 0,
                "createdAt": stamp,
                "updatedAt": stamp,
            }
            if validated_metadata is not None:
                conv_rec["metadata"] = clone(validated_metadata)
            changes = [conversation_change(conv_rec)]
            if board_rec is not None:
                changes.append(task_board_change(board_rec))
            binding_ch = self._session.build_binding_reconciliation_change(changes, stamp=stamp)
            if binding_ch is not None:
                changes.append(binding_ch)
            self._session.commit_changes(changes)
            return cid

        cid = await self._session.run_with_commit_lock(_commit)
        self._session.notify_state_change()
        return ConversationHandle(self._session, cid)

    async def reparent(self, conversation_id: str, new_parent_id: str) -> dict[str, Any]:
        """Atomically reparent ``conversation_id`` under ``new_parent_id`` enforcing all 4 structural invariants."""
        self._session.ensure_compatible()

        def _commit() -> dict[str, Any]:
            target = self._session.get_conversation(conversation_id)
            if target is None:
                raise ServiceError("conversation-not-found", 404, {"conversationId": conversation_id})
            root_id = self._session.root_conversation_id()
            if conversation_id == root_id or target.get("parentId") is None:
                raise ServiceError("invalid-reparent", 409, {"conversationId": conversation_id, "reason": "cannot-reparent-root"})
            new_parent = self._session.get_conversation(new_parent_id)
            if new_parent is None:
                raise ServiceError("conversation-not-found", 404, {"conversationId": new_parent_id})
            subtree = self._subtree_nodes(conversation_id)
            if self._session.is_closing(new_parent_id):
                raise ServiceError(
                    "conversation-closed",
                    409,
                    {"conversationId": new_parent_id},
                )
            for node in subtree:
                nid = node["conversationId"]
                if self._session.is_closing(nid):
                    raise ServiceError(
                        "conversation-closed",
                        409,
                        {"conversationId": nid},
                    )
            if target["lifecycle"] == "closed" or new_parent["lifecycle"] == "closed":
                raise ServiceError(
                    "invalid-reparent",
                    409,
                    {"conversationId": conversation_id, "newParentId": new_parent_id, "reason": "target-or-parent-closed"},
                )
            if new_parent_id == conversation_id or self.is_descendant(conversation_id, new_parent_id):
                raise ServiceError("reparent-cycle", 409, {"conversationId": conversation_id, "newParentId": new_parent_id})

            if target.get("parentId") != new_parent_id:
                np_profile = self._session.get_profile(new_parent["profileKey"])
                np_deleg = np_profile.delegation
                if np_deleg is not None:
                    non_closed = len(self.children_of(new_parent_id, include_closed=False))
                    pending_spawns = self._session._pending_spawn_counts_by_parent.get(new_parent_id, 0)
                    if non_closed + pending_spawns >= np_deleg.get("maxActiveChildren", 0):
                        raise ServiceError("max-active-children", 409, {"parentId": new_parent_id})

            max_rel_depth = max(node["depth"] - target["depth"] for node in subtree)
            if new_parent["remainingDepth"] < 1 + max_rel_depth:
                raise ServiceError("max-depth-exceeded", 409)

            stamp = now()
            updated_map: dict[str, dict[str, Any]] = {}
            queue = [(conversation_id, new_parent["remainingDepth"], new_parent["depth"])]
            changes: list[dict[str, Any]] = []
            while queue:
                cid, parent_rem, parent_depth = queue.pop(0)
                node = self._session.get_conversation(cid)
                if node is None:
                    continue
                node_prof = self._session.get_profile(node["profileKey"])
                own_max = (node_prof.delegation or {}).get("maxDepth", 0)
                upd = clone(node)
                if cid == conversation_id:
                    upd["parentId"] = new_parent_id
                upd["depth"] = parent_depth + 1
                upd["remainingDepth"] = min(node["remainingDepth"], max(0, parent_rem - 1), own_max)
                upd["updatedAt"] = stamp
                updated_map[cid] = upd
                changes.append(conversation_change(upd))
                for child in self.children_of(cid, include_closed=True):
                    queue.append((child["conversationId"], upd["remainingDepth"], upd["depth"]))

            self._session.commit_changes(changes)
            return clone(updated_map[conversation_id])

        res = await self._session.run_with_commit_lock(_commit)
        self._session.notify_state_change()
        return res

    async def close(self, conversation_id: str) -> dict[str, Any]:
        """Idempotently and convergently close ``conversation_id`` and its full subtree (rejecting root with 409 cannot-close-root)."""
        res = await close_conversation_subtree(self._session, conversation_id)
        return res["record"]

    async def configure(
        self,
        conversation_id: str,
        patch: dict[str, Any] | None = None,
        *,
        model: Any = UNSET_BINDING_FIELD,
        effort: Any = UNSET_BINDING_FIELD,
        max_output_tokens: Any = UNSET_BINDING_FIELD,
    ) -> dict[str, Any]:
        """Configure ``model``/``effort``/``maxOutputTokens`` at a safe boundary without waking paused or starting ghost turns."""
        behaviors, explicit_max_out = parse_configure_patch(
            patch,
            model=model,
            effort=effort,
            max_output_tokens=max_output_tokens,
        )
        res = await configure_conversation(
            self._session,
            conversation_id,
            behaviors,
            explicit_max_out=explicit_max_out,
        )
        return res["record"]


def parse_configure_patch(
    patch: dict[str, Any] | None = None,
    *,
    model: Any = UNSET_BINDING_FIELD,
    effort: Any = UNSET_BINDING_FIELD,
    max_output_tokens: Any = UNSET_BINDING_FIELD,
) -> tuple[list[dict[str, Any]], int | None]:
    """Strictly parse host ``configure()`` patch / keyword args into binding behaviors."""
    has_model = False
    model_val: Any = None
    has_effort = False
    effort_val: Any = None
    has_max_out = False
    max_out_val: Any = None

    if patch is not None:
        if not isinstance(patch, dict):
            raise ServiceError("invalid-arguments", 400)
        allowed = {"model", "effort", "maxOutputTokens", "max_output_tokens"}
        extra = set(patch) - allowed
        if extra:
            raise ServiceError("invalid-arguments", 400, {"unknownFields": sorted(extra)})
        if "maxOutputTokens" in patch and "max_output_tokens" in patch:
            raise ServiceError("invalid-arguments", 400, {"field": "maxOutputTokens"})
        if "model" in patch:
            has_model = True
            model_val = patch["model"]
        if "effort" in patch:
            has_effort = True
            effort_val = patch["effort"]
        if "maxOutputTokens" in patch:
            has_max_out = True
            max_out_val = patch["maxOutputTokens"]
        elif "max_output_tokens" in patch:
            has_max_out = True
            max_out_val = patch["max_output_tokens"]

    if model is not UNSET_BINDING_FIELD:
        if has_model:
            raise ServiceError("invalid-arguments", 400, {"field": "model"})
        has_model = True
        model_val = model
    if effort is not UNSET_BINDING_FIELD:
        if has_effort:
            raise ServiceError("invalid-arguments", 400, {"field": "effort"})
        has_effort = True
        effort_val = effort
    if max_output_tokens is not UNSET_BINDING_FIELD:
        if has_max_out:
            raise ServiceError("invalid-arguments", 400, {"field": "maxOutputTokens"})
        has_max_out = True
        max_out_val = max_output_tokens

    if not has_model and not has_effort and not has_max_out:
        raise ServiceError("invalid-arguments", 400, {"reason": "at-least-one-field-required"})

    behaviors: list[dict[str, Any]] = []
    explicit_max_out: int | None = None
    if has_model:
        if not isinstance(model_val, str) or not model_val:
            raise ServiceError("invalid-arguments", 400, {"field": "model"})
        behaviors.append({"type": "model", "model": model_val})
    if has_effort:
        if effort_val is not None and not isinstance(effort_val, str):
            raise ServiceError("invalid-arguments", 400, {"field": "effort"})
        behaviors.append({"type": "effort", "effort": effort_val})
    if has_max_out:
        if max_out_val is not None and type(max_out_val) is not int:
            raise ServiceError("invalid-arguments", 400, {"field": "maxOutputTokens"})
        if type(max_out_val) is int:
            explicit_max_out = max_out_val
        behaviors.append({"type": "maxOutputTokens", "maxOutputTokens": max_out_val})
    return behaviors, explicit_max_out


def _project_active_queue(
    base_binding: dict[str, Any],
    pending_q: list[dict[str, Any]],
    behaviors: list[dict[str, Any]],
    profile: Any,
    providers: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    projected = clone(base_binding)
    for pd in pending_q:
        if pd.get("control") == "interrupt" and (pd.get("behaviors") or []):
            projected = apply_binding_behaviors(
                projected, pd["behaviors"], providers=providers, profile=profile
            )
    for pd in pending_q:
        if pd.get("control") == "steer" and (pd.get("behaviors") or []):
            projected = apply_binding_behaviors(
                projected, pd["behaviors"], providers=providers, profile=profile
            )
    return apply_binding_behaviors(projected, behaviors, providers=providers, profile=profile)


def _validate_projected_binding(
    projected: dict[str, Any],
    profile: Any,
    providers: dict[str, dict[str, Any]],
    *,
    explicit_max_out: int | None = None,
) -> tuple[str, str | None, int | None]:
    eff_model = projected.get("model", profile.models["default"])
    eff_effort = "" if projected.get("effort") == "" else resolve_effective_effort(projected)
    check_max = explicit_max_out if explicit_max_out is not None else projected.get("maxOutputTokens")
    validate_model_for_profile(
        profile,
        providers,
        eff_model,
        effort=eff_effort,
        max_output_tokens=check_max,
    )
    return resolve_effective_binding(profile, projected, providers)


async def configure_conversation(
    session: Any,
    conversation_id: str,
    behaviors: list[dict[str, Any]],
    *,
    explicit_max_out: int | None = None,
    required_ancestor: str | None = None,
) -> dict[str, Any]:
    """Atomic safe-boundary model/effort/maxOutputTokens update shared by host ``configure()`` and ``conversation_configure``."""
    session.ensure_compatible()
    should_drain_after_commit = False

    def _commit() -> dict[str, Any]:
        nonlocal should_drain_after_commit
        session.ensure_compatible()
        conv = session.get_conversation(conversation_id)
        if conv is None:
            raise ServiceError("conversation-not-found", 404, {"conversationId": conversation_id})
        if required_ancestor is not None:
            if not session.conversations.is_descendant(required_ancestor, conversation_id):
                raise ServiceError(
                    "not-descendant",
                    403,
                    {"callerId": required_ancestor, "targetId": conversation_id},
                )
        if conv.get("lifecycle") == "closed" or session.is_closing(conversation_id):
            if required_ancestor is not None:
                details: dict[str, Any] = {
                    "conversationId": conversation_id,
                    "retention": conv.get("retention", "persistent"),
                    "canAsk": True,
                }
                closed_at = conv.get("closedAt")
                if isinstance(closed_at, str) and closed_at:
                    details["closedAt"] = closed_at
                raise ServiceError("target-closed", 409, details)
            raise ServiceError("conversation-closed", 409, {"conversationId": conversation_id})

        live_profile = session.get_profile(conv["profileKey"])
        live_surface = session.surface
        policy = getattr(session, "binding_fallback", DEFAULT_BINDING_FALLBACK)
        drv = session._driver_for(conversation_id)
        pending_q = load_pending_directives(session.journal.records, conversation_id, only_queued=True)
        stamp = now()

        # 1. Active conversation: dual-surface validate + enqueue pure-config steer
        if conv.get("lifecycle") == "active":
            active_q_lists: list[list[dict[str, Any]]] = []
            for pd in pending_q:
                if pd.get("control") == "interrupt" and (pd.get("behaviors") or []):
                    active_q_lists.append(list(pd["behaviors"]))
            for pd in pending_q:
                if pd.get("control") == "steer" and (pd.get("behaviors") or []):
                    active_q_lists.append(list(pd["behaviors"]))

            pinned = drv._pinned_core if (drv.is_running and drv._pinned_core is not None) else None
            pinned_target: tuple[str, str | None, int | None] | None = None
            if pinned is not None:
                pinned_prof = pinned.profiles.get(conv["profileKey"]) or live_profile
                pinned_proj, _, _, _, _ = project_and_validate_binding_with_fallback(
                    base_binding=conv["activeBinding"],
                    queued_behavior_lists=active_q_lists,
                    incoming_behaviors=behaviors,
                    profile=pinned_prof,
                    surface=pinned,
                    binding_fallback=policy,
                    session_id=session.session_id,
                    conversation_id=conversation_id,
                    explicit_max_out=explicit_max_out,
                )
                pinned_target = resolve_effective_binding(pinned_prof, pinned_proj, pinned.providers)
            live_proj, _, _, _, _ = project_and_validate_binding_with_fallback(
                base_binding=conv["activeBinding"],
                queued_behavior_lists=active_q_lists,
                incoming_behaviors=behaviors,
                profile=live_profile,
                surface=live_surface,
                binding_fallback=policy,
                session_id=session.session_id,
                conversation_id=conversation_id,
                explicit_max_out=explicit_max_out,
            )
            live_target = resolve_effective_binding(live_profile, live_proj, live_surface.providers)
            eff_model, eff_effort, _ = pinned_target if pinned_target is not None else live_target

            if pending_q:
                max_seq = max(int(d.get("sequence", 0)) for d in pending_q)
                if session._pending_directive_seq < max_seq:
                    session._pending_directive_seq = max_seq
            session._pending_directive_seq += 1
            req_id = f"cfg_{new_ref()[:12]}"
            pd_rec: dict[str, Any] = {
                "conversationId": conversation_id,
                "requestId": req_id,
                "control": "steer",
                "behaviors": clone(behaviors),
                "options": {"cancelRunningTools": False, "cascadeChildren": True},
                "hasMessage": False,
                "status": "queued",
                "sequence": session._pending_directive_seq,
                "createdAt": stamp,
            }
            session.commit_changes([pending_directive_change(pd_rec)])
            drv.enqueue_steer({
                "request_id": req_id,
                "behaviors": clone(behaviors),
                "has_message": False,
            })
            return {
                "record": clone(conv),
                "applied": "queued",
                "model": eff_model,
                "effort": eff_effort,
            }

        # 2. Paused conversation: in-place silent update, NEVER wake or alter pauseReason/pauseNote
        if conv.get("lifecycle") == "paused":
            upd_binding, _, _, _, fb_r = project_and_validate_binding_with_fallback(
                base_binding=conv["activeBinding"],
                queued_behavior_lists=[],
                incoming_behaviors=behaviors,
                profile=live_profile,
                surface=live_surface,
                binding_fallback=policy,
                session_id=session.session_id,
                conversation_id=conversation_id,
                explicit_max_out=explicit_max_out,
            )
            eff_model, eff_effort, _ = resolve_effective_binding(
                live_profile, upd_binding, live_surface.providers
            )
            upd_conv = clone(conv)
            upd_conv["activeBinding"] = upd_binding
            upd_conv["updatedAt"] = stamp
            changes: list[dict[str, Any]] = [conversation_change(upd_conv)]
            if upd_binding.get("model") != conv["activeBinding"].get("model"):
                b_ch = session.build_binding_reconciliation_change(changes, stamp=stamp)
                if b_ch is not None:
                    changes.append(b_ch)
            session.commit_changes(
                changes,
                fallback_reasons=({conversation_id: fb_r} if fb_r else None),
            )
            return {
                "record": clone(upd_conv),
                "applied": "immediate",
                "model": eff_model,
                "effort": eff_effort,
            }

        # 3. Idle conversation:
        #    (a) no pending queue -> in-place update + safePoint, remain idle
        #    (b) pending queue is pure-config -> single-batch FIFO fold + absorb + safePoint, remain idle
        #    (c) pending queue has any message followUp -> FIFO tail enqueue + trigger drain
        if not pending_q:
            upd_binding, _, _, _, fb_r = project_and_validate_binding_with_fallback(
                base_binding=conv["activeBinding"],
                queued_behavior_lists=[],
                incoming_behaviors=behaviors,
                profile=live_profile,
                surface=live_surface,
                binding_fallback=policy,
                session_id=session.session_id,
                conversation_id=conversation_id,
                explicit_max_out=explicit_max_out,
            )
            eff_model, eff_effort, _ = resolve_effective_binding(
                live_profile, upd_binding, live_surface.providers
            )
            upd_conv = clone(conv)
            upd_conv["activeBinding"] = upd_binding
            upd_conv["updatedAt"] = stamp
            changes = [conversation_change(upd_conv)]
            if upd_binding.get("model") != conv["activeBinding"].get("model"):
                b_ch = session.build_binding_reconciliation_change(changes, stamp=stamp)
                if b_ch is not None:
                    changes.append(b_ch)
            session.commit_with_timeline_point(
                changes,
                kind="conversation-turn",
                fallback_reasons=({conversation_id: fb_r} if fb_r else None),
            )
            return {
                "record": clone(upd_conv),
                "applied": "immediate",
                "model": eff_model,
                "effort": eff_effort,
            }

        has_any_msg = any(
            pd.get("kind") == "delegation"
            or bool(pd.get("delegationRef"))
            or bool(pd.get("hasMessage"))
            or any(isinstance(b, dict) and b.get("type") == "message" for b in (pd.get("behaviors") or ()))
            for pd in pending_q
        )
        idle_q_lists = [list(pd["behaviors"]) for pd in pending_q if pd.get("behaviors")]
        projected, _, _, _, fb_r = project_and_validate_binding_with_fallback(
            base_binding=conv["activeBinding"],
            queued_behavior_lists=idle_q_lists,
            incoming_behaviors=behaviors,
            profile=live_profile,
            surface=live_surface,
            binding_fallback=policy,
            session_id=session.session_id,
            conversation_id=conversation_id,
            explicit_max_out=explicit_max_out,
        )
        eff_model, eff_effort, _ = resolve_effective_binding(
            live_profile, projected, live_surface.providers
        )

        if not has_any_msg:
            changes = []
            absorbed_ids: set[str] = set()
            for pd in pending_q:
                changes.append(pending_directive_change({**pd, "status": "absorbed", "absorbedAt": stamp}))
                pd_rid = pd.get("requestId")
                if isinstance(pd_rid, str) and pd_rid:
                    absorbed_ids.add(pd_rid)
            upd_conv = clone(conv)
            upd_conv["activeBinding"] = projected
            upd_conv["updatedAt"] = stamp
            changes.append(conversation_change(upd_conv))
            if projected.get("model") != conv["activeBinding"].get("model"):
                b_ch = session.build_binding_reconciliation_change(changes, stamp=stamp)
                if b_ch is not None:
                    changes.append(b_ch)
            session.commit_with_timeline_point(
                changes,
                kind="conversation-turn",
                fallback_reasons=({conversation_id: fb_r} if fb_r else None),
            )
            if absorbed_ids:
                drv._steer_queue[:] = [
                    it for it in drv._steer_queue if it.get("request_id") not in absorbed_ids
                ]
                drv._interrupt_queue[:] = [
                    it for it in drv._interrupt_queue if it.get("request_id") not in absorbed_ids
                ]
                if not drv._interrupt_queue:
                    drv._interrupt_event.clear()
            return {
                "record": clone(upd_conv),
                "applied": "immediate",
                "model": eff_model,
                "effort": eff_effort,
            }

        max_seq = max(int(d.get("sequence", 0)) for d in pending_q)
        if session._pending_directive_seq < max_seq:
            session._pending_directive_seq = max_seq
        session._pending_directive_seq += 1
        req_id = f"cfg_{new_ref()[:12]}"
        pd_rec = {
            "conversationId": conversation_id,
            "requestId": req_id,
            "control": "followUp",
            "behaviors": clone(behaviors),
            "options": {"cancelRunningTools": False, "cascadeChildren": True},
            "hasMessage": False,
            "status": "queued",
            "sequence": session._pending_directive_seq,
            "createdAt": stamp,
        }
        session.commit_changes([pending_directive_change(pd_rec)])
        should_drain_after_commit = True
        return {
            "record": clone(conv),
            "applied": "queued",
            "model": eff_model,
            "effort": eff_effort,
        }

    res = await session.run_with_commit_lock(_commit)
    if should_drain_after_commit:
        await drain_one_follow_up(session, conversation_id)
    session.notify_state_change()
    return res


async def close_conversation_subtree(
    session: Any,
    conversation_id: str,
    *,
    required_ancestor: str | None = None,
) -> dict[str, Any]:
    """Convergent, race-free, cancellation-safe subtree close kernel shared by host API & ``conversation_close``.

    Returns ``{"record": ConversationRecord, "closedSubtreeCount": int, "alreadyClosed": bool}``.
    """
    session.ensure_compatible()

    marked_ids: set[str] = set()

    def _mark_closing_locked(ids: list[str]) -> None:
        for cid in ids:
            if cid not in marked_ids:
                marked_ids.add(cid)
                session._closing_conversations[cid] = session._closing_conversations.get(cid, 0) + 1

    def _release_closing_sync() -> bool:
        had_marked = bool(marked_ids)
        for cid in marked_ids:
            cur = session._closing_conversations.get(cid, 0) - 1
            if cur <= 0:
                session._closing_conversations.pop(cid, None)
            else:
                session._closing_conversations[cid] = cur
        marked_ids.clear()
        return had_marked

    cancelled_hitl: list[dict[str, Any]] = []
    cleanup_bg_ids: list[str] = []
    result_payload: dict[str, Any] | None = None
    did_settle = False

    try:
        while True:
            def _step_locked() -> tuple[str, list[str], dict[str, Any] | None]:
                conv = session.get_conversation(conversation_id)
                if conv is None:
                    raise ServiceError("conversation-not-found", 404, {"conversationId": conversation_id})
                root_id = session.root_conversation_id()
                if conversation_id == root_id:
                    raise ServiceError("cannot-close-root", 409, {"conversationId": root_id})
                if required_ancestor is not None:
                    if not session.conversations.is_descendant(required_ancestor, conversation_id):
                        raise ServiceError(
                            "not-descendant",
                            403,
                            {"callerId": required_ancestor, "targetId": conversation_id},
                        )

                subtree = session.conversations._subtree_nodes(conversation_id)
                all_ids = [n["conversationId"] for n in subtree]
                _mark_closing_locked(all_ids)

                # Quiesce ALL subtree nodes (including already-closed intermediates) BEFORE fast-return!
                live_ids = [
                    tid
                    for tid in all_ids
                    if (
                        ((d := session.drivers.get(tid)) is not None and d.is_running)
                        or session.compactor.is_running(tid)
                    )
                ]
                if live_ids:
                    return ("quiesce", all_ids, None)

                stamp = now()
                phase1_prio: list[dict[str, Any]] = []
                phase1_rest: list[dict[str, Any]] = []
                phase2_bundles: list[tuple[dict[str, Any], list[dict[str, Any]], int, str]] = []
                phase3: list[dict[str, Any]] = []
                had_business_settlement = False
                closed_count = 0

                for tid in all_ids:
                    info = collect_conversation_stop_settlement_locked(
                        session, tid, closing=True, stamp=stamp
                    )
                    if info["phase1_close_change"] is not None:
                        if tid == conversation_id:
                            phase1_prio.append(info["phase1_close_change"])
                        else:
                            phase1_rest.append(info["phase1_close_change"])
                    if info["phase2_msg_bundle"] is not None:
                        phase2_bundles.append(info["phase2_msg_bundle"])
                    phase3.extend(info["phase3_settlements"])
                    cancelled_hitl.extend(info["cancelled_hitl"])
                    if info["had_business_settlement"]:
                        had_business_settlement = True
                    if info["became_closed"]:
                        closed_count += 1

                # OTP DOWN: atomically settle all open delegations targeting the closed subtree.
                del_changes, wg_remove_refs = build_close_delegation_settlements(
                    session.journal.records,
                    closing_cids=set(all_ids),
                    stamp=stamp,
                )
                if del_changes:
                    phase3.extend(del_changes)
                    had_business_settlement = True

                fg_ch = maybe_reset_foreground_on_close(
                    session.journal.records, set(all_ids), stamp=stamp
                )
                if fg_ch is not None:
                    phase1_prio.append(fg_ch)

                existing_intent_ids = [
                    tid
                    for tid in all_ids
                    if isinstance(
                        (ri := session.journal.records.get(subtree_close_key(tid))),
                        dict,
                    )
                    and ri.get("status") == "closing"
                ]
                if phase1_prio or phase1_rest or phase2_bundles or phase3 or existing_intent_ids:
                    commit_bounded_settlement_batches(
                        session,
                        phase1_priority=phase1_prio,
                        phase1_rest=phase1_rest,
                        phase2_per_conv_messages=phase2_bundles,
                        phase3_settlements=phase3,
                        final_receipt_changes=(
                            [subtree_close_clear_change(tid) for tid in existing_intent_ids]
                            if existing_intent_ids
                            else None
                        ),
                        multi_batch_intent_open=[
                            subtree_close_change(conversation_id, started_at=stamp)
                        ],
                        multi_batch_intent_close=[subtree_close_clear_change(conversation_id)],
                        emit_safe_point=had_business_settlement or bool(existing_intent_ids),
                        kind="conversation-turn",
                    )

                if wg_remove_refs:
                    session.wait_graph.remove_delegations(wg_remove_refs)

                final_rec = session.get_conversation(conversation_id)
                assert final_rec is not None
                return (
                    "done",
                    all_ids,
                    {
                        "record": clone(final_rec),
                        "closedSubtreeCount": closed_count,
                        "alreadyClosed": closed_count == 0,
                    },
                )

            action, ids_snapshot, payload = await session.run_with_commit_lock(_step_locked)
            if action == "done":
                assert payload is not None
                result_payload = payload
                cleanup_bg_ids = ids_snapshot
                did_settle = True
                break

            for tid in ids_snapshot:
                drv = session.drivers.get(tid)
                if drv is not None and drv.is_running:
                    await drv.abort_for_cancel()
                await session.compactor.cancel_conversation(tid)
    finally:
        had_marked = _release_closing_sync()
        if cancelled_hitl:
            session.interactions.finalize_settled_records(cancelled_hitl)
        if did_settle or had_marked:
            session.notify_state_change()

    if cleanup_bg_ids:
        await session._stop_background_tasks_shielded(cleanup_bg_ids)
    assert result_payload is not None
    return result_payload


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

        max_children = parent_deleg.get("maxActiveChildren", 0)
        non_closed = len(session.conversations.children_of(parent_cid, include_closed=False))
        pending_count = session._pending_spawn_counts_by_parent.get(parent_cid, 0)
        if non_closed + pending_count >= max_children:
            raise ServiceError("max-active-children", 409, {"parentId": parent_cid, "limit": max_children})

        derive_child_tool_pool(
            parent_conv=parent,
            child_profile=profile,
            surface=session.surface,
            requested_tools=args.get("tools"),
        )

        has_req_model = "model" in args
        req_model = args["model"] if has_req_model else None
        has_req_effort = "effort" in args
        req_effort = args["effort"] if has_req_effort else UNSET_BINDING_FIELD
        pre_binding, _, _ = resolve_initial_binding(
            profile,
            session.providers,
            requested_model=req_model,
            effort=req_effort,
        )

        surf = session.surface
        parent_binding = parent.get("activeBinding") or {}
        parent_model, parent_effort, _ = resolve_effective_binding(
            parent_profile, parent_binding, session.providers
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
            parent = session.get_conversation(parent_cid)
            parent_turn = session.journal.records.get(f"conv:{parent_cid}:turn:{turn_id}")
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

            max_children = parent_deleg.get("maxActiveChildren", 0)
            non_closed = len(session.conversations.children_of(parent_cid, include_closed=False))
            sibling_pending = max(0, session._pending_spawn_counts_by_parent.get(parent_cid, 1) - 1)
            if non_closed + sibling_pending >= max_children:
                raise ServiceError("max-active-children", 409, {"parentId": parent_cid, "limit": max_children})

            eff_retention = args.get("retention") or parent_deleg.get("defaultRetention") or profile.retention
            if eff_retention not in ("persistent", "ephemeral"):
                raise ServiceError("invalid-input", 400, {"retention": eff_retention})
            depth = parent["depth"] + 1
            own_max_depth = (profile.delegation or {}).get("maxDepth", 0)
            remaining_depth = min(max(0, parent["remainingDepth"] - 1), own_max_depth)
            if "remainingDepth" in args and type(args["remainingDepth"]) is int:
                remaining_depth = min(remaining_depth, max(0, args["remainingDepth"]))

            child_tool_pool = derive_child_tool_pool(
                parent_conv=parent,
                child_profile=profile,
                surface=session.surface,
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
                session.providers,
                requested_model=final_model,
                effort=final_effort,
                max_output_tokens=final_max_out,
            )

            # Live Phase-2 skill catalog & allowed-set re-validation
            surf = session.surface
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
                    commit_seq=session.journal.seq + 1,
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
    child_prof = session.profiles.get(rec["profileKey"])
    eff_model, eff_effort, _ = resolve_effective_binding(
        child_prof, rec.get("activeBinding"), session.providers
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
