"""ConversationRegistry enforcing topology, ToolPool convergence, reparent invariants, terminate, and configure."""

from __future__ import annotations

from typing import Any

from ..definitions.config_options import CONVERSATION_ID
from ..definitions.skill import is_valid_skill_id
from ..errors import ServiceError
from ..records.conversation import (
    CONVERSATION_PREFIX,
    SESSION_META_KEY,
    conversation_change,
    find_open_subtree_reparents,
    session_meta_change,
    subtree_reparent_change,
    subtree_reparent_clear_change,
    validate_conversation_metadata,
    validate_tool_pool_record,
)
from ..records.task_board import build_initial_task_board, task_board_change
from ..runtime.context.selection import (
    UNSET_BINDING_FIELD,
    resolve_initial_binding,
)
from ..runtime.execution.commit_batches import (
    CLOSE_BATCH_CAP_BYTES,
    _TIMELINE_ENVELOPE_OVERHEAD_BYTES,
    _serialized_row_bytes,
    commit_bounded_changes,
)
from ..storage.journal_codec import MAX_RECORD_BYTES
from ..surface.tool_pool import derive_child_tool_pool
from ..util.ids import new_ref
from ..util.json_copy import clone
from ..util.time import now
from .configure import (
    configure_conversation,
    format_host_configure_receipt,
    parse_configure_patch,
)
from .conversation import ConversationHandle
from .spawn import _profile_allowed_and_default_skills
from .stop_settlement import terminate_conversation_subtree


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
        meta = self._session._journal.records.get(SESSION_META_KEY) or {}
        cid = meta.get("foregroundConversationId") or self._session.root_conversation_id()
        return ConversationHandle(self._session, cid)

    def list(self) -> list[dict[str, Any]]:
        self._session._ensure_open()
        out: list[dict[str, Any]] = []
        for key in self._session._journal.iter_keys_with_prefix(CONVERSATION_PREFIX):
            val = self._session._journal.records.get(key)
            if isinstance(val, dict):
                out.append(clone(val))
        out.sort(key=lambda c: (c.get("createdAt", ""), c["conversationId"]))
        return out

    def _children_of_raw(self, parent_id: str, *, include_closed: bool = False) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for key in self._session._journal.iter_keys_with_prefix(CONVERSATION_PREFIX):
            val = self._session._journal.records.get(key)
            if isinstance(val, dict):
                if val.get("parentId") == parent_id:
                    if include_closed or val.get("lifecycle") != "closed":
                        out.append(val)
        return out

    def children_of(self, parent_id: str, *, include_closed: bool = False) -> list[dict[str, Any]]:
        self._session._ensure_open()
        return [clone(val) for val in self._children_of_raw(parent_id, include_closed=include_closed)]

    def is_descendant(self, ancestor_id: str, target_id: str) -> bool:
        """True iff ``target_id`` is a STRICT descendant of ``ancestor_id``."""
        self._session._ensure_open()
        if ancestor_id == target_id:
            return False
        cur = self._session._peek_conversation(target_id)
        seen: set[str] = set()
        while cur is not None:
            pid = cur.get("parentId")
            if pid == ancestor_id:
                return True
            if pid is None or pid in seen:
                return False
            seen.add(pid)
            cur = self._session._peek_conversation(pid)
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
            rec = self._session._peek_conversation(cid)
            if rec is None:
                continue
            result.append(rec)
            for child in self._children_of_raw(cid, include_closed=True):
                queue.append(child["conversationId"])
        return result

    async def set_foreground(self, conversation_id: str) -> None:
        def _commit() -> None:
            conv = self._session.get_conversation(conversation_id)
            if conv is None:
                raise ServiceError("conversation-not-found", 404, {"conversationId": conversation_id})
            if conv.get("lifecycle") == "closed" or self._session.is_closing(conversation_id):
                raise ServiceError("conversation-closed", 409, {"conversationId": conversation_id})
            meta = clone(self._session._journal.records.get(SESSION_META_KEY) or {})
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
        """Create a new Conversation enforcing ToolPool convergence, skills/presets, remainingDepth, and maxOpenChildren."""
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
            open_reparents = find_open_subtree_reparents(self._session._journal.records)
            if open_reparents:
                target_parent_id = parent_id if parent_id is not None else sorted(open_reparents)[0]
                raise ServiceError(
                    "invalid-reparent",
                    409,
                    {"conversationId": target_parent_id, "reason": "reparent-recovery-pending"},
                )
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
                    max_children = parent_deleg.get("maxOpenChildren", 0)
                    non_closed = len(self.children_of(parent_id, include_closed=False))
                    pending_spawns = self._session._pending_spawn_counts_by_parent.get(parent_id, 0)
                    if non_closed + pending_spawns >= max_children:
                        raise ServiceError("max-open-children", 409, {"parentId": parent_id, "limit": max_children})

                depth = parent["depth"] + 1
                remaining_depth = min(max(0, parent["remainingDepth"] - 1), own_max_depth)

            surf = self._session._surface
            if validated_custom_pool is not None:
                child_tool_pool = clone(validated_custom_pool)
            else:
                child_tool_pool = derive_child_tool_pool(
                    parent_conv=parent,
                    child_profile=profile,
                    surface=surf,
                    requested_tools=tools,
                )

            binding_fields, _, _ = resolve_initial_binding(
                profile,
                surf.providers,
                requested_model=model,
                effort=effort,
                max_output_tokens=max_output_tokens,
            )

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
                    commit_seq=self._session._journal.seq + 1,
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
        """Atomically reparent ``conversation_id`` under ``new_parent_id`` enforcing all structural invariants (chunked ``<= 512 KiB`` resumable barrier when wide)."""
        self._session.ensure_compatible()

        def _commit() -> dict[str, Any]:
            if find_open_subtree_reparents(self._session._journal.records):
                raise ServiceError(
                    "invalid-reparent",
                    409,
                    {"conversationId": conversation_id, "reason": "reparent-recovery-pending"},
                )
            target = self._session._peek_conversation(conversation_id)
            if target is None:
                raise ServiceError("conversation-not-found", 404, {"conversationId": conversation_id})
            root_id = self._session.root_conversation_id()
            if conversation_id == root_id or target.get("parentId") is None:
                raise ServiceError("invalid-reparent", 409, {"conversationId": conversation_id, "reason": "cannot-reparent-root"})
            new_parent = self._session._peek_conversation(new_parent_id)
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
            for node in subtree:
                nid = node["conversationId"]
                if node.get("lifecycle") == "closed":
                    raise ServiceError(
                        "invalid-reparent",
                        409,
                        {
                            "conversationId": conversation_id,
                            "closedDescendantId": nid,
                            "reason": "subtree-contains-closed",
                        },
                    )
            if new_parent_id == conversation_id or self.is_descendant(conversation_id, new_parent_id):
                raise ServiceError("reparent-cycle", 409, {"conversationId": conversation_id, "newParentId": new_parent_id})

            if target.get("parentId") != new_parent_id:
                np_profile = self._session._peek_profile(new_parent["profileKey"])
                np_deleg = np_profile.delegation
                if np_deleg is not None:
                    limit = np_deleg.get("maxOpenChildren", 0)
                    non_closed = len(self._children_of_raw(new_parent_id, include_closed=False))
                    pending_spawns = self._session._pending_spawn_counts_by_parent.get(new_parent_id, 0)
                    if non_closed + pending_spawns >= limit:
                        raise ServiceError("max-open-children", 409, {"parentId": new_parent_id, "limit": limit})

            max_rel_depth = max(node["depth"] - target["depth"] for node in subtree)
            if new_parent["remainingDepth"] < 1 + max_rel_depth:
                raise ServiceError("max-depth-exceeded", 409)

            stamp = now()
            updated_map: dict[str, dict[str, Any]] = {}
            queue = [(conversation_id, new_parent["remainingDepth"], new_parent["depth"])]
            target_change: dict[str, Any] | None = None
            descendant_changes: list[dict[str, Any]] = []
            while queue:
                cid, parent_rem, parent_depth = queue.pop(0)
                node = self._session._peek_conversation(cid)
                if node is None:
                    continue
                node_prof = self._session._peek_profile(node["profileKey"])
                own_max = (node_prof.delegation or {}).get("maxDepth", 0)
                upd = clone(node)
                if cid == conversation_id:
                    upd["parentId"] = new_parent_id
                upd["depth"] = parent_depth + 1
                upd["remainingDepth"] = min(node["remainingDepth"], max(0, parent_rem - 1), own_max)
                upd["updatedAt"] = stamp
                updated_map[cid] = upd
                ch = conversation_change(upd)
                if cid == conversation_id:
                    target_change = ch
                else:
                    descendant_changes.append(ch)
                for child in sorted(
                    self._children_of_raw(cid, include_closed=True),
                    key=lambda c: c["conversationId"],
                ):
                    queue.append((child["conversationId"], upd["remainingDepth"], upd["depth"]))

            assert target_change is not None
            if not descendant_changes:
                # Leaf conversation (single record): commit directly in ONE atomic batch
                # without writing any subtree-reparent:* intent barrier.
                self._session.commit_changes([target_change])
            else:
                all_changes = [target_change, *descendant_changes]
                payload_cap = max(1, CLOSE_BATCH_CAP_BYTES - _TIMELINE_ENVELOPE_OVERHEAD_BYTES)
                if _serialized_row_bytes(all_changes) <= payload_cap:
                    self._session.commit_changes(all_changes)
                else:
                    upd_target = updated_map[conversation_id]
                    intent_open = subtree_reparent_change(
                        conversation_id,
                        new_parent_id=new_parent_id,
                        new_depth=upd_target["depth"],
                        new_remaining_depth=upd_target["remainingDepth"],
                        updated_at=stamp,
                    )
                    single_row_safe_cap = max(
                        1, MAX_RECORD_BYTES - _TIMELINE_ENVELOPE_OVERHEAD_BYTES
                    )
                    if _serialized_row_bytes([intent_open, target_change]) <= single_row_safe_cap:
                        # Batch 1: atomically publish durable subtree-reparent barrier + moved root target.
                        self._session.commit_changes([intent_open, target_change])
                    else:
                        # Oversized root target: split Batch 0 (barrier intent) and Batch 1 (target)
                        # so every committed physical row stays strictly within MAX_RECORD_BYTES.
                        self._session.commit_changes([intent_open])
                        self._session.commit_changes([target_change])
                    # Batch 2..N: BFS descendant chunks (<= 512 KiB; single large descendant owns its batch)
                    # + tombstone barrier on final batch.
                    commit_bounded_changes(
                        self._session,
                        descendant_changes,
                        tail_changes=[subtree_reparent_clear_change(conversation_id)],
                        emit_safe_point=False,
                    )
            return clone(updated_map[conversation_id])

        res = await self._session.run_with_commit_lock(_commit)
        self._session.notify_state_change()
        return res

    async def terminate(self, conversation_id: str) -> dict[str, Any]:
        """Idempotently and convergently terminate ``conversation_id`` and its full subtree (rejecting root with 409 cannot-close-root)."""
        res = await terminate_conversation_subtree(self._session, conversation_id)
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
        return format_host_configure_receipt(res)
