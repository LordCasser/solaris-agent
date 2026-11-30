"""ConversationHandle and ConversationRegistry enforcing topology, ToolPool convergence, and reparent invariants."""

from __future__ import annotations

from typing import Any

from ..core.surface.views import (
    project_conversation_activity,
    project_conversation_context,
    project_last_response,
)
from ..definitions.config_options import CONVERSATION_ID
from ..errors import ServiceError
from ..records.conversation import (
    CONVERSATION_PREFIX,
    SESSION_META_KEY,
    conversation_change,
    load_conversation_messages,
    load_conversation_turns,
    session_meta_change,
    validate_conversation_metadata,
    validate_tool_pool_record,
)
from ..records.task_board import build_initial_task_board, task_board_change
from ..core.host_surface import derive_child_tool_pool
from ..util.ids import new_ref
from ..util.json_copy import clone
from ..util.time import now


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


class ConversationHandle:
    """Public handle bound to one ``conversationId`` inside a ``Session``."""

    def __init__(self, session: Any, conversation_id: str) -> None:
        self._session = session
        self.id = conversation_id

    def record(self) -> dict[str, Any]:
        self._session._ensure_open()
        rec = self._session.get_conversation(self.id)
        if rec is None:
            raise ServiceError("conversation-not-found", 404, {"conversationId": self.id})
        return clone(rec)

    def messages(self) -> list[dict[str, Any]]:
        self._session._ensure_open()
        return clone(load_conversation_messages(self._session.records, self.id))

    def turns(self) -> list[dict[str, Any]]:
        self._session._ensure_open()
        return clone(load_conversation_turns(self._session.records, self.id))

    def activity(self) -> dict[str, Any]:
        self._session._ensure_open()
        drv = self._session.drivers.get(self.id)
        return project_conversation_activity(
            self._session.records,
            self.id,
            live_phase=drv.phase if drv else None,
        )

    def context(self) -> dict[str, Any]:
        return self._session.context(self.id)

    def context_budget(self) -> dict[str, Any]:
        return self._session.context_budget(self.id)

    def response(self) -> dict[str, Any] | None:
        self._session._ensure_open()
        return project_last_response(self._session.records, self.id)

    def task_board(self) -> dict[str, Any] | None:
        return self._session.task_board(self.id)

    taskBoard = task_board

    def list_tools(
        self,
        filter: dict[str, Any] | None = None,
        *,
        owner: str | None = None,
        kind: str | None = None,
        group: str | None = None,
    ) -> list[dict[str, Any]]:
        return self._session.list_tools(
            self.id,
            filter,
            owner=owner,
            kind=kind,
            group=group,
        )

    listTools = list_tools

    async def steer(self, behaviors_or_content: str | list[dict[str, Any]], *, request_id: str | None = None) -> dict[str, Any]:
        behaviors = (
            [{"type": "message", "content": behaviors_or_content}]
            if isinstance(behaviors_or_content, str)
            else behaviors_or_content
        )
        return await self.directive("steer", behaviors, request_id=request_id)

    async def interrupt(
        self,
        behaviors: list[dict[str, Any]] | None = None,
        *,
        request_id: str | None = None,
        cancel_running_tools: bool = False,
    ) -> dict[str, Any]:
        return await self.directive(
            "interrupt",
            [] if behaviors is None else behaviors,
            request_id=request_id,
            cancel_running_tools=cancel_running_tools,
        )

    async def when_idle(self, *, timeout_s: float | None = None) -> None:
        await self._session.when_idle(timeout_s=timeout_s)

    async def submit(self, content: str | list[dict[str, Any]], *, request_id: str | None = None) -> dict[str, Any]:
        return await self._session.directive(
            "followUp",
            [{"type": "message", "content": content}],
            conversation_id=self.id,
            request_id=request_id,
        )

    async def directive(
        self,
        control: str,
        behaviors: list[dict[str, Any]],
        *,
        request_id: str | None = None,
        cancel_running_tools: bool = False,
        cascade_children: bool = True,
    ) -> dict[str, Any]:
        return await self._session.directive(
            control,
            behaviors,
            conversation_id=self.id,
            request_id=request_id,
            cancel_running_tools=cancel_running_tools,
            cascade_children=cascade_children,
        )

    async def cancel(self, *, cascade_children: bool = True, request_id: str | None = None) -> dict[str, Any]:
        return await self._session.cancel_conversation(
            self.id,
            cascade_children=cascade_children,
            request_id=request_id,
        )

    async def resume(self) -> dict[str, Any]:
        return await self._session.resume(conversation_id=self.id)

    async def compact(
        self,
        *,
        focus: str | None = None,
        model: str | None = None,
        tools_mode: str | None = None,
    ) -> dict[str, Any] | None:
        return await self._session.compact(
            conversation_id=self.id,
            focus=focus,
            model=model,
            tools_mode=tools_mode,
        )

    async def post_event(
        self,
        *,
        source: str,
        content: str,
        data: Any = None,
        artifact_refs: list[str] | None = None,
        coalesce_key: str | None = None,
        request_id: str | None = None,
        wake: str = "always",
    ) -> dict[str, Any]:
        return await self._session.post_event(
            source=source,
            content=content,
            conversation_id=self.id,
            data=data,
            artifact_refs=artifact_refs,
            coalesce_key=coalesce_key,
            request_id=request_id,
            wake=wake,
        )

    async def sideband(
        self,
        *,
        directive_prompt: str,
        model: str | None = None,
        effort: str | None = None,
        max_output_tokens: int | None = None,
        output_schema: dict[str, Any] | None = None,
        tools_mode: str = "inherit",
        on_complete: Any = None,
    ) -> dict[str, Any]:
        return await self._session.run_sideband_for(
            self.id,
            directive_prompt=directive_prompt,
            model=model,
            effort=effort,
            max_output_tokens=max_output_tokens,
            output_schema=output_schema,
            tools_mode=tools_mode,
            on_complete=on_complete,
        )

    async def probe(
        self,
        *,
        prompt: str,
        model: str | None = None,
        effort: str | None = None,
        max_output_tokens: int | None = None,
        output_schema: dict[str, Any] | None = None,
        tools_mode: str = "inherit",
    ) -> dict[str, Any]:
        """Pure read-only sideband inspection (zero writeback)."""
        return await self._session.run_sideband_for(
            self.id,
            directive_prompt=prompt,
            purpose="probe",
            model=model,
            effort=effort,
            max_output_tokens=max_output_tokens,
            output_schema=output_schema,
            tools_mode=tools_mode,
            on_complete=None,
        )

    async def close(self) -> dict[str, Any]:
        return await self._session.conversations.close(self.id)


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
        cid = meta.get("foregroundConversationId", "main")
        return ConversationHandle(self._session, cid)

    def list(self) -> list[dict[str, Any]]:
        self._session._ensure_open()
        out: list[dict[str, Any]] = []
        for key, val in self._session.records.items():
            if key.startswith(CONVERSATION_PREFIX) and isinstance(val, dict):
                out.append(clone(val))
        out.sort(key=lambda c: (c.get("createdAt", ""), c["conversationId"]))
        return out

    def children_of(self, parent_id: str, *, include_closed: bool = False) -> list[dict[str, Any]]:
        self._session._ensure_open()
        out: list[dict[str, Any]] = []
        for key, val in self._session.records.items():
            if key.startswith(CONVERSATION_PREFIX) and isinstance(val, dict):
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
            if conv.get("lifecycle") == "closed":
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
        instructions: str | None = None,
        metadata: dict[str, Any] | None = None,
        initial_tasks: list[dict[str, Any]] | None = None,
        from_delegation: bool = False,
    ) -> ConversationHandle:
        """Create a new Conversation enforcing ToolPool monotonic convergence, remainingDepth, and maxActiveChildren."""
        self._session.ensure_compatible()
        validated_metadata = validate_conversation_metadata(metadata)
        validated_custom_pool = (
            _normalize_host_tool_pool(tool_pool)
            if (not from_delegation and tool_pool is not None)
            else None
        )

        def _commit() -> str:
            profile = self._session.get_profile(profile_id)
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
                if parent.get("lifecycle") == "closed":
                    raise ServiceError("conversation-closed", 409, {"conversationId": parent_id})
                parent_profile = self._session.get_profile(parent["profileKey"])
                parent_deleg = parent_profile.delegation

                if from_delegation:
                    if parent_deleg is None:
                        raise ServiceError("delegation-disabled", 403)
                    allowed_profiles = parent_deleg.get("allowedProfiles") or []
                    if profile_id not in allowed_profiles:
                        raise ServiceError("delegation-profile-not-allowed", 400, {"profileId": profile_id})
                    if retention is None and parent_deleg.get("defaultRetention"):
                        eff_retention = parent_deleg["defaultRetention"]

                # Depth guard (enforced for delegation or whenever parent explicitly configured delegation)
                if (from_delegation or parent_deleg is not None) and parent["remainingDepth"] <= 0:
                    raise ServiceError("delegation-depth-exceeded", 409, {"parentId": parent_id})

                # P0-2 & [P1-1]: Enforce maxActiveChildren counting BOTH persisted non-closed children AND pending spawns!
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

            chosen_model = model if model is not None else profile.models["default"]
            from ..core.model.selection import validate_model_for_profile

            validate_model_for_profile(profile, self._session.providers, chosen_model)

            active_binding: dict[str, Any] = {
                "model": chosen_model,
                "instructions": instructions if instructions is not None else profile.instructions,
                "allowAskUser": bool((profile.human_interaction or {}).get("allowAskUser", False)),
                "loadedSkills": [],
            }
            if profile.models.get("defaultEffort") is not None:
                active_binding["effort"] = profile.models["defaultEffort"]
            if profile.models.get("maxOutputTokens") is not None:
                active_binding["maxOutputTokens"] = profile.models["maxOutputTokens"]
            if profile.limits.get("turnDurationMs") is not None:
                active_binding["turnDurationMs"] = profile.limits["turnDurationMs"]

            branch_id = (self._session.view().get("branch") or {}).get("branchId") or "main"
            stamp = now()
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
                "stagedBackfills": [],
                "messageCount": 0,
                "createdAt": stamp,
                "updatedAt": stamp,
            }
            if validated_metadata is not None:
                conv_rec["metadata"] = clone(validated_metadata)
            changes = [conversation_change(conv_rec)]
            if profile.task_board is not None:
                board_rec = build_initial_task_board(
                    conversation_id=cid,
                    initial_tasks=initial_tasks,
                    max_items=int(profile.task_board["maxItems"]),
                    commit_seq=self._session.journal.seq + 1,
                    created_at=stamp,
                )
                if board_rec is not None:
                    changes.append(task_board_change(board_rec))
            # Include newly created non-delegated child profile in session implementation binding atomically!
            from ..records import binding as binding_rec
            meta = self._session.records.get(SESSION_META_KEY) or {}
            root_pid = meta.get("rootProfileId", "")
            existing_profiles = {
                val["profileKey"]
                for key, val in self._session.records.items()
                if key.startswith(CONVERSATION_PREFIX) and isinstance(val, dict) and isinstance(val.get("profileKey"), str)
            }
            if profile_id not in existing_profiles:
                existing_profiles.add(profile_id)
                new_hash = self._session._compute_impl_hash(root_pid, sorted(existing_profiles))
                changes.append({"id": binding_rec.BINDING_KEY, "value": binding_rec.record(new_hash, stamp)})
            self._session.commit_changes(changes)
            return cid

        cid = await self._session.run_with_commit_lock(_commit)
        self._session.notify_state_change()
        return ConversationHandle(self._session, cid)

    async def reparent(self, conversation_id: str, new_parent_id: str) -> dict[str, Any]:
        """Atomically reparent ``conversation_id`` under ``new_parent_id`` enforcing all 4 structural invariants (P1-1)."""
        self._session.ensure_compatible()

        def _commit() -> dict[str, Any]:
            target = self._session.get_conversation(conversation_id)
            if target is None:
                raise ServiceError("conversation-not-found", 404, {"conversationId": conversation_id})
            if target.get("parentId") is None:
                raise ServiceError("invalid-reparent", 400, {"conversationId": conversation_id, "reason": "cannot-reparent-root"})
            new_parent = self._session.get_conversation(new_parent_id)
            if new_parent is None:
                raise ServiceError("conversation-not-found", 404, {"conversationId": new_parent_id})
            if target["lifecycle"] == "closed" or new_parent["lifecycle"] == "closed":
                raise ServiceError("conversation-closed", 409)
            if new_parent_id == conversation_id or self.is_descendant(conversation_id, new_parent_id):
                raise ServiceError("conversation-cycle", 400, {"conversationId": conversation_id, "newParentId": new_parent_id})

            # Enforce maxActiveChildren on new_parent (skip if already direct child of new_parent)
            if target.get("parentId") != new_parent_id:
                np_profile = self._session.get_profile(new_parent["profileKey"])
                np_deleg = np_profile.delegation
                if np_deleg is not None:
                    non_closed = len(self.children_of(new_parent_id, include_closed=False))
                    pending_spawns = self._session._pending_spawn_counts_by_parent.get(new_parent_id, 0)
                    if non_closed + pending_spawns >= np_deleg.get("maxActiveChildren", 0):
                        raise ServiceError("max-active-children", 409, {"parentId": new_parent_id})

            # Validate depth & monotonically tighten remainingDepth across entire moved subtree (P1-1)!
            subtree = self._subtree_nodes(conversation_id)
            depth_delta = (new_parent["depth"] + 1) - target["depth"]
            max_rel_depth = max(node["depth"] - target["depth"] for node in subtree)
            if new_parent["remainingDepth"] < 1 + max_rel_depth:
                raise ServiceError("conversation-depth-exceeded", 409)

            stamp = now()
            updated_map: dict[str, dict[str, Any]] = {}
            # BFS from target down so each parent's new remainingDepth is computed first!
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
                # P1-1: Monotonic tightening — remainingDepth can NEVER increase on reparent!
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
        """Close a non-active conversation (releasing its slot in parent's maxActiveChildren)."""
        self._session._ensure_open()
        drv = self._session.drivers.get(conversation_id)
        if drv is not None and drv.is_running:
            await self._session.cancel_conversation(conversation_id, cascade_children=True)
        else:
            # R2-P2-4: Cancel any in-flight compaction even when closing an idle conversation!
            await self._session.compactor.cancel_conversation(conversation_id)

        def _commit() -> dict[str, Any]:
            conv = self._session.get_conversation(conversation_id)
            if conv is None:
                raise ServiceError("conversation-not-found", 404, {"conversationId": conversation_id})
            if conv["lifecycle"] == "closed":
                return clone(conv)
            stamp = now()
            upd = clone(conv)
            upd["lifecycle"] = "closed"
            upd.pop("pauseReason", None)
            upd.pop("pauseNote", None)
            upd["closedAt"] = stamp
            upd["updatedAt"] = stamp
            self._session.commit_changes([conversation_change(upd)])
            return clone(upd)

        res = await self._session.run_with_commit_lock(_commit)
        self._session.notify_state_change()
        return res
