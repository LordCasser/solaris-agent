"""ConversationRegistry enforcing topology, ToolPool convergence, reparent invariants, and delegated spawn."""

from __future__ import annotations

import asyncio
import inspect
from typing import Any

from ..definitions.config_options import CONVERSATION_ID
from ..errors import ServiceError
from ..records import binding as binding_rec
from ..records.conversation import (
    CONVERSATION_PREFIX,
    SESSION_META_KEY,
    conversation_change,
    session_meta_change,
    validate_conversation_metadata,
    validate_tool_pool_record,
)
from ..records.task_board import build_initial_task_board, task_board_change
from ..runtime.context.selection import validate_model_for_profile
from ..runtime.execution.boundary import CallbackContext
from ..surface.tool_pool import derive_child_tool_pool
from ..util.ids import new_ref
from ..util.json_copy import clone
from ..util.time import now
from .conversation import ConversationHandle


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

                if (from_delegation or parent_deleg is not None) and parent["remainingDepth"] <= 0:
                    raise ServiceError("delegation-depth-exceeded", 409, {"parentId": parent_id})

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
        """Atomically reparent ``conversation_id`` under ``new_parent_id`` enforcing all 4 structural invariants."""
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

            if target.get("parentId") != new_parent_id:
                np_profile = self._session.get_profile(new_parent["profileKey"])
                np_deleg = np_profile.delegation
                if np_deleg is not None:
                    non_closed = len(self.children_of(new_parent_id, include_closed=False))
                    pending_spawns = self._session._pending_spawn_counts_by_parent.get(new_parent_id, 0)
                    if non_closed + pending_spawns >= np_deleg.get("maxActiveChildren", 0):
                        raise ServiceError("max-active-children", 409, {"parentId": new_parent_id})

            subtree = self._subtree_nodes(conversation_id)
            max_rel_depth = max(node["depth"] - target["depth"] for node in subtree)
            if new_parent["remainingDepth"] < 1 + max_rel_depth:
                raise ServiceError("conversation-depth-exceeded", 409)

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
        """Close a non-active conversation (releasing its slot in parent's maxActiveChildren)."""
        self._session._ensure_open()
        drv = self._session.drivers.get(conversation_id)
        if drv is not None and drv.is_running:
            await self._session.cancel_conversation(conversation_id, cascade_children=True)
        else:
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


async def spawn_child_conversation(
    session: Any,
    parent_cid: str,
    turn_id: str,
    _call_ref: str,
    args: dict[str, Any],
    *,
    call_cancel: asyncio.Event | None = None,
) -> dict[str, Any]:
    """Pre-validate delegation & reserve ID + child slot BEFORE awaiting ``resolve_spawn_metadata``."""
    session.ensure_compatible()

    def _precheck_and_reserve() -> tuple[str, str, dict[str, Any] | None]:
        parent = session.get_conversation(parent_cid)
        if parent is None:
            raise ServiceError("conversation-not-found", 404, {"conversationId": parent_cid})
        if parent.get("lifecycle") == "closed":
            raise ServiceError("conversation-closed", 409, {"conversationId": parent_cid})
        parent_profile = session.get_profile(parent["profileKey"])
        parent_deleg = parent_profile.delegation
        if parent_deleg is None:
            raise ServiceError("delegation-disabled", 403)

        profile_id = args["profileId"]
        profile = session.get_profile(profile_id)
        allowed_profiles = parent_deleg.get("allowedProfiles") or []
        if profile_id not in allowed_profiles:
            raise ServiceError("delegation-profile-not-allowed", 400, {"profileId": profile_id})

        cid = args.get("conversationId") or f"conv_{new_ref()[:12]}"
        if not isinstance(cid, str) or CONVERSATION_ID.fullmatch(cid) is None:
            raise ServiceError("invalid-input", 400, {"conversationId": cid})
        if session.get_conversation(cid) is not None or cid in session._pending_spawn_ids:
            raise ServiceError("conversation-already-exists", 409, {"conversationId": cid})

        eff_retention = args.get("retention") or parent_deleg.get("defaultRetention") or profile.retention
        if eff_retention not in ("persistent", "ephemeral"):
            raise ServiceError("invalid-input", 400, {"retention": eff_retention})

        if parent["remainingDepth"] <= 0:
            raise ServiceError("delegation-depth-exceeded", 409, {"parentId": parent_cid})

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

        chosen_model = args.get("model") if args.get("model") is not None else profile.models["default"]
        validate_model_for_profile(profile, session.providers, chosen_model)

        session._pending_spawn_ids.add(cid)
        session._pending_spawn_counts_by_parent[parent_cid] = pending_count + 1
        session._pending_spawn_profiles[cid] = profile_id
        session._pending_spawn_models[cid] = (profile_id, chosen_model)
        parent_meta = clone(parent["metadata"]) if isinstance(parent.get("metadata"), dict) else None
        return cid, parent["profileKey"], parent_meta

    reserved_cid, parent_profile_id, parent_meta = await session.run_with_commit_lock(_precheck_and_reserve)

    try:
        if session._resolve_spawn_metadata is None:
            resolved_metadata = parent_meta
        else:
            hook_ctx = CallbackContext({
                "sessionId": session.session_id,
                "session_id": session.session_id,
                "parentConversationId": parent_cid,
                "parent_conversation_id": parent_cid,
                "parentProfileId": parent_profile_id,
                "parent_profile_id": parent_profile_id,
                "parentMetadata": clone(parent_meta) if parent_meta is not None else None,
                "parent_metadata": clone(parent_meta) if parent_meta is not None else None,
                "childConversationId": reserved_cid,
                "child_conversation_id": reserved_cid,
                "profileId": args["profileId"],
                "profile_id": args["profileId"],
            })
            raw_meta = session._resolve_spawn_metadata(hook_ctx)
            if inspect.isawaitable(raw_meta):
                raw_meta = await raw_meta
            if raw_meta is None:
                resolved_metadata = None
            else:
                resolved_metadata = validate_conversation_metadata(raw_meta)

        def _commit_spawn() -> dict[str, Any]:
            if session._closed or (call_cancel is not None and call_cancel.is_set()):
                raise ServiceError("cancelled", 499)
            parent = session.get_conversation(parent_cid)
            parent_turn = session.journal.records.get(f"conv:{parent_cid}:turn:{turn_id}")
            parent_drv = session.drivers.get(parent_cid)
            if (
                parent is None
                or parent.get("lifecycle") != "active"
                or not isinstance(parent_turn, dict)
                or parent_turn.get("status") != "running"
                or (parent_drv is not None and parent_drv.is_running and parent_drv._active_turn_id != turn_id)
            ):
                raise ServiceError("cancelled", 499)

            if session.get_conversation(reserved_cid) is not None:
                raise ServiceError("conversation-already-exists", 409, {"conversationId": reserved_cid})

            parent_profile = session.get_profile(parent["profileKey"])
            parent_deleg = parent_profile.delegation
            if parent_deleg is None:
                raise ServiceError("delegation-disabled", 403)
            profile_id = args["profileId"]
            profile = session.get_profile(profile_id)
            max_children = parent_deleg.get("maxActiveChildren", 0)
            non_closed = len(session.conversations.children_of(parent_cid, include_closed=False))
            if non_closed >= max_children:
                raise ServiceError("max-active-children", 409, {"parentId": parent_cid, "limit": max_children})

            eff_retention = args.get("retention") or parent_deleg.get("defaultRetention") or profile.retention
            depth = parent["depth"] + 1
            own_max_depth = (profile.delegation or {}).get("maxDepth", 0)
            remaining_depth = min(max(0, parent["remainingDepth"] - 1), own_max_depth)

            child_tool_pool = derive_child_tool_pool(
                parent_conv=parent,
                child_profile=profile,
                surface=session.surface,
                requested_tools=args.get("tools"),
            )

            chosen_model = args.get("model") if args.get("model") is not None else profile.models["default"]
            validate_model_for_profile(profile, session.providers, chosen_model)
            instructions = args.get("instructions")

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

            branch_id = (session.view().get("branch") or {}).get("branchId") or "main"
            stamp = now()
            conv_rec: dict[str, Any] = {
                "conversationId": reserved_cid,
                "parentId": parent_cid,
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
            if resolved_metadata is not None:
                conv_rec["metadata"] = clone(resolved_metadata)

            changes: list[dict[str, Any]] = [conversation_change(conv_rec)]
            meta = session.journal.records.get(SESSION_META_KEY) or {}
            root_pid = meta.get("rootProfileId", "")
            existing_profiles = {
                val["profileKey"]
                for key, val in session.journal.records.items()
                if key.startswith(CONVERSATION_PREFIX)
                and isinstance(val, dict)
                and isinstance(val.get("profileKey"), str)
            }
            if profile_id not in existing_profiles:
                existing_profiles.add(profile_id)
                new_hash = session._compute_impl_hash(root_pid, sorted(existing_profiles))
                changes.append({"id": binding_rec.BINDING_KEY, "value": binding_rec.record(new_hash, stamp)})

            session.commit_changes(changes)
            return conv_rec

        await session.run_with_commit_lock(_commit_spawn)
    finally:
        session._pending_spawn_ids.discard(reserved_cid)
        session._pending_spawn_profiles.pop(reserved_cid, None)
        session._pending_spawn_models.pop(reserved_cid, None)
        rem_count = session._pending_spawn_counts_by_parent.get(parent_cid, 0) - 1
        if rem_count <= 0:
            session._pending_spawn_counts_by_parent.pop(parent_cid, None)
        else:
            session._pending_spawn_counts_by_parent[parent_cid] = rem_count

    session.notify_state_change()
    handle = ConversationHandle(session, reserved_cid)
    if args.get("initialMessage"):
        if call_cancel is not None and call_cancel.is_set():
            raise ServiceError("cancelled", 499)
        await handle.submit(args["initialMessage"])
    rec = handle.record()
    return {
        "conversationId": handle.id,
        "profileId": rec["profileKey"],
        "retention": rec["retention"],
        "lifecycle": rec["lifecycle"],
        "depth": rec["depth"],
        "remainingDepth": rec["remainingDepth"],
        **({"metadata": clone(rec["metadata"])} if "metadata" in rec else {}),
    }
