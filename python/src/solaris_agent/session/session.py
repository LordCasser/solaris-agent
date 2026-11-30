"""Unified Session coordinator: durable Directives, Conversations, HITL, Compaction, Rewind, and Recovery."""

import asyncio
import hashlib
import inspect
import json
from pathlib import Path
import re
from typing import Any, AsyncIterator, Callable

from ..core.conversation.delegation.wait_graph import DependencyWaitGraph
from ..core.conversation.inbox import load_queued_inbox
from ..core.execution.compaction import ConversationCompactor
from ..core.execution.turn_driver import CallbackContext, ConversationTurnDriver, _apply_binding_behaviors
from ..core.model.selection import validate_model_for_profile
from ..core.model.skill_catalog import LoadedSkillSnapshot
from ..core.sideband.sideband import run_sideband
from ..core.surface.views import (
    project_conversation_activity,
    project_live_conversation_budget_and_context,
    project_session_view,
    project_tool_facts,
    project_tool_value,
    project_watch_snapshot,
)
from ..core.surface.usage import project_usage
from ..core.tool.approval_gate import approval_timeout_receipt
from ..core.tool.ask_user import ask_user_fail_timeout_receipt, ask_user_timeout_receipt
from ..core.tool.background import BackgroundTaskManager
from ..core.tool.records import call_change, error_content
from ..core.tool.registry import assemble_conversation_tools
from ..core.tool.task_board import can_read_conversation_task_board
from ..definitions.config_options import CONVERSATION_ID
from ..definitions.tool import ToolDefinition, tool_fingerprint
from ..errors import ServiceError
from ..records import binding as binding_rec
from ..records.conversation import (
    CONVERSATION_PREFIX,
    SESSION_META_KEY,
    check_conversation_record,
    conversation_change,
    conversation_key,
    directive_change,
    directive_key,
    inbox_change,
    load_compaction_view,
    load_conversation_messages,
    load_conversation_turns,
    load_pending_directives,
    load_session_overrides,
    message_change,
    parse_turn_key,
    pending_directive_change,
    post_event_change,
    post_event_key,
    session_meta_change,
    session_overrides_change,
    turn_change,
    validate_conversation_metadata,
)
from ..records.interaction import interaction_change, load_interactions
from ..records.media import persist_content_parts
from ..records.task_board import load_task_board, parse_task_board_key
from ..core.host_surface import (
    IN_COMMIT_LOCK_SESSIONS,
    HostSurfaceSnapshot,
    compose_turn_surface,
    derive_child_tool_pool,
    diff_tools_changed_event,
    resolve_conversation_tool_states,
    validate_overrides_patch,
)
from ..storage.journal import Journal
from ..util.ids import new_ref
from ..util.json_copy import clone
from ..util.time import expired, now
from .directive import canonical_directive_fingerprint, normalize_and_validate_directive
from .interactions import InteractionChannel
from .registry import ConversationHandle, ConversationRegistry
from .timeline_commit import (
    commit_with_timeline,
    list_safe_points as _list_safe_points,
    point_ready,
    rewind_to_safe_point,
)
from .watch import WatchHub, WatchStream

_POST_EVENT_ARTIFACT_REF_RE = re.compile(r"^(?:[0-9a-f]{64}|p1\.[0-9a-f]{64})$")
_WAKE_RANK: dict[str, int] = {"never": 0, "if_active": 1, "always": 2}


def _merge_wake_mode(existing: Any, incoming: str) -> str:
    if isinstance(existing, str) and existing in _WAKE_RANK:
        return existing if _WAKE_RANK[existing] >= _WAKE_RANK[incoming] else incoming
    return incoming


def _is_session_artifact_reachable(records: dict[str, Any], ref: str) -> bool:
    for key, val in records.items():
        if key.startswith("call:") and isinstance(val, dict):
            if val.get("status") not in ("succeeded", "backgrounded"):
                continue
            ev = val.get("evidence")
            if isinstance(ev, dict) and ev.get("artifactRef") == ref:
                return True
            cont = val.get("continuation")
            if isinstance(cont, dict) and ref in (
                cont.get("p1"),
                cont.get("digest"),
                cont.get("artifactRef"),
                cont.get("callRef"),
            ):
                return True
            rparts = val.get("receiptParts")
            if isinstance(rparts, list) and any(
                isinstance(p, dict) and ref in (p.get("artifactRef"), p.get("sha256"))
                for p in rparts
            ):
                return True
        elif key.startswith("conv:") and ":msg:" in key and isinstance(val, dict):
            parts = val.get("parts")
            if isinstance(parts, list) and any(
                isinstance(p, dict) and ref in (p.get("artifactRef"), p.get("sha256"))
                for p in parts
            ):
                return True
    return False


class Session:
    """One persistent multi-Conversation agent session backed by an fsynced JSONL Journal."""

    def __init__(
        self,
        *,
        session_id: str,
        journal: Journal,
        get_surface: Callable[[], HostSurfaceSnapshot],
        acquire_tool_lease: Callable[[ToolDefinition], Callable[[], None]],
        resolve_credential: Callable[[str], Any],
        protocol: Any,
        compute_impl_hash: Callable[[str, list[str]], str],
        on_interaction: Callable[[dict[str, Any]], Any] | None = None,
        resolve_spawn_metadata: Callable[[dict[str, Any]], Any] | None = None,
        artifacts_dir: str | Path | None = None,
        skills_path: str | Path | None = None,
        skill_snapshot: LoadedSkillSnapshot | None = None,
        on_close: Callable[[str], None] | None = None,
    ) -> None:
        self.session_id = session_id
        self.journal = journal
        self._get_surface = get_surface
        self._acquire_tool_lease = acquire_tool_lease
        self._resolve_credential = resolve_credential
        self.protocol = protocol
        self._compute_impl_hash = compute_impl_hash
        self._resolve_spawn_metadata = resolve_spawn_metadata
        self._on_close = on_close
        self._closed = False
        self._resources_closed = False
        self._close_task: asyncio.Task[None] | None = None

        # Validate persisted schema v5 conversation records up-front
        for key, val in self.journal.records.items():
            if key.startswith(CONVERSATION_PREFIX) and val is not None:
                check_conversation_record(val)

        self.artifacts_dir = (
            Path(artifacts_dir)
            if artifacts_dir is not None
            else Path(journal.path).with_name(Path(journal.path).stem + ".artifacts")
        )
        self.skills_path: Path | None = Path(skills_path) if skills_path is not None else None
        self.skill_snapshot: LoadedSkillSnapshot = (
            skill_snapshot if skill_snapshot is not None else LoadedSkillSnapshot()
        )
        self._commit_lock = asyncio.Lock()
        self._state_listeners: list[Callable[[], None]] = []
        self._in_flight_directives: dict[tuple[str, str], asyncio.Future[dict[str, Any]]] = {}
        self._limit_overrides: dict[str, int] = {}
        self._memory_overrides: dict[str, dict[str, str]] = {"toolGroups": {}, "tools": {}}
        self._overrides_rev = 0
        self._pending_directive_seq = 0
        self._pending_spawn_ids: set[str] = set()
        self._pending_spawn_counts_by_parent: dict[str, int] = {}
        self._pending_spawn_profiles: dict[str, str] = {}
        self._pending_spawn_models: dict[str, tuple[str, str]] = {}

        self.watch_hub = WatchHub()
        self.wait_graph = DependencyWaitGraph()
        self.compactor = ConversationCompactor()
        max_bg = 8
        root_meta = self.journal.records.get(SESSION_META_KEY)
        if isinstance(root_meta, dict):
            rp = self.profiles.get(root_meta.get("rootProfileId"))
            if rp is not None and isinstance(rp.background, dict) and "maxTasks" in rp.background:
                max_bg = int(rp.background["maxTasks"])
        self.background_tasks = BackgroundTaskManager(max_tasks=max_bg)
        self.interactions = InteractionChannel(host=self, on_interaction=on_interaction)
        self.conversations = ConversationRegistry(self)
        self.drivers: dict[str, ConversationTurnDriver] = {}

    @property
    def surface(self) -> HostSurfaceSnapshot:
        return self._get_surface()

    @property
    def profiles(self) -> dict[str, Any]:
        return self._get_surface().profiles

    @property
    def providers(self) -> dict[str, dict[str, Any]]:
        return self._get_surface().providers

    @property
    def registered_tools(self) -> dict[str, ToolDefinition]:
        return self._get_surface().all_tools

    @property
    def core_tools(self) -> dict[str, ToolDefinition]:
        return self._get_surface().core_tools

    @property
    def workspace_instructions(self) -> str | None:
        return self._get_surface().workspace_instructions

    @property
    def overrides_rev(self) -> int:
        return self._overrides_rev

    def acquire_tool_lease(self, tdef: ToolDefinition) -> Callable[[], None]:
        return self._acquire_tool_lease(tdef)

    @property
    def records(self) -> dict[str, Any]:
        return self.journal.records

    def _ensure_open(self) -> None:
        if self._closed:
            raise ServiceError("session-closed", 503)

    def get_profile(self, profile_id: str) -> Any:
        prof = self.profiles.get(profile_id)
        if prof is None:
            raise ServiceError("unknown-profile", 404, {"profileId": profile_id})
        return prof

    def get_conversation(self, cid: str) -> dict[str, Any] | None:
        val = self.journal.records.get(conversation_key(cid))
        return val if isinstance(val, dict) else None

    def effective_limits(self, profile: Any) -> dict[str, int]:
        out = dict(profile.limits)
        out.update(self._limit_overrides)
        # Also include persisted session limit overrides if any
        meta = self.journal.records.get(SESSION_META_KEY)
        if isinstance(meta, dict) and isinstance(meta.get("limitOverrides"), dict):
            out.update(meta["limitOverrides"])
        return out

    def implementation_info(self) -> dict[str, Any]:
        meta = self.journal.records.get(SESSION_META_KEY) or {}
        root_pid = meta.get("rootProfileId", "")
        extra_profiles = sorted({
            val["profileKey"]
            for key, val in self.journal.records.items()
            if key.startswith(CONVERSATION_PREFIX) and isinstance(val, dict) and isinstance(val.get("profileKey"), str)
        })
        surf_profiles = self.profiles
        missing = sorted({
            pid
            for pid in ([root_pid] if root_pid else []) + extra_profiles
            if pid not in surf_profiles
        })
        bind = self.journal.records.get(binding_rec.BINDING_KEY)
        if missing:
            bound_hash = bind["boundHash"] if isinstance(bind, dict) else ""
            return {
                "boundHash": bound_hash,
                "availableHash": "",
                "compatible": False,
                "missingProfiles": missing,
            }
        available_hash = self._compute_impl_hash(root_pid, extra_profiles)
        bound_hash = bind["boundHash"] if isinstance(bind, dict) else available_hash
        return {
            "boundHash": bound_hash,
            "availableHash": available_hash,
            "compatible": bound_hash == available_hash,
        }

    def ensure_compatible(self) -> None:
        self._ensure_open()
        info = self.implementation_info()
        if not info["compatible"]:
            raise ServiceError(
                "implementation-incompatible",
                409,
                {"boundHash": info["boundHash"], "availableHash": info["availableHash"]},
            )

    async def run_with_commit_lock(self, fn: Callable[[], Any]) -> Any:
        self._ensure_open()
        async with self._commit_lock:
            self._ensure_open()
            token = IN_COMMIT_LOCK_SESSIONS.set(IN_COMMIT_LOCK_SESSIONS.get() | {self.session_id})
            try:
                res = fn()
                if inspect.isawaitable(res):
                    return await res
                return res
            finally:
                IN_COMMIT_LOCK_SESSIONS.reset(token)

    def is_busy(self) -> bool:
        """True if any TurnDriver is running or persisted journal state has open work (P1-1 / P2-3)."""
        if any(d.is_running for d in self.drivers.values()):
            return True
        return not point_ready(self.journal.records)

    def _commit_and_emit(
        self,
        changes: list[dict[str, Any]],
        *,
        kind: str = "conversation-turn",
        emit_safe_point: bool = False,
    ) -> int:
        prev_map: dict[str, Any] = {}
        for ch in changes:
            if isinstance(ch, dict) and isinstance(ch.get("id"), str):
                prev_map[ch["id"]] = self.journal.records.get(ch["id"])

        seq = commit_with_timeline(
            self.journal,
            changes,
            kind=kind,
            emit_safe_point=emit_safe_point,
        )
        if self._closed:
            return seq

        for ch in changes:
            if not isinstance(ch, dict):
                continue
            key = ch.get("id")
            val = ch.get("value")
            if not isinstance(key, str) or not isinstance(val, dict):
                continue
            prev = prev_map.get(key)

            parsed_turn = parse_turn_key(key)
            if parsed_turn is not None:
                prev_st = prev.get("status") if isinstance(prev, dict) else None
                new_st = val.get("status")
                if new_st != prev_st:
                    cid = val["conversationId"]
                    tid = val["turnId"]
                    rid = val.get("requestId")
                    if new_st == "running":
                        self.emit_watch({
                            "type": "turn_started",
                            "commitSeq": seq,
                            "conversationId": cid,
                            "turnId": tid,
                            "requestId": rid,
                        })
                    elif new_st == "completed":
                        self.emit_watch({
                            "type": "turn_completed",
                            "commitSeq": seq,
                            "conversationId": cid,
                            "turnId": tid,
                            "requestId": rid,
                            "output": clone(val.get("output")),
                            **({"outputKind": val["outputKind"]} if "outputKind" in val else {}),
                        })
                    elif new_st == "failed":
                        code = val.get("code") or (val.get("error") or {}).get("code") or "internal-error"
                        self.emit_watch({
                            "type": "turn_failed",
                            "commitSeq": seq,
                            "conversationId": cid,
                            "turnId": tid,
                            "requestId": rid,
                            "code": code,
                            **({"error": clone(val["error"])} if "error" in val else {}),
                        })
                    elif new_st == "cancelled":
                        self.emit_watch({
                            "type": "turn_cancelled",
                            "commitSeq": seq,
                            "conversationId": cid,
                            "turnId": tid,
                            "requestId": rid,
                        })
                continue

            if key.startswith(CONVERSATION_PREFIX):
                prev_lc = (
                    (prev.get("lifecycle"), prev.get("pauseReason"), prev.get("pauseNote"))
                    if isinstance(prev, dict)
                    else None
                )
                new_lc = (val.get("lifecycle"), val.get("pauseReason"), val.get("pauseNote"))
                if new_lc != prev_lc:
                    cid = val["conversationId"]
                    drv = self.drivers.get(cid)
                    lc = val.get("lifecycle", "idle")
                    default_phase = (
                        "Closed" if lc == "closed"
                        else "Paused" if lc == "paused"
                        else "Sampling" if lc == "active"
                        else "Idle"
                    )
                    phase = drv.phase if (drv is not None and drv.is_running) else default_phase
                    self.emit_watch({
                        "type": "conversation_state",
                        "commitSeq": seq,
                        "conversationId": cid,
                        "lifecycle": lc,
                        "phase": phase,
                        **({"pauseReason": val["pauseReason"]} if "pauseReason" in val else {}),
                        **({"pauseNote": val["pauseNote"]} if "pauseNote" in val else {}),
                    })
                continue

            if parse_task_board_key(key) is not None:
                self.emit_watch({
                    "type": "task_board",
                    "commitSeq": seq,
                    "conversationId": val["conversationId"],
                    "rev": val["rev"],
                    "activeHeadline": val["activeHeadline"],
                    "summary": clone(val["summary"]),
                    "items": clone(val["items"]),
                })
                continue

            if key.startswith("call:"):
                prev_sig = (
                    (prev.get("status"), bool(prev.get("dispatchStarted", False)), prev.get("interactionId"))
                    if isinstance(prev, dict)
                    else None
                )
                new_sig = (val.get("status"), bool(val.get("dispatchStarted", False)), val.get("interactionId"))
                if new_sig != prev_sig:
                    err = val.get("error")
                    self.emit_watch({
                        "type": "tool",
                        "commitSeq": seq,
                        "conversationId": val.get("conversationId"),
                        "turnId": val.get("turnId"),
                        "callRef": val.get("callRef"),
                        "callId": val.get("callId"),
                        "name": val.get("name"),
                        "status": val.get("status"),
                        "dispatchStarted": bool(val.get("dispatchStarted", False)),
                        **({"interactionId": val["interactionId"]} if "interactionId" in val else {}),
                        **({"errorCode": err["code"]} if isinstance(err, dict) and "code" in err else {}),
                    })
                continue

            if key.startswith("interaction:"):
                prev_ist = prev.get("status") if isinstance(prev, dict) else None
                new_ist = val.get("status")
                if new_ist != prev_ist:
                    self.emit_watch({
                        "type": "interaction",
                        "commitSeq": seq,
                        "conversationId": val.get("conversationId"),
                        "interaction": clone(val),
                    })

        return seq

    def commit_changes(self, changes: list[dict[str, Any]]) -> int:
        # P0-1: Every branch-scoped commit advances the active branch's timeline node chain!
        return self._commit_and_emit(changes, emit_safe_point=False)

    def commit_accounting_changes(self, changes: list[dict[str, Any]]) -> int:
        # R2-P1-1: Session-global request/attempt accounting MUST NOT advance timeline:current.head!
        return self.journal.append(changes)

    def commit_with_timeline_point(self, changes: list[dict[str, Any]], *, kind: str = "conversation-turn") -> int:
        return self._commit_and_emit(changes, kind=kind, emit_safe_point=True)

    async def resolve_credential_value(self, cred_ref: str) -> str:
        val = self._resolve_credential(cred_ref)
        if inspect.isawaitable(val):
            val = await val
        if not isinstance(val, str) or not val:
            raise ServiceError("invalid-credential", 503, {"credentialRef": cred_ref})
        return val

    def emit_watch(self, event: dict[str, Any]) -> None:
        self.watch_hub.emit(event)

    def subscribe_state_events(self, fn: Callable[[], None]) -> Callable[[], None]:
        self._state_listeners.append(fn)

        def _unsub() -> None:
            if fn in self._state_listeners:
                self._state_listeners.remove(fn)

        return _unsub

    def notify_state_change(self) -> None:
        for fn in list(self._state_listeners):
            try:
                fn()
            except Exception:
                pass

    def _driver_for(self, cid: str) -> ConversationTurnDriver:
        drv = self.drivers.get(cid)
        if drv is None:
            drv = ConversationTurnDriver(self, cid)
            self.drivers[cid] = drv
        return drv

    # ==================== Read-Only Views ====================

    def view(self) -> dict[str, Any]:
        self._ensure_open()
        return project_session_view(
            records=self.journal.records,
            implementation_info=self.implementation_info(),
            session_id=self.session_id,
        )

    def turns(self, conversation_id: str | None = None) -> list[dict[str, Any]]:
        self._ensure_open()
        cid = conversation_id or self.conversations.foreground().id
        return clone(load_conversation_turns(self.journal.records, cid))

    def messages(self, conversation_id: str | None = None) -> list[dict[str, Any]]:
        self._ensure_open()
        cid = conversation_id or self.conversations.foreground().id
        return clone(load_conversation_messages(self.journal.records, cid))

    def activity(self, conversation_id: str | None = None) -> dict[str, Any]:
        self._ensure_open()
        cid = conversation_id or self.conversations.foreground().id
        if self.get_conversation(cid) is None:
            raise ServiceError("conversation-not-found", 404, {"conversationId": cid})
        drv = self.drivers.get(cid)
        return project_conversation_activity(
            self.journal.records,
            cid,
            live_phase=drv.phase if drv else None,
        )

    def task_board(self, conversation_id: str | None = None) -> dict[str, Any] | None:
        self._ensure_open()
        cid = conversation_id or self.conversations.foreground().id
        if self.get_conversation(cid) is None:
            raise ServiceError("conversation-not-found", 404, {"conversationId": cid})
        return load_task_board(self.journal.records, cid)

    taskBoard = task_board

    def tool_facts(
        self,
        conversation_id: str | None = None,
        *,
        turn_id: str | None = None,
        limit: int | None = None,
        cursor: int = 0,
    ) -> list[dict[str, Any]]:
        self._ensure_open()
        return project_tool_facts(
            self.journal.records,
            conversation_id=conversation_id,
            turn_id=turn_id,
            limit=limit,
            cursor=cursor,
        )

    def tool_value(self, call_ref: str) -> Any:
        self._ensure_open()
        return project_tool_value(self.journal.records, self.artifacts_dir, call_ref)

    def usage(
        self,
        *,
        conversation_id: str | None = None,
        turn_id: str | None = None,
    ) -> dict[str, Any]:
        self._ensure_open()
        return project_usage(
            self.journal.records,
            conversation_id=conversation_id,
            turn_id=turn_id,
            commit_seq=self.journal.seq,
        )

    def safe_points(self, *, branch_id: str | None = None) -> list[dict[str, Any]]:
        self._ensure_open()
        return _list_safe_points(self.journal.records, branch_id=branch_id)["items"]

    def list_safe_points(
        self,
        *,
        branch_id: str | None = None,
        limit: int | None = None,
        cursor: int = 0,
    ) -> dict[str, Any]:
        self._ensure_open()
        return _list_safe_points(self.journal.records, branch_id=branch_id, limit=limit, cursor=cursor)

    def context(self, conversation_id: str | None = None) -> dict[str, Any]:
        self._ensure_open()
        cid = conversation_id or self.conversations.foreground().id
        _budget, ctx_view = project_live_conversation_budget_and_context(
            session=self,
            conversation_id=cid,
        )
        return ctx_view

    def context_budget(self, conversation_id: str | None = None) -> dict[str, Any]:
        self._ensure_open()
        cid = conversation_id or self.conversations.foreground().id
        budget, _ctx_view = project_live_conversation_budget_and_context(
            session=self,
            conversation_id=cid,
        )
        return budget

    def watch(self, *, conversation_id: str | None = None) -> WatchStream:
        self._ensure_open()
        snapshot = project_watch_snapshot(
            records=self.journal.records,
            session_id=self.session_id,
            commit_seq=self.journal.seq,
            drivers=self.drivers,
            conversation_id=conversation_id,
        )
        return self.watch_hub.subscribe(snapshot, conversation_id=conversation_id)

    # ==================== 3-Layer Session Overrides & Tool Enumeration ====================

    def overrides(self) -> dict[str, Any]:
        """Return current memory, session-journal, and merged effective overrides."""
        self._ensure_open()
        sess_ov = load_session_overrides(self.journal.records)
        mem_ov = self._memory_overrides
        eff_groups = {**(sess_ov.get("toolGroups") or {}), **(mem_ov.get("toolGroups") or {})}
        eff_tools = {**(sess_ov.get("tools") or {}), **(mem_ov.get("tools") or {})}
        return {
            "overridesRev": self._overrides_rev,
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

    async def set_overrides(
        self,
        patch: dict[str, Any],
        options: dict[str, Any] | None = None,
        *,
        scope: str | None = None,
    ) -> dict[str, Any]:
        """Update Layer 3 (`scope='memory'`, default) or Layer 2 (`scope='session'`) tool overrides."""
        self._ensure_open()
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

        # Reentrancy guard: prevent self-deadlock AND cross-session lock-order inversion!
        if IN_COMMIT_LOCK_SESSIONS.get():
            raise ServiceError("reentrant-surface-update", 409)

        def _apply() -> dict[str, Any]:
            surf = self.surface
            before_sess_ov = load_session_overrides(self.journal.records)
            before_mem_ov = self._memory_overrides
            before_states: dict[str, dict[str, Any]] = {}
            for key, val in self.journal.records.items():
                if not key.startswith(CONVERSATION_PREFIX) or not isinstance(val, dict):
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
                mg = dict(self._memory_overrides.get("toolGroups") or {})
                mt = dict(self._memory_overrides.get("tools") or {})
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
                self._memory_overrides = {"toolGroups": mg, "tools": mt}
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
                self.commit_changes([session_overrides_change(after_sess_ov)])

            self._overrides_rev += 1
            after_mem_ov = self._memory_overrides

            for key, val in self.journal.records.items():
                if not key.startswith(CONVERSATION_PREFIX) or not isinstance(val, dict):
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
                    overrides_rev=self._overrides_rev,
                    before=before_st,
                    after=after_st,
                )
                if ev is not None:
                    self.emit_watch(ev)

            return self.overrides()

        return await self.run_with_commit_lock(_apply)

    setOverrides = set_overrides

    def list_tools(
        self,
        conversation_id: str | None = None,
        filter: dict[str, Any] | None = None,
        *,
        owner: str | None = None,
        kind: str | None = None,
        group: str | None = None,
    ) -> list[dict[str, Any]]:
        """Enumerate mounted system tools and all registered tools with 6-state resolution for ``conversation_id``."""
        self._ensure_open()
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

        cid = conversation_id or self.conversations.foreground().id
        conv = self.get_conversation(cid)
        if conv is None:
            raise ServiceError("conversation-not-found", 404, {"conversationId": cid})
        profile = self.get_profile(conv["profileKey"])
        surf = self.surface
        sess_ov = load_session_overrides(self.journal.records)
        mem_ov = self._memory_overrides
        has_compaction_view = load_compaction_view(self.journal.records, cid) is not None
        has_inbox_artifacts = any(
            bool(m.get("artifactRefs"))
            for m in load_queued_inbox(self.journal.records, cid)
        )
        has_active_bg = self.background_tasks.has_active_for_conversation(cid)

        assembled = assemble_conversation_tools(
            profile=profile,
            conv_record=conv,
            surface=surf,
            memory_overrides=mem_ov,
            session_overrides=sess_ov,
            journal=self.journal,
            has_compaction_view=has_compaction_view,
            has_inbox_artifacts=has_inbox_artifacts,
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

    listTools = list_tools

    # ==================== Directives, Submit, Resume, Cancel ====================

    async def submit(
        self,
        content: str | list[dict[str, Any]],
        *,
        conversation_id: str | None = None,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        """Shorthand for ``directive('followUp', [{'type': 'message', 'content': content}])``."""
        return await self.directive(
            "followUp",
            [{"type": "message", "content": content}],
            conversation_id=conversation_id,
            request_id=request_id,
        )

    def _effective_directive_surface(self, cid: str, control: str) -> HostSurfaceSnapshot:
        """Return turn-pinned composed surface for mid-turn steer/interrupt; live surface otherwise."""
        if control in ("steer", "interrupt"):
            drv = self.drivers.get(cid)
            if drv is not None and drv.is_running and drv._pinned_core is not None:
                return compose_turn_surface(drv._pinned_core, self.surface)
        return self.surface

    async def directive(
        self,
        control: str,
        behaviors: list[dict[str, Any]],
        *,
        conversation_id: str | None = None,
        request_id: str | None = None,
        cancel_running_tools: bool = False,
        cascade_children: bool = True,
    ) -> dict[str, Any]:
        """Unified orthogonal Directive entry with single-flight idempotency and single-batch atomic commits."""
        self._ensure_open()
        cid = conversation_id or self.conversations.foreground().id
        req_id = request_id or new_ref()
        if not isinstance(req_id, str) or not req_id:
            raise ServiceError("invalid-request-id", 400)

        if control == "cancel":
            # R2-P1-3: Validate cancel behaviors, route through single-flight dedup, and pass exact fingerprint!
            conv_snap = self.get_conversation(cid)
            if conv_snap is None:
                raise ServiceError("conversation-not-found", 404, {"conversationId": cid})
            prof_snap = self.get_profile(conv_snap["profileKey"])
            parsed_cancel = normalize_and_validate_directive(
                control="cancel",
                behaviors=behaviors,
                conv=conv_snap,
                profile=prof_snap,
                providers=self.providers,
                surface=self.surface,
                options={"cancelRunningTools": cancel_running_tools, "cascadeChildren": cascade_children},
            )
            sf_key = (cid, req_id)
            existing_flight = self._in_flight_directives.get(sf_key)
            if existing_flight is not None:
                first_res = await asyncio.shield(existing_flight)
                if first_res.get("fingerprint") != parsed_cancel["fingerprint"]:
                    raise ServiceError("request-id-conflict", 409, {"requestId": req_id})
                return {
                    "requestId": req_id,
                    "conversationId": cid,
                    "control": "cancel",
                    "commitSeq": first_res["commitSeq"],
                    "replayed": True,
                }
            flight_fut: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
            flight_fut.add_done_callback(lambda f: f.exception() if not f.cancelled() else None)
            self._in_flight_directives[sf_key] = flight_fut
            try:
                def _check_cancel_replay() -> dict[str, Any] | None:
                    existing_d = self.journal.records.get(directive_key(cid, req_id))
                    if isinstance(existing_d, dict):
                        if existing_d.get("fingerprint") != parsed_cancel["fingerprint"]:
                            raise ServiceError("request-id-conflict", 409, {"requestId": req_id})
                        return {
                            "requestId": req_id,
                            "conversationId": cid,
                            "control": "cancel",
                            "commitSeq": existing_d["commitSeq"],
                            "fingerprint": parsed_cancel["fingerprint"],
                            "replayed": True,
                        }
                    return None

                replayed = await self.run_with_commit_lock(_check_cancel_replay)
                if replayed is not None:
                    if not flight_fut.done():
                        flight_fut.set_result(replayed)
                    return {k: v for k, v in replayed.items() if k != "fingerprint"}

                res = await self.cancel_conversation(
                    cid,
                    cascade_children=cascade_children,
                    request_id=req_id,
                    fingerprint=parsed_cancel["fingerprint"],
                )
                flight_payload = {**res, "fingerprint": parsed_cancel["fingerprint"]}
                if not flight_fut.done():
                    flight_fut.set_result(flight_payload)
                return res
            except BaseException as exc:
                if not flight_fut.done():
                    flight_fut.set_exception(exc)
                raise
            finally:
                if self._in_flight_directives.get(sf_key) is flight_fut:
                    self._in_flight_directives.pop(sf_key, None)

        self.ensure_compatible()

        # P0-8: Single-flight deduplication on concurrent identical (conversationId, requestId) calls!
        sf_key = (cid, req_id)
        existing_flight = self._in_flight_directives.get(sf_key)
        if existing_flight is not None:
            conv_snap = self.get_conversation(cid)
            if conv_snap is None:
                raise ServiceError("conversation-not-found", 404, {"conversationId": cid})
            dir_surf_snap = self._effective_directive_surface(cid, control)
            prof_snap = dir_surf_snap.profiles.get(conv_snap["profileKey"]) or self.get_profile(conv_snap["profileKey"])
            check_parsed = normalize_and_validate_directive(
                control=control,
                behaviors=behaviors,
                conv=conv_snap,
                profile=prof_snap,
                providers=dir_surf_snap.providers,
                surface=dir_surf_snap,
                options={"cancelRunningTools": cancel_running_tools, "cascadeChildren": cascade_children},
            )
            first_res = await asyncio.shield(existing_flight)
            if first_res.get("fingerprint") != check_parsed["fingerprint"]:
                raise ServiceError("request-id-conflict", 409, {"requestId": req_id})
            return {
                "requestId": req_id,
                "conversationId": cid,
                "control": control,
                "commitSeq": first_res["commitSeq"],
                "replayed": True,
                **({"turnId": first_res["turnId"]} if "turnId" in first_res else {}),
            }

        flight_fut: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        # Prevent "Future exception was never retrieved" warnings when no concurrent duplicate awaited it.
        flight_fut.add_done_callback(lambda f: f.exception() if not f.cancelled() else None)
        self._in_flight_directives[sf_key] = flight_fut
        try:
            res = await self._execute_directive(
                cid=cid,
                req_id=req_id,
                control=control,
                behaviors=behaviors,
                cancel_running_tools=cancel_running_tools,
                cascade_children=cascade_children,
            )
            if not flight_fut.done():
                flight_fut.set_result(res)
            return {k: v for k, v in res.items() if k != "fingerprint"}
        except BaseException as exc:
            if not flight_fut.done():
                flight_fut.set_exception(exc)
            raise
        finally:
            if self._in_flight_directives.get(sf_key) is flight_fut:
                self._in_flight_directives.pop(sf_key, None)

    async def _execute_directive(
        self,
        *,
        cid: str,
        req_id: str,
        control: str,
        behaviors: list[dict[str, Any]],
        cancel_running_tools: bool,
        cascade_children: bool,
    ) -> dict[str, Any]:
        cancelled_hitl: list[dict[str, Any]] = []
        launch_info: dict[str, Any] | None = None
        should_drain_replay = False

        def _commit() -> dict[str, Any]:
            nonlocal launch_info, should_drain_replay
            conv = self.get_conversation(cid)
            if conv is None:
                raise ServiceError("conversation-not-found", 404, {"conversationId": cid})
            dir_surf = self._effective_directive_surface(cid, control)
            profile = dir_surf.profiles.get(conv["profileKey"]) or self.get_profile(conv["profileKey"])
            parsed = normalize_and_validate_directive(
                control=control,
                behaviors=behaviors,
                conv=conv,
                profile=profile,
                providers=dir_surf.providers,
                surface=dir_surf,
                options={"cancelRunningTools": cancel_running_tools, "cascadeChildren": cascade_children},
            )

            # Check committed directive idempotency record
            prior = self.journal.records.get(directive_key(cid, req_id))
            if isinstance(prior, dict):
                if prior.get("fingerprint") != parsed["fingerprint"]:
                    raise ServiceError("request-id-conflict", 409, {"requestId": req_id})
                # P0-A: If replaying a durable queued pending-directive on a recovered idle conversation, drain it!
                pd_rec = self.journal.records.get(f"conv:{cid}:pending-directive:{req_id}")
                if isinstance(pd_rec, dict) and pd_rec.get("status") == "queued" and conv["lifecycle"] == "idle":
                    should_drain_replay = True
                return {
                    "requestId": req_id,
                    "conversationId": cid,
                    "control": control,
                    "commitSeq": prior["commitSeq"],
                    "fingerprint": parsed["fingerprint"],
                    "replayed": True,
                    **({"turnId": prior["turnId"]} if "turnId" in prior else {}),
                }

            if conv["lifecycle"] == "closed":
                raise ServiceError("conversation-closed", 409, {"conversationId": cid})

            # Persist any > 8 KiB multimodal image blocks to <artifacts_dir>/<sha256>.bin BEFORE journal append!
            for b in parsed["behaviors"]:
                if b["type"] == "message" and b.get("parts"):
                    b["parts"] = persist_content_parts(b["parts"], self.artifacts_dir)

            stamp = now()
            drv = self._driver_for(cid)

            # Case 1: Conversation is IDLE (not currently running a Turn) -> atomic opening batch!
            if conv["lifecycle"] == "idle" and not drv.is_running:
                if control == "interrupt" and not parsed["behaviors"]:
                    # interrupt([]) on idle -> no-op idempotent record
                    d_rec = {
                        "conversationId": cid,
                        "requestId": req_id,
                        "control": control,
                        "fingerprint": parsed["fingerprint"],
                        "commitSeq": self.journal.seq + 1,
                        "createdAt": stamp,
                    }
                    seq = self.commit_changes([directive_change(d_rec)])
                    return {
                        "requestId": req_id,
                        "conversationId": cid,
                        "control": control,
                        "commitSeq": seq,
                        "fingerprint": parsed["fingerprint"],
                    }

                upd_conv = clone(conv)
                upd_conv["activeBinding"] = _apply_binding_behaviors(upd_conv["activeBinding"], parsed["behaviors"])
                changes: list[dict[str, Any]] = []
                cursor = upd_conv["messageCount"]
                turn_id = new_ref() if parsed["hasMessage"] else None

                for b in parsed["behaviors"]:
                    if b["type"] == "message":
                        changes.append(
                            message_change(
                                cid,
                                {
                                    "index": cursor,
                                    "role": "user",
                                    "content": b["content"],
                                    **({"parts": b["parts"]} if b.get("parts") else {}),
                                    "turnId": turn_id,
                                    "requestId": req_id,
                                    "createdAt": stamp,
                                },
                            )
                        )
                        cursor += 1

                upd_conv["messageCount"] = cursor
                upd_conv["updatedAt"] = stamp

                d_rec: dict[str, Any] = {
                    "conversationId": cid,
                    "requestId": req_id,
                    "control": control,
                    "fingerprint": parsed["fingerprint"],
                    "commitSeq": self.journal.seq + 1,
                    "createdAt": stamp,
                }
                if turn_id is not None:
                    upd_conv["lifecycle"] = "active"
                    upd_conv.pop("pauseReason", None)
                    upd_conv.pop("pauseNote", None)
                    d_rec["turnId"] = turn_id
                    changes.append(
                        turn_change({
                            "turnId": turn_id,
                            "conversationId": cid,
                            "requestId": req_id,
                            "status": "running",
                            "createdAt": stamp,
                        })
                    )
                    launch_info = {"turn_id": turn_id, "request_id": req_id, "fresh_turn": True}

                changes.append(conversation_change(upd_conv))
                changes.append(directive_change(d_rec))
                # Single atomic JSONL line commits msg + activeBinding + turn + conv + directive!
                seq = self.commit_changes(changes)
                return {
                    "requestId": req_id,
                    "conversationId": cid,
                    "control": control,
                    "commitSeq": seq,
                    "fingerprint": parsed["fingerprint"],
                    **({"turnId": turn_id} if turn_id is not None else {}),
                }

            # Case 2: Conversation is PAUSED -> resume with new behaviors/message in ONE atomic batch!
            if conv["lifecycle"] == "paused" and not drv.is_running:
                upd_conv = clone(conv)
                upd_conv["activeBinding"] = _apply_binding_behaviors(upd_conv["activeBinding"], parsed["behaviors"])
                changes = []
                cursor = upd_conv["messageCount"]
                turns = load_conversation_turns(self.journal.records, cid)
                running_turn = next((t for t in reversed(turns) if t.get("status") == "running"), None)
                turn_id = running_turn["turnId"] if running_turn else new_ref()
                fresh = running_turn is None

                for b in parsed["behaviors"]:
                    if b["type"] == "message":
                        changes.append(
                            message_change(
                                cid,
                                {
                                    "index": cursor,
                                    "role": "user",
                                    "content": b["content"],
                                    **({"parts": b["parts"]} if b.get("parts") else {}),
                                    "turnId": turn_id,
                                    "requestId": req_id,
                                    "createdAt": stamp,
                                },
                            )
                        )
                        cursor += 1

                upd_conv["messageCount"] = cursor
                upd_conv["updatedAt"] = stamp
                if parsed["behaviors"]:
                    upd_conv["lifecycle"] = "active"
                    upd_conv.pop("pauseReason", None)
                    upd_conv.pop("pauseNote", None)
                    if fresh:
                        changes.append(
                            turn_change({
                                "turnId": turn_id,
                                "conversationId": cid,
                                "requestId": req_id,
                                "status": "running",
                                "createdAt": stamp,
                            })
                        )
                    launch_info = {"turn_id": turn_id, "request_id": req_id, "fresh_turn": fresh}

                d_rec = {
                    "conversationId": cid,
                    "requestId": req_id,
                    "control": control,
                    "turnId": turn_id,
                    "fingerprint": parsed["fingerprint"],
                    "commitSeq": self.journal.seq + 1,
                    "createdAt": stamp,
                }
                changes.append(conversation_change(upd_conv))
                changes.append(directive_change(d_rec))
                seq = self.commit_changes(changes)
                return {
                    "requestId": req_id,
                    "conversationId": cid,
                    "control": control,
                    "turnId": turn_id,
                    "commitSeq": seq,
                    "fingerprint": parsed["fingerprint"],
                }

            # Case 3: Conversation is ACTIVE -> durably commit PendingDirective + Directive in ONE atomic batch!
            max_q = self.effective_limits(profile).get("maxQueuedInputs")
            if max_q is not None and control == "followUp":
                cur_q = len(load_pending_directives(self.journal.records, cid, only_queued=True))
                if cur_q >= max_q:
                    raise ServiceError("queue-full", 429, {"limit": max_q})

            self._pending_directive_seq += 1
            pd_rec: dict[str, Any] = {
                "conversationId": cid,
                "requestId": req_id,
                "control": control,
                "behaviors": parsed["behaviors"],
                "options": parsed["options"],
                "hasMessage": parsed["hasMessage"],
                "status": "queued",
                "sequence": self._pending_directive_seq,
                "createdAt": stamp,
            }
            d_rec = {
                "conversationId": cid,
                "requestId": req_id,
                "control": control,
                "fingerprint": parsed["fingerprint"],
                "commitSeq": self.journal.seq + 1,
                "createdAt": stamp,
            }
            changes = [pending_directive_change(pd_rec), directive_change(d_rec)]

            # If interrupt with cancel_running_tools=True, atomically cancel pending HITL in the SAME commit batch!
            if control == "interrupt" and parsed["options"]["cancelRunningTools"]:
                hitl_ch, hitl_cancelled = self.interactions.build_cancel_changes_for_conversation(cid)
                changes.extend(hitl_ch)
                cancelled_hitl.extend(hitl_cancelled)

            seq = self.commit_changes(changes)

            if control == "steer":
                drv.enqueue_steer({
                    "request_id": req_id,
                    "behaviors": parsed["behaviors"],
                    "has_message": parsed["hasMessage"],
                })
            elif control == "interrupt":
                drv.enqueue_interrupt({
                    "request_id": req_id,
                    "behaviors": parsed["behaviors"],
                    "cancel_running_tools": parsed["options"]["cancelRunningTools"],
                })
            # control == "followUp" stays in durable pending-directive until Turn finishes to Idle (P0-6)!

            return {
                "requestId": req_id,
                "conversationId": cid,
                "control": control,
                "commitSeq": seq,
                "fingerprint": parsed["fingerprint"],
            }

        res = await self.run_with_commit_lock(_commit)
        if cancelled_hitl:
            self.interactions.finalize_settled_records(cancelled_hitl)
        if launch_info is not None:
            self._driver_for(cid).start_turn(
                turn_id=launch_info["turn_id"],
                request_id=launch_info["request_id"],
                fresh_turn=launch_info["fresh_turn"],
            )
        if should_drain_replay:
            await self._drain_one_follow_up(cid)
        self.notify_state_change()
        return res

    async def resume(self, *, conversation_id: str | None = None) -> dict[str, Any]:
        """Resume a Paused conversation (preserving Tier 1 quotas!) or drain queued directives on Idle."""
        self.ensure_compatible()
        cid = conversation_id or self.conversations.foreground().id
        launch_info: dict[str, Any] | None = None
        should_drain = False

        def _commit() -> dict[str, Any]:
            nonlocal launch_info, should_drain
            conv = self.get_conversation(cid)
            if conv is None:
                raise ServiceError("conversation-not-found", 404, {"conversationId": cid})
            if conv["lifecycle"] == "idle":
                if load_pending_directives(self.journal.records, cid, only_queued=True):
                    should_drain = True
                    return {"conversationId": cid, "status": "draining"}
                raise ServiceError("not-paused", 409, {"conversationId": cid, "lifecycle": "idle"})
            if conv["lifecycle"] != "paused":
                raise ServiceError("not-paused", 409, {"conversationId": cid, "lifecycle": conv["lifecycle"]})

            stamp = now()
            turns = load_conversation_turns(self.journal.records, cid)
            running_turn = next((t for t in reversed(turns) if t.get("status") == "running"), None)
            turn_id = running_turn["turnId"] if running_turn else new_ref()
            req_id = running_turn["requestId"] if running_turn else new_ref()
            fresh = running_turn is None

            upd = clone(conv)
            upd["lifecycle"] = "active"
            upd.pop("pauseReason", None)
            upd.pop("pauseNote", None)
            upd["updatedAt"] = stamp
            changes = [conversation_change(upd)]
            if fresh:
                changes.append(
                    turn_change({
                        "turnId": turn_id,
                        "conversationId": cid,
                        "requestId": req_id,
                        "status": "running",
                        "createdAt": stamp,
                    })
                )
            self.commit_changes(changes)
            launch_info = {"turn_id": turn_id, "request_id": req_id, "fresh_turn": fresh}
            return {"conversationId": cid, "turnId": turn_id, "status": "resumed"}

        res = await self.run_with_commit_lock(_commit)
        if launch_info is not None:
            self._driver_for(cid).start_turn(
                turn_id=launch_info["turn_id"],
                request_id=launch_info["request_id"],
                fresh_turn=launch_info["fresh_turn"],
            )
        if should_drain:
            await self._drain_one_follow_up(cid)
        self.notify_state_change()
        return res

    async def cancel_conversation(
        self,
        cid: str,
        *,
        cascade_children: bool = True,
        request_id: str | None = None,
        fingerprint: str | None = None,
    ) -> dict[str, Any]:
        """Universal cancel: allowed even when drifted (P2-2), commits HITL/turns/calls/directives in ONE batch (P1-B, P1-12)!"""
        self._ensure_open()
        if self.get_conversation(cid) is None:
            raise ServiceError("conversation-not-found", 404, {"conversationId": cid})

        target_ids = [cid]
        if cascade_children:
            queue = [cid]
            seen = {cid}
            while queue:
                cur = queue.pop(0)
                for child in self.conversations.children_of(cur, include_closed=False):
                    chid = child["conversationId"]
                    if chid not in seen:
                        seen.add(chid)
                        target_ids.append(chid)
                        queue.append(chid)

        # 1. Abort all live TurnDrivers and in-flight compactions first (outside commit_lock, P2-8).
        for tid in target_ids:
            drv = self.drivers.get(tid)
            if drv is not None and drv.is_running:
                await drv.abort_for_cancel()
            await self.compactor.cancel_conversation(tid)

        cancelled_hitl: list[dict[str, Any]] = []

        # 2. Single atomic JSONL batch commits ALL cancellations + timeline point!
        def _commit() -> dict[str, Any]:
            stamp = now()
            changes: list[dict[str, Any]] = []
            target_set = set(target_ids)

            for tid in target_ids:
                conv = self.get_conversation(tid)
                if conv is None:
                    continue
                # Cancel pending HITL
                h_ch, h_recs = self.interactions.build_cancel_changes_for_conversation(tid)
                changes.extend(h_ch)
                cancelled_hitl.extend(h_recs)

                # Cancel queued pending-directives
                for pd in load_pending_directives(self.journal.records, tid, only_queued=True):
                    changes.append(pending_directive_change({**pd, "status": "cancelled", "cancelledAt": stamp}))

                # Cancel ALL running turns (including Paused -> cancel()! P1-B!)
                active_turn_id = None
                active_req_id = None
                for t in load_conversation_turns(self.journal.records, tid):
                    if t.get("status") == "running":
                        active_turn_id = t["turnId"]
                        active_req_id = t.get("requestId")
                        changes.append(turn_change({**t, "status": "cancelled", "finishedAt": stamp}))

                # Settle surviving running calls & pair any unpaired assistant toolCalls!
                for key, val in self.journal.records.items():
                    if not key.startswith("call:") or not isinstance(val, dict):
                        continue
                    if val.get("conversationId") == tid and val.get("status") == "running":
                        rc = error_content("cancelled", "Conversation was cancelled.")
                        changes.append(
                            call_change({
                                **val,
                                "status": "failed",
                                "error": {"code": "cancelled"},
                                "receiptContent": rc,
                                "receiptIsError": True,
                                "finishedAt": stamp,
                            })
                        )

                upd = clone(conv)
                cursor = upd["messageCount"]
                # Pair any unpaired assistant tool calls in declaration order
                msgs = load_conversation_messages(self.journal.records, tid)
                paired_refs = {m.get("callRef") for m in msgs if m.get("role") == "tool" and m.get("callRef")}
                for m in msgs:
                    if m.get("role") == "assistant" and m.get("toolCalls"):
                        for tc in m["toolCalls"]:
                            cref = tc.get("callRef")
                            if cref and cref not in paired_refs:
                                paired_refs.add(cref)
                                call_obj = self.journal.records.get(f"call:{cref}")
                                rc = (
                                    call_obj.get("receiptContent")
                                    if isinstance(call_obj, dict) and call_obj.get("status") != "running" and isinstance(call_obj.get("receiptContent"), str)
                                    else error_content("cancelled", "Conversation was cancelled.")
                                )
                                is_err = (
                                    bool(call_obj.get("receiptIsError", False))
                                    if isinstance(call_obj, dict) and call_obj.get("status") != "running"
                                    else True
                                )
                                changes.append(
                                    message_change(
                                        tid,
                                        {
                                            "index": cursor,
                                            "role": "tool",
                                            "content": rc,
                                            "callRef": cref,
                                            "callId": tc["id"],
                                            "name": tc["name"],
                                            "isError": is_err,
                                            "turnId": m.get("turnId") or active_turn_id or "cancelled",
                                            "requestId": m.get("requestId") or active_req_id or "cancelled",
                                            "createdAt": stamp,
                                        },
                                    )
                                )
                                cursor += 1

                upd["messageCount"] = cursor
                upd.pop("pauseReason", None)
                upd.pop("pauseNote", None)
                if upd["lifecycle"] != "closed":
                    if upd.get("retention") == "ephemeral":
                        upd["lifecycle"] = "closed"
                        upd["closedAt"] = stamp
                    else:
                        upd["lifecycle"] = "idle"
                upd["updatedAt"] = stamp
                changes.append(conversation_change(upd))

            if request_id is not None:
                fp = (
                    fingerprint
                    if fingerprint is not None
                    else canonical_directive_fingerprint("cancel", [], {"cascadeChildren": cascade_children})
                )
                changes.append(
                    directive_change({
                        "conversationId": cid,
                        "requestId": request_id,
                        "control": "cancel",
                        "fingerprint": fp,
                        "commitSeq": self.journal.seq + 1,
                        "createdAt": stamp,
                    })
                )

            seq = self.commit_with_timeline_point(changes, kind="conversation-turn")
            return {
                "conversationId": cid,
                "cancelledConversations": list(target_set),
                "commitSeq": seq,
                **({"requestId": request_id} if request_id is not None else {}),
            }

        res = await self.run_with_commit_lock(_commit)
        if cancelled_hitl:
            self.interactions.finalize_settled_records(cancelled_hitl)
        self.notify_state_change()
        return res

    # ==================== Post-Turn Follow-Up Drain ====================

    def schedule_post_turn_drain(self, cid: str) -> None:
        if self._closed:
            return
        asyncio.create_task(self._drain_one_follow_up(cid))

    async def _drain_one_follow_up(self, cid: str) -> None:
        if self._closed:
            return
        launch_info: dict[str, Any] | None = None

        def _commit() -> None:
            nonlocal launch_info
            conv = self.get_conversation(cid)
            if conv is None or conv["lifecycle"] != "idle":
                return
            drv = self._driver_for(cid)
            if drv.is_running:
                return
            queued = load_pending_directives(self.journal.records, cid, only_queued=True)
            if not queued:
                wake_inbox = [m for m in load_queued_inbox(self.journal.records, cid) if m.get("wake") == "always"]
                if not wake_inbox:
                    return
                has_pending_ask_user = any(
                    r.get("kind") == "ask_user"
                    for r in load_interactions(self.journal.records, conversation_id=cid, status="pending")
                )
                if has_pending_ask_user:
                    return
                stamp = now()
                turn_id = new_ref()
                turn_req_id = f"event_{wake_inbox[0]['messageId'][:12]}"
                upd_conv = clone(conv)
                upd_conv["lifecycle"] = "active"
                upd_conv.pop("pauseReason", None)
                upd_conv.pop("pauseNote", None)
                upd_conv["updatedAt"] = stamp
                self.commit_changes([
                    turn_change({
                        "turnId": turn_id,
                        "conversationId": cid,
                        "requestId": turn_req_id,
                        "status": "running",
                        "createdAt": stamp,
                    }),
                    conversation_change(upd_conv),
                ])
                launch_info = {"turn_id": turn_id, "request_id": turn_req_id, "fresh_turn": True}
                return
            nxt = queued[0]
            stamp = now()
            upd_conv = clone(conv)
            behaviors = nxt.get("behaviors") or []
            upd_conv["activeBinding"] = _apply_binding_behaviors(upd_conv["activeBinding"], behaviors)
            changes: list[dict[str, Any]] = [
                pending_directive_change({**nxt, "status": "absorbed", "absorbedAt": stamp})
            ]
            cursor = upd_conv["messageCount"]
            turn_id = new_ref()
            for b in behaviors:
                if b.get("type") == "message":
                    changes.append(
                        message_change(
                            cid,
                            {
                                "index": cursor,
                                "role": "user",
                                "content": b["content"],
                                **({"parts": b["parts"]} if b.get("parts") else {}),
                                "turnId": turn_id,
                                "requestId": nxt["requestId"],
                                "createdAt": stamp,
                            },
                        )
                    )
                    cursor += 1
            upd_conv["messageCount"] = cursor
            upd_conv["lifecycle"] = "active"
            upd_conv.pop("pauseReason", None)
            upd_conv.pop("pauseNote", None)
            upd_conv["updatedAt"] = stamp
            changes.append(
                turn_change({
                    "turnId": turn_id,
                    "conversationId": cid,
                    "requestId": nxt["requestId"],
                    "status": "running",
                    "createdAt": stamp,
                })
            )
            changes.append(conversation_change(upd_conv))
            self.commit_changes(changes)
            launch_info = {"turn_id": turn_id, "request_id": nxt["requestId"], "fresh_turn": True}

        try:
            await self.run_with_commit_lock(_commit)
        except Exception:
            return
        if launch_info is not None:
            self._driver_for(cid).start_turn(
                turn_id=launch_info["turn_id"],
                request_id=launch_info["request_id"],
                fresh_turn=True,
            )
            self.notify_state_change()

    # ==================== Explicit Crash Recovery (SIGKILL) ====================

    def pair_unpaired_calls_locked(self, cid: str, turn_id: str, request_id: str) -> None:
        """Pair ALL unpaired assistant toolCalls in original declaration order using persisted CallRecords."""
        conv = self.get_conversation(cid)
        if conv is None:
            return
        msgs = load_conversation_messages(self.journal.records, cid)
        paired_refs = {m.get("callRef") for m in msgs if m.get("role") == "tool" and m.get("callRef")}
        changes: list[dict[str, Any]] = []
        cursor = conv["messageCount"]
        stamp = now()
        for m in msgs:
            if m.get("role") == "assistant" and m.get("toolCalls"):
                for tc in m["toolCalls"]:
                    cref = tc.get("callRef")
                    if not cref or cref in paired_refs:
                        continue
                    call_obj = self.journal.records.get(f"call:{cref}")
                    rc_parts: list[dict[str, Any]] | None = None
                    if isinstance(call_obj, dict) and call_obj.get("status") != "running":
                        rc = call_obj.get("receiptContent") or error_content("interrupted-by-crash", "Recovered terminal call.")
                        is_err = bool(call_obj.get("receiptIsError", call_obj.get("status") in ("failed", "not-executed")))
                        if isinstance(call_obj.get("receiptParts"), list) and call_obj["receiptParts"]:
                            rc_parts = call_obj["receiptParts"]
                    else:
                        rc = error_content("interrupted-by-crash", "Tool call interrupted by process crash.")
                        is_err = True
                    paired_refs.add(cref)
                    changes.append(
                        message_change(
                            cid,
                            {
                                "index": cursor,
                                "role": "tool",
                                "content": rc,
                                **({"parts": rc_parts} if rc_parts else {}),
                                "callRef": cref,
                                "callId": tc["id"],
                                "name": tc["name"],
                                "isError": is_err,
                                "turnId": m.get("turnId") or turn_id,
                                "requestId": m.get("requestId") or request_id,
                                "createdAt": stamp,
                            },
                        )
                    )
                    cursor += 1
        if changes:
            upd = clone(conv)
            upd["messageCount"] = cursor
            upd["updatedAt"] = stamp
            changes.append(conversation_change(upd))
            self.commit_changes(changes)

    async def recover(self) -> dict[str, Any]:
        """Explicit deterministic recovery after cold open / SIGKILL (P0-C, P0-11, P0-12)."""
        self._ensure_open()
        expired_hitl_recs: list[dict[str, Any]] = []
        resume_launches: list[dict[str, Any]] = []
        idle_to_drain: list[str] = []

        def _commit() -> dict[str, Any]:
            stamp = now()
            changes: list[dict[str, Any]] = []
            # P1-10: Skip conversations that already have a live running TurnDriver (double-recover idempotency!)
            live_running_cids = {cid for cid, d in self.drivers.items() if d.is_running}

            # 1. Partition pending interactions into offline-expired vs unexpired-live!
            pending_all = [
                rec
                for rec in load_interactions(self.journal.records, status="pending")
                if rec["conversationId"] not in live_running_cids
            ]
            expired_ids: dict[str, dict[str, Any]] = {}
            unexpired_by_id: dict[str, dict[str, Any]] = {}
            unexpired_by_cid: dict[str, list[dict[str, Any]]] = {}

            for rec in pending_all:
                if expired(rec["expiresAt"]):
                    exp_rec = {**rec, "status": "expired", "settledAt": stamp}
                    changes.append(interaction_change(exp_rec))
                    expired_ids[rec["interactionId"]] = exp_rec
                    expired_hitl_recs.append(exp_rec)
                else:
                    unexpired_by_id[rec["interactionId"]] = rec
                    unexpired_by_cid.setdefault(rec["conversationId"], []).append(rec)

            # 2. Repair running CallRecords (keeping calls attached to unexpired pending interactions or live drivers live!)
            updated_calls: dict[str, dict[str, Any]] = {}
            for key, val in self.journal.records.items():
                if not key.startswith("call:") or not isinstance(val, dict):
                    continue
                if val.get("conversationId") in live_running_cids:
                    continue
                if val.get("status") != "running":
                    continue
                iid = val.get("interactionId")
                if iid and iid in unexpired_by_id:
                    # Leave live for resumed interaction handling!
                    continue
                if iid and iid in expired_ids:
                    exp_inter = expired_ids[iid]
                    if exp_inter["kind"] == "tool_approval":
                        upd_call = {
                            **val,
                            "status": "failed",
                            "error": {"code": "approval-timed-out"},
                            "receiptContent": approval_timeout_receipt(),
                            "receiptIsError": True,
                            "finishedAt": stamp,
                        }
                    else:
                        tb = exp_inter.get("timeoutBehavior", "return_timeout_notice")
                        rc = ask_user_fail_timeout_receipt() if tb == "fail_tool" else ask_user_timeout_receipt()
                        upd_call = {
                            **val,
                            "status": "failed" if rc["isError"] else "succeeded",
                            "receiptContent": rc["content"],
                            "receiptIsError": rc["isError"],
                            **({"error": {"code": "ask-user-timed-out"}} if rc["isError"] else {"evidence": {"value": rc["value"]}}),
                            "finishedAt": stamp,
                        }
                else:
                    dispatched = bool(val.get("dispatchStarted", False))
                    status = "failed" if dispatched else "not-executed"
                    code = "interrupted-by-crash"
                    upd_call = {
                        **val,
                        "status": status,
                        "error": {"code": code},
                        "receiptContent": error_content(code, "Tool call interrupted by process crash."),
                        "receiptIsError": True,
                        "finishedAt": stamp,
                    }
                updated_calls[val["callRef"]] = upd_call
                changes.append(call_change(upd_call))

            # 3. Walk EVERY conversation to pair unpaired assistant toolCalls (P0-C: regardless of call.status!)
            recovered_convs: list[str] = []
            compatible = self.implementation_info()["compatible"]
            for key, val in self.journal.records.items():
                if not key.startswith(CONVERSATION_PREFIX) or not isinstance(val, dict):
                    continue
                cid = val["conversationId"]
                if cid in live_running_cids:
                    continue
                msgs = load_conversation_messages(self.journal.records, cid)
                paired_refs = {m.get("callRef") for m in msgs if m.get("role") == "tool" and m.get("callRef")}
                live_pending = unexpired_by_cid.get(cid, [])
                live_call_refs = {p["callRef"] for p in live_pending}

                # Find any unpaired calls
                has_unpaired = False
                has_live_unpaired = False
                for m in msgs:
                    if m.get("role") == "assistant" and m.get("toolCalls"):
                        for tc in m["toolCalls"]:
                            cref = tc.get("callRef")
                            if cref and cref not in paired_refs:
                                has_unpaired = True
                                if cref in live_call_refs:
                                    has_live_unpaired = True

                turns = load_conversation_turns(self.journal.records, cid)
                running_turn = next((t for t in reversed(turns) if t.get("status") == "running"), None)

                if has_live_unpaired and live_pending:
                    if compatible:
                        # Resume unexpired pending HITL interactions live on a TurnDriver!
                        t_id = running_turn["turnId"] if running_turn else live_pending[0]["turnId"]
                        r_id = running_turn["requestId"] if running_turn else new_ref()
                        pending_items = []
                        for inter in live_pending:
                            c_obj = self.journal.records.get(f"call:{inter['callRef']}")
                            if isinstance(c_obj, dict):
                                fut = self.interactions.attach_recovered_pending(inter)
                                pending_items.append({"call": clone(c_obj), "interaction": clone(inter), "settled": fut})
                        resume_launches.append({
                            "cid": cid,
                            "turn_id": t_id,
                            "request_id": r_id,
                            "pending_calls": pending_items,
                        })
                        recovered_convs.append(cid)
                        continue
                    # P1-10: Drifted session with live pending HITL MUST NOT split-brain (conv=idle + interaction=pending)!
                    # Hold the conversation paused in implementation-drift so host can cancel() cleanly and rebind().
                    if val.get("lifecycle") != "paused" or val.get("pauseReason") != "implementation-drift":
                        upd = clone(val)
                        upd["lifecycle"] = "paused"
                        upd["pauseReason"] = "implementation-drift"
                        upd.pop("pauseNote", None)
                        upd["updatedAt"] = stamp
                        changes.append(conversation_change(upd))
                    recovered_convs.append(cid)
                    continue

                # Pair ALL unpaired assistant toolCalls in declaration order right now!
                cursor = val["messageCount"]
                added_receipts = False
                if has_unpaired:
                    for m in msgs:
                        if m.get("role") == "assistant" and m.get("toolCalls"):
                            for tc in m["toolCalls"]:
                                cref = tc.get("callRef")
                                if not cref or cref in paired_refs:
                                    continue
                                paired_refs.add(cref)
                                c_obj = updated_calls.get(cref) or self.journal.records.get(f"call:{cref}")
                                if isinstance(c_obj, dict) and isinstance(c_obj.get("receiptContent"), str):
                                    rc = c_obj["receiptContent"]
                                    is_err = bool(c_obj.get("receiptIsError", c_obj.get("status") in ("failed", "not-executed")))
                                else:
                                    rc = error_content("interrupted-by-crash", "Tool call interrupted by process crash.")
                                    is_err = True
                                changes.append(
                                    message_change(
                                        cid,
                                        {
                                            "index": cursor,
                                            "role": "tool",
                                            "content": rc,
                                            "callRef": cref,
                                            "callId": tc["id"],
                                            "name": tc["name"],
                                            "isError": is_err,
                                            "turnId": m.get("turnId") or (running_turn["turnId"] if running_turn else "recovered"),
                                            "requestId": m.get("requestId") or (running_turn.get("requestId") if running_turn else "recovered"),
                                            "createdAt": stamp,
                                        },
                                    )
                                )
                                cursor += 1
                                added_receipts = True

                # If conversation was active (and had no live HITL): decide whether to resume expired-HITL turn or settle!
                if val["lifecycle"] == "active":
                    # If an offline-expired interaction belonged to this turn AND compatible, continue Turn so model sees timeout receipt!
                    had_offline_expired = any(r["conversationId"] == cid for r in expired_hitl_recs)
                    if had_offline_expired and running_turn is not None and self.implementation_info()["compatible"]:
                        if added_receipts:
                            upd = clone(val)
                            upd["messageCount"] = cursor
                            upd["updatedAt"] = stamp
                            changes.append(conversation_change(upd))
                        resume_launches.append({
                            "cid": cid,
                            "turn_id": running_turn["turnId"],
                            "request_id": running_turn["requestId"],
                            "pending_calls": None,
                        })
                        recovered_convs.append(cid)
                        continue

                    if running_turn is not None:
                        changes.append(
                            turn_change({
                                **running_turn,
                                "status": "failed",
                                "code": "interrupted-by-crash",
                                "error": {"code": "interrupted-by-crash", "message": "Turn interrupted by crash."},
                                "finishedAt": stamp,
                            })
                        )
                    upd = clone(val)
                    upd["messageCount"] = cursor
                    upd.pop("pauseReason", None)
                    upd.pop("pauseNote", None)
                    upd["lifecycle"] = "closed" if upd.get("retention") == "ephemeral" else "idle"
                    upd["updatedAt"] = stamp
                    changes.append(conversation_change(upd))
                    recovered_convs.append(cid)
                    if upd["lifecycle"] == "idle":
                        idle_to_drain.append(cid)
                elif added_receipts:
                    upd = clone(val)
                    upd["messageCount"] = cursor
                    upd["updatedAt"] = stamp
                    changes.append(conversation_change(upd))
                    recovered_convs.append(cid)
                elif val["lifecycle"] == "idle":
                    if load_pending_directives(self.journal.records, cid, only_queued=True):
                        idle_to_drain.append(cid)

            if changes:
                self.commit_with_timeline_point(changes, kind="conversation-turn")

            return {
                "recoveredConversations": recovered_convs,
                "expiredInteractions": [r["interactionId"] for r in expired_hitl_recs],
                "resumedInteractions": [r["interactionId"] for r in unexpired_by_id.values()],
            }

        res = await self.run_with_commit_lock(_commit)
        if expired_hitl_recs:
            self.interactions.finalize_settled_records(expired_hitl_recs)
        for item in resume_launches:
            self._driver_for(item["cid"]).start_turn(
                turn_id=item["turn_id"],
                request_id=item["request_id"],
                fresh_turn=False,
                recovered_pending_calls=item["pending_calls"],
            )
        if self.implementation_info()["compatible"]:
            for cid in idle_to_drain:
                await self._drain_one_follow_up(cid)
        self.notify_state_change()
        return res

    # ==================== Limits, Compaction, Rebind, Rewind, Sideband ====================

    async def update_limits(self, limits: dict[str, int]) -> dict[str, int]:
        """Update session-level quota watermarks (e.g. raising ``maxSessionTokens`` before ``resume()``)."""
        self._ensure_open()
        if not isinstance(limits, dict):
            raise ServiceError("invalid-limits", 400)
        key_map = {
            "maxSessionTokens": ("maxSessionTokens", "max_session_tokens"),
            "maxTurnSteps": ("maxTurnSteps", "max_turn_steps"),
            "maxTurnModelCalls": ("maxTurnModelCalls", "max_turn_model_calls"),
            "maxTurnToolCalls": ("maxTurnToolCalls", "max_turn_tool_calls"),
            "turnDurationMs": ("turnDurationMs", "turn_duration_ms"),
            "maxQueuedInputs": ("maxQueuedInputs", "max_queued_inputs"),
            "streamIdleTimeoutMs": ("streamIdleTimeoutMs", "stream_idle_timeout_ms"),
            "toolExecutionTimeoutMs": ("toolExecutionTimeoutMs", "tool_execution_timeout_ms"),
        }
        parsed: dict[str, int] = {}
        for canonical, (camel, snake) in key_map.items():
            if camel in limits or snake in limits:
                val = limits.get(camel, limits.get(snake))
                if type(val) is not int or val < 1:
                    raise ServiceError("invalid-limits", 400, {"field": canonical})
                parsed[canonical] = val

        def _commit() -> dict[str, int]:
            self._limit_overrides.update(parsed)
            meta = clone(self.journal.records.get(SESSION_META_KEY) or {})
            overrides = dict(meta.get("limitOverrides") or {})
            overrides.update(parsed)
            meta["limitOverrides"] = overrides
            meta["updatedAt"] = now()
            self.commit_changes([session_meta_change(meta)])
            return overrides

        return await self.run_with_commit_lock(_commit)

    async def compact(
        self,
        conversation_id: str | None = None,
        *,
        focus: str | None = None,
        model: str | None = None,
        tools_mode: str | None = None,
    ) -> dict[str, Any] | None:
        self.ensure_compatible()
        if focus is not None and not isinstance(focus, str):
            raise ServiceError("invalid-input", 400, {"field": "focus"})
        if model is not None and (not isinstance(model, str) or not model.strip()):
            raise ServiceError("invalid-model", 400)
        if tools_mode is not None and tools_mode not in ("inherit", "disabled"):
            raise ServiceError("invalid-sideband", 400, {"field": "toolsMode", "value": tools_mode})
        cid = conversation_id or self.conversations.foreground().id
        if self.get_conversation(cid) is None:
            raise ServiceError("conversation-not-found", 404, {"conversationId": cid})
        return await self.compactor.run_manual(self, cid, focus=focus, model=model, tools_mode=tools_mode)

    async def create_conversation(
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
    ) -> ConversationHandle:
        return await self.conversations.create(
            profile_id=profile_id,
            parent_id=parent_id,
            conversation_id=conversation_id,
            retention=retention,
            tools=tools,
            tool_pool=tool_pool,
            model=model,
            instructions=instructions,
            metadata=metadata,
            initial_tasks=initial_tasks,
        )

    async def post_event(
        self,
        *,
        source: str,
        content: str,
        conversation_id: str | None = None,
        data: Any = None,
        artifact_refs: list[str] | None = None,
        coalesce_key: str | None = None,
        request_id: str | None = None,
        wake: str = "always",
    ) -> dict[str, Any]:
        """Enqueue a non-human async host event into durable Inbox with optional coalescing and safe wake."""
        self.ensure_compatible()
        if not isinstance(source, str) or not source.strip():
            raise ServiceError("invalid-input", 400, {"field": "source"})
        if not isinstance(content, str) or not content.strip():
            raise ServiceError("invalid-input", 400, {"field": "content"})
        if wake not in ("always", "if_active", "never"):
            raise ServiceError("invalid-input", 400, {"field": "wake"})
        if coalesce_key is not None and (not isinstance(coalesce_key, str) or not coalesce_key.strip()):
            raise ServiceError("invalid-input", 400, {"field": "coalesceKey"})
        if request_id is not None and (not isinstance(request_id, str) or not request_id.strip()):
            raise ServiceError("invalid-input", 400, {"field": "requestId"})

        norm_refs: list[str] | None = None
        if artifact_refs is not None:
            if not isinstance(artifact_refs, list):
                raise ServiceError("invalid-input", 400, {"field": "artifactRefs"})
            cleaned_refs: list[str] = []
            for r in artifact_refs:
                if not isinstance(r, str):
                    raise ServiceError("invalid-input", 400, {"field": "artifactRefs"})
                s = r.strip()
                if _POST_EVENT_ARTIFACT_REF_RE.fullmatch(s) is None:
                    raise ServiceError("invalid-input", 400, {"field": "artifactRefs"})
                cleaned_refs.append(s)
            norm_refs = list(dict.fromkeys(cleaned_refs))

        norm_data: dict[str, Any] | None = None
        if data is not None:
            if not isinstance(data, dict):
                raise ServiceError("invalid-input", 400, {"field": "data"})
            try:
                encoded_data = json.dumps(data, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
            except (TypeError, ValueError):
                raise ServiceError("invalid-input", 400, {"field": "data"}) from None
            if len(encoded_data.encode("utf-8")) > 65_536:
                raise ServiceError("invalid-input", 400, {"field": "data", "maxBytes": 65_536})
            norm_data = clone(data)

        cid = conversation_id or self.conversations.foreground().id
        fp_obj = {
            "conversationId": cid,
            "source": source,
            "content": content,
            "data": norm_data,
            "artifactRefs": norm_refs,
            "coalesceKey": coalesce_key,
            "wake": wake,
        }
        fp = hashlib.sha256(
            json.dumps(fp_obj, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")
        ).hexdigest()

        launch_turn: dict[str, str] | None = None
        notify_active_driver = False

        def _commit() -> dict[str, Any]:
            nonlocal launch_turn, notify_active_driver
            conv = self.get_conversation(cid)
            if conv is None:
                raise ServiceError("conversation-not-found", 404, {"conversationId": cid})

            if request_id is not None:
                prior = self.journal.records.get(post_event_key(cid, request_id))
                if isinstance(prior, dict):
                    if prior.get("fingerprint") != fp:
                        raise ServiceError("request-id-conflict", 409, {"requestId": request_id})
                    return {**clone(prior["receipt"]), "replayed": True}

            if conv.get("lifecycle") == "closed":
                raise ServiceError("target-closed", 409, {"conversationId": cid})

            if norm_refs:
                for ref in norm_refs:
                    if not _is_session_artifact_reachable(self.journal.records, ref):
                        raise ServiceError("artifact-not-found", 404, {"artifactRef": ref})

            stamp = now()
            queued = load_queued_inbox(self.journal.records, cid)
            existing_inbox = (
                next((m for m in queued if m.get("coalesceKey") == coalesce_key), None)
                if coalesce_key is not None
                else None
            )

            if existing_inbox is not None:
                coalesced = True
                coalesce_count = int(existing_inbox.get("coalesceCount", 1)) + 1
                merged_wake = _merge_wake_mode(existing_inbox.get("wake", "never"), wake)
                inbox_rec = dict(existing_inbox)
                inbox_rec["kind"] = "event"
                inbox_rec["source"] = source
                inbox_rec["content"] = content
                inbox_rec["wake"] = merged_wake
                inbox_rec.pop("wakeOnIdle", None)
                if data is not None:
                    inbox_rec["data"] = clone(norm_data)
                else:
                    inbox_rec.pop("data", None)
                merged_refs = list(
                    dict.fromkeys([*(existing_inbox.get("artifactRefs") or []), *(norm_refs or [])])
                )
                if merged_refs:
                    inbox_rec["artifactRefs"] = merged_refs
                else:
                    inbox_rec.pop("artifactRefs", None)
                inbox_rec["coalesceCount"] = coalesce_count
                inbox_rec["updatedAt"] = stamp
            else:
                coalesced = False
                coalesce_count = 1
                merged_wake = wake
                inbox_rec = {
                    "messageId": new_ref(),
                    "kind": "event",
                    "source": source,
                    "targetId": cid,
                    "content": content,
                    "status": "queued",
                    "wake": merged_wake,
                    "coalesceCount": 1,
                    "createdAt": stamp,
                    "updatedAt": stamp,
                }
                if coalesce_key is not None:
                    inbox_rec["coalesceKey"] = coalesce_key
                if data is not None:
                    inbox_rec["data"] = clone(norm_data)
                if norm_refs:
                    inbox_rec["artifactRefs"] = list(norm_refs)

            changes: list[dict[str, Any]] = [inbox_change(cid, inbox_rec)]

            has_pending_ask_user = any(
                r.get("kind") == "ask_user"
                for r in load_interactions(self.journal.records, conversation_id=cid, status="pending")
            )
            lifecycle = conv.get("lifecycle")
            is_paused = lifecycle == "paused"
            drv = self._driver_for(cid)
            woke = False

            if not is_paused and not has_pending_ask_user:
                if merged_wake == "always":
                    if lifecycle == "idle" and not drv.is_running:
                        turn_id = new_ref()
                        turn_req_id = request_id or f"event_{inbox_rec['messageId'][:12]}"
                        upd_conv = clone(conv)
                        upd_conv["lifecycle"] = "active"
                        upd_conv["updatedAt"] = stamp
                        changes.append(
                            turn_change({
                                "turnId": turn_id,
                                "conversationId": cid,
                                "requestId": turn_req_id,
                                "status": "running",
                                "createdAt": stamp,
                            })
                        )
                        changes.append(conversation_change(upd_conv))
                        launch_turn = {"turn_id": turn_id, "request_id": turn_req_id}
                        woke = True
                    elif drv.is_running:
                        drv._inbox_wake_pending = True
                        notify_active_driver = True
                        woke = True
                elif merged_wake == "if_active":
                    if drv.is_running:
                        drv._inbox_wake_pending = True
                        notify_active_driver = True
                        woke = True

            if is_paused:
                delivery = "queued_paused"
            elif launch_turn is not None:
                delivery = "woke_idle_turn"
            elif lifecycle == "idle" and not drv.is_running:
                delivery = "queued_idle"
            else:
                delivery = "queued_active_turn"

            next_seq = self.journal.seq + 1
            receipt: dict[str, Any] = {
                "conversationId": cid,
                "messageId": inbox_rec["messageId"],
                "status": "woken" if woke else "queued",
                "delivery": delivery,
                "woke": woke,
                "coalesced": coalesced,
                "coalesceCount": coalesce_count,
                "commitSeq": next_seq,
                "replayed": False,
            }
            if request_id is not None:
                receipt["requestId"] = request_id
            if launch_turn is not None:
                receipt["turnId"] = launch_turn["turn_id"]

            if request_id is not None:
                changes.append(
                    post_event_change({
                        "conversationId": cid,
                        "requestId": request_id,
                        "fingerprint": fp,
                        "receipt": clone(receipt),
                        "createdAt": stamp,
                    })
                )

            seq = self.commit_changes(changes)
            receipt["commitSeq"] = seq
            return receipt

        res = await self.run_with_commit_lock(_commit)
        if launch_turn is not None:
            self._driver_for(cid).start_turn(
                turn_id=launch_turn["turn_id"],
                request_id=launch_turn["request_id"],
                fresh_turn=True,
            )
            self.notify_state_change()
        elif notify_active_driver:
            self._driver_for(cid)._notify_boundary()
            self.notify_state_change()
        return res

    async def rebind(
        self,
        *,
        expected_commit_seq: int | None = None,
        expected_hash: str | None = None,
    ) -> dict[str, Any]:
        """Rebind session implementation fingerprint with optional CAS checks (P1-2 / P2-3)."""
        self._ensure_open()

        def _commit() -> dict[str, Any]:
            # P2-3: Refuse while any conversation has open work (active, paused with open turn/HITL/calls, or queued directives)
            if self.is_busy():
                raise ServiceError("session-busy", 409)
            if expected_commit_seq is not None and self.journal.seq != expected_commit_seq:
                raise ServiceError("stale-branch", 409, {"expectedCommitSeq": expected_commit_seq, "actual": self.journal.seq})
            info = self.implementation_info()
            missing = info.get("missingProfiles")
            if missing:
                raise ServiceError("profile-not-found", 404, {"profileId": missing[0]})
            if expected_hash is not None and info["availableHash"] != expected_hash:
                raise ServiceError("implementation-mismatch", 409, {"expectedHash": expected_hash, "availableHash": info["availableHash"]})
            rec = binding_rec.record(info["availableHash"], now())
            # Binding is session-global (does NOT create a timeline node or advance branch head).
            self.journal.append([{"id": binding_rec.BINDING_KEY, "value": rec}])
            return self.implementation_info()

        return await self.run_with_commit_lock(_commit)

    async def rewind(
        self,
        *,
        point_id: str,
        expected_head: dict[str, str] | None = None,
        operation_id: str | None = None,
    ) -> dict[str, Any]:
        """Rewind session timeline to a quiescent safe point with CAS and operationId idempotency (P1-3 / P2-3)."""
        self.ensure_compatible()

        def _reconcile_binding(root_pid: str, post_profiles: list[str]) -> dict[str, Any] | None:
            if root_pid and root_pid not in self.profiles:
                return None
            if any(pid not in self.profiles for pid in post_profiles):
                return None
            new_hash = self._compute_impl_hash(root_pid, post_profiles)
            cur_bind = self.journal.records.get(binding_rec.BINDING_KEY)
            if isinstance(cur_bind, dict) and cur_bind.get("boundHash") == new_hash:
                return None
            return {"id": binding_rec.BINDING_KEY, "value": binding_rec.record(new_hash, now())}

        def _commit() -> dict[str, Any]:
            if operation_id is not None:
                op_rec = self.journal.records.get(f"rewind-op:{operation_id}")
                if isinstance(op_rec, dict):
                    return rewind_to_safe_point(
                        journal=self.journal,
                        point_id=point_id,
                        expected_head=expected_head,
                        operation_id=operation_id,
                    )
            if self.is_busy():
                raise ServiceError("rewind-busy", 409)
            before_sess_ov = load_session_overrides(self.journal.records)
            res = rewind_to_safe_point(
                journal=self.journal,
                point_id=point_id,
                expected_head=expected_head,
                operation_id=operation_id,
                reconcile_binding=_reconcile_binding,
            )
            after_sess_ov = load_session_overrides(self.journal.records)
            if before_sess_ov != after_sess_ov:
                self._overrides_rev += 1
            return res

        res = await self.run_with_commit_lock(_commit)
        self.notify_state_change()
        return res

    async def run_sideband_for(
        self,
        cid: str,
        *,
        directive_prompt: str,
        purpose: str = "sideband",
        model: str | None = None,
        effort: str | None = None,
        max_output_tokens: int | None = None,
        output_schema: dict[str, Any] | None = None,
        tools_mode: str = "inherit",
        on_complete: Any = None,
    ) -> dict[str, Any]:
        self.ensure_compatible()
        return await run_sideband(
            host=self,
            conversation_id=cid,
            directive_prompt=directive_prompt,
            purpose=purpose,
            model=model,
            effort=effort,
            max_output_tokens=max_output_tokens,
            output_schema=output_schema,
            tools_mode=tools_mode,
            on_complete=on_complete,
        )

    # ==================== Delegation Host Hooks (called by ConversationTurnDriver) ====================

    async def spawn_child(
        self,
        parent_cid: str,
        turn_id: str,
        _call_ref: str,
        args: dict[str, Any],
        *,
        call_cancel: asyncio.Event | None = None,
    ) -> dict[str, Any]:
        """[P1-1]: Pre-validate delegation & reserve ID + child slot BEFORE awaiting ``resolve_spawn_metadata``."""
        self.ensure_compatible()

        def _precheck_and_reserve() -> tuple[str, str, dict[str, Any] | None]:
            parent = self.get_conversation(parent_cid)
            if parent is None:
                raise ServiceError("conversation-not-found", 404, {"conversationId": parent_cid})
            if parent.get("lifecycle") == "closed":
                raise ServiceError("conversation-closed", 409, {"conversationId": parent_cid})
            parent_profile = self.get_profile(parent["profileKey"])
            parent_deleg = parent_profile.delegation
            if parent_deleg is None:
                raise ServiceError("delegation-disabled", 403)

            profile_id = args["profileId"]
            profile = self.get_profile(profile_id)
            allowed_profiles = parent_deleg.get("allowedProfiles") or []
            if profile_id not in allowed_profiles:
                raise ServiceError("delegation-profile-not-allowed", 400, {"profileId": profile_id})

            cid = args.get("conversationId") or f"conv_{new_ref()[:12]}"
            if not isinstance(cid, str) or CONVERSATION_ID.fullmatch(cid) is None:
                raise ServiceError("invalid-input", 400, {"conversationId": cid})
            if self.get_conversation(cid) is not None or cid in self._pending_spawn_ids:
                raise ServiceError("conversation-already-exists", 409, {"conversationId": cid})

            eff_retention = args.get("retention") or parent_deleg.get("defaultRetention") or profile.retention
            if eff_retention not in ("persistent", "ephemeral"):
                raise ServiceError("invalid-input", 400, {"retention": eff_retention})

            if parent["remainingDepth"] <= 0:
                raise ServiceError("delegation-depth-exceeded", 409, {"parentId": parent_cid})

            max_children = parent_deleg.get("maxActiveChildren", 0)
            non_closed = len(self.conversations.children_of(parent_cid, include_closed=False))
            pending_count = self._pending_spawn_counts_by_parent.get(parent_cid, 0)
            if non_closed + pending_count >= max_children:
                raise ServiceError("max-active-children", 409, {"parentId": parent_cid, "limit": max_children})

            derive_child_tool_pool(
                parent_conv=parent,
                child_profile=profile,
                surface=self.surface,
                requested_tools=args.get("tools"),
            )

            chosen_model = args.get("model") if args.get("model") is not None else profile.models["default"]
            validate_model_for_profile(profile, self.providers, chosen_model)

            self._pending_spawn_ids.add(cid)
            self._pending_spawn_counts_by_parent[parent_cid] = pending_count + 1
            self._pending_spawn_profiles[cid] = profile_id
            self._pending_spawn_models[cid] = (profile_id, chosen_model)
            parent_meta = clone(parent["metadata"]) if isinstance(parent.get("metadata"), dict) else None
            return cid, parent["profileKey"], parent_meta

        reserved_cid, parent_profile_id, parent_meta = await self.run_with_commit_lock(_precheck_and_reserve)

        try:
            if self._resolve_spawn_metadata is None:
                resolved_metadata = parent_meta
            else:
                hook_ctx = CallbackContext({
                    "sessionId": self.session_id,
                    "session_id": self.session_id,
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
                raw_meta = self._resolve_spawn_metadata(hook_ctx)
                if inspect.isawaitable(raw_meta):
                    raw_meta = await raw_meta
                if raw_meta is None:
                    resolved_metadata = None
                else:
                    resolved_metadata = validate_conversation_metadata(raw_meta)

            def _commit_spawn() -> dict[str, Any]:
                if self._closed or (call_cancel is not None and call_cancel.is_set()):
                    raise ServiceError("cancelled", 499)
                parent = self.get_conversation(parent_cid)
                parent_turn = self.journal.records.get(f"conv:{parent_cid}:turn:{turn_id}")
                parent_drv = self.drivers.get(parent_cid)
                if (
                    parent is None
                    or parent.get("lifecycle") != "active"
                    or not isinstance(parent_turn, dict)
                    or parent_turn.get("status") != "running"
                    or (parent_drv is not None and parent_drv.is_running and parent_drv._active_turn_id != turn_id)
                ):
                    raise ServiceError("cancelled", 499)

                if self.get_conversation(reserved_cid) is not None:
                    raise ServiceError("conversation-already-exists", 409, {"conversationId": reserved_cid})

                parent_profile = self.get_profile(parent["profileKey"])
                parent_deleg = parent_profile.delegation
                if parent_deleg is None:
                    raise ServiceError("delegation-disabled", 403)
                profile_id = args["profileId"]
                profile = self.get_profile(profile_id)
                max_children = parent_deleg.get("maxActiveChildren", 0)
                non_closed = len(self.conversations.children_of(parent_cid, include_closed=False))
                if non_closed >= max_children:
                    raise ServiceError("max-active-children", 409, {"parentId": parent_cid, "limit": max_children})

                eff_retention = args.get("retention") or parent_deleg.get("defaultRetention") or profile.retention
                depth = parent["depth"] + 1
                own_max_depth = (profile.delegation or {}).get("maxDepth", 0)
                remaining_depth = min(max(0, parent["remainingDepth"] - 1), own_max_depth)

                child_tool_pool = derive_child_tool_pool(
                    parent_conv=parent,
                    child_profile=profile,
                    surface=self.surface,
                    requested_tools=args.get("tools"),
                )

                chosen_model = args.get("model") if args.get("model") is not None else profile.models["default"]
                validate_model_for_profile(profile, self.providers, chosen_model)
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

                branch_id = (self.view().get("branch") or {}).get("branchId") or "main"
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
                meta = self.journal.records.get(SESSION_META_KEY) or {}
                root_pid = meta.get("rootProfileId", "")
                existing_profiles = {
                    val["profileKey"]
                    for key, val in self.journal.records.items()
                    if key.startswith(CONVERSATION_PREFIX)
                    and isinstance(val, dict)
                    and isinstance(val.get("profileKey"), str)
                }
                if profile_id not in existing_profiles:
                    existing_profiles.add(profile_id)
                    new_hash = self._compute_impl_hash(root_pid, sorted(existing_profiles))
                    changes.append({"id": binding_rec.BINDING_KEY, "value": binding_rec.record(new_hash, stamp)})

                self.commit_changes(changes)
                return conv_rec

            await self.run_with_commit_lock(_commit_spawn)
        finally:
            self._pending_spawn_ids.discard(reserved_cid)
            self._pending_spawn_profiles.pop(reserved_cid, None)
            self._pending_spawn_models.pop(reserved_cid, None)
            rem_count = self._pending_spawn_counts_by_parent.get(parent_cid, 0) - 1
            if rem_count <= 0:
                self._pending_spawn_counts_by_parent.pop(parent_cid, None)
            else:
                self._pending_spawn_counts_by_parent[parent_cid] = rem_count

        self.notify_state_change()
        handle = ConversationHandle(self, reserved_cid)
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

    def resolve_observe_targets(self, caller_id: str, requested_ids: list[str] | None) -> list[str]:
        if requested_ids is not None:
            return list(requested_ids)
        return [c["conversationId"] for c in self.conversations.children_of(caller_id, include_closed=True)]

    def snapshot_observe_item(self, cid: str, *, caller_id: str | None = None) -> dict[str, Any] | None:
        conv = self.get_conversation(cid)
        if conv is None:
            return None
        turns = load_conversation_turns(self.journal.records, cid)
        last_turn = turns[-1] if turns else None
        out: dict[str, Any] = {
            "conversationId": cid,
            "parentId": conv.get("parentId"),
            "profileKey": conv["profileKey"],
            "retention": conv["retention"],
            "lifecycle": conv["lifecycle"],
            "messageCount": conv["messageCount"],
        }
        if "pauseReason" in conv:
            out["pauseReason"] = conv["pauseReason"]
        if "pauseNote" in conv:
            out["pauseNote"] = conv["pauseNote"]
        if "metadata" in conv:
            out["metadata"] = clone(conv["metadata"])
        if last_turn is not None:
            out["lastTurnStatus"] = last_turn.get("status")
            if last_turn.get("status") == "completed":
                out["lastOutput"] = last_turn.get("output")
                out["lastTurnOutput"] = last_turn.get("output")

        if caller_id is not None:
            caller_conv = self.get_conversation(caller_id)
            caller_prof = (
                self.profiles.get(caller_conv["profileKey"])
                if isinstance(caller_conv, dict)
                else None
            )
            target_prof = self.profiles.get(conv["profileKey"])
            if can_read_conversation_task_board(
                caller_id=caller_id,
                target_id=cid,
                caller_profile=caller_prof,
                target_profile=target_prof,
                is_descendant=self.is_descendant,
            ):
                board = load_task_board(self.journal.records, cid)
                out["activeHeadline"] = board["activeHeadline"] if board is not None else None
                if board is not None:
                    out["taskBoard"] = clone(board["summary"])
        return out

    def is_descendant(self, ancestor_id: str, target_id: str) -> bool:
        return self.conversations.is_descendant(ancestor_id, target_id)

    async def cancel_subtree(self, target_id: str) -> dict[str, Any]:
        return await self.cancel_conversation(target_id, cascade_children=True)

    async def run_peer_sideband(self, target_id: str, spec: dict[str, Any]) -> dict[str, Any]:
        return await run_sideband(
            host=self,
            conversation_id=target_id,
            directive_prompt=spec["directivePrompt"],
            purpose=spec.get("purpose", "sideband"),
            model=spec.get("model"),
            effort=spec.get("effort"),
            tools_mode=spec.get("toolsMode", spec.get("tools_mode", "inherit")),
            on_complete=spec.get("onComplete"),
        )

    def wake_peer(self, target_id: str, mode: str) -> bool:
        """Wake target peer after durable inbox delivery (called inside commit_lock!)."""
        conv = self.get_conversation(target_id)
        if conv is None or conv["lifecycle"] in ("closed", "paused"):
            return False
        if any(
            r.get("kind") == "ask_user"
            for r in load_interactions(self.journal.records, conversation_id=target_id, status="pending")
        ):
            return False
        drv = self._driver_for(target_id)
        if conv["lifecycle"] == "idle" and not drv.is_running:
            # Open a fresh turn to process the delivered inbox message!
            stamp = now()
            turn_id = new_ref()
            req_id = f"inbox_{new_ref()[:12]}"
            upd = clone(conv)
            upd["lifecycle"] = "active"
            upd["updatedAt"] = stamp
            self.commit_changes([
                turn_change({
                    "turnId": turn_id,
                    "conversationId": target_id,
                    "requestId": req_id,
                    "status": "running",
                    "createdAt": stamp,
                }),
                conversation_change(upd),
            ])
            drv.start_turn(turn_id=turn_id, request_id=req_id, fresh_turn=True)
            return True
        if drv.is_running:
            drv._inbox_wake_pending = True
            drv._notify_boundary()
            return True
        return False

    # ==================== Idle & Close ====================

    async def when_idle(self, *, timeout_s: float | None = None) -> None:
        """Await until all active TurnDrivers and queued follow-up drains settle."""
        self._ensure_open()
        loop = asyncio.get_running_loop()
        deadline = (loop.time() + timeout_s) if timeout_s is not None else None
        while True:
            running_tasks = [
                d._turn_task
                for d in list(self.drivers.values())
                if d._turn_task is not None and not d._turn_task.done()
            ]
            if not running_tasks:
                # Yield once so any just-scheduled post-turn drain task can start!
                await asyncio.sleep(0)
                running_tasks = [
                    d._turn_task
                    for d in list(self.drivers.values())
                    if d._turn_task is not None and not d._turn_task.done()
                ]
                if not running_tasks:
                    # Also check if any idle conversation still has queued pending-directives or wakeOnIdle inbox events
                    pending_idle = [
                        val["conversationId"]
                        for key, val in self.journal.records.items()
                        if key.startswith(CONVERSATION_PREFIX)
                        and isinstance(val, dict)
                        and val.get("lifecycle") == "idle"
                        and (
                            load_pending_directives(self.journal.records, val["conversationId"], only_queued=True)
                            or (
                                any(m.get("wake") == "always" for m in load_queued_inbox(self.journal.records, val["conversationId"]))
                                and not any(
                                    r.get("kind") == "ask_user"
                                    for r in load_interactions(
                                        self.journal.records,
                                        conversation_id=val["conversationId"],
                                        status="pending",
                                    )
                                )
                            )
                        )
                    ]
                    if not pending_idle:
                        return
                    for cid in pending_idle:
                        await self._drain_one_follow_up(cid)
                    continue
            # P0-3: Check raw remaining time BEFORE clamping to 1ms so timeout_s actually fires!
            if deadline is not None:
                raw_rem = deadline - loop.time()
                if raw_rem <= 0:
                    raise TimeoutError("when_idle timed out")
                rem: float | None = max(0.001, raw_rem)
            else:
                rem = None
            await asyncio.wait(running_tasks, timeout=rem, return_when=asyncio.FIRST_COMPLETED)

    async def close(self) -> None:
        if self._close_task is not None:
            if not self._close_task.done():
                await asyncio.shield(self._close_task)
            return
        if self._resources_closed:
            return
        self._closed = True
        self._resources_closed = True

        async def _do_close() -> None:
            try:
                for drv in list(self.drivers.values()):
                    if drv.is_running:
                        await drv.abort_for_cancel()
                await self.compactor.close()
                await self.background_tasks.close()
                self.interactions.close()
                self.watch_hub.close()
            finally:
                try:
                    self.journal.close()
                finally:
                    if self._on_close is not None:
                        self._on_close(self.session_id)

        task = asyncio.create_task(_do_close())
        self._close_task = task
        await asyncio.shield(task)
