"""Lean Session coordinator delegating to ConversationRegistry, Directive, Overrides, Timeline, Events, and Recovery."""

import asyncio
import inspect
import json
from pathlib import Path
from typing import Any, Callable, Sequence

from ..definitions.tool import ToolDefinition
from ..errors import ServiceError
from ..observation.artifacts import (
    query_artifact_source,
    query_read_artifact,
)
from ..observation.indexed_reads import (
    query_branches,
    query_message_summaries,
    query_messages_page,
    query_tool_facts_by_refs,
    query_turns,
)
from ..observation.usage import confirmed_session_tokens_lower_bound, project_usage
from ..observation.views import (
    project_conversation_activity,
    project_live_conversation_budget_and_context,
    project_session_view,
    project_tool_facts,
    project_tool_value,
    project_watch_snapshot,
)
from ..observation.watch import (
    WatchHub,
    WatchOptions,
    WatchServerOptions,
    WatchStream,
    emit_commit_watch_events,
    resolve_watch_options,
)
from ..records import binding as binding_rec
from ..records.closure import point_ready
from ..records.conversation import (
    CONVERSATION_PREFIX,
    MAX_CONVERSATION_METADATA_BYTES,
    SESSION_META_KEY,
    check_conversation_record,
    conversation_change,
    conversation_key,
    find_open_subtree_close_targets,
    is_in_open_subtree_close,
    load_conversation_messages,
    load_pending_directives,
    resolve_root_conversation_id,
    session_meta_change,
    turn_change,
    turn_key,
    validate_json_persistable,
)
from ..records.interaction import load_interactions
from ..records.summary import OverlayRecords
from ..records.task_board import load_task_board
from ..runtime.collaboration.inbox import load_queued_inbox
from ..runtime.collaboration.wait_graph import DependencyWaitGraph
from ..runtime.context.selection import UNSET_BINDING_FIELD, resolve_effective_binding
from ..runtime.execution.compaction import ConversationCompactor
from ..runtime.execution.recovery import pair_unpaired_calls_locked, recover_session
from ..runtime.execution.turn_driver import ConversationTurnDriver
from ..runtime.interaction import InteractionChannel
from ..runtime.model_error_policy import DEFAULT_MODEL_ERROR_POLICY, ModelErrorPolicy
from ..runtime.scheduler.background import BackgroundTaskManager
from ..runtime.sideband import run_sideband
from ..runtime.taskboard import can_read_conversation_task_board
from ..storage.journal import Journal
from ..surface.binding_fallback import (
    DEFAULT_BINDING_FALLBACK,
    BindingFallbackPhase,
    BindingFallbackPolicy,
)
from ..surface.implementation import (
    check_active_branch_referential_integrity,
    extract_active_branch_seeds,
)
from ..surface.snapshot import (
    IN_COMMIT_LOCK_SESSIONS,
    HostSurfaceSnapshot,
    clone_preserving_callables,
)
from ..util.ids import new_ref
from ..util.json_copy import clone
from ..util.time import now
from .configure import configure_conversation
from .conversation import ConversationHandle
from .directive import execute_directive_entry
from .directive_validate import effective_directive_surface
from .drain_resume import (
    drain_one_follow_up,
    resume_all_conversations,
    resume_conversation,
)
from .events import post_session_inbox
from .overrides import get_session_overrides, list_session_tools, set_session_overrides
from .registry import ConversationRegistry
from .spawn import spawn_child_conversation
from .stop_settlement import (
    cancel_session_conversation,
    terminate_conversation_subtree,
)
from .timeline import (
    commit_with_timeline,
    list_safe_points as _list_safe_points,
    rebind_session,
    rewind_session,
)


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
        compute_impl_hash: Callable[[str, list[str], list[str]], str],
        on_interaction: Callable[[dict[str, Any]], Any] | None = None,
        resolve_spawn: Callable[[dict[str, Any]], Any] | None = None,
        artifacts_dir: str | Path | None = None,
        on_close: Callable[[str], None] | None = None,
        binding_fallback: BindingFallbackPolicy = DEFAULT_BINDING_FALLBACK,
        model_error_policy: ModelErrorPolicy = DEFAULT_MODEL_ERROR_POLICY,
        watch_options: WatchServerOptions | None = None,
        cold_open: bool = False,
    ) -> None:
        self.session_id = session_id
        self._journal = journal
        self._get_surface = get_surface
        self._acquire_tool_lease = acquire_tool_lease
        self._resolve_credential = resolve_credential
        self.protocol = protocol
        self._compute_impl_hash = compute_impl_hash
        self._resolve_spawn = resolve_spawn
        self._on_close = on_close
        self._binding_fallback: BindingFallbackPolicy = binding_fallback
        self._model_error_policy: ModelErrorPolicy = model_error_policy
        self._cold_open_drifted: bool = False
        self._closed = False
        self._resources_closed = False
        self._close_task: asyncio.Task[None] | None = None

        for key in self._journal.iter_keys_with_prefix(CONVERSATION_PREFIX):
            val = self._journal.records.get(key)
            if val is not None:
                check_conversation_record(val)

        self.artifacts_dir = (
            Path(artifacts_dir)
            if artifacts_dir is not None
            else Path(journal.path).with_name(Path(journal.path).stem + ".artifacts")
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
        self._pending_spawn_bindings: dict[str, tuple[str, str, str | None]] = {}

        self._watch_defaults: WatchServerOptions = (
            watch_options if watch_options is not None else WatchServerOptions()
        )
        self.watch_hub = WatchHub(
            max_queue_size=self._watch_defaults.max_queue_items,
            max_queue_bytes=self._watch_defaults.max_queue_bytes,
            coalesce_deltas=self._watch_defaults.coalesce_deltas,
        )
        self.wait_graph = DependencyWaitGraph()
        self.wait_graph.rebuild_delegation_edges(self._journal.records)
        self.compactor = ConversationCompactor()
        max_bg = 8
        root_meta = self._journal.records.get(SESSION_META_KEY)
        if isinstance(root_meta, dict):
            rp = self._surface.profiles.get(root_meta.get("rootProfileId"))
            if rp is not None and isinstance(rp.background, dict) and "maxTasks" in rp.background:
                max_bg = int(rp.background["maxTasks"])
        self.background_tasks = BackgroundTaskManager(max_tasks=max_bg)
        self.interactions = InteractionChannel(host=self, on_interaction=on_interaction)
        self.conversations = ConversationRegistry(self)
        self.drivers: dict[str, ConversationTurnDriver] = {}
        self._drain_tasks: set[asyncio.Task[None]] = set()
        self._drain_tasks_by_conv: dict[str, set[asyncio.Task[None]]] = {}
        self._closing_conversations: dict[str, int] = {}
        self._in_flight_sidebands_by_conv: dict[str, int] = {}
        self._bg_cleanup_tasks: set[asyncio.Task[None]] = set()
        if cold_open:
            self._cold_open_drifted = not bool(self.implementation_info(phase="open")["compatible"])

    @property
    def _surface(self) -> HostSurfaceSnapshot:
        return self._get_surface()

    @property
    def profiles(self) -> dict[str, Any]:
        return {k: clone_preserving_callables(v) for k, v in self._get_surface().profiles.items()}

    @property
    def providers(self) -> dict[str, dict[str, Any]]:
        return {k: clone_preserving_callables(v) for k, v in self._get_surface().providers.items()}

    @property
    def registered_tools(self) -> dict[str, ToolDefinition]:
        return {k: clone_preserving_callables(v) for k, v in self._get_surface().all_tools.items()}

    @property
    def workspace_instructions(self) -> str | None:
        return self._get_surface().workspace_instructions

    @property
    def overrides_rev(self) -> int:
        return self._overrides_rev

    @property
    def binding_fallback(self) -> BindingFallbackPolicy:
        return self._binding_fallback

    @property
    def model_error_policy(self) -> ModelErrorPolicy:
        return self._model_error_policy

    def acquire_tool_lease(self, tdef: ToolDefinition) -> Callable[[], None]:
        return self._acquire_tool_lease(tdef)

    def _ensure_open(self) -> None:
        if self._closed:
            raise ServiceError("session-closed", 503)

    def _peek_profile(self, profile_id: str) -> Any:
        prof = self._surface.profiles.get(profile_id)
        if prof is None:
            raise ServiceError("profile-not-found", 404, {"profileId": profile_id})
        return prof

    def get_profile(self, profile_id: str) -> Any:
        return clone_preserving_callables(self._peek_profile(profile_id))

    def _peek_conversation(self, cid: str) -> dict[str, Any] | None:
        val = self._journal.records.get(conversation_key(cid))
        return val if isinstance(val, dict) else None

    def get_conversation(self, cid: str) -> dict[str, Any] | None:
        val = self._peek_conversation(cid)
        return clone(val) if val is not None else None

    def root_conversation_id(self) -> str:
        return resolve_root_conversation_id(self._journal.records)

    def is_closing(self, cid: str) -> bool:
        if self._closing_conversations.get(cid, 0) > 0:
            return True
        return is_in_open_subtree_close(self._journal.records, cid)

    def has_any_closing(self) -> bool:
        return bool(self._closing_conversations) or bool(
            find_open_subtree_close_targets(self._journal.records)
        )

    async def _stop_background_tasks_shielded(self, cids: list[str]) -> None:
        async def _do_stop() -> None:
            for tid in cids:
                await self.background_tasks.stop_conversation(tid)

        task = asyncio.create_task(_do_stop())
        self._bg_cleanup_tasks.add(task)
        task.add_done_callback(self._bg_cleanup_tasks.discard)
        await asyncio.shield(task)

    def effective_limits(self, profile: Any) -> dict[str, Any]:
        out: dict[str, Any] = dict(profile.limits)
        out.update(self._limit_overrides)
        meta = self._journal.records.get(SESSION_META_KEY)
        if isinstance(meta, dict) and isinstance(meta.get("limitOverrides"), dict):
            out.update(meta["limitOverrides"])
        return out

    def confirmed_session_tokens_lower_bound(self) -> int:
        """Exact confirmed session token lower bound (sum of finalFields-confirmed input + output)."""
        return confirmed_session_tokens_lower_bound(self._journal.records)

    def implementation_info(
        self,
        *,
        phase: BindingFallbackPhase | None = None,
    ) -> dict[str, Any]:
        surf = self._surface
        eff_phase: BindingFallbackPhase = (
            phase if phase is not None else ("open" if self._cold_open_drifted else "execution")
        )
        root_pid, seed_profiles, active_models = extract_active_branch_seeds(
            self._journal.records,
            surface=surf,
            binding_fallback=self._binding_fallback,
            session_id=self.session_id,
            phase=eff_phase,
        )
        ref_check = check_active_branch_referential_integrity(
            self._journal.records,
            surf,
            binding_fallback=self._binding_fallback,
            session_id=self.session_id,
            phase=eff_phase,
        )
        bind = self._journal.records.get(binding_rec.BINDING_KEY)
        available_hash = self._compute_impl_hash(root_pid, seed_profiles, active_models)
        bound_hash = bind["boundHash"] if isinstance(bind, dict) else available_hash
        out: dict[str, Any] = {
            "boundHash": bound_hash,
            "availableHash": available_hash,
            "compatible": (bound_hash == available_hash) and bool(ref_check["ok"]),
        }
        for diag_key in (
            "missingProfiles",
            "invalidModels",
            "invalidEfforts",
            "invalidFallbackBindings",
            "missingInstructionPresets",
            "missingSettlePresets",
        ):
            vals = ref_check.get(diag_key)
            if vals:
                out[diag_key] = vals
        return out

    def build_binding_reconciliation_change(
        self,
        pending_changes: list[dict[str, Any]],
        *,
        stamp: str,
    ) -> dict[str, Any] | None:
        """Atomically reconcile ``BINDING_KEY`` when a compatible session changes active-branch profiles or bound models."""
        surf = self._surface
        eff_phase: BindingFallbackPhase = "open" if self._cold_open_drifted else "execution"
        pre_root, pre_profiles, pre_models = extract_active_branch_seeds(
            self._journal.records,
            surface=surf,
            binding_fallback=self._binding_fallback,
            session_id=self.session_id,
            phase=eff_phase,
        )
        pre_hash = self._compute_impl_hash(pre_root, pre_profiles, pre_models)
        cur_bind = self._journal.records.get(binding_rec.BINDING_KEY)
        if isinstance(cur_bind, dict) and cur_bind.get("boundHash") != pre_hash:
            return None

        overlay: dict[str, Any] = {}
        for ch in pending_changes:
            if isinstance(ch, dict) and isinstance(ch.get("id"), str):
                overlay[ch["id"]] = ch.get("value")
        post_records = OverlayRecords(self._journal.records, overlay)
        post_root, post_profiles, post_models = extract_active_branch_seeds(
            post_records,
            surface=surf,
            binding_fallback=self._binding_fallback,
            session_id=self.session_id,
            phase=eff_phase,
        )
        post_hash = self._compute_impl_hash(post_root, post_profiles, post_models)
        if post_hash == pre_hash:
            return None
        return {"id": binding_rec.BINDING_KEY, "value": binding_rec.record(post_hash, stamp)}

    def ensure_compatible(self) -> None:
        self._ensure_open()
        info = self.implementation_info()
        if not info["compatible"]:
            details: dict[str, Any] = {
                "boundHash": info["boundHash"],
                "availableHash": info["availableHash"],
            }
            for diag_key in (
                "missingProfiles",
                "invalidModels",
                "invalidEfforts",
                "invalidFallbackBindings",
                "missingInstructionPresets",
                "missingSettlePresets",
            ):
                if diag_key in info:
                    details[diag_key] = info[diag_key]
            raise ServiceError("implementation-incompatible", 409, details)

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
        """True if any conversation close barrier is active, TurnDriver is running, or persisted journal state has open work."""
        if self._closing_conversations:
            return True
        if any(d.is_running for d in self.drivers.values()):
            return True
        return not point_ready(self._journal.records)

    def _commit_and_emit(
        self,
        changes: list[dict[str, Any]],
        *,
        kind: str = "conversation-turn",
        emit_safe_point: bool = False,
        fallback_reasons: dict[str, str] | None = None,
    ) -> int:
        has_subs = not self._closed and self.watch_hub.has_subscribers()
        prev_map: dict[str, Any] = {}
        if has_subs:
            for ch in changes:
                if isinstance(ch, dict) and isinstance(ch.get("id"), str):
                    prev_map[ch["id"]] = self._journal.records.get(ch["id"])

        seq = commit_with_timeline(
            self._journal,
            changes,
            kind=kind,
            emit_safe_point=emit_safe_point,
        )
        if self._closed or not has_subs:
            return seq

        surf = self._surface
        emit_commit_watch_events(
            emit_watch=self.emit_watch,
            drivers=self.drivers,
            seq=seq,
            changes=changes,
            prev_map=prev_map,
            profiles=surf.profiles,
            providers=surf.providers,
            fallback_reasons=fallback_reasons,
            watch_hub=self.watch_hub,
        )
        return seq

    def commit_changes(
        self,
        changes: list[dict[str, Any]],
        *,
        fallback_reasons: dict[str, str] | None = None,
    ) -> int:
        return self._commit_and_emit(
            changes,
            emit_safe_point=False,
            fallback_reasons=fallback_reasons,
        )

    def commit_accounting_changes(
        self,
        changes: list[dict[str, Any]],
        *,
        fallback_reasons: dict[str, str] | None = None,
    ) -> int:
        has_subs = not self._closed and self.watch_hub.has_subscribers()
        prev_map: dict[str, Any] = {}
        if has_subs:
            for ch in changes:
                if isinstance(ch, dict) and isinstance(ch.get("id"), str):
                    prev_map[ch["id"]] = self._journal.records.get(ch["id"])

        seq = self._journal.append(changes)
        if self._closed or not has_subs:
            return seq

        surf = self._surface
        emit_commit_watch_events(
            emit_watch=self.emit_watch,
            drivers=self.drivers,
            seq=seq,
            changes=changes,
            prev_map=prev_map,
            profiles=surf.profiles,
            providers=surf.providers,
            fallback_reasons=fallback_reasons,
            watch_hub=self.watch_hub,
        )
        return seq

    def commit_with_timeline_point(
        self,
        changes: list[dict[str, Any]],
        *,
        kind: str = "conversation-turn",
        fallback_reasons: dict[str, str] | None = None,
    ) -> int:
        return self._commit_and_emit(
            changes,
            kind=kind,
            emit_safe_point=True,
            fallback_reasons=fallback_reasons,
        )

    async def resolve_credential_value(self, cred_ref: str) -> str:
        val = self._resolve_credential(cred_ref)
        if inspect.isawaitable(val):
            val = await val
        if not isinstance(val, str) or not val:
            raise ServiceError("invalid-credential", 503, {"credentialRef": cred_ref})
        return val

    def emit_watch(self, event: dict[str, Any]) -> None:
        self.watch_hub.emit(event)

    def has_watch_subscribers(self) -> bool:
        return self.watch_hub.has_subscribers()

    def has_watch_subscribers_for(self, event_type: str) -> bool:
        return self.watch_hub.has_subscribers_for(event_type)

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
            records=self._journal.records,
            implementation_info=self.implementation_info(),
            session_id=self.session_id,
        )

    def branches(self) -> list[dict[str, Any]]:
        """Return deterministic topology of all active and frozen branches (0 journal body pread)."""
        self._ensure_open()
        return query_branches(self._journal)

    def turns(
        self,
        conversation_id: str | None = None,
        *,
        branch_id: str | None = None,
    ) -> list[dict[str, Any]]:
        self._ensure_open()
        return query_turns(self._journal, conversation_id, branch_id=branch_id)

    def messages(self, conversation_id: str | None = None) -> list[dict[str, Any]]:
        self._ensure_open()
        cid = conversation_id or self.conversations.foreground().id
        return clone(load_conversation_messages(self._journal.records, cid))

    def messages_page(
        self,
        query: dict[str, Any] | None = None,
        *,
        mode: str | None = None,
        limit: int | None = None,
        index: int | None = None,
        before: int | None = None,
        after: int | None = None,
        max_bytes: int | None = None,
        conversation_id: str | None = None,
        branch_id: str | None = None,
    ) -> dict[str, Any]:
        """Indexed O(log N + k) message pagination (``latest`` / ``before`` / ``after`` / ``around``)."""
        self._ensure_open()
        return query_messages_page(
            self._journal,
            query,
            mode=mode,
            limit=limit,
            index=index,
            before=before,
            after=after,
            max_bytes=max_bytes,
            conversation_id=conversation_id,
            branch_id=branch_id,
        )

    messagesPage = messages_page

    def message_summaries(
        self,
        options: dict[str, Any] | None = None,
        *,
        conversation_id: str | None = None,
        branch_id: str | None = None,
        roles: Sequence[str] | None = None,
        cursor: int | None = None,
        limit: int | None = None,
        max_preview_chars: int | None = None,
    ) -> dict[str, Any]:
        """Zero-body-pread lightweight message outline page."""
        self._ensure_open()
        return query_message_summaries(
            self._journal,
            options,
            conversation_id=conversation_id,
            branch_id=branch_id,
            roles=roles,
            cursor=cursor,
            limit=limit,
            max_preview_chars=max_preview_chars,
        )

    messageSummaries = message_summaries

    def activity(self, conversation_id: str | None = None) -> dict[str, Any]:
        self._ensure_open()
        cid = conversation_id or self.conversations.foreground().id
        if self.get_conversation(cid) is None:
            raise ServiceError("conversation-not-found", 404, {"conversationId": cid})
        drv = self.drivers.get(cid)
        return project_conversation_activity(
            self._journal.records,
            cid,
            live_phase=drv.phase if drv else None,
        )

    def task_board(self, conversation_id: str | None = None) -> dict[str, Any] | None:
        self._ensure_open()
        cid = conversation_id or self.conversations.foreground().id
        if self.get_conversation(cid) is None:
            raise ServiceError("conversation-not-found", 404, {"conversationId": cid})
        return load_task_board(self._journal.records, cid)

    taskBoard = task_board

    def tool_facts(
        self,
        conversation_id: str | None = None,
        *,
        turn_id: str | None = None,
        limit: int | None = None,
        cursor: int = 0,
        branch_id: str | None = None,
        include_arguments: bool = False,
    ) -> list[dict[str, Any]]:
        self._ensure_open()
        return project_tool_facts(
            self._journal.records,
            conversation_id=conversation_id,
            turn_id=turn_id,
            limit=limit,
            cursor=cursor,
            branch_id=branch_id,
            include_arguments=include_arguments,
            artifacts_dir=self.artifacts_dir,
        )

    toolFacts = tool_facts

    def tool_facts_by_refs(
        self,
        call_refs: Sequence[str],
        options: dict[str, Any] | None = None,
        *,
        include_values: bool | None = None,
        include_arguments: bool | None = None,
        branch_id: str | None = None,
    ) -> dict[str, Any]:
        """Orthogonal O(k) batch lookup of tool facts by ``callRefs`` (max 256)."""
        self._ensure_open()
        return query_tool_facts_by_refs(
            self._journal,
            self.artifacts_dir,
            call_refs,
            options,
            include_values=include_values,
            include_arguments=include_arguments,
            branch_id=branch_id,
        )

    toolFactsByRefs = tool_facts_by_refs

    def tool_value(self, call_ref: str, *, branch_id: str | None = None) -> Any:
        self._ensure_open()
        return project_tool_value(
            self._journal.records,
            self.artifacts_dir,
            call_ref,
            branch_id=branch_id,
        )

    toolValue = tool_value

    def artifact_source(
        self,
        artifact_ref: str,
        options: dict[str, Any] | None = None,
        *,
        branch_id: str | None = None,
    ) -> dict[str, Any] | None:
        """Pure in-memory zero-disk-I/O provenance lookup for ``artifact_ref`` on the target branch."""
        self._ensure_open()
        return query_artifact_source(
            self._journal,
            self.artifacts_dir,
            artifact_ref,
            options,
            branch_id=branch_id,
        )

    artifactSource = artifact_source

    def read_artifact(
        self,
        artifact_ref: str,
        options: dict[str, Any] | None = None,
        *,
        branch_id: str | None = None,
        offset: int | None = None,
        limit: int | None = None,
    ) -> dict[str, Any]:
        """Controlled, branch-scoped, SHA-256-verified bounded slice read of one session artifact."""
        self._ensure_open()
        return query_read_artifact(
            self._journal,
            self.artifacts_dir,
            artifact_ref,
            options,
            branch_id=branch_id,
            offset=offset,
            limit=limit,
        )

    readArtifact = read_artifact

    def usage(
        self,
        *,
        conversation_id: str | None = None,
        turn_id: str | None = None,
        purpose: str | None = None,
    ) -> dict[str, Any]:
        self._ensure_open()
        return project_usage(
            self._journal.records,
            conversation_id=conversation_id,
            turn_id=turn_id,
            purpose=purpose,
            commit_seq=self._journal.seq,
        )

    def safe_points(self, *, branch_id: str | None = None) -> list[dict[str, Any]]:
        self._ensure_open()
        return _list_safe_points(self._journal.records, branch_id=branch_id)["items"]

    def list_safe_points(
        self,
        *,
        branch_id: str | None = None,
        limit: int | None = None,
        cursor: int = 0,
    ) -> dict[str, Any]:
        self._ensure_open()
        return _list_safe_points(self._journal.records, branch_id=branch_id, limit=limit, cursor=cursor)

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

    def _watch_scoped(
        self,
        options: WatchOptions | dict[str, Any] | None = None,
        *,
        conversation_id: str | None = None,
        include_types: Sequence[str] | None = None,
        exclude_types: Sequence[str] | None = None,
        max_queue_items: int | None = None,
        max_queue_bytes: int | None = None,
        coalesce_deltas: bool | None = None,
        scoped_conversation_id: str | None = None,
    ) -> WatchStream:
        self._ensure_open()
        resolved = resolve_watch_options(
            options,
            defaults=self._watch_defaults,
            conversation_id=conversation_id,
            include_types=include_types,
            exclude_types=exclude_types,
            max_queue_items=max_queue_items,
            max_queue_bytes=max_queue_bytes,
            coalesce_deltas=coalesce_deltas,
            scoped_conversation_id=scoped_conversation_id,
        )
        snapshot: dict[str, Any] | None
        if resolved.includes_snapshot:
            surf = self._surface
            snapshot = project_watch_snapshot(
                records=self._journal.records,
                session_id=self.session_id,
                commit_seq=self._journal.seq,
                drivers=self.drivers,
                conversation_id=resolved.conversation_id,
                profiles=surf.profiles,
                providers=surf.providers,
            )
        else:
            if (
                resolved.conversation_id is not None
                and self._peek_conversation(resolved.conversation_id) is None
            ):
                raise ServiceError(
                    "conversation-not-found",
                    404,
                    {"conversationId": resolved.conversation_id},
                )
            snapshot = None
        return self.watch_hub.subscribe(
            snapshot,
            conversation_id=resolved.conversation_id,
            type_mask=resolved.type_mask,
            max_items=resolved.max_queue_items,
            max_bytes=resolved.max_queue_bytes,
            coalesce_deltas=resolved.coalesce_deltas,
        )

    def watch(
        self,
        options: WatchOptions | dict[str, Any] | None = None,
        *,
        conversation_id: str | None = None,
        include_types: Sequence[str] | None = None,
        exclude_types: Sequence[str] | None = None,
        max_queue_items: int | None = None,
        max_queue_bytes: int | None = None,
        coalesce_deltas: bool | None = None,
    ) -> WatchStream:
        """Subscribe to a bounded ``WatchStream`` with optional scope, type filter, budget, and ``delta`` coalescing."""
        return self._watch_scoped(
            options,
            conversation_id=conversation_id,
            include_types=include_types,
            exclude_types=exclude_types,
            max_queue_items=max_queue_items,
            max_queue_bytes=max_queue_bytes,
            coalesce_deltas=coalesce_deltas,
        )

    # ==================== 3-Layer Session Overrides & Tool Enumeration ====================

    def overrides(self) -> dict[str, Any]:
        return get_session_overrides(self)

    async def set_overrides(
        self,
        patch: dict[str, Any],
        options: dict[str, Any] | None = None,
        *,
        scope: str | None = None,
    ) -> dict[str, Any]:
        return await set_session_overrides(self, patch, options, scope=scope)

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
        return list_session_tools(
            self,
            conversation_id,
            filter,
            owner=owner,
            kind=kind,
            group=group,
        )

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
        return effective_directive_surface(self, cid, control)

    async def directive(
        self,
        control: str,
        behaviors: list[dict[str, Any]],
        *,
        conversation_id: str | None = None,
        request_id: str | None = None,
        cancel_running_tools: bool = False,
        cascade_children: bool = True,
        reclaim_queued_inputs: bool | None = None,
    ) -> dict[str, Any]:
        return await execute_directive_entry(
            self,
            control,
            behaviors,
            conversation_id=conversation_id,
            request_id=request_id,
            cancel_running_tools=cancel_running_tools,
            cascade_children=cascade_children,
            reclaim_queued_inputs=reclaim_queued_inputs,
        )

    async def resume(self, conversation_id: str | None = None) -> dict[str, Any]:
        """Resume a Paused conversation (preserving Tier 1 quotas) or drain queued directives on Idle; defaults to foreground."""
        return await resume_conversation(self, conversation_id=conversation_id)

    async def resume_all(self) -> list[dict[str, Any]]:
        """Atomically resume all paused/draining conversations under a single commit lock (all-or-nothing quota & binding preflight)."""
        return await resume_all_conversations(self)

    async def cancel_conversation(
        self,
        cid: str,
        *,
        cascade_children: bool = True,
        reclaim_queued_inputs: bool = True,
        request_id: str | None = None,
        fingerprint: str | None = None,
        required_ancestor: str | None = None,
    ) -> dict[str, Any]:
        """Universal cancel: allowed even when drifted, commits HITL/turns/calls/directives in ONE batch."""
        if request_id is not None and fingerprint is None and required_ancestor is None:
            return await self.directive(
                "cancel",
                [],
                conversation_id=cid,
                request_id=request_id,
                cascade_children=cascade_children,
                reclaim_queued_inputs=reclaim_queued_inputs,
            )
        return await cancel_session_conversation(
            self,
            cid,
            cascade_children=cascade_children,
            reclaim_queued_inputs=reclaim_queued_inputs,
            request_id=request_id,
            fingerprint=fingerprint,
            required_ancestor=required_ancestor,
        )

    # ==================== Post-Turn Follow-Up Drain & Crash Recovery ====================

    def schedule_post_turn_drain(self, cid: str) -> None:
        if self._closed or self.is_closing(cid):
            return
        task = asyncio.create_task(self._drain_one_follow_up(cid))
        self._drain_tasks.add(task)
        per_conv = self._drain_tasks_by_conv.setdefault(cid, set())
        per_conv.add(task)

        def _cleanup(t: asyncio.Task[None], _cid: str = cid) -> None:
            self._drain_tasks.discard(t)
            bucket = self._drain_tasks_by_conv.get(_cid)
            if bucket is not None:
                bucket.discard(t)
                if not bucket:
                    self._drain_tasks_by_conv.pop(_cid, None)

        task.add_done_callback(_cleanup)

    async def _drain_one_follow_up(self, cid: str) -> None:
        await drain_one_follow_up(self, cid)

    def pair_unpaired_calls_locked(self, cid: str, turn_id: str, request_id: str) -> None:
        pair_unpaired_calls_locked(self, cid, turn_id, request_id)

    async def recover(self) -> dict[str, Any]:
        return await recover_session(self)

    # ==================== Metadata, Limits, Compaction, Events, Rebind, Rewind, Sideband ====================

    async def update_metadata(
        self,
        patch: dict[str, Any],
        options: dict[str, Any] | None = None,
        *,
        touch_updated_at: bool | None = None,
    ) -> dict[str, Any] | None:
        """Atomically top-level merge-patch ``session:meta.metadata`` via standard timeline commit (never touches Conversation.metadata)."""
        self._ensure_open()
        if not isinstance(patch, dict):
            raise ServiceError("invalid-input", 400, {"field": "metadata"})
        validate_json_persistable(patch, field="metadata")

        eff_touch = False
        if options is not None:
            if not isinstance(options, dict):
                raise ServiceError("invalid-input", 400, {"field": "options"})
            extra = set(options) - {"touchUpdatedAt", "touch_updated_at"}
            if extra:
                raise ServiceError("invalid-input", 400, {"unknownFields": sorted(extra)})
            if "touchUpdatedAt" in options and "touch_updated_at" in options:
                raise ServiceError("invalid-input", 400, {"field": "touchUpdatedAt"})
            if "touchUpdatedAt" in options:
                raw_t = options["touchUpdatedAt"]
                if type(raw_t) is not bool:
                    raise ServiceError("invalid-input", 400, {"field": "touchUpdatedAt"})
                eff_touch = raw_t
            elif "touch_updated_at" in options:
                raw_t = options["touch_updated_at"]
                if type(raw_t) is not bool:
                    raise ServiceError("invalid-input", 400, {"field": "touchUpdatedAt"})
                eff_touch = raw_t

        if touch_updated_at is not None:
            if type(touch_updated_at) is not bool:
                raise ServiceError("invalid-input", 400, {"field": "touchUpdatedAt"})
            eff_touch = touch_updated_at

        clean_patch = clone(patch)

        def _canonical_meta(val: dict[str, Any] | None) -> str | None:
            if val is None:
                return None
            return json.dumps(val, ensure_ascii=False, allow_nan=False, sort_keys=True, separators=(",", ":"))

        def _commit() -> dict[str, Any] | None:
            meta = self._journal.records.get(SESSION_META_KEY)
            if not isinstance(meta, dict):
                raise ServiceError("corrupt-session", 503)
            raw_existing = meta.get("metadata")
            has_existing_key = "metadata" in meta
            existing_is_legacy_empty = has_existing_key and (
                not isinstance(raw_existing, dict) or len(raw_existing) == 0
            )
            merged: dict[str, Any] = clone(raw_existing) if isinstance(raw_existing, dict) else {}

            for k, v in clean_patch.items():
                if v is None:
                    merged.pop(k, None)
                else:
                    merged[k] = clone(v)

            if merged:
                encoded = json.dumps(
                    merged,
                    ensure_ascii=False,
                    allow_nan=False,
                    separators=(",", ":"),
                ).encode("utf-8")
                if len(encoded) > MAX_CONVERSATION_METADATA_BYTES:
                    raise ServiceError(
                        "invalid-input",
                        400,
                        {"field": "metadata", "maxBytes": MAX_CONVERSATION_METADATA_BYTES},
                    )
                next_meta_val: dict[str, Any] | None = merged
            else:
                next_meta_val = None

            existing_canonical = (
                None
                if existing_is_legacy_empty
                else (_canonical_meta(raw_existing) if isinstance(raw_existing, dict) else None)
            )
            next_canonical = _canonical_meta(next_meta_val)
            meta_changed = existing_is_legacy_empty or (existing_canonical != next_canonical)

            if not meta_changed and not eff_touch:
                return clone(next_meta_val) if next_meta_val is not None else None

            next_rec = clone(meta)
            if next_meta_val is not None:
                next_rec["metadata"] = clone(next_meta_val)
            else:
                next_rec.pop("metadata", None)
            if eff_touch:
                next_rec["updatedAt"] = now()

            # Standard timeline commit without emitting a safe point or WatchStream event.
            commit_with_timeline(
                self._journal,
                [session_meta_change(next_rec)],
                kind="conversation-turn",
                emit_safe_point=False,
            )
            return clone(next_meta_val) if next_meta_val is not None else None

        return await self.run_with_commit_lock(_commit)

    updateMetadata = update_metadata

    async def update_limits(self, limits: dict[str, Any]) -> dict[str, int]:
        """Update session-level scalar quota watermarks (rejects unknown/non-scalar keys such as ``modelRetry``)."""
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
        allowed = {alias for aliases in key_map.values() for alias in aliases}
        extra = set(limits) - allowed
        if extra:
            raise ServiceError("invalid-limits", 400, {"unknownFields": sorted(extra)})
        parsed: dict[str, int | None] = {}
        for canonical, (camel, snake) in key_map.items():
            if camel in limits and snake in limits:
                raise ServiceError("invalid-limits", 400, {"field": canonical})
            if camel in limits or snake in limits:
                val = limits[camel] if camel in limits else limits[snake]
                if val is None and canonical == "maxSessionTokens":
                    parsed[canonical] = None
                elif type(val) is not int or val < 1 or val > 9007199254740991:
                    raise ServiceError("invalid-limits", 400, {"field": canonical})
                else:
                    parsed[canonical] = val

        def _commit() -> dict[str, int]:
            self._limit_overrides.update(parsed)
            meta = clone(self._journal.records.get(SESSION_META_KEY) or {})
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
        prompt: str | None = None,
        model: str | None = None,
        tools_mode: str | None = None,
        max_output_tokens: int | None = None,
        effort: str | None = None,
    ) -> dict[str, Any] | None:
        self.ensure_compatible()
        cid = conversation_id or self.conversations.foreground().id
        return await self.compactor.run_manual(
            self,
            cid,
            focus=focus,
            prompt=prompt,
            model=model,
            tools_mode=tools_mode,
            max_output_tokens=max_output_tokens,
            effort=effort,
        )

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
        effort: Any = UNSET_BINDING_FIELD,
        max_output_tokens: Any = UNSET_BINDING_FIELD,
        instructions: str | None = None,
        instruction_preset: str | None = None,
        skills: list[str] | tuple[str, ...] | None = None,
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
            effort=effort,
            max_output_tokens=max_output_tokens,
            instructions=instructions,
            instruction_preset=instruction_preset,
            skills=skills,
            metadata=metadata,
            initial_tasks=initial_tasks,
        )

    async def post_to_inbox(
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
        return await post_session_inbox(
            self,
            source=source,
            content=content,
            conversation_id=conversation_id,
            data=data,
            artifact_refs=artifact_refs,
            coalesce_key=coalesce_key,
            request_id=request_id,
            wake=wake,
        )

    async def rebind(
        self,
        *,
        expected_commit_seq: int | None = None,
        expected_hash: str | None = None,
    ) -> dict[str, Any]:
        return await rebind_session(
            self,
            expected_commit_seq=expected_commit_seq,
            expected_hash=expected_hash,
        )

    async def rewind(
        self,
        *,
        point_id: str,
        expected_head: dict[str, str] | None = None,
        operation_id: str | None = None,
    ) -> dict[str, Any]:
        return await rewind_session(
            self,
            point_id=point_id,
            expected_head=expected_head,
            operation_id=operation_id,
        )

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
        self._in_flight_sidebands_by_conv[cid] = self._in_flight_sidebands_by_conv.get(cid, 0) + 1
        try:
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
        finally:
            rem = self._in_flight_sidebands_by_conv.get(cid, 0) - 1
            if rem <= 0:
                self._in_flight_sidebands_by_conv.pop(cid, None)
            else:
                self._in_flight_sidebands_by_conv[cid] = rem
            self.notify_state_change()

    # ==================== Delegation Host Hooks ====================

    async def spawn_child(
        self,
        parent_cid: str,
        turn_id: str,
        _call_ref: str,
        args: dict[str, Any],
        *,
        call_cancel: asyncio.Event | None = None,
    ) -> dict[str, Any]:
        return await spawn_child_conversation(
            self,
            parent_cid,
            turn_id,
            _call_ref,
            args,
            call_cancel=call_cancel,
        )

    def resolve_observe_targets(self, caller_id: str, requested_ids: list[str] | None) -> list[str]:
        if requested_ids is not None:
            return list(requested_ids)
        return [c["conversationId"] for c in self.conversations.children_of(caller_id, include_closed=True)]

    def snapshot_observe_item(self, cid: str, *, caller_id: str | None = None) -> dict[str, Any] | None:
        conv = self.get_conversation(cid)
        if conv is None:
            return None
        latest_tid = self._journal.latest_turn_id(cid)
        raw_last = self._journal.records.get(turn_key(cid, latest_tid)) if latest_tid else None
        last_turn = raw_last if isinstance(raw_last, dict) else None
        surf = self._surface
        prof = surf.profiles.get(conv["profileKey"])
        eff_model, eff_effort, _ = resolve_effective_binding(
            prof, conv.get("activeBinding"), surf.providers
        )
        out: dict[str, Any] = {
            "conversationId": cid,
            "parentId": conv.get("parentId"),
            "profileKey": conv["profileKey"],
            "retention": conv["retention"],
            "lifecycle": conv["lifecycle"],
            "model": eff_model,
            **({"effort": eff_effort} if eff_effort is not None else {}),
            "acceptsSend": conv["lifecycle"] != "closed" and not self.is_closing(cid),
            "messageCount": conv["messageCount"],
        }
        closed_at = conv.get("closedAt")
        if isinstance(closed_at, str) and closed_at:
            out["closedAt"] = closed_at
        if "pauseReason" in conv:
            out["pauseReason"] = conv["pauseReason"]
        if "pauseNote" in conv:
            out["pauseNote"] = conv["pauseNote"]
        if "metadata" in conv:
            out["metadata"] = clone(conv["metadata"])
        if last_turn is not None:
            out["lastTurnId"] = last_turn["turnId"]
            out["lastTurnStatus"] = last_turn.get("status")
            if last_turn.get("status") == "completed":
                out["lastOutput"] = last_turn.get("output")
                out["lastTurnOutput"] = last_turn.get("output")
            elif last_turn.get("status") == "failed" and isinstance(last_turn.get("error"), dict):
                out["lastTurnError"] = clone(last_turn["error"])

        if caller_id is not None:
            caller_conv = self.get_conversation(caller_id)
            caller_prof = (
                surf.profiles.get(caller_conv["profileKey"])
                if isinstance(caller_conv, dict)
                else None
            )
            target_prof = surf.profiles.get(conv["profileKey"])
            if can_read_conversation_task_board(
                caller_id=caller_id,
                target_id=cid,
                caller_profile=caller_prof,
                target_profile=target_prof,
                is_descendant=self.is_descendant,
            ):
                board = load_task_board(self._journal.records, cid)
                out["activeHeadline"] = board["activeHeadline"] if board is not None else None
                if board is not None:
                    out["taskBoard"] = clone(board["summary"])
        return out

    def is_descendant(self, ancestor_id: str, target_id: str) -> bool:
        return self.conversations.is_descendant(ancestor_id, target_id)

    async def cancel_subtree(self, target_id: str, caller_id: str | None = None) -> dict[str, Any]:
        return await self.cancel_conversation(
            target_id,
            cascade_children=True,
            required_ancestor=caller_id,
        )

    async def terminate_subtree(self, target_id: str, caller_id: str) -> dict[str, Any]:
        res = await terminate_conversation_subtree(self, target_id, required_ancestor=caller_id)
        rec = res["record"]
        return {
            "conversationId": target_id,
            "lifecycle": "closed",
            "closedAt": rec.get("closedAt"),
            "closedSubtreeCount": res["closedSubtreeCount"],
            "alreadyClosed": res["alreadyClosed"],
        }

    async def configure_descendant(self, caller_id: str, args: dict[str, Any]) -> dict[str, Any]:
        target_id = args["targetId"]
        behaviors: list[dict[str, Any]] = []
        if "model" in args:
            behaviors.append({"type": "model", "model": args["model"]})
        if "effort" in args:
            behaviors.append({"type": "effort", "effort": args["effort"]})
        res = await configure_conversation(
            self,
            target_id,
            behaviors,
            required_ancestor=caller_id,
        )
        live_rec = self.get_conversation(target_id) or res["record"]
        out: dict[str, Any] = {
            "conversationId": target_id,
            "lifecycle": live_rec["lifecycle"],
            "applied": res["applied"],
            "model": res["model"],
        }
        if res["effort"] is not None:
            out["effort"] = res["effort"]
        return out

    async def run_peer_sideband(self, target_id: str, spec: dict[str, Any]) -> dict[str, Any]:
        self._ensure_open()
        self._in_flight_sidebands_by_conv[target_id] = self._in_flight_sidebands_by_conv.get(target_id, 0) + 1
        try:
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
        finally:
            rem = self._in_flight_sidebands_by_conv.get(target_id, 0) - 1
            if rem <= 0:
                self._in_flight_sidebands_by_conv.pop(target_id, None)
            else:
                self._in_flight_sidebands_by_conv[target_id] = rem
            self.notify_state_change()

    def wake_peer(self, target_id: str, mode: str) -> bool:
        """Wake target peer after durable inbox delivery (called inside commit_lock)."""
        if self.is_closing(target_id):
            return False
        conv = self.get_conversation(target_id)
        if conv is None or conv["lifecycle"] in ("closed", "paused"):
            return False
        if any(
            r.get("kind") == "ask_user"
            for r in load_interactions(self._journal.records, conversation_id=target_id, status="pending")
        ):
            return False
        drv = self._driver_for(target_id)
        if conv["lifecycle"] == "idle" and not drv.is_running:
            stamp = now()
            turn_id = new_ref()
            req_id = f"inbox_{new_ref()[:12]}"
            upd = clone(conv)
            upd["lifecycle"] = "active"
            upd["activeTurnId"] = turn_id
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

    async def when_conversation_idle(
        self,
        cid: str,
        *,
        timeout_s: float | None = None,
    ) -> None:
        """Await until ONLY target conversation ``cid`` settles (driver, drains, compaction, sideband/probe, close barrier, wake-always inbox)."""
        self._ensure_open()
        loop = asyncio.get_running_loop()
        deadline = (loop.time() + timeout_s) if timeout_s is not None else None

        def _has_in_memory_wait() -> bool:
            return (
                self._closing_conversations.get(cid, 0) > 0
                or self._in_flight_sidebands_by_conv.get(cid, 0) > 0
            )

        def _conv_running_tasks() -> list[asyncio.Task[Any]]:
            tasks: list[asyncio.Task[Any]] = []
            drv = self.drivers.get(cid)
            if drv is not None and drv._turn_task is not None and not drv._turn_task.done():
                tasks.append(drv._turn_task)
            comp_t = self.compactor.running_task(cid)
            if comp_t is not None and not comp_t.done():
                tasks.append(comp_t)
            for dt in list(self._drain_tasks_by_conv.get(cid, ())):
                if not dt.done():
                    tasks.append(dt)
            return tasks

        while True:
            if self._closed:
                return
            if _has_in_memory_wait():
                ev = asyncio.Event()
                unsub = self.subscribe_state_events(ev.set)
                try:
                    if self._closed:
                        return
                    if _has_in_memory_wait():
                        wait_t = asyncio.create_task(ev.wait())
                        try:
                            if deadline is not None:
                                raw_rem = deadline - loop.time()
                                if raw_rem <= 0:
                                    raise TimeoutError("when_idle timed out")
                                await asyncio.wait_for(wait_t, timeout=max(0.001, raw_rem))
                            else:
                                await wait_t
                        except TimeoutError:
                            raise TimeoutError("when_idle timed out") from None
                        finally:
                            if not wait_t.done():
                                wait_t.cancel()
                                await asyncio.gather(wait_t, return_exceptions=True)
                finally:
                    unsub()
                continue

            running_tasks = _conv_running_tasks()
            if not running_tasks:
                await asyncio.sleep(0)
                if self._closed:
                    return
                if _has_in_memory_wait():
                    continue
                running_tasks = _conv_running_tasks()
                if not running_tasks:
                    if self._closed:
                        return
                    if not self.implementation_info()["compatible"]:
                        return
                    conv = self.get_conversation(cid)
                    if not isinstance(conv, dict) or conv.get("lifecycle") != "idle" or self.is_closing(cid):
                        if _has_in_memory_wait() or _conv_running_tasks():
                            continue
                        return
                    needs_drain = bool(load_pending_directives(self._journal.records, cid, only_queued=True)) or (
                        any(
                            m.get("wake") == "always"
                            for m in load_queued_inbox(self._journal.records, cid)
                        )
                        and not any(
                            r.get("kind") == "ask_user"
                            for r in load_interactions(
                                self._journal.records,
                                conversation_id=cid,
                                status="pending",
                            )
                        )
                    )
                    if not needs_drain:
                        if _has_in_memory_wait() or _conv_running_tasks():
                            continue
                        return
                    seq_before = self._journal.seq
                    await self._drain_one_follow_up(cid)
                    if self._closed:
                        return
                    if (
                        self._journal.seq == seq_before
                        and not _has_in_memory_wait()
                        and not _conv_running_tasks()
                    ):
                        return
                    continue

            if deadline is not None:
                raw_rem = deadline - loop.time()
                if raw_rem <= 0:
                    raise TimeoutError("when_idle timed out")
                rem: float | None = max(0.001, raw_rem)
            else:
                rem = None
            await asyncio.wait(running_tasks, timeout=rem, return_when=asyncio.FIRST_COMPLETED)

    async def when_idle(self, *, timeout_s: float | None = None) -> None:
        """Await until all active TurnDrivers, compactions, sidebands/probes, close barriers, and queued follow-up drains settle."""
        self._ensure_open()
        loop = asyncio.get_running_loop()
        deadline = (loop.time() + timeout_s) if timeout_s is not None else None

        def _has_in_memory_wait() -> bool:
            return bool(self._closing_conversations) or bool(self._in_flight_sidebands_by_conv)

        def _all_running_tasks() -> list[asyncio.Task[Any]]:
            tasks: list[asyncio.Task[Any]] = [
                d._turn_task
                for d in list(self.drivers.values())
                if d._turn_task is not None and not d._turn_task.done()
            ]
            tasks.extend(self.compactor.all_running_tasks())
            tasks.extend(t for t in list(self._drain_tasks) if not t.done())
            return tasks

        while True:
            if self._closed:
                return
            if _has_in_memory_wait():
                ev = asyncio.Event()
                unsub = self.subscribe_state_events(ev.set)
                try:
                    if self._closed:
                        return
                    if _has_in_memory_wait():
                        wait_t = asyncio.create_task(ev.wait())
                        try:
                            if deadline is not None:
                                raw_rem = deadline - loop.time()
                                if raw_rem <= 0:
                                    raise TimeoutError("when_idle timed out")
                                await asyncio.wait_for(wait_t, timeout=max(0.001, raw_rem))
                            else:
                                await wait_t
                        except TimeoutError:
                            raise TimeoutError("when_idle timed out") from None
                        finally:
                            if not wait_t.done():
                                wait_t.cancel()
                                await asyncio.gather(wait_t, return_exceptions=True)
                finally:
                    unsub()
                continue
            running_tasks = _all_running_tasks()
            if not running_tasks:
                await asyncio.sleep(0)
                if self._closed:
                    return
                if _has_in_memory_wait():
                    continue
                running_tasks = _all_running_tasks()
                if not running_tasks:
                    if self._closed:
                        return
                    # Double drift guard (P0-1): never drain queued work on an incompatible session.
                    if not self.implementation_info()["compatible"]:
                        return
                    pending_idle: list[str] = []
                    for key in self._journal.iter_keys_with_prefix(CONVERSATION_PREFIX):
                        val = self._journal.records.get(key)
                        if not isinstance(val, dict) or val.get("lifecycle") != "idle":
                            continue
                        cid_i = val["conversationId"]
                        if self.is_closing(cid_i):
                            continue
                        if load_pending_directives(self._journal.records, cid_i, only_queued=True) or (
                            any(
                                m.get("wake") == "always"
                                for m in load_queued_inbox(self._journal.records, cid_i)
                            )
                            and not any(
                                r.get("kind") == "ask_user"
                                for r in load_interactions(
                                    self._journal.records,
                                    conversation_id=cid_i,
                                    status="pending",
                                )
                            )
                        ):
                            pending_idle.append(cid_i)
                    if not pending_idle:
                        if _has_in_memory_wait() or _all_running_tasks():
                            continue
                        return
                    seq_before = self._journal.seq
                    for cid in pending_idle:
                        if self._closed:
                            return
                        await self._drain_one_follow_up(cid)
                    if self._closed:
                        return
                    if (
                        self._journal.seq == seq_before
                        and not _has_in_memory_wait()
                        and not _all_running_tasks()
                    ):
                        return
                    continue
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
        self.notify_state_change()

        async def _do_close() -> None:
            try:
                for drv in list(self.drivers.values()):
                    if drv.is_running:
                        await drv.abort_for_cancel()
                pending_drains = [t for t in list(self._drain_tasks) if not t.done()]
                for dt in pending_drains:
                    dt.cancel()
                if pending_drains:
                    await asyncio.gather(*pending_drains, return_exceptions=True)
                self._drain_tasks.clear()
                self._drain_tasks_by_conv.clear()
                pending_bg_cleanups = [t for t in list(self._bg_cleanup_tasks) if not t.done()]
                if pending_bg_cleanups:
                    await asyncio.gather(*pending_bg_cleanups, return_exceptions=True)
                self._bg_cleanup_tasks.clear()
                await self.compactor.close()
                await self.background_tasks.close()
                self.interactions.close()
                self.watch_hub.close()
            finally:
                try:
                    self._journal.close()
                finally:
                    try:
                        if self._on_close is not None:
                            self._on_close(self.session_id)
                    finally:
                        self.notify_state_change()

        task = asyncio.create_task(_do_close())
        self._close_task = task
        await asyncio.shield(task)
