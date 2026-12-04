"""In-process AgentServer: startup, storage layout, non-blocking lifecycle gates, summaries, and lock-free inspection."""

import asyncio
import os
from pathlib import Path
import re
import threading
from typing import Any, Callable, Sequence

from ..definitions.mcp_tool import McpToolSource, convert_face
from ..definitions.profile import ProfileDefinition
from ..definitions.skill import SkillDefinition, is_valid_skill_id
from ..definitions.tool import DEFAULT_TOOL_GROUP, ToolDefinition
from ..errors import ServiceError
from ..llm.default_protocol import DefaultProtocol
from ..records import binding as binding_rec
from ..records.closure import point_ready
from ..records.conversation import (
    CONVERSATION_PREFIX,
    SESSION_META_KEY,
    SESSION_SCHEMA_VERSION,
    check_conversation_record,
    check_session_schema_version,
    conversation_change,
    session_meta_change,
    validate_conversation_metadata,
)
from ..records.task_board import build_initial_task_board, task_board_change
from ..runtime.context.selection import UNSET_BINDING_FIELD, resolve_initial_binding
from ..session.inspector import SessionInspector
from ..session.session import Session
from ..session.timeline import commit_with_timeline
from ..storage.fork import (
    copy_fork_bundle_and_write_journal,
    extract_fork_plan,
    first_line_meta_info,
    meta_session_id,
    parse_fork_options,
    read_cold_fork_cut,
    read_fork_raw_rows_from_slice,
    rewrite_fork_journal,
    validate_first_line_meta,
)
from ..storage.journal import Journal, JournalOpenCancelled
from ..storage.layout import (
    SessionPaths,
    StorageOptions,
    detect_storage_layout_mismatch,
    list_stored_session_ids,
    resolve_storage_options,
    session_paths_of,
    sessions_root_of,
)
from ..storage.lock import (
    FileIdentity as _FileIdentity,
    VolumeLock,
    atomic_cleanup_session_files,
    file_identity as _file_identity,
    release_and_remove_lock as _release_and_remove_lock,
)
from ..surface.binding_fallback import (
    DEFAULT_BINDING_FALLBACK,
    BindingFallbackPolicy,
    normalize_binding_fallback,
    project_model_defaults,
    resolve_binding_with_fallback,
)
from ..surface.implementation import compute_session_implementation_hash
from ..surface.skill_loader import SkillLoader
from ..surface.skills import (
    resolve_profile_allowed_skill_ids,
    resolve_profile_default_skill_ids,
)
from ..surface.snapshot import (
    IN_COMMIT_LOCK_SESSIONS,
    HostSurfaceSnapshot,
    build_surface_snapshot,
    list_registered_skills,
)
from ..surface.tool_pool import initial_root_tool_pool, list_registered_surface_tools
from ..util.ids import new_ref
from ..util.json_copy import clone
from ..util.time import now
from .summaries import (
    format_ok_session_summary,
    open_session_inspector_sync,
    scan_single_session_summary,
)
from .surface_update import _UNSET, ToolLeaseTracker, execute_update_surface

_SESSION_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")


class _ServerSkillSurfaceSink:
    """L5 adapter implementing L3 ``SkillSurfaceSink`` to push loader updates into ``AgentServer``."""

    def __init__(self, server: "AgentServer") -> None:
        self._server = server

    def assert_not_reentrant(self) -> None:
        if IN_COMMIT_LOCK_SESSIONS.get():
            raise ServiceError("reentrant-surface-update", 409)

    async def apply_skills(self, skills: Sequence[SkillDefinition]) -> dict[str, Any]:
        return await execute_update_surface(
            self._server,
            skills=list(skills),
            _from_skill_loader=True,
        )

    async def apply_skills_with_commit(
        self,
        skills: Sequence[SkillDefinition],
        on_commit: Callable[[], None],
    ) -> dict[str, Any]:
        return await execute_update_surface(
            self._server,
            skills=list(skills),
            _from_skill_loader=True,
            _on_surface_commit=on_commit,
        )


class AgentServer:
    """In-process Solaris Agent host managing versioned HostSurface, storage layout, locks, and Sessions."""

    def __init__(
        self,
        *,
        data_dir: Path,
        storage: StorageOptions,
        lock: VolumeLock | None,
        surface: HostSurfaceSnapshot,
        mcp_sources: list[McpToolSource],
        resolve_credential: Callable[[str], Any],
        protocol: Any,
        owns_protocol: bool,
        on_interaction: Callable[[dict[str, Any]], Any] | None = None,
        resolve_spawn: Callable[[dict[str, Any]], Any] | None = None,
        skill_loader: SkillLoader | None = None,
        binding_fallback: BindingFallbackPolicy = DEFAULT_BINDING_FALLBACK,
    ) -> None:
        self.data_dir = data_dir
        self.storage = storage
        self.sessions_dir = sessions_root_of(data_dir, storage)
        self.sessions_dir.mkdir(parents=True, exist_ok=True)
        self._lock = lock
        self._surface = surface
        self._skill_loader = skill_loader
        self._binding_fallback: BindingFallbackPolicy = binding_fallback

        # Fine-grained async lifecycle coordination (replaces coarse _update_lock across disk I/O)
        self._state_cond = asyncio.Condition()
        self._surface_updating = False
        self._opening_sessions = 0
        self._exclusive_ops: dict[str, str] = {}
        self._fork_readers: dict[str, int] = {}
        self._inflight_readonly_ops = 0
        self._bg_tasks: set[asyncio.Task[Any]] = set()

        self._mcp_sources = mcp_sources
        self._resolve_credential = resolve_credential
        self.protocol = protocol
        self._owns_protocol = owns_protocol
        self._on_interaction = on_interaction
        self._resolve_spawn = resolve_spawn
        self._open_sessions: dict[str, Session] = {}
        self._open_by_identity: dict[_FileIdentity, str] = {}
        self._identity_by_open_sid: dict[str, _FileIdentity] = {}
        self._session_locks: dict[str, VolumeLock] = {}
        self._suppress_unlock_on_close: set[str] = set()
        self._deleting_sessions: dict[str, asyncio.Future[None]] = {}
        self._deleting_by_identity: set[_FileIdentity] = set()
        self._tool_leases = ToolLeaseTracker()
        self._close_task: asyncio.Task[None] | None = None
        self._closed = False

    @property
    def surface(self) -> HostSurfaceSnapshot:
        return self._surface

    @property
    def generation(self) -> int:
        return self._surface.generation

    @property
    def profiles(self) -> dict[str, ProfileDefinition]:
        return self._surface.profiles

    @property
    def providers(self) -> dict[str, dict[str, Any]]:
        return self._surface.providers

    @property
    def registered_tools(self) -> dict[str, ToolDefinition]:
        return self._surface.core_tools

    @property
    def skills(self) -> dict[str, SkillDefinition]:
        return self._surface.skills

    @property
    def skill_loader(self) -> SkillLoader | None:
        return self._skill_loader

    @property
    def workspace_instructions(self) -> str | None:
        return self._surface.workspace_instructions

    @property
    def binding_fallback(self) -> BindingFallbackPolicy:
        return self._binding_fallback

    def model_defaults(self) -> dict[str, Any]:
        """Zero-side-effect, per-generation cached O(1), zero-secret live snapshot of default models & catalog capabilities."""
        self._ensure_open()
        return project_model_defaults(self._surface)

    modelDefaults = model_defaults

    def acquire_tool_lease(self, tdef: ToolDefinition) -> Callable[[], None]:
        """Track one in-flight execution of ``tdef`` so ``update_surface().retired`` drains cleanly."""
        return self._tool_leases.acquire(tdef)

    def _create_retired_future(self, retired_defs: list[ToolDefinition]) -> asyncio.Future[None]:
        return self._tool_leases.create_retired_future(retired_defs)

    def list_tools(
        self,
        filter: dict[str, Any] | None = None,
        *,
        owner: str | None = None,
        kind: str | None = None,
        group: str | None = None,
    ) -> list[dict[str, Any]]:
        """Read-only enumeration of registered tools in the current ``HostSurfaceSnapshot``."""
        self._ensure_open()
        return list_registered_surface_tools(
            self._surface,
            filter,
            owner=owner,
            kind=kind,
            group=group,
        )

    listTools = list_tools

    def list_skills(
        self,
        filter: dict[str, Any] | None = None,
        *,
        prefix: str | None = None,
    ) -> list[dict[str, Any]]:
        """Read-only metadata summary listing of server-registered skills (sorted by id, omitting body & host paths)."""
        self._ensure_open()
        return list_registered_skills(self._surface, filter, prefix=prefix)

    listSkills = list_skills

    async def update_surface(
        self,
        patch: dict[str, Any] | None = None,
        *,
        providers: Any = _UNSET,
        profiles: Any = _UNSET,
        default_profile_id: Any = _UNSET,
        registered_tools: Any = _UNSET,
        tool_groups: Any = _UNSET,
        skills: Any = _UNSET,
        workspace_instructions: Any = _UNSET,
    ) -> dict[str, Any]:
        """Single atomic hot-update entry with deterministic lock order, reentrancy guard, and WatchStream diffing."""
        self._ensure_skill_watcher()
        return await execute_update_surface(
            self,
            patch,
            providers=providers,
            profiles=profiles,
            default_profile_id=default_profile_id,
            registered_tools=registered_tools,
            tool_groups=tool_groups,
            skills=skills,
            workspace_instructions=workspace_instructions,
        )

    updateSurface = update_surface

    def _ensure_open(self) -> None:
        if self._closed:
            raise ServiceError("server-closed", 503)

    def _ensure_skill_watcher(self) -> None:
        if not self._closed and self._skill_loader is not None:
            self._skill_loader.ensure_watcher_started()

    def _register_open_session(self, session_id: str, session: Session, journal_path: Path) -> None:
        self._open_sessions[session_id] = session
        ident = _file_identity(journal_path)
        if ident is not None:
            self._open_by_identity[ident] = session_id
            self._identity_by_open_sid[session_id] = ident

    def _unregister_open_session(self, session_id: str) -> None:
        self._open_sessions.pop(session_id, None)
        ident = self._identity_by_open_sid.pop(session_id, None)
        if ident is not None and self._open_by_identity.get(ident) == session_id:
            self._open_by_identity.pop(ident, None)

    def _paths_for(self, session_id: str) -> SessionPaths:
        if not isinstance(session_id, str) or _SESSION_ID_RE.fullmatch(session_id) is None:
            raise ServiceError("invalid-session-id", 400, {"sessionId": session_id})
        return session_paths_of(self.data_dir, self.storage, session_id)

    def _release_session_lock(self, session_id: str) -> None:
        held = self._session_locks.pop(session_id, None)
        if held is None:
            return
        try:
            held.close()
        except Exception:
            pass

    def _on_session_close(self, session_id: str) -> None:
        self._unregister_open_session(session_id)
        if session_id not in self._suppress_unlock_on_close:
            self._release_session_lock(session_id)

    def _atomic_cleanup_session_files(
        self,
        paths: SessionPaths,
        held_lock: VolumeLock | None,
        *,
        remove_session_dir: bool,
        rollback: bool = False,
    ) -> None:
        atomic_cleanup_session_files(
            self.sessions_dir,
            paths,
            held_lock,
            remove_session_dir=remove_session_dir,
            rollback=rollback,
        )

    def _acquire_existing_session_lock(self, paths: SessionPaths) -> VolumeLock:
        if not paths.journal_path.is_file():
            raise ServiceError("session-not-found", 404, {"sessionId": paths.session_id})
        lock = VolumeLock(
            paths.lock_dir,
            lock_file=paths.lock_file,
            session_id=paths.session_id,
            create_dir=False,
        )
        if not paths.journal_path.is_file():
            _release_and_remove_lock(lock, paths.lock_path)
            raise ServiceError("session-not-found", 404, {"sessionId": paths.session_id})
        return lock

    def _acquire_new_session_lock(self, paths: SessionPaths) -> tuple[VolumeLock, bool]:
        dir_created = paths.session_dir is not None and not paths.session_dir.exists()
        try:
            lock = VolumeLock(
                paths.lock_dir,
                lock_file=paths.lock_file,
                session_id=paths.session_id,
            )
        except ServiceError as exc:
            if exc.code == "session-already-open" and paths.journal_path.exists():
                raise ServiceError(
                    "session-already-exists", 409, {"sessionId": paths.session_id}
                ) from None
            raise
        if paths.journal_path.exists():
            try:
                lock.close()
            except Exception:
                pass
            raise ServiceError("session-already-exists", 409, {"sessionId": paths.session_id})
        return lock, dir_created

    def _attach_opened_session(
        self,
        *,
        paths: SessionPaths,
        journal: Journal,
        acquired_lock: VolumeLock | None = None,
        cold_open: bool = False,
    ) -> Session:
        session = Session(
            session_id=paths.session_id,
            journal=journal,
            get_surface=lambda: self._surface,
            acquire_tool_lease=self.acquire_tool_lease,
            resolve_credential=self._resolve_credential,
            protocol=self.protocol,
            compute_impl_hash=self._compute_hash,
            on_interaction=self._on_interaction,
            resolve_spawn=self._resolve_spawn,
            artifacts_dir=paths.artifacts_dir,
            on_close=self._on_session_close,
            binding_fallback=self._binding_fallback,
            cold_open=cold_open,
        )
        self._register_open_session(paths.session_id, session, paths.journal_path)
        if acquired_lock is not None:
            self._session_locks[paths.session_id] = acquired_lock
        return session

    def _open_journal_sync(
        self,
        paths: SessionPaths,
        *,
        cancel_event: threading.Event | None = None,
    ) -> Journal:
        validate_first_line_meta(first_line_meta_info(paths.journal_path), paths.session_id)
        if cancel_event is not None and cancel_event.is_set():
            raise JournalOpenCancelled()
        journal = Journal(
            paths.journal_path,
            session_id=paths.session_id,
            response_artifacts_dir=paths.artifacts_dir,
            index_dir=paths.index_dir,
            cancel_event=cancel_event,
        )
        try:
            if cancel_event is not None and cancel_event.is_set():
                raise JournalOpenCancelled()
            if SESSION_META_KEY not in journal.records:
                raise ServiceError("corrupt-session", 503)
            meta_sid = meta_session_id(journal.records)
            if meta_sid != paths.session_id:
                journal._derived["pending_batches"] = 0
                journal._derived["force_publish"] = False
                raise ServiceError("session-not-found", 404, {"sessionId": paths.session_id})
            try:
                check_session_schema_version(journal.records)
            except ServiceError:
                journal._derived["pending_batches"] = 0
                journal._derived["force_publish"] = False
                raise
            if cancel_event is not None and cancel_event.is_set():
                raise JournalOpenCancelled()
            for key in journal.iter_keys_with_prefix(CONVERSATION_PREFIX):
                val = journal.records.get(key)
                if val is not None:
                    check_conversation_record(val)
            return journal
        except BaseException:
            try:
                journal.close()
            except Exception:
                pass
            raise

    def _compute_hash(
        self,
        root_profile_id: str,
        extra_profile_ids: list[str],
        active_models: list[str] | tuple[str, ...] = (),
    ) -> str:
        surf = self._surface
        return compute_session_implementation_hash(
            root_profile_id=root_profile_id,
            profiles=surf.profiles,
            providers=surf.providers,
            registered_tools=surf.core_tools,
            extra_profile_ids=extra_profile_ids,
            active_models=active_models,
        )

    def _spawn_bg_task(self, coro: Any) -> asyncio.Task[Any]:
        """Create and strongly track a background cleanup task until completion."""
        task = asyncio.create_task(coro)
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)
        return task

    async def _release_gate(
        self,
        *,
        exclusive_sids: tuple[str, ...] = (),
        dec_opening: bool = False,
        dec_fork_reader_sid: str | None = None,
        dec_readonly: bool = False,
        clear_surface_updating: bool = False,
        clear_deleting_sid: str | None = None,
        clear_deleting_ident: _FileIdentity | None = None,
        deleting_future: asyncio.Future[None] | None = None,
    ) -> None:
        async with self._state_cond:
            for sid in exclusive_sids:
                self._exclusive_ops.pop(sid, None)
            if dec_opening:
                self._opening_sessions = max(0, self._opening_sessions - 1)
            if dec_fork_reader_sid is not None:
                rem = self._fork_readers.get(dec_fork_reader_sid, 0) - 1
                if rem <= 0:
                    self._fork_readers.pop(dec_fork_reader_sid, None)
                else:
                    self._fork_readers[dec_fork_reader_sid] = rem
            if dec_readonly:
                self._inflight_readonly_ops = max(0, self._inflight_readonly_ops - 1)
            if clear_surface_updating:
                self._surface_updating = False
            if clear_deleting_ident is not None:
                self._deleting_by_identity.discard(clear_deleting_ident)
            if clear_deleting_sid is not None:
                self._deleting_sessions.pop(clear_deleting_sid, None)
            if deleting_future is not None and not deleting_future.done():
                deleting_future.set_result(None)
            self._state_cond.notify_all()

    async def _finish_gate_release(
        self,
        *,
        cancelling: bool = False,
        exclusive_sids: tuple[str, ...] = (),
        dec_opening: bool = False,
        dec_fork_reader_sid: str | None = None,
        dec_readonly: bool = False,
        clear_surface_updating: bool = False,
        clear_deleting_sid: str | None = None,
        clear_deleting_ident: _FileIdentity | None = None,
        deleting_future: asyncio.Future[None] | None = None,
    ) -> None:
        """Uncancelable gate release: awaits shield normally; detaches strongly-held task if cancelling."""
        task = self._spawn_bg_task(
            self._release_gate(
                exclusive_sids=exclusive_sids,
                dec_opening=dec_opening,
                dec_fork_reader_sid=dec_fork_reader_sid,
                dec_readonly=dec_readonly,
                clear_surface_updating=clear_surface_updating,
                clear_deleting_sid=clear_deleting_sid,
                clear_deleting_ident=clear_deleting_ident,
                deleting_future=deleting_future,
            )
        )
        cur = asyncio.current_task()
        if cancelling or (cur is not None and cur.cancelling() > 0):
            return
        await asyncio.shield(task)

    def _schedule_gate_release_from_thread(
        self,
        loop: asyncio.AbstractEventLoop,
        *,
        exclusive_sids: tuple[str, ...] = (),
        dec_opening: bool = False,
        dec_fork_reader_sid: str | None = None,
        dec_readonly: bool = False,
        clear_deleting_sid: str | None = None,
        clear_deleting_ident: _FileIdentity | None = None,
        deleting_future: asyncio.Future[None] | None = None,
    ) -> None:
        def _spawn() -> None:
            self._spawn_bg_task(
                self._release_gate(
                    exclusive_sids=exclusive_sids,
                    dec_opening=dec_opening,
                    dec_fork_reader_sid=dec_fork_reader_sid,
                    dec_readonly=dec_readonly,
                    clear_deleting_sid=clear_deleting_sid,
                    clear_deleting_ident=clear_deleting_ident,
                    deleting_future=deleting_future,
                )
            )

        try:
            loop.call_soon_threadsafe(_spawn)
        except RuntimeError:
            pass

    def list_sessions(self) -> list[str]:
        self._ensure_open()
        return list_stored_session_ids(self.data_dir, self.storage, _SESSION_ID_RE)

    async def list_session_summaries(self) -> list[dict[str, Any]]:
        """Lock-free, zero-side-effect, cancellation-safe, per-item fault-tolerant enumeration of all sessions."""
        self._ensure_open()
        self._ensure_skill_watcher()
        async with self._state_cond:
            self._ensure_open()
            self._inflight_readonly_ops += 1
            open_summaries: dict[str, dict[str, Any]] = {}
            for sid, sess in list(self._open_sessions.items()):
                if not sess._closed:
                    open_summaries[sid] = format_ok_session_summary(
                        sid,
                        sess.journal.compute_active_summary(),
                        is_open=True,
                    )

        loop = asyncio.get_running_loop()
        cancel_event = threading.Event()
        handoff_lock = threading.Lock()
        handoff = {
            "cancelled": False,
            "worker_finished": False,
            "gate_scheduled": False,
        }
        result_box: dict[str, Any] = {}

        def _scan_all() -> None:
            try:
                if cancel_event.is_set():
                    return
                stored_ids = list_stored_session_ids(self.data_dir, self.storage, _SESSION_ID_RE)
                all_ids = sorted(set(stored_ids) | set(open_summaries.keys()))
                results: list[dict[str, Any]] = []
                for sid in all_ids:
                    if cancel_event.is_set():
                        return
                    if sid in open_summaries:
                        results.append(open_summaries[sid])
                        continue
                    paths = session_paths_of(self.data_dir, self.storage, sid)
                    item = scan_single_session_summary(paths)
                    if item is not None:
                        results.append(item)
                result_box["results"] = results
            except BaseException as exc:
                result_box["error"] = exc
            finally:
                should_schedule = False
                with handoff_lock:
                    handoff["worker_finished"] = True
                    if handoff["cancelled"] and not handoff["gate_scheduled"]:
                        handoff["gate_scheduled"] = True
                        should_schedule = True
                if should_schedule:
                    self._schedule_gate_release_from_thread(loop, dec_readonly=True)

        worker_task = asyncio.create_task(asyncio.to_thread(_scan_all))
        try:
            await asyncio.shield(worker_task)
        except BaseException:
            cancel_event.set()
            schedule_now = False
            with handoff_lock:
                handoff["cancelled"] = True
                if handoff["worker_finished"] and not handoff["gate_scheduled"]:
                    handoff["gate_scheduled"] = True
                    schedule_now = True
            if schedule_now:
                self._schedule_gate_release_from_thread(loop, dec_readonly=True)
            raise

        try:
            if "error" in result_box:
                raise result_box["error"]
            return result_box.get("results", [])
        finally:
            await self._finish_gate_release(dec_readonly=True)

    listSessionSummaries = list_session_summaries

    async def inspect_session(self, session_id: str) -> SessionInspector:
        """Open a 100% lock-free, zero-side-effect, cancellation-safe point-in-time read-only ``SessionInspector``."""
        self._ensure_open()
        self._ensure_skill_watcher()
        paths = self._paths_for(session_id)
        async with self._state_cond:
            self._ensure_open()
            self._inflight_readonly_ops += 1

        loop = asyncio.get_running_loop()
        cancel_event = threading.Event()
        handoff_lock = threading.Lock()
        handoff = {
            "cancelled": False,
            "worker_finished": False,
            "transferred": False,
            "gate_scheduled": False,
        }
        result_box: dict[str, Any] = {}

        def _inspect_worker() -> None:
            inspector: SessionInspector | None = None
            local_ok = False
            try:
                if cancel_event.is_set():
                    return
                inspector = open_session_inspector_sync(paths, cancel_event=cancel_event)
                if cancel_event.is_set():
                    return
                result_box["inspector"] = inspector
                local_ok = True
            except JournalOpenCancelled:
                pass
            except BaseException as exc:
                result_box["error"] = exc
            finally:
                need_cleanup = False
                with handoff_lock:
                    if local_ok and not handoff["cancelled"]:
                        handoff["transferred"] = True
                        handoff["worker_finished"] = True
                    else:
                        need_cleanup = True
                if need_cleanup:
                    if inspector is not None:
                        try:
                            inspector.close()
                        except Exception:
                            pass
                    should_schedule = False
                    with handoff_lock:
                        handoff["worker_finished"] = True
                        if handoff["cancelled"] and not handoff["gate_scheduled"]:
                            handoff["gate_scheduled"] = True
                            should_schedule = True
                    if should_schedule:
                        # Strictly decrement _inflight_readonly_ops AFTER inspector/fd is closed and worker exits!
                        self._schedule_gate_release_from_thread(loop, dec_readonly=True)

        worker_task = asyncio.create_task(asyncio.to_thread(_inspect_worker))
        try:
            await asyncio.shield(worker_task)
        except BaseException:
            cancel_event.set()
            cleanup_insp: SessionInspector | None = None
            schedule_now = False
            with handoff_lock:
                handoff["cancelled"] = True
                if handoff["worker_finished"]:
                    if handoff["transferred"]:
                        handoff["transferred"] = False
                        cleanup_insp = result_box.get("inspector")
                    if not handoff["gate_scheduled"]:
                        handoff["gate_scheduled"] = True
                        schedule_now = True
            if cleanup_insp is not None:
                try:
                    cleanup_insp.close()
                except Exception:
                    pass
            if schedule_now:
                self._schedule_gate_release_from_thread(loop, dec_readonly=True)
            raise

        inspector_out: SessionInspector | None = None
        gate_released = False
        returned = False
        try:
            if "error" in result_box:
                raise result_box["error"]
            inspector_out = result_box.get("inspector")
            if inspector_out is None:
                raise ServiceError("cancelled", 499)
            gate_released = True
            await self._finish_gate_release(dec_readonly=True)
            returned = True
            return inspector_out
        except BaseException as exc:
            if not returned and inspector_out is not None:
                try:
                    inspector_out.close()
                except Exception:
                    pass
            if not gate_released:
                gate_released = True
                await self._finish_gate_release(
                    cancelling=isinstance(exc, asyncio.CancelledError),
                    dec_readonly=True,
                )
            raise

    inspectSession = inspect_session

    async def create_session(
        self,
        *,
        profile_id: str | None = None,
        session_id: str | None = None,
        skills: list[str] | tuple[str, ...] | None = None,
        instruction_preset: str | None = None,
        metadata: dict[str, Any] | None = None,
        initial_tasks: list[dict[str, Any]] | None = None,
        model: str | None = None,
        effort: Any = UNSET_BINDING_FIELD,
        max_output_tokens: Any = UNSET_BINDING_FIELD,
    ) -> Session:
        """Create a new durable Session initialized with root ``main`` Conversation, schema v7, and start safePoint."""
        self._ensure_open()
        self._ensure_skill_watcher()
        sid = session_id if session_id is not None else new_ref()
        paths = self._paths_for(sid)

        async with self._state_cond:
            while self._surface_updating or (
                sid in self._exclusive_ops and self._exclusive_ops[sid] != "delete"
            ):
                await self._state_cond.wait()
            self._ensure_open()
            if sid in self._deleting_sessions or self._exclusive_ops.get(sid) == "delete":
                raise ServiceError("session-busy", 409, {"sessionId": sid})
            if sid in self._open_sessions:
                raise ServiceError("session-already-exists", 409, {"sessionId": sid})
            self._exclusive_ops[sid] = "create"
            self._opening_sessions += 1

        try:
            surf = self._surface
            eff_profile_id = profile_id if profile_id is not None else surf.default_profile_id
            profile = surf.profiles.get(eff_profile_id)
            if profile is None:
                raise ServiceError("profile-not-found", 404, {"profileId": eff_profile_id})
            if profile.retention == "ephemeral":
                raise ServiceError(
                    "invalid-input",
                    400,
                    {"field": "profile", "reason": "root-must-be-persistent"},
                )
            if instruction_preset is not None:
                if (
                    not isinstance(instruction_preset, str)
                    or instruction_preset not in (profile.instruction_presets or {})
                ):
                    raise ServiceError("invalid-instruction-preset", 400, {"preset": instruction_preset})
            allowed_skill_ids = set(resolve_profile_allowed_skill_ids(profile, surf.skills))
            if skills is None:
                loaded_skills = resolve_profile_default_skill_ids(profile, surf.skills)
            else:
                if not isinstance(skills, (list, tuple)):
                    raise ServiceError("invalid-input", 400, {"field": "skills"})
                loaded_skills = []
                seen_sk: set[str] = set()
                for sk_id in skills:
                    if not is_valid_skill_id(sk_id):
                        raise ServiceError("invalid-skill-id", 400, {"skillId": sk_id})
                    if sk_id not in surf.skills:
                        raise ServiceError("skill-not-registered", 400, {"skillId": sk_id})
                    if sk_id not in allowed_skill_ids:
                        raise ServiceError("skill-not-allowed", 400, {"skillId": sk_id, "profileId": eff_profile_id})
                    if sk_id not in seen_sk:
                        seen_sk.add(sk_id)
                        loaded_skills.append(sk_id)

            if profile.task_board is None and initial_tasks is not None:
                if not isinstance(initial_tasks, (list, tuple)) or len(initial_tasks) > 0:
                    raise ServiceError(
                        "invalid-input",
                        400,
                        {"field": "initialTasks", "reason": "task-board-disabled"},
                    )
            if paths.journal_path.exists():
                raise ServiceError("session-already-exists", 409, {"sessionId": sid})
            binding_fields, _, _ = resolve_initial_binding(
                profile,
                surf.providers,
                requested_model=model,
                effort=effort,
                max_output_tokens=max_output_tokens,
            )
            validated_metadata = validate_conversation_metadata(metadata)
            stamp = now()
            initial_board = (
                build_initial_task_board(
                    conversation_id="main",
                    initial_tasks=initial_tasks,
                    max_items=int(profile.task_board["maxItems"]),
                    commit_seq=1,
                    created_at=stamp,
                )
                if profile.task_board is not None
                else None
            )

            acquired_lock: VolumeLock | None = None
            dir_created = False
            if self.storage.lock_scope == "session":
                acquired_lock, dir_created = self._acquire_new_session_lock(paths)
            else:
                dir_created = paths.session_dir is not None and not paths.session_dir.exists()

            impl_hash = self._compute_hash(eff_profile_id, [eff_profile_id], [binding_fields["model"]])
            meta_rec: dict[str, Any] = {
                "schemaVersion": SESSION_SCHEMA_VERSION,
                "sessionId": sid,
                "rootProfileId": eff_profile_id,
                "rootConversationId": "main",
                "foregroundConversationId": "main",
                "createdAt": stamp,
                "updatedAt": stamp,
            }
            if validated_metadata is not None:
                meta_rec["metadata"] = clone(validated_metadata)

            active_binding: dict[str, Any] = {
                **binding_fields,
                "allowAskUser": bool((profile.human_interaction or {}).get("allowAskUser", False)),
                "loadedSkills": loaded_skills,
            }
            if instruction_preset is not None:
                active_binding["instructionPreset"] = instruction_preset
            if profile.limits.get("turnDurationMs") is not None:
                active_binding["turnDurationMs"] = profile.limits["turnDurationMs"]

            own_max_depth = (profile.delegation or {}).get("maxDepth", 0)
            initial_branch_id = new_ref()
            root_conv: dict[str, Any] = {
                "conversationId": "main",
                "parentId": None,
                "depth": 0,
                "remainingDepth": own_max_depth,
                "profileKey": eff_profile_id,
                "retention": profile.retention,
                "lifecycle": "idle",
                "activeBranchId": initial_branch_id,
                "toolPool": initial_root_tool_pool(profile, surf),
                "activeBinding": active_binding,
                "stagedEvents": [],
                "messageCount": 0,
                "createdAt": stamp,
                "updatedAt": stamp,
            }
            if validated_metadata is not None:
                root_conv["metadata"] = clone(validated_metadata)

            journal: Journal | None = None
            try:
                journal = Journal(
                    paths.journal_path,
                    session_id=sid,
                    response_artifacts_dir=paths.artifacts_dir,
                    index_dir=paths.index_dir,
                )
                init_changes: list[dict[str, Any]] = [
                    session_meta_change(meta_rec),
                    {"id": binding_rec.BINDING_KEY, "value": binding_rec.record(impl_hash, stamp)},
                    conversation_change(root_conv),
                ]
                if initial_board is not None:
                    init_changes.append(task_board_change(initial_board))
                commit_with_timeline(
                    journal,
                    init_changes,
                    kind="conversation-start",
                    emit_safe_point=True,
                    initial_branch_id=initial_branch_id,
                )
                session = self._attach_opened_session(
                    paths=paths,
                    journal=journal,
                    acquired_lock=acquired_lock,
                )
                return session
            except Exception:
                if journal is not None:
                    try:
                        journal.close()
                    except Exception:
                        pass
                self._atomic_cleanup_session_files(
                    paths,
                    acquired_lock,
                    remove_session_dir=dir_created,
                    rollback=True,
                )
                raise
        finally:
            await self._finish_gate_release(exclusive_sids=(sid,), dec_opening=True)

    async def open_session(self, session_id: str) -> Session:
        """Non-blocking, cancellation-safe, O(working_set) session open (idempotent on concurrent open)."""
        self._ensure_open()
        self._ensure_skill_watcher()
        paths = self._paths_for(session_id)

        while True:
            closing_session: Session | None = None
            async with self._state_cond:
                self._ensure_open()
                if session_id in self._deleting_sessions or self._exclusive_ops.get(session_id) == "delete":
                    raise ServiceError("session-busy", 409, {"sessionId": session_id})
                existing = self._open_sessions.get(session_id)
                if existing is not None:
                    if not existing._closed:
                        return existing
                    closing_session = existing
                elif self._surface_updating or session_id in self._exclusive_ops:
                    await self._state_cond.wait()
                    continue
                else:
                    self._exclusive_ops[session_id] = "open"
                    self._opening_sessions += 1
                    open_by_ident_snap = dict(self._open_by_identity)
                    del_by_ident_snap = set(self._deleting_by_identity)
                    break

            if closing_session is not None:
                await closing_session.close()

        loop = asyncio.get_running_loop()
        cancel_event = threading.Event()
        handoff_lock = threading.Lock()
        handoff: dict[str, Any] = {
            "cancelled": False,
            "worker_finished": False,
            "transferred": False,
            "gate_scheduled": False,
        }
        result_box: dict[str, Any] = {}

        def _open_worker() -> None:
            acquired_lock: VolumeLock | None = None
            journal: Journal | None = None
            local_ok = False
            try:
                if cancel_event.is_set():
                    return
                if not paths.journal_path.is_file():
                    raise ServiceError("session-not-found", 404, {"sessionId": session_id})
                ident = _file_identity(paths.journal_path)
                if ident is not None:
                    other_sid = open_by_ident_snap.get(ident)
                    if other_sid is not None and other_sid != session_id:
                        raise ServiceError(
                            "session-already-open",
                            409,
                            {"constraint": "storage-owner", "sessionId": session_id},
                        )
                    if ident in del_by_ident_snap:
                        raise ServiceError("session-busy", 409, {"sessionId": session_id})

                if cancel_event.is_set():
                    return
                if self.storage.lock_scope == "session":
                    acquired_lock = self._acquire_existing_session_lock(paths)
                if cancel_event.is_set():
                    return
                journal = self._open_journal_sync(
                    paths,
                    cancel_event=cancel_event,
                )
                if cancel_event.is_set():
                    return
                result_box["journal"] = journal
                result_box["acquired_lock"] = acquired_lock
                result_box["ident"] = _file_identity(paths.journal_path)
                local_ok = True
            except JournalOpenCancelled:
                pass
            except BaseException as exc:
                result_box["error"] = exc
            finally:
                need_cleanup = False
                with handoff_lock:
                    if local_ok and not handoff["cancelled"]:
                        handoff["transferred"] = True
                        handoff["worker_finished"] = True
                    else:
                        need_cleanup = True
                if need_cleanup:
                    if journal is not None:
                        try:
                            journal.close()
                        except Exception:
                            pass
                    if acquired_lock is not None:
                        try:
                            acquired_lock.close()
                        except Exception:
                            pass
                    should_schedule_gate = False
                    with handoff_lock:
                        handoff["worker_finished"] = True
                        if handoff["cancelled"] and not handoff["gate_scheduled"]:
                            handoff["gate_scheduled"] = True
                            should_schedule_gate = True
                    if should_schedule_gate:
                        # STRICT ordering: Journal & VolumeLock are ALREADY closed before gate release!
                        self._schedule_gate_release_from_thread(
                            loop,
                            exclusive_sids=(session_id,),
                            dec_opening=True,
                        )

        worker_task = asyncio.create_task(asyncio.to_thread(_open_worker))
        try:
            await asyncio.shield(worker_task)
        except BaseException:
            cancel_event.set()
            cleanup_here_journal: Journal | None = None
            cleanup_here_lock: VolumeLock | None = None
            schedule_gate_now = False
            with handoff_lock:
                handoff["cancelled"] = True
                if handoff["worker_finished"]:
                    if handoff["transferred"]:
                        handoff["transferred"] = False
                        cleanup_here_journal = result_box.get("journal")
                        cleanup_here_lock = result_box.get("acquired_lock")
                    if not handoff["gate_scheduled"]:
                        handoff["gate_scheduled"] = True
                        schedule_gate_now = True
            if cleanup_here_journal is not None:
                try:
                    cleanup_here_journal.close()
                except Exception:
                    pass
            if cleanup_here_lock is not None:
                try:
                    cleanup_here_lock.close()
                except Exception:
                    pass
            if schedule_gate_now:
                self._schedule_gate_release_from_thread(
                    loop,
                    exclusive_sids=(session_id,),
                    dec_opening=True,
                )
            raise

        gate_released = False
        attached = False
        journal: Journal | None = None
        acquired_lock: VolumeLock | None = None
        try:
            if "error" in result_box:
                raise result_box["error"]

            journal = result_box.get("journal")
            acquired_lock = result_box.get("acquired_lock")
            ident = result_box.get("ident")

            if journal is None:
                raise ServiceError("cancelled", 499)

            async with self._state_cond:
                self._ensure_open()
                if ident is not None:
                    other_sid = self._open_by_identity.get(ident)
                    if other_sid is not None and other_sid != session_id:
                        raise ServiceError(
                            "session-already-open",
                            409,
                            {"constraint": "storage-owner", "sessionId": session_id},
                        )
                    if ident in self._deleting_by_identity:
                        raise ServiceError("session-busy", 409, {"sessionId": session_id})
                session = self._attach_opened_session(
                    paths=paths,
                    journal=journal,
                    acquired_lock=acquired_lock,
                    cold_open=True,
                )
                attached = True
                self._exclusive_ops.pop(session_id, None)
                self._opening_sessions = max(0, self._opening_sessions - 1)
                self._state_cond.notify_all()
                gate_released = True
            return session
        except BaseException as exc:
            if not attached:
                if journal is not None:
                    try:
                        journal.close()
                    except Exception:
                        pass
                if acquired_lock is not None:
                    try:
                        acquired_lock.close()
                    except Exception:
                        pass
            if not gate_released:
                gate_released = True
                await self._finish_gate_release(
                    cancelling=isinstance(exc, asyncio.CancelledError),
                    exclusive_sids=(session_id,),
                    dec_opening=True,
                )
            raise

    async def fork_session(
        self,
        source_session_id: str,
        options: dict[str, Any] | None = None,
        *,
        point_id: str | None = None,
        new_session_id: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> Session:
        """Non-blocking, cancellation-safe fork of ``source_session_id`` with source ``_fork_readers`` protection."""
        self._ensure_open()
        self._ensure_skill_watcher()
        eff_point_id, eff_new_sid, eff_meta_raw = parse_fork_options(
            options,
            point_id=point_id,
            new_session_id=new_session_id,
            metadata=metadata,
        )
        source_paths = self._paths_for(source_session_id)
        clean_metadata = validate_conversation_metadata(eff_meta_raw)

        dest_sid = eff_new_sid if eff_new_sid is not None else new_ref()
        dest_paths = self._paths_for(dest_sid)

        source_exclusive_held = False
        async with self._state_cond:
            while self._surface_updating or (
                source_session_id in self._exclusive_ops
                and self._exclusive_ops[source_session_id] != "delete"
            ):
                await self._state_cond.wait()
            self._ensure_open()
            if source_session_id in self._deleting_sessions or self._exclusive_ops.get(source_session_id) == "delete":
                raise ServiceError("session-busy", 409, {"sessionId": source_session_id})
            if dest_sid in self._deleting_sessions or self._exclusive_ops.get(dest_sid) == "delete":
                raise ServiceError("session-busy", 409, {"sessionId": dest_sid})
            if dest_sid in self._open_sessions:
                raise ServiceError("session-already-exists", 409, {"sessionId": dest_sid})

            opened_source = self._open_sessions.get(source_session_id)
            if opened_source is None:
                if not source_paths.journal_path.is_file():
                    raise ServiceError("session-not-found", 404, {"sessionId": source_session_id})
                src_ident = _file_identity(source_paths.journal_path)
                if src_ident is not None:
                    if src_ident in self._deleting_by_identity:
                        raise ServiceError("session-busy", 409, {"sessionId": source_session_id})
                    other_src_sid = self._open_by_identity.get(src_ident)
                    if other_src_sid is not None and other_src_sid != source_session_id:
                        raise ServiceError("session-not-found", 404, {"sessionId": source_session_id})
            if dest_paths.journal_path.exists():
                raise ServiceError("session-already-exists", 409, {"sessionId": dest_sid})

            self._fork_readers[source_session_id] = self._fork_readers.get(source_session_id, 0) + 1
            self._opening_sessions += 1
            if opened_source is None and eff_point_id is None:
                self._exclusive_ops[source_session_id] = "fork_source"
                source_exclusive_held = True

        def _make_fork_model_resolver(
            surf_snap: HostSurfaceSnapshot,
            sid_val: str,
            *,
            phase: str = "open",
        ) -> Callable[[str, str, dict[str, Any]], str | None]:
            defaults_cache = (
                project_model_defaults(surf_snap) if callable(self._binding_fallback) else None
            )

            def _resolve(cid_k: str, pid_k: str, binding_k: dict[str, Any]) -> str | None:
                res = resolve_binding_with_fallback(
                    surface=surf_snap,
                    policy=self._binding_fallback,
                    phase=phase,  # type: ignore[arg-type]
                    session_id=sid_val,
                    conversation_id=cid_k,
                    profile_id=pid_k,
                    current_binding=binding_k,
                    live_defaults_cache=defaults_cache,
                )
                return res["model"] if res["ok"] else None

            return _resolve

        phase1_excl: tuple[str, ...] = (source_session_id,) if source_exclusive_held else ()
        open_plan: dict[str, Any] | None = None
        if opened_source is not None and not opened_source._closed:
            try:
                def _extract_plan_locked() -> dict[str, Any]:
                    live_phase = "open" if opened_source._cold_open_drifted else "execution"
                    return extract_fork_plan(
                        src_journal=opened_source.journal,
                        source_session_id=source_session_id,
                        point_id=eff_point_id,
                        live_is_busy=opened_source.is_busy(),
                        profiles=self.profiles,
                        compute_hash=self._compute_hash,
                        resolve_conv_model=_make_fork_model_resolver(
                            self._surface, source_session_id, phase=live_phase
                        ),
                    )

                open_plan = await opened_source.run_with_commit_lock(_extract_plan_locked)
            except BaseException as exc:
                await self._finish_gate_release(
                    cancelling=isinstance(exc, asyncio.CancelledError),
                    exclusive_sids=phase1_excl,
                    dec_opening=True,
                    dec_fork_reader_sid=source_session_id,
                )
                raise
        elif opened_source is not None and eff_point_id is None:
            await self._finish_gate_release(
                exclusive_sids=phase1_excl,
                dec_opening=True,
                dec_fork_reader_sid=source_session_id,
            )
            raise ServiceError("session-busy", 409, {"sessionId": source_session_id})

        # Phase 2: reserve dest_sid exclusively only after source commit-lock snapshot completes
        try:
            async with self._state_cond:
                while (
                    dest_sid in self._exclusive_ops and self._exclusive_ops[dest_sid] != "delete"
                ):
                    await self._state_cond.wait()
                self._ensure_open()
                if dest_sid in self._deleting_sessions or self._exclusive_ops.get(dest_sid) == "delete":
                    raise ServiceError("session-busy", 409, {"sessionId": dest_sid})
                if dest_sid in self._open_sessions or dest_paths.journal_path.exists():
                    raise ServiceError("session-already-exists", 409, {"sessionId": dest_sid})
                self._exclusive_ops[dest_sid] = "fork_dest"
        except BaseException as exc:
            await self._finish_gate_release(
                cancelling=isinstance(exc, asyncio.CancelledError),
                exclusive_sids=phase1_excl,
                dec_opening=True,
                dec_fork_reader_sid=source_session_id,
            )
            raise

        all_excl: tuple[str, ...] = (dest_sid, source_session_id) if source_exclusive_held else (dest_sid,)

        loop = asyncio.get_running_loop()
        cancel_event = threading.Event()
        handoff_lock = threading.Lock()
        handoff: dict[str, Any] = {
            "cancelled": False,
            "worker_finished": False,
            "transferred": False,
            "gate_scheduled": False,
        }
        result_box: dict[str, Any] = {}
        profiles_snap = self.profiles
        fork_model_resolver = _make_fork_model_resolver(self._surface, source_session_id)

        def _fork_worker() -> None:
            source_lock: VolumeLock | None = None
            dest_lock: VolumeLock | None = None
            dest_dir_created = False
            dest_journal: Journal | None = None
            tmp_path = dest_paths.journal_path.parent / f".fork-{new_ref()}.tmp"
            local_ok = False
            dest_touched = False

            def _release_source_lock_after_copy() -> None:
                nonlocal source_lock
                if source_lock is not None:
                    sl, source_lock = source_lock, None
                    try:
                        sl.close()
                    except Exception:
                        pass

            try:
                if cancel_event.is_set():
                    return
                if open_plan is not None:
                    raw_rows = read_fork_raw_rows_from_slice(
                        source_paths.journal_path,
                        open_plan["snapshot_offset"],
                        open_plan["read_until_seq"],
                        source_session_id=source_session_id,
                    )
                    cut = {**open_plan, "raw_rows": raw_rows}
                else:
                    if self.storage.lock_scope == "session" and eff_point_id is None:
                        source_lock = self._acquire_existing_session_lock(source_paths)
                    if cancel_event.is_set():
                        return
                    cut = read_cold_fork_cut(
                        source_paths=source_paths,
                        source_session_id=source_session_id,
                        point_id=eff_point_id,
                        profiles=profiles_snap,
                        compute_hash=self._compute_hash,
                        cancel_event=cancel_event,
                        resolve_conv_model=fork_model_resolver,
                    )

                if cancel_event.is_set():
                    return
                jsonl_payload, req_artifacts, req_responses, opt_digests = rewrite_fork_journal(
                    cut,
                    dest_sid=dest_sid,
                    clean_metadata=clean_metadata,
                )
                if cancel_event.is_set():
                    return

                if self.storage.lock_scope == "session":
                    dest_lock, dest_dir_created = self._acquire_new_session_lock(dest_paths)
                else:
                    dest_dir_created = dest_paths.session_dir is not None and not dest_paths.session_dir.exists()
                dest_touched = True

                if cancel_event.is_set():
                    return
                copy_fork_bundle_and_write_journal(
                    source_paths=source_paths,
                    dest_paths=dest_paths,
                    jsonl_payload=jsonl_payload,
                    required_artifact_files=req_artifacts,
                    required_response_files=req_responses,
                    optional_artifact_digests=opt_digests,
                    tmp_path=tmp_path,
                    on_source_copied=_release_source_lock_after_copy,
                )
                if cancel_event.is_set():
                    return
                dest_journal = self._open_journal_sync(
                    dest_paths,
                    cancel_event=cancel_event,
                )
                if cancel_event.is_set():
                    return
                result_box["journal"] = dest_journal
                result_box["dest_lock"] = dest_lock
                result_box["dest_dir_created"] = dest_dir_created
                local_ok = True
            except JournalOpenCancelled:
                pass
            except BaseException as exc:
                result_box["error"] = exc
            finally:
                if source_lock is not None:
                    try:
                        source_lock.close()
                    except Exception:
                        pass
                need_cleanup = False
                with handoff_lock:
                    if local_ok and not handoff["cancelled"]:
                        handoff["transferred"] = True
                        handoff["worker_finished"] = True
                    else:
                        need_cleanup = True
                if need_cleanup:
                    if dest_journal is not None:
                        try:
                            dest_journal.close()
                        except Exception:
                            pass
                    try:
                        tmp_path.unlink(missing_ok=True)
                    except OSError:
                        pass
                    if dest_touched:
                        self._atomic_cleanup_session_files(
                            dest_paths,
                            dest_lock,
                            remove_session_dir=dest_dir_created,
                            rollback=True,
                        )
                    elif dest_lock is not None:
                        try:
                            dest_lock.close()
                        except Exception:
                            pass
                    should_schedule_gate = False
                    with handoff_lock:
                        handoff["worker_finished"] = True
                        if handoff["cancelled"] and not handoff["gate_scheduled"]:
                            handoff["gate_scheduled"] = True
                            should_schedule_gate = True
                    if should_schedule_gate:
                        self._schedule_gate_release_from_thread(
                            loop,
                            exclusive_sids=all_excl,
                            dec_opening=True,
                            dec_fork_reader_sid=source_session_id,
                        )

        worker_task = asyncio.create_task(asyncio.to_thread(_fork_worker))
        try:
            await asyncio.shield(worker_task)
        except BaseException:
            cancel_event.set()
            cleanup_journal: Journal | None = None
            cleanup_lock: VolumeLock | None = None
            cleanup_dir_created = False
            schedule_gate_now = False
            with handoff_lock:
                handoff["cancelled"] = True
                if handoff["worker_finished"]:
                    if handoff["transferred"]:
                        handoff["transferred"] = False
                        cleanup_journal = result_box.get("journal")
                        cleanup_lock = result_box.get("dest_lock")
                        cleanup_dir_created = bool(result_box.get("dest_dir_created", False))
                    if not handoff["gate_scheduled"]:
                        handoff["gate_scheduled"] = True
                        schedule_gate_now = True
            if cleanup_journal is not None:
                try:
                    cleanup_journal.close()
                except Exception:
                    pass
                self._atomic_cleanup_session_files(
                    dest_paths,
                    cleanup_lock,
                    remove_session_dir=cleanup_dir_created,
                    rollback=True,
                )
            elif cleanup_lock is not None:
                try:
                    cleanup_lock.close()
                except Exception:
                    pass
            if schedule_gate_now:
                self._schedule_gate_release_from_thread(
                    loop,
                    exclusive_sids=all_excl,
                    dec_opening=True,
                    dec_fork_reader_sid=source_session_id,
                )
            raise

        gate_released = False
        attached = False
        dest_journal: Journal | None = None
        dest_lock: VolumeLock | None = None
        dest_dir_created = False
        try:
            if "error" in result_box:
                raise result_box["error"]

            dest_journal = result_box.get("journal")
            dest_lock = result_box.get("dest_lock")
            dest_dir_created = bool(result_box.get("dest_dir_created", False))
            if dest_journal is None:
                raise ServiceError("cancelled", 499)

            async with self._state_cond:
                self._ensure_open()
                dest_cold_open = (
                    True
                    if opened_source is None
                    else bool(getattr(opened_source, "_cold_open_drifted", False))
                )
                session = self._attach_opened_session(
                    paths=dest_paths,
                    journal=dest_journal,
                    acquired_lock=dest_lock,
                    cold_open=dest_cold_open,
                )
                attached = True
                for ex_sid in all_excl:
                    self._exclusive_ops.pop(ex_sid, None)
                self._opening_sessions = max(0, self._opening_sessions - 1)
                rem = self._fork_readers.get(source_session_id, 0) - 1
                if rem <= 0:
                    self._fork_readers.pop(source_session_id, None)
                else:
                    self._fork_readers[source_session_id] = rem
                self._state_cond.notify_all()
                gate_released = True
            return session
        except BaseException as exc:
            if not attached:
                if dest_journal is not None:
                    try:
                        dest_journal.close()
                    except Exception:
                        pass
                    self._atomic_cleanup_session_files(
                        dest_paths,
                        dest_lock,
                        remove_session_dir=dest_dir_created,
                        rollback=True,
                    )
                elif dest_lock is not None:
                    try:
                        dest_lock.close()
                    except Exception:
                        pass
            if not gate_released:
                gate_released = True
                await self._finish_gate_release(
                    cancelling=isinstance(exc, asyncio.CancelledError),
                    exclusive_sids=all_excl,
                    dec_opening=True,
                    dec_fork_reader_sid=source_session_id,
                )
            raise

    forkSession = fork_session

    async def delete_session(self, session_id: str) -> None:
        """Delete a quiescent session's journal, artifacts, and index files; reject active sessions with 409 session-busy."""
        self._ensure_open()
        self._ensure_skill_watcher()
        paths = self._paths_for(session_id)
        del_done: asyncio.Future[None] = asyncio.get_running_loop().create_future()

        async with self._state_cond:
            while self._fork_readers.get(session_id, 0) > 0:
                await self._state_cond.wait()
            self._ensure_open()
            if session_id in self._deleting_sessions or session_id in self._exclusive_ops:
                raise ServiceError("session-busy", 409, {"sessionId": session_id})
            self._exclusive_ops[session_id] = "delete"
            self._deleting_sessions[session_id] = del_done

        deleting_ident: _FileIdentity | None = None
        gate_owned_by_worker = False
        try:
            held_lock: VolumeLock | None = None
            opened = self._open_sessions.get(session_id)
            if opened is not None:
                if opened._closed:
                    raise ServiceError("session-busy", 409, {"sessionId": session_id})
                deleting_ident = self._identity_by_open_sid.get(session_id) or _file_identity(
                    paths.journal_path
                )
                if deleting_ident is not None:
                    self._deleting_by_identity.add(deleting_ident)

                def _check_idle_and_reserve() -> None:
                    if opened.is_busy():
                        raise ServiceError("session-busy", 409, {"sessionId": session_id})
                    opened._closed = True

                await opened.run_with_commit_lock(_check_idle_and_reserve)
                opened.journal.suppress_derived_publication()
                self._suppress_unlock_on_close.add(session_id)
                try:
                    await opened.close()
                except BaseException:
                    self._suppress_unlock_on_close.discard(session_id)
                    if session_id not in self._open_sessions or (
                        opened._close_task is None or opened._close_task.done()
                    ):
                        self._release_session_lock(session_id)
                    raise
                finally:
                    self._suppress_unlock_on_close.discard(session_id)
                held_lock = self._session_locks.pop(session_id, None)
                self._atomic_cleanup_session_files(
                    paths,
                    held_lock,
                    remove_session_dir=True,
                    rollback=False,
                )
            else:
                if not paths.journal_path.is_file():
                    raise ServiceError("session-not-found", 404, {"sessionId": session_id})
                ident = _file_identity(paths.journal_path)
                if ident is not None:
                    other_sid = self._open_by_identity.get(ident)
                    if other_sid is not None and other_sid != session_id:
                        raise ServiceError(
                            "session-already-open",
                            409,
                            {"constraint": "storage-owner", "sessionId": session_id},
                        )
                    if ident in self._deleting_by_identity:
                        raise ServiceError("session-busy", 409, {"sessionId": session_id})
                    deleting_ident = ident
                    self._deleting_by_identity.add(deleting_ident)

                loop = asyncio.get_running_loop()
                cancel_event = threading.Event()
                handoff_lock = threading.Lock()
                handoff = {
                    "cancelled": False,
                    "worker_finished": False,
                    "gate_scheduled": False,
                }
                result_box: dict[str, Any] = {}

                def _cold_delete_worker() -> None:
                    cold_lock: VolumeLock | None = None
                    journal: Journal | None = None
                    try:
                        if cancel_event.is_set():
                            return
                        if self.storage.lock_scope == "session":
                            cold_lock = self._acquire_existing_session_lock(paths)
                        if cancel_event.is_set():
                            return
                        validate_first_line_meta(first_line_meta_info(paths.journal_path), session_id)
                        if cancel_event.is_set():
                            return
                        journal = Journal(
                            paths.journal_path,
                            session_id=session_id,
                            response_artifacts_dir=paths.artifacts_dir,
                            index_dir=paths.index_dir,
                            read_only=True,
                            cancel_event=cancel_event,
                        )
                        try:
                            if cancel_event.is_set():
                                return
                            meta_sid = meta_session_id(journal.records)
                            if SESSION_META_KEY in journal.records and meta_sid != session_id:
                                raise ServiceError("session-not-found", 404, {"sessionId": session_id})
                            check_session_schema_version(journal.records)
                            if not point_ready(journal.records, journal=journal):
                                raise ServiceError("session-busy", 409, {"sessionId": session_id})
                        finally:
                            j_to_close, journal = journal, None
                            if j_to_close is not None:
                                try:
                                    j_to_close.close()
                                except Exception:
                                    pass
                        if cancel_event.is_set():
                            return
                        lock_for_cleanup, cold_lock = cold_lock, None
                        self._atomic_cleanup_session_files(
                            paths,
                            lock_for_cleanup,
                            remove_session_dir=True,
                            rollback=False,
                        )
                    except JournalOpenCancelled:
                        pass
                    except BaseException as exc:
                        result_box["error"] = exc
                    finally:
                        if journal is not None:
                            try:
                                journal.close()
                            except Exception:
                                pass
                        if cold_lock is not None:
                            try:
                                cold_lock.close()
                            except Exception:
                                pass
                        should_schedule_gate = False
                        with handoff_lock:
                            handoff["worker_finished"] = True
                            if handoff["cancelled"] and not handoff["gate_scheduled"]:
                                handoff["gate_scheduled"] = True
                                should_schedule_gate = True
                        if should_schedule_gate:
                            self._schedule_gate_release_from_thread(
                                loop,
                                exclusive_sids=(session_id,),
                                clear_deleting_sid=session_id,
                                clear_deleting_ident=deleting_ident,
                                deleting_future=del_done,
                            )

                worker_task = asyncio.create_task(asyncio.to_thread(_cold_delete_worker))
                try:
                    await asyncio.shield(worker_task)
                except BaseException:
                    cancel_event.set()
                    schedule_now = False
                    with handoff_lock:
                        handoff["cancelled"] = True
                        if handoff["worker_finished"] and not handoff["gate_scheduled"]:
                            handoff["gate_scheduled"] = True
                            schedule_now = True
                    gate_owned_by_worker = True
                    if schedule_now:
                        self._schedule_gate_release_from_thread(
                            loop,
                            exclusive_sids=(session_id,),
                            clear_deleting_sid=session_id,
                            clear_deleting_ident=deleting_ident,
                            deleting_future=del_done,
                        )
                    raise
                if "error" in result_box:
                    raise result_box["error"]
        finally:
            if not gate_owned_by_worker:
                await self._finish_gate_release(
                    exclusive_sids=(session_id,),
                    clear_deleting_sid=session_id,
                    clear_deleting_ident=deleting_ident,
                    deleting_future=del_done,
                )

    async def close(self) -> None:
        if self._close_task is not None:
            if not self._close_task.done():
                await asyncio.shield(self._close_task)
            return
        if self._closed:
            return
        self._closed = True

        async def _do_close() -> None:
            try:
                loader = self._skill_loader
                self._skill_loader = None
                if loader is not None:
                    try:
                        await loader.unbind_and_drain()
                    except Exception:
                        pass
                async with self._state_cond:
                    while (
                        self._opening_sessions > 0
                        or self._inflight_readonly_ops > 0
                        or self._surface_updating
                        or bool(self._deleting_sessions)
                    ):
                        await self._state_cond.wait()
                for sess in list(self._open_sessions.values()):
                    try:
                        await sess.close()
                    except Exception:
                        pass
                self._open_sessions.clear()
                self._open_by_identity.clear()
                self._identity_by_open_sid.clear()
                for sid in list(self._session_locks.keys()):
                    self._release_session_lock(sid)
                if self._owns_protocol and hasattr(self.protocol, "close"):
                    await self.protocol.close()
            finally:
                if self._lock is not None:
                    self._lock.close()

        task = asyncio.create_task(_do_close())
        self._close_task = task
        await asyncio.shield(task)


def create_agent_server(
    *,
    data_dir: str | Path,
    storage: StorageOptions | dict[str, Any] | None = None,
    profiles: list[ProfileDefinition] | tuple[ProfileDefinition, ...],
    providers: list[dict[str, Any]] | tuple[dict[str, Any], ...],
    default_profile_id: str | None = None,
    registered_tools: list[ToolDefinition] | tuple[ToolDefinition, ...] = (),
    mcp_sources: list[McpToolSource] | tuple[McpToolSource, ...] = (),
    tool_groups: dict[str, Any] | None = None,
    skills: Any = _UNSET,
    skill_loader: SkillLoader | None = None,
    workspace_instructions: str | None = None,
    resolve_credential: Callable[[str], Any] | None = None,
    protocol: Any = None,
    on_interaction: Callable[[dict[str, Any]], Any] | None = None,
    resolve_spawn: Callable[[dict[str, Any]], Any] | None = None,
    binding_fallback: Any = _UNSET,
    **_removed_or_unknown: Any,
) -> AgentServer:
    """Validate storage, Profiles, Providers, Tools, ToolGroups, Skills/SkillLoader, and optional MCP sources, acquire ownership lock, and return AgentServer."""
    if "bindingFallback" in _removed_or_unknown:
        if binding_fallback is not _UNSET:
            raise ServiceError("invalid-server-config", 400, {"field": "bindingFallback"})
        binding_fallback = _removed_or_unknown.pop("bindingFallback")
    if _removed_or_unknown:
        if "resolve_spawn_metadata" in _removed_or_unknown or "resolveSpawnMetadata" in _removed_or_unknown:
            raise ServiceError(
                "invalid-configuration",
                400,
                {"field": "resolveSpawnMetadata", "reason": "removed-use-resolveSpawn"},
            )
        unknown_key = next(iter(_removed_or_unknown))
        raise TypeError(f"create_agent_server() got an unexpected keyword argument {unknown_key!r}")

    eff_binding_fallback: BindingFallbackPolicy = (
        DEFAULT_BINDING_FALLBACK
        if binding_fallback is _UNSET
        else normalize_binding_fallback(binding_fallback)
    )

    if skills is not _UNSET and skill_loader is not None:
        raise ServiceError(
            "invalid-server-config",
            400,
            {"reason": "skills-and-skill-loader-mutually-exclusive"},
        )
    if skill_loader is not None:
        if not isinstance(skill_loader, SkillLoader):
            raise ServiceError("invalid-server-config", 400, {"field": "skillLoader"})
        skill_loader.ensure_bindable()

    if not isinstance(data_dir, (str, os.PathLike)):
        raise ServiceError("invalid-server-config", 400, {"field": "dataDir"})
    try:
        raw_data_dir = os.fspath(data_dir)
    except TypeError:
        raise ServiceError("invalid-server-config", 400, {"field": "dataDir"}) from None
    if not isinstance(raw_data_dir, str) or not raw_data_dir.strip():
        raise ServiceError("invalid-server-config", 400, {"field": "dataDir"})
    resolved_storage = resolve_storage_options(storage)

    if resolve_spawn is not None and not callable(resolve_spawn):
        raise ServiceError("invalid-configuration", 400, {"field": "resolveSpawn"})

    startup_mcp_tools: dict[str, ToolDefinition] = {}
    for source in mcp_sources:
        if not isinstance(source, McpToolSource) or source.connection is None:
            raise ServiceError("invalid-tool", 400, {"reason": "mcp-source-not-connected"})
        for mcp_tdef in convert_face(source.connection, source):
            if mcp_tdef.name in startup_mcp_tools:
                raise ServiceError(
                    "tool-name-conflict",
                    409,
                    {
                        "tool": mcp_tdef.name,
                        "existingGroup": DEFAULT_TOOL_GROUP,
                        "incomingGroup": DEFAULT_TOOL_GROUP,
                    },
                )
            startup_mcp_tools[mcp_tdef.name] = mcp_tdef

    preflight_skills = skill_loader.snapshot() if skill_loader is not None else (() if skills is _UNSET else skills)
    initial_surface = build_surface_snapshot(
        generation=1,
        providers=providers,
        profiles=profiles,
        default_profile_id=default_profile_id,
        startup_mcp_tools=startup_mcp_tools,
        registered_tools=registered_tools,
        existing_tool_groups=None,
        tool_groups_patch=tool_groups,
        skills=preflight_skills,
        workspace_instructions=workspace_instructions,
        allow_group_deletion=False,
    )

    dir_path = Path(data_dir)
    volume_lock: VolumeLock | None = None
    if resolved_storage.lock_scope == "volume":
        volume_lock = VolumeLock(dir_path, lock_file=resolved_storage.lock_file)
    else:
        try:
            dir_path.mkdir(parents=True, exist_ok=True)
        except OSError:
            raise ServiceError("storage-failed", 503) from None

    bound_sink: _ServerSkillSurfaceSink | None = None
    try:
        sessions_root = sessions_root_of(dir_path, resolved_storage)
        detected_layout = detect_storage_layout_mismatch(sessions_root, resolved_storage)
        if detected_layout is not None:
            raise ServiceError(
                "storage-layout-mismatch",
                409,
                {
                    "constraint": "storage-layout",
                    "expectedLayout": resolved_storage.layout,
                    "detectedLayout": detected_layout,
                },
            )
        try:
            sessions_root.mkdir(parents=True, exist_ok=True)
        except OSError:
            raise ServiceError("storage-failed", 503) from None

        owns_proto = protocol is None
        eff_protocol = DefaultProtocol() if owns_proto else protocol
        eff_cred = resolve_credential if resolve_credential is not None else (lambda _ref: "dummy-credential")

        server = AgentServer(
            data_dir=dir_path,
            storage=resolved_storage,
            lock=volume_lock,
            surface=initial_surface,
            mcp_sources=list(mcp_sources),
            resolve_credential=eff_cred,
            protocol=eff_protocol,
            owns_protocol=owns_proto,
            on_interaction=on_interaction,
            resolve_spawn=resolve_spawn,
            skill_loader=skill_loader,
            binding_fallback=eff_binding_fallback,
        )
        if skill_loader is not None:
            sink = _ServerSkillSurfaceSink(server)
            bound_skills = skill_loader.bind(sink)
            bound_sink = sink
            server._surface = build_surface_snapshot(
                generation=1,
                providers=providers,
                profiles=profiles,
                default_profile_id=default_profile_id,
                startup_mcp_tools=startup_mcp_tools,
                registered_tools=registered_tools,
                existing_tool_groups=None,
                tool_groups_patch=tool_groups,
                skills=bound_skills,
                workspace_instructions=workspace_instructions,
                allow_group_deletion=False,
            )
        return server
    except BaseException:
        if bound_sink is not None and skill_loader is not None:
            skill_loader._rollback_bind(bound_sink)
        if volume_lock is not None:
            try:
                volume_lock.close()
            except Exception:
                pass
        raise
