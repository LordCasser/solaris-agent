"""In-process AgentServer: startup, storage layout, non-blocking lifecycle gates, and factory."""

import asyncio
import os
from pathlib import Path
import threading
from typing import Any, Callable, Sequence

from ..definitions.profile import ProfileDefinition
from ..definitions.skill import SkillDefinition
from ..definitions.tool import DEFAULT_TOOL_GROUP, ToolDefinition
from ..errors import ServiceError
from ..llm.default_protocol import DefaultProtocol
from ..observation.watch import WatchServerOptions, resolve_watch_server_options
from ..records.conversation import (
    CONVERSATION_PREFIX,
    SESSION_META_KEY,
    check_conversation_record,
    check_session_schema_version,
)
from ..runtime.context.selection import UNSET_BINDING_FIELD
from ..runtime.model_error_policy import (
    DEFAULT_MODEL_ERROR_POLICY,
    ModelErrorPolicy,
    normalize_model_error_policy,
)
from ..runtime.tools.mcp_tool import McpToolSource, convert_face
from ..session.inspector import SessionInspector
from ..session.session import Session
from ..storage.fork import (
    first_line_meta_info,
    meta_session_id,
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
)
from ..surface.implementation import compute_session_implementation_hash
from ..surface.skill_loader import SkillLoader
from ..surface.snapshot import (
    IN_COMMIT_LOCK_SESSIONS,
    HostSurfaceSnapshot,
    build_surface_snapshot,
    clone_preserving_callables,
    list_registered_skills,
)
from ..surface.tool_pool import list_registered_surface_tools
from .session_lifecycle import (
    create_session_impl,
    delete_session_impl,
    fork_session_impl,
    open_session_impl,
)
from .session_readonly import inspect_session_impl, list_session_summaries_impl
from .summaries import SESSION_ID_RE
from .surface_update import _UNSET, ToolLeaseTracker, execute_update_surface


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
        model_error_policy: ModelErrorPolicy = DEFAULT_MODEL_ERROR_POLICY,
        watch: WatchServerOptions | None = None,
    ) -> None:
        self.data_dir = data_dir
        self.storage = storage
        self.watch: WatchServerOptions = watch if watch is not None else WatchServerOptions()
        self.sessions_dir = sessions_root_of(data_dir, storage)
        self.sessions_dir.mkdir(parents=True, exist_ok=True)
        self._lock = lock
        self._surface = surface
        self._skill_loader = skill_loader
        self._binding_fallback: BindingFallbackPolicy = binding_fallback
        self._model_error_policy: ModelErrorPolicy = model_error_policy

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
    def generation(self) -> int:
        return self._surface.generation

    @property
    def profiles(self) -> dict[str, ProfileDefinition]:
        return {k: clone_preserving_callables(v) for k, v in self._surface.profiles.items()}

    @property
    def providers(self) -> dict[str, dict[str, Any]]:
        return {k: clone_preserving_callables(v) for k, v in self._surface.providers.items()}

    @property
    def registered_tools(self) -> dict[str, ToolDefinition]:
        return {k: clone_preserving_callables(v) for k, v in self._surface.core_tools.items()}

    @property
    def skills(self) -> dict[str, SkillDefinition]:
        return {k: clone_preserving_callables(v) for k, v in self._surface.skills.items()}

    @property
    def skill_loader(self) -> SkillLoader | None:
        return self._skill_loader

    @property
    def workspace_instructions(self) -> str | None:
        return self._surface.workspace_instructions

    @property
    def binding_fallback(self) -> BindingFallbackPolicy:
        return self._binding_fallback

    @property
    def model_error_policy(self) -> ModelErrorPolicy:
        return self._model_error_policy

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
        if not isinstance(session_id, str) or SESSION_ID_RE.fullmatch(session_id) is None:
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
            model_error_policy=self._model_error_policy,
            watch_options=self.watch,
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
        return list_stored_session_ids(self.data_dir, self.storage, SESSION_ID_RE)

    async def list_session_summaries(self) -> list[dict[str, Any]]:
        """Lock-free, zero-side-effect, cancellation-safe, per-item fault-tolerant enumeration of all sessions."""
        return await list_session_summaries_impl(self)

    listSessionSummaries = list_session_summaries

    async def inspect_session(self, session_id: str) -> SessionInspector:
        """Open a 100% lock-free, zero-side-effect, cancellation-safe point-in-time read-only ``SessionInspector``."""
        return await inspect_session_impl(self, session_id)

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
        return await create_session_impl(
            self,
            profile_id=profile_id,
            session_id=session_id,
            skills=skills,
            instruction_preset=instruction_preset,
            metadata=metadata,
            initial_tasks=initial_tasks,
            model=model,
            effort=effort,
            max_output_tokens=max_output_tokens,
        )

    async def open_session(self, session_id: str) -> Session:
        """Non-blocking, cancellation-safe, O(working_set) session open (idempotent on concurrent open)."""
        return await open_session_impl(self, session_id)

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
        return await fork_session_impl(
            self,
            source_session_id,
            options,
            point_id=point_id,
            new_session_id=new_session_id,
            metadata=metadata,
        )

    forkSession = fork_session

    async def delete_session(self, session_id: str) -> None:
        """Delete a quiescent session's journal, artifacts, and index files; reject active sessions with 409 session-busy."""
        await delete_session_impl(self, session_id)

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
    model_error_policy: Any = _UNSET,
    watch: WatchServerOptions | dict[str, Any] | None = None,
    **_removed_or_unknown: Any,
) -> AgentServer:
    """Validate storage, Profiles, Providers, Tools, ToolGroups, Skills/SkillLoader, and optional MCP sources, acquire ownership lock, and return AgentServer."""
    if "bindingFallback" in _removed_or_unknown:
        if binding_fallback is not _UNSET:
            raise ServiceError("invalid-server-config", 400, {"field": "bindingFallback"})
        binding_fallback = _removed_or_unknown.pop("bindingFallback")
    if "modelErrorPolicy" in _removed_or_unknown:
        if model_error_policy is not _UNSET:
            raise ServiceError("invalid-server-config", 400, {"field": "modelErrorPolicy"})
        model_error_policy = _removed_or_unknown.pop("modelErrorPolicy")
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
    eff_model_error_policy: ModelErrorPolicy = (
        DEFAULT_MODEL_ERROR_POLICY
        if model_error_policy is _UNSET
        else normalize_model_error_policy(model_error_policy)
    )
    resolved_watch = resolve_watch_server_options(watch)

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
            model_error_policy=eff_model_error_policy,
            watch=resolved_watch,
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
