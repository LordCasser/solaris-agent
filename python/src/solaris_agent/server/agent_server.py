"""In-process AgentServer: startup, storage layout, ownership locks, and Session lifecycle."""

import asyncio
import os
from pathlib import Path
import re
from typing import Any, Callable

from ..definitions.mcp_tool import McpToolSource, convert_face
from ..definitions.profile import ProfileDefinition
from ..definitions.skill import SkillDefinition, is_valid_skill_id
from ..definitions.tool import DEFAULT_TOOL_GROUP, ToolDefinition
from ..errors import ServiceError
from ..llm.default_protocol import DefaultProtocol
from ..records import binding as binding_rec
from ..records.closure import point_ready
from ..records.conversation import (
    SESSION_META_KEY,
    SESSION_SCHEMA_VERSION,
    check_session_schema_version,
    conversation_change,
    session_meta_change,
    validate_conversation_metadata,
)
from ..records.task_board import build_initial_task_board, task_board_change
from ..session.session import Session
from ..session.timeline import commit_with_timeline
from ..storage.fork import (
    copy_fork_bundle_and_write_journal,
    extract_fork_cut,
    first_line_meta_info,
    meta_session_id,
    parse_fork_options,
    read_cold_fork_cut,
    rewrite_fork_journal,
    validate_first_line_meta,
)
from ..storage.journal import Journal
from ..storage.layout import (
    SessionPaths,
    StorageOptions,
    detect_storage_layout_mismatch,
    list_stored_session_ids,
    resolve_storage_options,
    session_paths_of,
    sessions_root_of,
    skill_blobs_dir_of,
)
from ..storage.lock import (
    FileIdentity as _FileIdentity,
    VolumeLock,
    atomic_cleanup_session_files,
    file_identity as _file_identity,
    release_and_remove_lock as _release_and_remove_lock,
)
from ..surface.implementation import compute_session_implementation_hash
from ..surface.skills import (
    capture_skill_snapshot,
    load_skill_snapshot,
    resolve_profile_allowed_skill_ids,
)
from ..surface.snapshot import (
    HostSurfaceSnapshot,
    build_surface_snapshot,
    list_registered_skills,
)
from ..surface.tool_pool import initial_root_tool_pool, list_registered_surface_tools
from ..util.ids import new_ref
from ..util.json_copy import clone
from ..util.time import now
from .surface_update import _UNSET, ToolLeaseTracker, execute_update_surface

_SESSION_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")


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
    ) -> None:
        self.data_dir = data_dir
        self.storage = storage
        self.sessions_dir = sessions_root_of(data_dir, storage)
        self.blobs_dir = skill_blobs_dir_of(data_dir)
        self.sessions_dir.mkdir(parents=True, exist_ok=True)
        self._lock = lock
        self._surface = surface
        self._update_lock = asyncio.Lock()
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
    def workspace_instructions(self) -> str | None:
        return self._surface.workspace_instructions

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
        refresh_open_session_skills: bool | None = None,
    ) -> dict[str, Any]:
        """Single atomic hot-update entry with deterministic lock order, reentrancy guard, and two-phase skill refresh."""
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
            refresh_open_session_skills=refresh_open_session_skills,
        )

    updateSurface = update_surface

    def _ensure_open(self) -> None:
        if self._closed:
            raise ServiceError("server-closed", 503)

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
        paths: SessionPaths,
        acquired_lock: VolumeLock | None,
        *,
        release_lock_on_error: bool = True,
    ) -> Session:
        journal: Journal | None = None
        try:
            validate_first_line_meta(first_line_meta_info(paths.journal_path), paths.session_id)
            journal = Journal(
                paths.journal_path,
                session_id=paths.session_id,
                response_artifacts_dir=paths.artifacts_dir,
                index_dir=paths.index_dir,
            )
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
            skill_snap = load_skill_snapshot(paths.skills_path, blobs_dir=self.blobs_dir)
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
                blobs_dir=self.blobs_dir,
                skills_path=paths.skills_path,
                skill_snapshot=skill_snap,
                on_close=self._on_session_close,
            )
            self._register_open_session(paths.session_id, session, paths.journal_path)
            if acquired_lock is not None:
                self._session_locks[paths.session_id] = acquired_lock
            return session
        except Exception:
            if journal is not None:
                try:
                    journal.close()
                except Exception:
                    pass
            if release_lock_on_error and acquired_lock is not None:
                try:
                    acquired_lock.close()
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

    def list_sessions(self) -> list[str]:
        self._ensure_open()
        return list_stored_session_ids(self.data_dir, self.storage, _SESSION_ID_RE)

    async def create_session(
        self,
        *,
        profile_id: str | None = None,
        session_id: str | None = None,
        skills: list[str] | tuple[str, ...] | None = None,
        instruction_preset: str | None = None,
        metadata: dict[str, Any] | None = None,
        initial_tasks: list[dict[str, Any]] | None = None,
    ) -> Session:
        """Create a new durable Session initialized with root ``main`` Conversation, schema v6, and start safePoint."""
        self._ensure_open()
        async with self._update_lock:
            self._ensure_open()
            surf = self._surface
            eff_profile_id = profile_id if profile_id is not None else surf.default_profile_id
            profile = surf.profiles.get(eff_profile_id)
            if profile is None:
                raise ServiceError("profile-not-found", 404, {"profileId": eff_profile_id})
            if instruction_preset is not None:
                if (
                    not isinstance(instruction_preset, str)
                    or instruction_preset not in (profile.instruction_presets or {})
                ):
                    raise ServiceError("invalid-instruction-preset", 400, {"preset": instruction_preset})
            allowed_skill_ids = set(resolve_profile_allowed_skill_ids(profile, surf.skills))
            if skills is None:
                loaded_skills = [
                    sid
                    for sid in ((profile.knowledge or {}).get("defaultSkills") or ())
                    if sid in allowed_skill_ids
                ]
            else:
                if not isinstance(skills, (list, tuple)):
                    raise ServiceError("skill-not-allowed", 400, {"field": "skills"})
                loaded_skills = []
                seen_sk: set[str] = set()
                for sid in skills:
                    if not is_valid_skill_id(sid) or sid not in allowed_skill_ids:
                        raise ServiceError("skill-not-allowed", 400, {"skillId": sid, "profileId": eff_profile_id})
                    if sid not in seen_sk:
                        seen_sk.add(sid)
                        loaded_skills.append(sid)

            if profile.task_board is None and initial_tasks is not None:
                if not isinstance(initial_tasks, (list, tuple)) or len(initial_tasks) > 0:
                    raise ServiceError(
                        "invalid-input",
                        400,
                        {"field": "initialTasks", "reason": "task-board-disabled"},
                    )
            sid = session_id if session_id is not None else new_ref()
            paths = self._paths_for(sid)
            if sid in self._deleting_sessions:
                raise ServiceError("session-busy", 409, {"sessionId": sid})
            if sid in self._open_sessions or paths.journal_path.exists():
                raise ServiceError("session-already-exists", 409, {"sessionId": sid})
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

            impl_hash = self._compute_hash(eff_profile_id, [eff_profile_id], [profile.models["default"]])
            meta_rec: dict[str, Any] = {
                "schemaVersion": SESSION_SCHEMA_VERSION,
                "sessionId": sid,
                "rootProfileId": eff_profile_id,
                "foregroundConversationId": "main",
                "createdAt": stamp,
                "updatedAt": stamp,
            }
            if validated_metadata is not None:
                meta_rec["metadata"] = clone(validated_metadata)

            active_binding: dict[str, Any] = {
                "model": profile.models["default"],
                "allowAskUser": bool((profile.human_interaction or {}).get("allowAskUser", False)),
                "loadedSkills": loaded_skills,
            }
            if instruction_preset is not None:
                active_binding["instructionPreset"] = instruction_preset
            if profile.models.get("defaultEffort") is not None:
                active_binding["effort"] = profile.models["defaultEffort"]
            if profile.models.get("maxOutputTokens") is not None:
                active_binding["maxOutputTokens"] = profile.models["maxOutputTokens"]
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
                "stagedBackfills": [],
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
                skill_snap = capture_skill_snapshot(
                    skills_path=paths.skills_path,
                    blobs_dir=self.blobs_dir,
                    root_profile_id=eff_profile_id,
                    surface=surf,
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
                session = Session(
                    session_id=sid,
                    journal=journal,
                    get_surface=lambda: self._surface,
                    acquire_tool_lease=self.acquire_tool_lease,
                    resolve_credential=self._resolve_credential,
                    protocol=self.protocol,
                    compute_impl_hash=self._compute_hash,
                    on_interaction=self._on_interaction,
                    resolve_spawn=self._resolve_spawn,
                    artifacts_dir=paths.artifacts_dir,
                    blobs_dir=self.blobs_dir,
                    skills_path=paths.skills_path,
                    skill_snapshot=skill_snap,
                    on_close=self._on_session_close,
                )
                self._register_open_session(sid, session, paths.journal_path)
                if acquired_lock is not None:
                    self._session_locks[sid] = acquired_lock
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

    async def open_session(self, session_id: str) -> Session:
        """Open an existing session from disk (cold replay via Journal, schema v6 check first)."""
        self._ensure_open()
        paths = self._paths_for(session_id)
        if session_id in self._deleting_sessions:
            raise ServiceError("session-busy", 409, {"sessionId": session_id})
        existing = self._open_sessions.get(session_id)
        if existing is not None:
            if not existing._closed:
                return existing
            await existing.close()
        async with self._update_lock:
            self._ensure_open()
            if session_id in self._deleting_sessions:
                raise ServiceError("session-busy", 409, {"sessionId": session_id})
            rechecked = self._open_sessions.get(session_id)
            if rechecked is not None and not rechecked._closed:
                return rechecked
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
            acquired_lock = (
                self._acquire_existing_session_lock(paths)
                if self.storage.lock_scope == "session"
                else None
            )
            return self._attach_opened_session(paths, acquired_lock)

    async def fork_session(
        self,
        source_session_id: str,
        options: dict[str, Any] | None = None,
        *,
        point_id: str | None = None,
        new_session_id: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> Session:
        """Fork ``source_session_id`` into an independent ``Session`` from its quiescent head or ``point_id``."""
        self._ensure_open()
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

        if source_session_id in self._deleting_sessions:
            raise ServiceError("session-busy", 409, {"sessionId": source_session_id})
        if dest_sid in self._deleting_sessions:
            raise ServiceError("session-busy", 409, {"sessionId": dest_sid})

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
        if dest_sid in self._open_sessions or dest_paths.journal_path.exists():
            raise ServiceError("session-already-exists", 409, {"sessionId": dest_sid})

        source_lock: VolumeLock | None = None
        try:
            if opened_source is not None and not opened_source._closed:
                def _extract_from_open() -> dict[str, Any]:
                    try:
                        raw_bytes = source_paths.journal_path.read_bytes()
                    except FileNotFoundError:
                        raise ServiceError("session-not-found", 404, {"sessionId": source_session_id}) from None
                    except OSError:
                        raise ServiceError("storage-failed", 503) from None
                    return extract_fork_cut(
                        src_journal=opened_source.journal,
                        raw_bytes=raw_bytes,
                        source_session_id=source_session_id,
                        point_id=eff_point_id,
                        live_is_busy=opened_source.is_busy(),
                        profiles=self.profiles,
                        compute_hash=self._compute_hash,
                    )

                cut = await opened_source.run_with_commit_lock(_extract_from_open)

                self._ensure_open()
                if dest_sid in self._deleting_sessions:
                    raise ServiceError("session-busy", 409, {"sessionId": dest_sid})
                if dest_sid in self._open_sessions or dest_paths.journal_path.exists():
                    raise ServiceError("session-already-exists", 409, {"sessionId": dest_sid})
            elif opened_source is not None and eff_point_id is None:
                raise ServiceError("session-busy", 409, {"sessionId": source_session_id})
            else:
                if self.storage.lock_scope == "session" and eff_point_id is None:
                    source_lock = self._acquire_existing_session_lock(source_paths)
                cut = read_cold_fork_cut(
                    source_paths=source_paths,
                    source_session_id=source_session_id,
                    point_id=eff_point_id,
                    profiles=self.profiles,
                    compute_hash=self._compute_hash,
                )

            jsonl_payload, req_artifacts, req_responses, opt_digests = rewrite_fork_journal(
                cut,
                dest_sid=dest_sid,
                clean_metadata=clean_metadata,
            )

            dest_lock: VolumeLock | None = None
            dest_dir_created = False
            if self.storage.lock_scope == "session":
                dest_lock, dest_dir_created = self._acquire_new_session_lock(dest_paths)
            else:
                dest_dir_created = dest_paths.session_dir is not None and not dest_paths.session_dir.exists()

            tmp_path = dest_paths.journal_path.parent / f".fork-{new_ref()}.tmp"

            def _release_source_lock_after_copy() -> None:
                nonlocal source_lock
                if source_lock is not None:
                    sl, source_lock = source_lock, None
                    try:
                        sl.close()
                    except Exception:
                        pass

            try:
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
                async with self._update_lock:
                    self._ensure_open()
                    return self._attach_opened_session(
                        dest_paths,
                        dest_lock,
                        release_lock_on_error=False,
                    )
            except Exception:
                try:
                    tmp_path.unlink(missing_ok=True)
                except OSError:
                    pass
                self._atomic_cleanup_session_files(
                    dest_paths,
                    dest_lock,
                    remove_session_dir=dest_dir_created,
                    rollback=True,
                )
                raise
        finally:
            if source_lock is not None:
                try:
                    source_lock.close()
                except Exception:
                    pass

    forkSession = fork_session

    async def delete_session(self, session_id: str) -> None:
        """Delete a quiescent session's journal, artifacts, and index files; reject active sessions with 409 session-busy."""
        self._ensure_open()
        paths = self._paths_for(session_id)
        if session_id in self._deleting_sessions:
            raise ServiceError("session-busy", 409, {"sessionId": session_id})
        del_done: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._deleting_sessions[session_id] = del_done
        deleting_ident: _FileIdentity | None = None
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
                self._suppress_unlock_on_close.add(session_id)
                try:
                    await opened.close()
                except Exception:
                    self._suppress_unlock_on_close.discard(session_id)
                    self._release_session_lock(session_id)
                    raise
                finally:
                    self._suppress_unlock_on_close.discard(session_id)
                held_lock = self._session_locks.pop(session_id, None)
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
                if self.storage.lock_scope == "session":
                    held_lock = self._acquire_existing_session_lock(paths)
                try:
                    validate_first_line_meta(first_line_meta_info(paths.journal_path), session_id)
                    journal = Journal(
                        paths.journal_path,
                        session_id=session_id,
                        response_artifacts_dir=paths.artifacts_dir,
                        index_dir=paths.index_dir,
                        read_only=True,
                    )
                    try:
                        meta_sid = meta_session_id(journal.records)
                        if SESSION_META_KEY in journal.records and meta_sid != session_id:
                            raise ServiceError("session-not-found", 404, {"sessionId": session_id})
                        check_session_schema_version(journal.records)
                        if not point_ready(journal.records):
                            raise ServiceError("session-busy", 409, {"sessionId": session_id})
                    finally:
                        journal.close()
                except Exception:
                    if held_lock is not None:
                        try:
                            held_lock.close()
                        except Exception:
                            pass
                    raise

            self._atomic_cleanup_session_files(
                paths,
                held_lock,
                remove_session_dir=True,
                rollback=False,
            )
        finally:
            if deleting_ident is not None:
                self._deleting_by_identity.discard(deleting_ident)
            self._deleting_sessions.pop(session_id, None)
            if not del_done.done():
                del_done.set_result(None)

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
                pending_deletes = list(self._deleting_sessions.values())
                if pending_deletes:
                    await asyncio.gather(*pending_deletes, return_exceptions=True)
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
    skills: list[Any] | tuple[Any, ...] = (),
    workspace_instructions: str | None = None,
    resolve_credential: Callable[[str], Any] | None = None,
    protocol: Any = None,
    on_interaction: Callable[[dict[str, Any]], Any] | None = None,
    resolve_spawn: Callable[[dict[str, Any]], Any] | None = None,
    **_removed_or_unknown: Any,
) -> AgentServer:
    """Validate storage, Profiles, Providers, Tools, ToolGroups, Skills, and optional MCP sources, acquire ownership lock, and return AgentServer."""
    if _removed_or_unknown:
        if "resolve_spawn_metadata" in _removed_or_unknown or "resolveSpawnMetadata" in _removed_or_unknown:
            raise ServiceError(
                "invalid-configuration",
                400,
                {"field": "resolveSpawnMetadata", "reason": "removed-use-resolveSpawn"},
            )
        unknown_key = next(iter(_removed_or_unknown))
        raise TypeError(f"create_agent_server() got an unexpected keyword argument {unknown_key!r}")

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

    initial_surface = build_surface_snapshot(
        generation=1,
        providers=providers,
        profiles=profiles,
        default_profile_id=default_profile_id,
        startup_mcp_tools=startup_mcp_tools,
        registered_tools=registered_tools,
        existing_tool_groups=None,
        tool_groups_patch=tool_groups,
        skills=skills,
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

        return AgentServer(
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
        )
    except Exception:
        if volume_lock is not None:
            try:
                volume_lock.close()
            except Exception:
                pass
        raise
