"""Non-blocking, cancellation-safe Session create, open, fork, and delete lifecycle implementations."""

import asyncio
import threading
from typing import Any, Callable

from ..definitions.skill import is_valid_skill_id
from ..errors import ServiceError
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
from ..runtime.context.selection import UNSET_BINDING_FIELD, resolve_initial_binding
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
from ..storage.lock import (
    FileIdentity as _FileIdentity,
    VolumeLock,
    file_identity as _file_identity,
)
from ..surface.binding_fallback import (
    project_model_defaults,
    resolve_binding_with_fallback,
)
from ..surface.skills import (
    resolve_profile_allowed_skill_ids,
    resolve_profile_default_skill_ids,
)
from ..surface.snapshot import HostSurfaceSnapshot
from ..surface.tool_pool import initial_root_tool_pool
from ..util.ids import new_ref
from ..util.json_copy import clone
from ..util.time import now


async def create_session_impl(
    server: Any,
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
    server._ensure_open()
    server._ensure_skill_watcher()
    sid = session_id if session_id is not None else new_ref()
    paths = server._paths_for(sid)

    async with server._state_cond:
        while server._surface_updating or (
            sid in server._exclusive_ops and server._exclusive_ops[sid] != "delete"
        ):
            await server._state_cond.wait()
        server._ensure_open()
        if sid in server._deleting_sessions or server._exclusive_ops.get(sid) == "delete":
            raise ServiceError("session-busy", 409, {"sessionId": sid})
        if sid in server._open_sessions:
            raise ServiceError("session-already-exists", 409, {"sessionId": sid})
        server._exclusive_ops[sid] = "create"
        server._opening_sessions += 1

    try:
        surf = server._surface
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
        if server.storage.lock_scope == "session":
            acquired_lock, dir_created = server._acquire_new_session_lock(paths)
        else:
            dir_created = paths.session_dir is not None and not paths.session_dir.exists()

        impl_hash = server._compute_hash(eff_profile_id, [eff_profile_id], [binding_fields["model"]])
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
            session = server._attach_opened_session(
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
            server._atomic_cleanup_session_files(
                paths,
                acquired_lock,
                remove_session_dir=dir_created,
                rollback=True,
            )
            raise
    finally:
        await server._finish_gate_release(exclusive_sids=(sid,), dec_opening=True)


async def open_session_impl(server: Any, session_id: str) -> Session:
    """Non-blocking, cancellation-safe, O(working_set) session open (idempotent on concurrent open)."""
    server._ensure_open()
    server._ensure_skill_watcher()
    paths = server._paths_for(session_id)

    while True:
        closing_session: Session | None = None
        async with server._state_cond:
            server._ensure_open()
            if session_id in server._deleting_sessions or server._exclusive_ops.get(session_id) == "delete":
                raise ServiceError("session-busy", 409, {"sessionId": session_id})
            existing = server._open_sessions.get(session_id)
            if existing is not None:
                if not existing._closed:
                    return existing
                closing_session = existing
            elif server._surface_updating or session_id in server._exclusive_ops:
                await server._state_cond.wait()
                continue
            else:
                server._exclusive_ops[session_id] = "open"
                server._opening_sessions += 1
                open_by_ident_snap = dict(server._open_by_identity)
                del_by_ident_snap = set(server._deleting_by_identity)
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
            if server.storage.lock_scope == "session":
                acquired_lock = server._acquire_existing_session_lock(paths)
            if cancel_event.is_set():
                return
            journal = server._open_journal_sync(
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
                    server._schedule_gate_release_from_thread(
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
            server._schedule_gate_release_from_thread(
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

        async with server._state_cond:
            server._ensure_open()
            if ident is not None:
                other_sid = server._open_by_identity.get(ident)
                if other_sid is not None and other_sid != session_id:
                    raise ServiceError(
                        "session-already-open",
                        409,
                        {"constraint": "storage-owner", "sessionId": session_id},
                    )
                if ident in server._deleting_by_identity:
                    raise ServiceError("session-busy", 409, {"sessionId": session_id})
            session = server._attach_opened_session(
                paths=paths,
                journal=journal,
                acquired_lock=acquired_lock,
                cold_open=True,
            )
            attached = True
            server._exclusive_ops.pop(session_id, None)
            server._opening_sessions = max(0, server._opening_sessions - 1)
            server._state_cond.notify_all()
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
            await server._finish_gate_release(
                cancelling=isinstance(exc, asyncio.CancelledError),
                exclusive_sids=(session_id,),
                dec_opening=True,
            )
        raise


async def fork_session_impl(
    server: Any,
    source_session_id: str,
    options: dict[str, Any] | None = None,
    *,
    point_id: str | None = None,
    new_session_id: str | None = None,
    metadata: dict[str, Any] | None = None,
) -> Session:
    """Non-blocking, cancellation-safe fork of ``source_session_id`` with source ``_fork_readers`` protection."""
    server._ensure_open()
    server._ensure_skill_watcher()
    eff_point_id, eff_new_sid, eff_meta_raw = parse_fork_options(
        options,
        point_id=point_id,
        new_session_id=new_session_id,
        metadata=metadata,
    )
    source_paths = server._paths_for(source_session_id)
    clean_metadata = validate_conversation_metadata(eff_meta_raw)

    dest_sid = eff_new_sid if eff_new_sid is not None else new_ref()
    dest_paths = server._paths_for(dest_sid)

    source_exclusive_held = False
    async with server._state_cond:
        while server._surface_updating or (
            source_session_id in server._exclusive_ops
            and server._exclusive_ops[source_session_id] != "delete"
        ):
            await server._state_cond.wait()
        server._ensure_open()
        if source_session_id in server._deleting_sessions or server._exclusive_ops.get(source_session_id) == "delete":
            raise ServiceError("session-busy", 409, {"sessionId": source_session_id})
        if dest_sid in server._deleting_sessions or server._exclusive_ops.get(dest_sid) == "delete":
            raise ServiceError("session-busy", 409, {"sessionId": dest_sid})
        if dest_sid in server._open_sessions:
            raise ServiceError("session-already-exists", 409, {"sessionId": dest_sid})

        opened_source = server._open_sessions.get(source_session_id)
        if opened_source is None:
            if not source_paths.journal_path.is_file():
                raise ServiceError("session-not-found", 404, {"sessionId": source_session_id})
            src_ident = _file_identity(source_paths.journal_path)
            if src_ident is not None:
                if src_ident in server._deleting_by_identity:
                    raise ServiceError("session-busy", 409, {"sessionId": source_session_id})
                other_src_sid = server._open_by_identity.get(src_ident)
                if other_src_sid is not None and other_src_sid != source_session_id:
                    raise ServiceError("session-not-found", 404, {"sessionId": source_session_id})
        if dest_paths.journal_path.exists():
            raise ServiceError("session-already-exists", 409, {"sessionId": dest_sid})

        server._fork_readers[source_session_id] = server._fork_readers.get(source_session_id, 0) + 1
        server._opening_sessions += 1
        if opened_source is None and eff_point_id is None:
            server._exclusive_ops[source_session_id] = "fork_source"
            source_exclusive_held = True

    def _make_fork_model_resolver(
        surf_snap: HostSurfaceSnapshot,
        sid_val: str,
        *,
        phase: str = "open",
    ) -> Callable[[str, str, dict[str, Any]], str | None]:
        defaults_cache = (
            project_model_defaults(surf_snap) if callable(server._binding_fallback) else None
        )

        def _resolve(cid_k: str, pid_k: str, binding_k: dict[str, Any]) -> str | None:
            res = resolve_binding_with_fallback(
                surface=surf_snap,
                policy=server._binding_fallback,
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
                surf_snap = server._surface
                return extract_fork_plan(
                    src_journal=opened_source._journal,
                    source_session_id=source_session_id,
                    point_id=eff_point_id,
                    live_is_busy=opened_source.is_busy(),
                    profiles=surf_snap.profiles,
                    compute_hash=server._compute_hash,
                    resolve_conv_model=_make_fork_model_resolver(
                        surf_snap, source_session_id, phase=live_phase
                    ),
                )

            open_plan = await opened_source.run_with_commit_lock(_extract_plan_locked)
        except BaseException as exc:
            await server._finish_gate_release(
                cancelling=isinstance(exc, asyncio.CancelledError),
                exclusive_sids=phase1_excl,
                dec_opening=True,
                dec_fork_reader_sid=source_session_id,
            )
            raise
    elif opened_source is not None and eff_point_id is None:
        await server._finish_gate_release(
            exclusive_sids=phase1_excl,
            dec_opening=True,
            dec_fork_reader_sid=source_session_id,
        )
        raise ServiceError("session-busy", 409, {"sessionId": source_session_id})

    # Phase 2: reserve dest_sid exclusively only after source commit-lock snapshot completes
    try:
        async with server._state_cond:
            while (
                dest_sid in server._exclusive_ops and server._exclusive_ops[dest_sid] != "delete"
            ):
                await server._state_cond.wait()
            server._ensure_open()
            if dest_sid in server._deleting_sessions or server._exclusive_ops.get(dest_sid) == "delete":
                raise ServiceError("session-busy", 409, {"sessionId": dest_sid})
            if dest_sid in server._open_sessions or dest_paths.journal_path.exists():
                raise ServiceError("session-already-exists", 409, {"sessionId": dest_sid})
            server._exclusive_ops[dest_sid] = "fork_dest"
    except BaseException as exc:
        await server._finish_gate_release(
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
    surf_snap_fork = server._surface
    profiles_snap = surf_snap_fork.profiles
    fork_model_resolver = _make_fork_model_resolver(surf_snap_fork, source_session_id)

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
                if server.storage.lock_scope == "session" and eff_point_id is None:
                    source_lock = server._acquire_existing_session_lock(source_paths)
                if cancel_event.is_set():
                    return
                cut = read_cold_fork_cut(
                    source_paths=source_paths,
                    source_session_id=source_session_id,
                    point_id=eff_point_id,
                    profiles=profiles_snap,
                    compute_hash=server._compute_hash,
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

            if server.storage.lock_scope == "session":
                dest_lock, dest_dir_created = server._acquire_new_session_lock(dest_paths)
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
            dest_journal = server._open_journal_sync(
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
                    server._atomic_cleanup_session_files(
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
                    server._schedule_gate_release_from_thread(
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
            server._atomic_cleanup_session_files(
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
            server._schedule_gate_release_from_thread(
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

        async with server._state_cond:
            server._ensure_open()
            dest_cold_open = (
                True
                if opened_source is None
                else bool(getattr(opened_source, "_cold_open_drifted", False))
            )
            session = server._attach_opened_session(
                paths=dest_paths,
                journal=dest_journal,
                acquired_lock=dest_lock,
                cold_open=dest_cold_open,
            )
            attached = True
            for ex_sid in all_excl:
                server._exclusive_ops.pop(ex_sid, None)
            server._opening_sessions = max(0, server._opening_sessions - 1)
            rem = server._fork_readers.get(source_session_id, 0) - 1
            if rem <= 0:
                server._fork_readers.pop(source_session_id, None)
            else:
                server._fork_readers[source_session_id] = rem
            server._state_cond.notify_all()
            gate_released = True
        return session
    except BaseException as exc:
        if not attached:
            if dest_journal is not None:
                try:
                    dest_journal.close()
                except Exception:
                    pass
                server._atomic_cleanup_session_files(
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
            await server._finish_gate_release(
                cancelling=isinstance(exc, asyncio.CancelledError),
                exclusive_sids=all_excl,
                dec_opening=True,
                dec_fork_reader_sid=source_session_id,
            )
        raise


async def delete_session_impl(server: Any, session_id: str) -> None:
    """Delete a quiescent session's journal, artifacts, and index files; reject active sessions with 409 session-busy."""
    server._ensure_open()
    server._ensure_skill_watcher()
    paths = server._paths_for(session_id)
    del_done: asyncio.Future[None] = asyncio.get_running_loop().create_future()

    async with server._state_cond:
        while server._fork_readers.get(session_id, 0) > 0:
            await server._state_cond.wait()
        server._ensure_open()
        if session_id in server._deleting_sessions or session_id in server._exclusive_ops:
            raise ServiceError("session-busy", 409, {"sessionId": session_id})
        server._exclusive_ops[session_id] = "delete"
        server._deleting_sessions[session_id] = del_done

    deleting_ident: _FileIdentity | None = None
    gate_owned_by_worker = False
    try:
        held_lock: VolumeLock | None = None
        opened = server._open_sessions.get(session_id)
        if opened is not None:
            if opened._closed:
                raise ServiceError("session-busy", 409, {"sessionId": session_id})
            deleting_ident = server._identity_by_open_sid.get(session_id) or _file_identity(
                paths.journal_path
            )
            if deleting_ident is not None:
                server._deleting_by_identity.add(deleting_ident)

            def _check_idle_and_reserve() -> None:
                if opened.is_busy():
                    raise ServiceError("session-busy", 409, {"sessionId": session_id})
                opened._closed = True

            await opened.run_with_commit_lock(_check_idle_and_reserve)
            opened._journal.suppress_derived_publication()
            server._suppress_unlock_on_close.add(session_id)
            try:
                await opened.close()
            except BaseException:
                server._suppress_unlock_on_close.discard(session_id)
                if session_id not in server._open_sessions or (
                    opened._close_task is None or opened._close_task.done()
                ):
                    server._release_session_lock(session_id)
                raise
            finally:
                server._suppress_unlock_on_close.discard(session_id)
            held_lock = server._session_locks.pop(session_id, None)
            server._atomic_cleanup_session_files(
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
                other_sid = server._open_by_identity.get(ident)
                if other_sid is not None and other_sid != session_id:
                    raise ServiceError(
                        "session-already-open",
                        409,
                        {"constraint": "storage-owner", "sessionId": session_id},
                    )
                if ident in server._deleting_by_identity:
                    raise ServiceError("session-busy", 409, {"sessionId": session_id})
                deleting_ident = ident
                server._deleting_by_identity.add(deleting_ident)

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
                    if server.storage.lock_scope == "session":
                        cold_lock = server._acquire_existing_session_lock(paths)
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
                    server._atomic_cleanup_session_files(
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
                        server._schedule_gate_release_from_thread(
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
                    server._schedule_gate_release_from_thread(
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
            await server._finish_gate_release(
                exclusive_sids=(session_id,),
                clear_deleting_sid=session_id,
                clear_deleting_ident=deleting_ident,
                deleting_future=del_done,
            )
