"""Lock-free, cancellation-safe read-only session listing and point-in-time inspection."""

import asyncio
import threading
from typing import Any

from ..errors import ServiceError
from ..session.inspector import SessionInspector
from ..storage.journal import JournalOpenCancelled
from ..storage.layout import list_stored_session_ids, session_paths_of
from .summaries import (
    SESSION_ID_RE,
    format_ok_session_summary,
    open_session_inspector_sync,
    scan_single_session_summary,
)


async def list_session_summaries_impl(server: Any) -> list[dict[str, Any]]:
    """Lock-free, zero-side-effect, cancellation-safe, per-item fault-tolerant enumeration of all sessions."""
    server._ensure_open()
    server._ensure_skill_watcher()
    async with server._state_cond:
        server._ensure_open()
        server._inflight_readonly_ops += 1
        open_summaries: dict[str, dict[str, Any]] = {}
        for sid, sess in list(server._open_sessions.items()):
            if not sess._closed:
                open_summaries[sid] = format_ok_session_summary(
                    sid,
                    sess._journal.compute_active_summary(),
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
            stored_ids = list_stored_session_ids(server.data_dir, server.storage, SESSION_ID_RE)
            all_ids = sorted(set(stored_ids) | set(open_summaries.keys()))
            results: list[dict[str, Any]] = []
            for sid in all_ids:
                if cancel_event.is_set():
                    return
                if sid in open_summaries:
                    results.append(open_summaries[sid])
                    continue
                paths = session_paths_of(server.data_dir, server.storage, sid)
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
                server._schedule_gate_release_from_thread(loop, dec_readonly=True)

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
            server._schedule_gate_release_from_thread(loop, dec_readonly=True)
        raise

    try:
        if "error" in result_box:
            raise result_box["error"]
        return result_box.get("results", [])
    finally:
        await server._finish_gate_release(dec_readonly=True)


async def inspect_session_impl(server: Any, session_id: str) -> SessionInspector:
    """Open a 100% lock-free, zero-side-effect, cancellation-safe point-in-time read-only ``SessionInspector``."""
    server._ensure_open()
    server._ensure_skill_watcher()
    paths = server._paths_for(session_id)
    async with server._state_cond:
        server._ensure_open()
        server._inflight_readonly_ops += 1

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
                    server._schedule_gate_release_from_thread(loop, dec_readonly=True)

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
            server._schedule_gate_release_from_thread(loop, dec_readonly=True)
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
        await server._finish_gate_release(dec_readonly=True)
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
            await server._finish_gate_release(
                cancelling=isinstance(exc, asyncio.CancelledError),
                dec_readonly=True,
            )
        raise
