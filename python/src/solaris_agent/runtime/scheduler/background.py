"""Bounded BackgroundTaskManager and on-demand ``background_task`` built-in tool (Layer 2)."""

import asyncio
from dataclasses import dataclass, field
import inspect
import json
from typing import Any, Callable

from ...definitions.tool import (
    DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS,
    DEFAULT_TOOL_MAX_LIFETIME_MS,
    ToolDefinition,
)
from ...errors import ServiceError
from ...util.time import deadline_after, now

BACKGROUND_TASK_TOOL_NAME = "background_task"
DEFAULT_MAX_BACKGROUND_TASKS = 8

BACKGROUND_TASK_PARAMETERS: dict[str, Any] = {
    "type": "object",
    "required": ["action"],
    "properties": {
        "action": {"type": "string", "enum": ["status", "list", "wait", "cancel", "detach"]},
        "taskId": {"type": "string"},
        "taskIds": {"type": "array", "items": {"type": "string"}},
        "timeoutMs": {"type": "integer", "minimum": 1},
    },
}


def build_background_task_tool() -> ToolDefinition:
    return ToolDefinition(
        name=BACKGROUND_TASK_TOOL_NAME,
        description="Inspect, wait for, detach, or cancel background/service tasks.",
        parameters=BACKGROUND_TASK_PARAMETERS,
        execute=lambda _a, _c: None,
        replay="unsafe",
        idempotent=False,
        system="background-task",
    )


@dataclass
class BackgroundTaskEntry:
    task_id: str
    conversation_id: str
    turn_id: str
    tool_name: str
    allow_detach: bool
    kind: str | None
    expires_at: str
    created_at: str
    status: str = "running"  # running | succeeded | failed | cancelled | timed_out
    published: bool = False
    detached: bool = False
    consumed: bool = False
    progress: str | None = None
    result_value: Any = None
    error_code: str | None = None
    error_message: str | None = None
    ready_value: Any = None
    ready_event: asyncio.Event = field(default_factory=asyncio.Event)
    done_event: asyncio.Event = field(default_factory=asyncio.Event)
    runner_task: asyncio.Task[Any] | None = None
    to_model: Callable[[Any], str] | None = None
    to_model_parts: Callable[[Any], list[dict[str, Any]]] | None = None


class BackgroundTaskManager:
    """Bounded per-session manager for long-running background and service tools."""

    def __init__(self, max_tasks: int = DEFAULT_MAX_BACKGROUND_TASKS) -> None:
        self._max_tasks = max(1, max_tasks)
        self._tasks: dict[str, BackgroundTaskEntry] = {}
        self._watchers: list[asyncio.Event] = []

    def _notify(self) -> None:
        for ev in list(self._watchers):
            ev.set()

    def active_count(self) -> int:
        return sum(1 for t in self._tasks.values() if t.status == "running")

    def has_active_for_conversation(self, conversation_id: str) -> bool:
        return any(
            t.conversation_id == conversation_id and t.status == "running"
            for t in self._tasks.values()
        )

    def start(
        self,
        *,
        task_id: str,
        conversation_id: str,
        turn_id: str,
        tool_name: str,
        allow_detach: bool,
        foreground_timeout_ms: int = DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS,
        max_lifetime_ms: int = DEFAULT_TOOL_MAX_LIFETIME_MS,
        kind: str | None = None,
        to_model: Callable[[Any], str] | None = None,
        to_model_parts: Callable[[Any], list[dict[str, Any]]] | None = None,
        on_progress: Callable[[str], None] | None = None,
        on_release: Callable[[], None] | None = None,
        work: Callable[[dict[str, Any]], Any],
    ) -> dict[str, Any] | None:
        if task_id in self._tasks or self.active_count() >= self._max_tasks:
            return None

        entry = BackgroundTaskEntry(
            task_id=task_id,
            conversation_id=conversation_id,
            turn_id=turn_id,
            tool_name=tool_name,
            allow_detach=allow_detach,
            kind=kind,
            expires_at=deadline_after(max_lifetime_ms),
            created_at=now(),
            to_model=to_model,
            to_model_parts=to_model_parts,
        )
        self._tasks[task_id] = entry

        def report_progress(summary: str) -> None:
            if isinstance(summary, str) and entry.status == "running":
                truncated = summary[:512]
                entry.progress = truncated
                self._notify()
                if on_progress is not None:
                    on_progress(truncated)

        def ready_cb(val: Any) -> None:
            if not entry.ready_event.is_set() and entry.status == "running":
                entry.ready_value = val
                entry.ready_event.set()
                self._notify()

        bg_ctx: dict[str, Any] = {
            "expiresAt": entry.expires_at,
            "reportProgress": report_progress,
            "report_progress": report_progress,
        }
        if kind == "service":
            bg_ctx["ready"] = ready_cb

        async def _run() -> None:
            try:
                res = work(bg_ctx)
                if inspect.isawaitable(res):
                    val = await asyncio.wait_for(res, timeout=max_lifetime_ms / 1000.0)
                else:
                    val = res
                entry.status = "succeeded"
                entry.result_value = val
            except TimeoutError:
                entry.status = "timed_out"
                entry.error_code = "tool-timeout"
                entry.error_message = "Background task exceeded maxLifetimeMs."
            except asyncio.CancelledError:
                entry.status = "cancelled"
                entry.error_code = "cancelled"
                entry.error_message = "Background task was cancelled."
                raise
            except ServiceError as exc:
                entry.status = "failed"
                entry.error_code = exc.code
                entry.error_message = str(exc)
            except Exception as exc:
                entry.status = "failed"
                entry.error_code = "tool-error"
                entry.error_message = str(exc) or "Background tool failed."
            finally:
                entry.done_event.set()
                self._notify()
                if on_release is not None:
                    try:
                        on_release()
                    except Exception:
                        pass

        entry.runner_task = asyncio.create_task(_run())

        async def _foreground() -> dict[str, Any]:
            done_wait = asyncio.create_task(entry.done_event.wait())
            waitables = [done_wait]
            ready_wait = asyncio.create_task(entry.ready_event.wait()) if kind == "service" else None
            if ready_wait is not None:
                waitables.append(ready_wait)
            try:
                _finished, pending = await asyncio.wait(
                    waitables,
                    timeout=foreground_timeout_ms / 1000.0,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for p in pending:
                    p.cancel()
                if entry.done_event.is_set():
                    if entry.status == "succeeded":
                        return {"kind": "finished", "value": entry.result_value}
                    return {
                        "kind": "failed",
                        "code": entry.error_code or "tool-error",
                        "message": entry.error_message or "Background task failed.",
                    }
                if ready_wait is not None and entry.ready_event.is_set():
                    return {"kind": "ready", "value": entry.ready_value}
                return {"kind": "handoff"}
            except asyncio.CancelledError:
                for w in waitables:
                    w.cancel()
                if entry.runner_task and not entry.runner_task.done():
                    entry.runner_task.cancel()
                if not entry.published:
                    self._tasks.pop(task_id, None)
                raise

        def publish() -> None:
            entry.published = True
            self._notify()

        return {"entry": entry, "foreground": _foreground(), "publish": publish}

    def list_views(self, conversation_id: str | None = None) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for t in self._tasks.values():
            if not t.published:
                continue
            if conversation_id is not None and t.conversation_id != conversation_id:
                continue
            out.append(self._view(t))
        return out

    def _view(self, t: BackgroundTaskEntry) -> dict[str, Any]:
        item: dict[str, Any] = {
            "taskId": t.task_id,
            "toolName": t.tool_name,
            "status": t.status,
            "detached": t.detached,
            "createdAt": t.created_at,
            "expiresAt": t.expires_at,
        }
        if t.progress is not None:
            item["progress"] = t.progress
        if t.status == "succeeded":
            item["result"] = t.result_value
        elif t.error_code is not None:
            item["error"] = {"code": t.error_code, "message": t.error_message}
        return item

    def status_of(self, conversation_id: str, task_id: str) -> dict[str, Any]:
        t = self._tasks.get(task_id)
        if t is None or not t.published or t.conversation_id != conversation_id:
            raise ServiceError("background-task-not-found", 404, {"taskId": task_id})
        return self._view(t)

    def detach(self, conversation_id: str, task_id: str) -> dict[str, Any]:
        t = self._tasks.get(task_id)
        if t is None or not t.published or t.conversation_id != conversation_id:
            raise ServiceError("background-task-not-found", 404, {"taskId": task_id})
        if not t.allow_detach:
            raise ServiceError("invalid-arguments", 400, {"reason": "detach-not-allowed"})
        t.detached = True
        self._notify()
        return self._view(t)

    async def cancel_task(self, conversation_id: str, task_id: str) -> dict[str, Any]:
        t = self._tasks.get(task_id)
        if t is None or not t.published or t.conversation_id != conversation_id:
            raise ServiceError("background-task-not-found", 404, {"taskId": task_id})
        if t.runner_task and not t.runner_task.done():
            t.runner_task.cancel()
            try:
                await t.runner_task
            except (asyncio.CancelledError, Exception):
                pass
        return self._view(t)

    async def wait_tasks(
        self,
        *,
        conversation_id: str,
        task_ids: list[str] | None,
        timeout_ms: int = 30_000,
    ) -> dict[str, Any]:
        if task_ids:
            targets = []
            for tid in task_ids:
                t = self._tasks.get(tid)
                if t is None or not t.published or t.conversation_id != conversation_id:
                    raise ServiceError("background-task-not-found", 404, {"taskId": tid})
                targets.append(t)
        else:
            targets = [
                t for t in self._tasks.values()
                if t.published and t.conversation_id == conversation_id
            ]
        if not targets:
            return {"status": "empty", "tasks": []}

        if any(t.status != "running" for t in targets):
            return {"status": "settled", "tasks": [self._view(t) for t in targets]}

        ev = asyncio.Event()
        self._watchers.append(ev)
        deadline = asyncio.get_running_loop().time() + (timeout_ms / 1000.0)
        try:
            while all(t.status == "running" for t in targets):
                rem = deadline - asyncio.get_running_loop().time()
                if rem <= 0:
                    return {"status": "timed_out", "tasks": [self._view(t) for t in targets]}
                ev.clear()
                try:
                    await asyncio.wait_for(ev.wait(), timeout=rem)
                except TimeoutError:
                    return {"status": "timed_out", "tasks": [self._view(t) for t in targets]}
            return {"status": "settled", "tasks": [self._view(t) for t in targets]}
        finally:
            if ev in self._watchers:
                self._watchers.remove(ev)

    async def stop_turn(self, conversation_id: str, turn_id: str) -> None:
        to_cancel = [
            t for t in self._tasks.values()
            if t.conversation_id == conversation_id and t.turn_id == turn_id and not t.detached
        ]
        for t in to_cancel:
            if t.runner_task and not t.runner_task.done():
                t.runner_task.cancel()
        for t in to_cancel:
            if t.runner_task:
                try:
                    await t.runner_task
                except (asyncio.CancelledError, Exception):
                    pass

    async def stop_conversation(self, conversation_id: str) -> None:
        """Cancel, await, and remove ALL background tasks (including detached) owned by ``conversation_id``."""
        to_stop = [
            (tid, t)
            for tid, t in list(self._tasks.items())
            if t.conversation_id == conversation_id
        ]
        for tid, t in to_stop:
            self._tasks.pop(tid, None)
            if t.runner_task and not t.runner_task.done():
                t.runner_task.cancel()
        for _tid, t in to_stop:
            if t.runner_task:
                try:
                    await t.runner_task
                except (asyncio.CancelledError, Exception):
                    pass
        if to_stop:
            self._notify()

    async def close(self) -> None:
        for t in list(self._tasks.values()):
            if t.runner_task and not t.runner_task.done():
                t.runner_task.cancel()
        for t in list(self._tasks.values()):
            if t.runner_task:
                try:
                    await t.runner_task
                except (asyncio.CancelledError, Exception):
                    pass
        self._tasks.clear()


async def execute_background_task_tool(
    manager: BackgroundTaskManager,
    conversation_id: str,
    raw_args: Any,
) -> str:
    if not isinstance(raw_args, dict):
        raise ServiceError("invalid-arguments")
    action = raw_args.get("action")
    if action == "list":
        res = {"tasks": manager.list_views(conversation_id)}
    elif action == "status":
        tid = raw_args.get("taskId")
        if not isinstance(tid, str) or not tid:
            raise ServiceError("invalid-arguments")
        res = manager.status_of(conversation_id, tid)
    elif action == "detach":
        tid = raw_args.get("taskId")
        if not isinstance(tid, str) or not tid:
            raise ServiceError("invalid-arguments")
        res = manager.detach(conversation_id, tid)
    elif action == "cancel":
        tid = raw_args.get("taskId")
        if not isinstance(tid, str) or not tid:
            raise ServiceError("invalid-arguments")
        res = await manager.cancel_task(conversation_id, tid)
    elif action == "wait":
        tids = raw_args.get("taskIds")
        if tids is None and isinstance(raw_args.get("taskId"), str):
            tids = [raw_args["taskId"]]
        if tids is not None and (not isinstance(tids, list) or any(not isinstance(x, str) for x in tids)):
            raise ServiceError("invalid-arguments")
        timeout_ms = raw_args.get("timeoutMs", 30_000)
        if type(timeout_ms) is not int or timeout_ms < 1:
            raise ServiceError("invalid-arguments")
        res = await manager.wait_tasks(conversation_id=conversation_id, task_ids=tids, timeout_ms=timeout_ms)
    else:
        raise ServiceError("invalid-arguments")
    return json.dumps(res, ensure_ascii=False, separators=(",", ":"))
