"""Single-flight selective unit compaction runner (background 0.75 + blocking 0.95 + manual with focus)."""

import asyncio
from dataclasses import dataclass
from typing import Any

from ...util.time import now
from ..context.compaction_plan import (
    COMPACTION_PLAN_SCHEMA,
    format_compaction_directive,
    validate_and_materialize_compaction_plan,
)
from ..context.units import build_logical_units
from ..sideband.sideband import run_sideband


@dataclass
class _InFlightCompaction:
    task: asyncio.Task[dict[str, Any] | None]
    trigger: str
    focus: str | None
    model: str | None
    tools_mode: str | None = None


class ConversationCompactor:
    """Single-flight per-conversation selective compaction coordinator (Layer 4)."""

    def __init__(self) -> None:
        self._in_flight: dict[str, _InFlightCompaction] = {}

    def is_running(self, conversation_id: str) -> bool:
        entry = self._in_flight.get(conversation_id)
        return entry is not None and not entry.task.done()

    async def _execute_once(
        self,
        host: Any,
        conversation_id: str,
        *,
        trigger: str,
        focus: str | None = None,
        model: str | None = None,
        tools_mode: str | None = None,
    ) -> dict[str, Any] | None:
        # P1-6: Capture units and build compaction directive atomically inside run_sideband's SINGLE commit lock!
        def _peek_config() -> tuple[str | None, str]:
            conv = host.get_conversation(conversation_id)
            if conv is None or conv["lifecycle"] == "closed":
                return model, (tools_mode if tools_mode is not None else "inherit")
            profile = host.get_profile(conv["profileKey"])
            comp_cfg = (profile.context or {}).get("compaction") or {}
            eff_model = model if model is not None else comp_cfg.get("model")
            eff_tools_mode = (
                tools_mode
                if tools_mode is not None
                else comp_cfg.get("toolsMode", "inherit")
            )
            return eff_model, eff_tools_mode

        captured_model, captured_tools_mode = await host.run_with_commit_lock(_peek_config)
        started_emitted = False

        def _build_directive(snap_ctx: dict[str, Any]) -> str | None:
            nonlocal started_emitted
            conv = snap_ctx["conv"]
            if conv["lifecycle"] == "closed":
                return None
            closed_msgs = snap_ctx["closed_msgs"]
            existing_view = snap_ctx["comp_view"]
            units, _, _ = build_logical_units(closed_msgs, existing_view)
            if len(units) < 2:
                return None
            profile = snap_ctx["profile"]
            comp_cfg = (profile.context or {}).get("compaction") or {}
            started_emitted = True
            host.emit_watch({
                "type": "compaction_started",
                "conversationId": conversation_id,
                "trigger": trigger,
                "snapshotSeq": snap_ctx["snapshot_seq"],
                **({"focus": focus} if focus else {}),
            })
            return format_compaction_directive(
                units,
                custom_prompt=comp_cfg.get("prompt"),
                focus=focus,
            )

        committed_view: dict[str, Any] | None = None
        noop_reason = "noop"

        def _on_complete(result: dict[str, Any], commit: Any) -> None:
            nonlocal committed_view, noop_reason
            plan = result.get("output")
            view, reason = validate_and_materialize_compaction_plan(
                plan=plan,
                messages=result["closedMessages"],
                existing_view=result["existingCompactionView"],
                snapshot_seq=result["snapshotSeq"],
                created_at=now(),
            )
            if view is not None:
                committed_view = view
                commit.commit_compaction_view(view)
            elif reason:
                noop_reason = reason

        try:
            res = await run_sideband(
                host=host,
                conversation_id=conversation_id,
                directive_prompt=_build_directive,
                purpose="compaction",
                model=captured_model,
                output_schema=COMPACTION_PLAN_SCHEMA,
                tools_mode=captured_tools_mode,
                on_complete=_on_complete,
            )
        except asyncio.CancelledError:
            if started_emitted:
                host.emit_watch({
                    "type": "compaction_settled",
                    "conversationId": conversation_id,
                    "trigger": trigger,
                    "compacted": False,
                    "status": "cancelled",
                    "reason": "cancelled",
                })
            raise
        except Exception as exc:
            if started_emitted:
                host.emit_watch({
                    "type": "compaction_settled",
                    "conversationId": conversation_id,
                    "trigger": trigger,
                    "compacted": False,
                    "status": "failed",
                    "reason": getattr(exc, "code", "compaction-failed"),
                })
            raise

        if res is None:
            if started_emitted:
                host.emit_watch({
                    "type": "compaction_settled",
                    "conversationId": conversation_id,
                    "trigger": trigger,
                    "compacted": False,
                    "status": "noop",
                    "reason": noop_reason,
                })
            return None

        if committed_view is not None and "committedSeq" in res:
            host.emit_watch({
                "type": "compaction_settled",
                "conversationId": conversation_id,
                "trigger": trigger,
                "compacted": True,
                "status": "committed",
                "commitSeq": res["committedSeq"],
                "viewId": committed_view.get("viewId") or f"cv_{committed_view['generation']}",
                "coveredThroughSeq": committed_view.get("coveredThroughSeq", committed_view["snapshotSeq"]),
                "beforeTokens": committed_view["beforeTokens"],
                "afterTokens": committed_view["afterTokens"],
            })
            return committed_view

        if started_emitted:
            host.emit_watch({
                "type": "compaction_settled",
                "conversationId": conversation_id,
                "trigger": trigger,
                "compacted": False,
                "status": "noop",
                "reason": noop_reason,
            })
        return None

    def _start(
        self,
        host: Any,
        conversation_id: str,
        *,
        trigger: str,
        focus: str | None = None,
        model: str | None = None,
        tools_mode: str | None = None,
    ) -> _InFlightCompaction:
        async def _guarded() -> dict[str, Any] | None:
            try:
                return await self._execute_once(
                    host,
                    conversation_id,
                    trigger=trigger,
                    focus=focus,
                    model=model,
                    tools_mode=tools_mode,
                )
            finally:
                cur = self._in_flight.get(conversation_id)
                if cur is entry:
                    self._in_flight.pop(conversation_id, None)

        task: asyncio.Task[dict[str, Any] | None] = asyncio.create_task(_guarded())
        entry = _InFlightCompaction(
            task=task,
            trigger=trigger,
            focus=focus,
            model=model,
            tools_mode=tools_mode,
        )
        self._in_flight[conversation_id] = entry
        return entry

    def _start_or_join(
        self,
        host: Any,
        conversation_id: str,
        *,
        trigger: str,
    ) -> asyncio.Task[dict[str, Any] | None]:
        existing = self._in_flight.get(conversation_id)
        if existing is not None and not existing.task.done():
            return existing.task
        return self._start(host, conversation_id, trigger=trigger).task

    def trigger_background(self, host: Any, conversation_id: str) -> None:
        """Launch detached soft-watermark compaction; failures are 100% fault-isolated."""
        if self.is_running(conversation_id):
            return
        task = self._start_or_join(host, conversation_id, trigger="background")

        def _swallow(t: asyncio.Task[Any]) -> None:
            if not t.cancelled():
                _ = t.exception()

        task.add_done_callback(_swallow)

    async def run_blocking(
        self,
        host: Any,
        conversation_id: str,
        *,
        cancel_event: asyncio.Event,
        interrupt_event: asyncio.Event,
    ) -> dict[str, Any] | None:
        """Single-flight await or run blocking compaction; abortable by interrupt/cancel and fault-tolerant."""
        task = self._start_or_join(host, conversation_id, trigger="blocking")
        cancel_wait = asyncio.create_task(cancel_event.wait())
        int_wait = asyncio.create_task(interrupt_event.wait())
        try:
            done, pending = await asyncio.wait(
                {task, cancel_wait, int_wait},
                return_when=asyncio.FIRST_COMPLETED,
            )
            for p in pending:
                if p is not task:
                    p.cancel()
            if task in done:
                try:
                    return task.result()
                except Exception:
                    # P0-10: Degrade gracefully if compaction fails; never crash the foreground turn!
                    return None
            # Interrupted or cancelled while waiting on BlockingCompact!
            return None
        finally:
            cancel_wait.cancel()
            int_wait.cancel()

    async def run_manual(
        self,
        host: Any,
        conversation_id: str,
        *,
        focus: str | None = None,
        model: str | None = None,
        tools_mode: str | None = None,
    ) -> dict[str, Any] | None:
        """Explicit host-triggered compaction; preempts unfocused background soft-watermark runs when focus/model is given."""
        clean_focus = focus.strip() if isinstance(focus, str) and focus.strip() else None
        existing = self._in_flight.get(conversation_id)
        if existing is not None and not existing.task.done():
            should_preempt = (
                existing.trigger == "background"
                and (
                    (clean_focus is not None and existing.focus is None)
                    or (model is not None and existing.model != model)
                    or (tools_mode is not None and existing.tools_mode != tools_mode)
                )
            )
            if should_preempt:
                self._in_flight.pop(conversation_id, None)
                existing.task.cancel()
                await asyncio.gather(existing.task, return_exceptions=True)
            else:
                return await existing.task

        entry = self._start(
            host,
            conversation_id,
            trigger="manual",
            focus=clean_focus,
            model=model,
            tools_mode=tools_mode,
        )
        return await entry.task

    async def cancel_conversation(self, conversation_id: str) -> None:
        """Cancel and settle any in-flight compaction task for ``conversation_id`` (P2-8)."""
        entry = self._in_flight.pop(conversation_id, None)
        if entry is not None and not entry.task.done():
            entry.task.cancel()
            await asyncio.gather(entry.task, return_exceptions=True)

    async def close(self) -> None:
        entries = list(self._in_flight.values())
        self._in_flight.clear()
        tasks = [e.task for e in entries]
        for t in tasks:
            if not t.done():
                t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
