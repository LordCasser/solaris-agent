"""Eleven-phase ConversationTurnDriver uniting ReActLoop, 5-lane TurnScheduler, Directives, Compaction, and HITL."""

import asyncio
import inspect
import json
from typing import Any, Callable

from ...definitions.profile import (
    DEFAULT_APPROVAL_TIMEOUT_MS,
    DEFAULT_ASK_TIMEOUT_MS,
    DEFAULT_MAX_SETTLE_BOUNCES,
)
from ...definitions.provider import model_supports_image
from ...definitions.tool import (
    DEFAULT_TOOL_GROUP,
    DEFAULT_TOOL_KIND,
    DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS,
    DEFAULT_TOOL_MAX_LIFETIME_MS,
)
from ...errors import ModelError, ServiceError
from ...records.attempt import attempt_change, request_change
from ...records.conversation import (
    conversation_change,
    load_compaction_view,
    load_conversation_messages,
    load_conversation_turns,
    load_session_overrides,
    message_change,
    pending_directive_change,
    turn_change,
)
from ...records.synthetic import (
    SYNTHETIC_COMPLETION_REMINDER_TOOL,
    build_settle_feedback_exchange,
    build_synthetic_exchange,
    build_task_board_clean_reminder_exchange,
    materialize_synthetic_pair,
)
from ...records.task_board import (
    apply_task_board_update,
    empty_task_board_summary,
    load_task_board,
    task_board_change,
)
from ..host_surface import (
    HostSurfaceSnapshot,
    compose_turn_surface,
    recheck_domain_tool_dispatch,
    resolve_conversation_tool_states,
)
from ...util.ids import new_ref
from ...util.json_copy import clone
from ...util.time import now
from ..context.messages import assemble_system_prompt, build_model_messages
from ..conversation.delegation.ask import parse_ask_arguments, run_conversation_ask
from ..conversation.delegation.cancel import parse_cancel_arguments, run_conversation_cancel
from ..conversation.delegation.observe import parse_observe_arguments, run_conversation_observe
from ..conversation.delegation.send import parse_send_arguments, run_conversation_send_locked
from ..conversation.delegation.spawn import parse_spawn_arguments, run_conversation_spawn
from ..conversation.inbox import claim_inbox_changes_and_exchanges, load_queued_inbox
from ..model.attempt import run_model_attempt
from ..model.request import (
    append_layer7_notices,
    build_request_record,
    build_wire_payload,
    collect_layer7_notices,
)
from ..model.schedule_projection import (
    build_scheduling_delivery_messages,
    collect_undelivered_late_settled,
    materialize_late_scheduling_results,
)
from ..model.selection import resolve_context_budget, validate_model_for_profile
from ..model.skill_catalog import (
    load_active_skills,
    load_skill_body,
    render_skill_catalog,
    search_discoverable_skills,
)
from ..recall.recall import parse_recall_arguments, run_recall_context
from ..sideband.sideband import run_sideband
from ..surface.usage import project_usage
from ..tool.approval_gate import (
    approval_denied_receipt,
    approval_timeout_receipt,
    evaluate_tool_approval,
)
from ..tool.arguments import (
    is_oversized_raw_arguments,
    persist_raw_arguments,
    reference_prepared,
    resolve_prepared_reference,
)
from ..tool.ask_user import (
    ASK_USER_TOOL_NAME,
    ask_user_fail_timeout_receipt,
    ask_user_timeout_receipt,
    parse_ask_user_arguments,
)
from ..tool.background import execute_background_task_tool
from ..tool.evidence import (
    has_delivered_inbox_artifacts,
    load_evidence_value,
    read_artifact_slice,
    store_evidence,
)
from ..tool.projection import projected_content
from ..tool.records import call_change, error_content, next_schedule_terminal_order
from ..tool.registry import assemble_conversation_tools
from ..tool.schema import argument_violation
from ..tool.scheduling_turn import SchedulingTurn
from ..tool.submit_turn_output import SUBMIT_TURN_OUTPUT_NAME, evaluate_turn_output
from ..tool.task_board import can_read_conversation_task_board, parse_task_board_arguments
from ..tool.turn_scheduler import ScheduledCall
from .quotas import ToolWatchdog, TurnQuotaTracker

_UNSET = object()


class CallbackContext(dict[str, Any]):
    """Read-friendly dict supporting both ``ctx["key"]`` and ``ctx.key`` attribute access."""

    def __getattr__(self, name: str) -> Any:
        try:
            return self[name]
        except KeyError:
            raise AttributeError(name) from None


class _SettleSignal(asyncio.Event):
    """Cancellation signal for ``TurnSettleContext`` exposing both ``asyncio.Event`` and ``.aborted``."""

    def __init__(self) -> None:
        super().__init__()
        self._listeners: list[Callable[[], None]] = []

    @property
    def aborted(self) -> bool:
        return self.is_set()

    def add_done_callback(self, fn: Callable[[], None]) -> Callable[[], None]:
        if self.is_set():
            try:
                fn()
            except Exception:
                pass
            return lambda: None
        self._listeners.append(fn)

        def _remove() -> None:
            if fn in self._listeners:
                self._listeners.remove(fn)

        return _remove

    def set(self) -> None:
        was_set = self.is_set()
        super().set()
        if not was_set:
            for fn in list(self._listeners):
                try:
                    fn()
                except Exception:
                    pass
            self._listeners.clear()


def _conv_meta_pair(conv: dict[str, Any] | None) -> dict[str, Any]:
    has_meta = isinstance(conv, dict) and isinstance(conv.get("metadata"), dict)
    return {
        "conversation_metadata": clone(conv["metadata"]) if has_meta and conv is not None else None,
        "conversationMetadata": clone(conv["metadata"]) if has_meta and conv is not None else None,
    }


def _apply_binding_behaviors(binding: dict[str, Any], behaviors: list[dict[str, Any]]) -> dict[str, Any]:
    """Merge validated non-message behaviors into a copy of ``activeBinding``."""
    next_binding = clone(binding)
    for b in behaviors:
        btype = b.get("type")
        if btype == "model":
            next_binding["model"] = b["model"]
        elif btype == "effort":
            # P1-4: Preserve explicit None so cleared effort does NOT fall back to profile.models.defaultEffort!
            next_binding["effort"] = b.get("effort")
        elif btype == "maxOutputTokens":
            next_binding["maxOutputTokens"] = b["maxOutputTokens"]
        elif btype == "instructions":
            next_binding["instructions"] = b["instructions"]
        elif btype == "tools":
            if b.get("tools") is None:
                next_binding.pop("tools", None)
            else:
                next_binding["tools"] = list(b["tools"])
        elif btype == "allowAskUser":
            next_binding["allowAskUser"] = bool(b["allowAskUser"])
        elif btype == "skills":
            next_binding["loadedSkills"] = list(b["skills"])
        elif btype == "timeout":
            next_binding["turnDurationMs"] = b["turnDurationMs"]
        elif btype == "settlePolicy":
            next_binding["settlePreset"] = b["preset"]
    return next_binding


class ConversationTurnDriver:
    """Drives one conversation's active Turn through all 11 ReActLoop phases."""

    def __init__(self, host: Any, conversation_id: str) -> None:
        self.host = host
        self.cid = conversation_id
        self._phase: str = "Idle"
        self.quota_tracker = TurnQuotaTracker()

        self._turn_task: asyncio.Task[None] | None = None
        self._active_model_task: asyncio.Task[Any] | None = None
        self._scheduling_turn: SchedulingTurn | None = None
        self._cancel_event = asyncio.Event()
        self._interrupt_event = asyncio.Event()
        self._batch_abort_event: asyncio.Event | None = None
        self._steer_queue: list[dict[str, Any]] = []
        self._interrupt_queue: list[dict[str, Any]] = []
        self._boundary_listeners: list[Callable[[], None]] = []
        self._active_suspend_count = 0
        self._accepted_contract_output: dict[str, Any] | None = None
        self._pending_reply_candidate: dict[str, Any] | None = None
        self._settle_bounce_count = 0
        self._clean_board_reminded_rev: int | None = None
        self._active_turn_id: str | None = None
        self._active_request_id: str | None = None
        self._pinned_core: HostSurfaceSnapshot | None = None
        self._seen_failed_call_refs: set[str] = set()
        self._inbox_wake_pending = False

    @property
    def phase(self) -> str:
        return self._phase

    @phase.setter
    def phase(self, new_phase: str) -> None:
        if self._phase == new_phase:
            return
        self._phase = new_phase
        if getattr(self.host, "_closed", False):
            return
        conv = self.host.get_conversation(self.cid)
        if conv is not None:
            ev: dict[str, Any] = {
                "type": "conversation_state",
                "conversationId": self.cid,
                "lifecycle": conv["lifecycle"],
                "phase": new_phase,
            }
            if "pauseReason" in conv:
                ev["pauseReason"] = conv["pauseReason"]
            if "pauseNote" in conv:
                ev["pauseNote"] = conv["pauseNote"]
            if self._active_turn_id is not None:
                ev["turnId"] = self._active_turn_id
            self.host.emit_watch(ev)

    @property
    def is_running(self) -> bool:
        return self._turn_task is not None and not self._turn_task.done()

    def on_boundary(self, fn: Callable[[], None]) -> Callable[[], None]:
        self._boundary_listeners.append(fn)

        def _unsub() -> None:
            if fn in self._boundary_listeners:
                self._boundary_listeners.remove(fn)

        return _unsub

    def _notify_boundary(self) -> None:
        if self._scheduling_turn is not None:
            self._scheduling_turn.notify()
        for fn in list(self._boundary_listeners):
            try:
                fn()
            except Exception:
                pass

    def has_external_boundary(self) -> bool:
        if self._steer_queue or self._interrupt_queue or self._cancel_event.is_set():
            return True
        if not self._inbox_wake_pending:
            return False
        return any(
            m.get("wake", "always") != "never"
            for m in load_queued_inbox(self.host.records, self.cid)
        )

    def has_interruptive_boundary(self) -> bool:
        """P1-6: Config-only steer MUST NOT wake ``conversation_observe(wait=True)``."""
        if self._cancel_event.is_set() or bool(self._interrupt_queue):
            return True
        return any(item.get("has_message", False) for item in self._steer_queue)

    def _enter_suspend_phase(self) -> Callable[[], None]:
        self._active_suspend_count += 1
        self.phase = "SuspendedWait"
        exited = False

        def _exit() -> None:
            nonlocal exited
            if not exited:
                exited = True
                self._active_suspend_count = max(0, self._active_suspend_count - 1)

        return _exit

    def enqueue_steer(self, entry: dict[str, Any]) -> None:
        self._steer_queue.append(entry)
        self._notify_boundary()

    def enqueue_interrupt(self, entry: dict[str, Any]) -> None:
        self._interrupt_queue.append(entry)
        self._interrupt_event.set()
        if self._active_model_task is not None and not self._active_model_task.done():
            self._active_model_task.cancel()
        if entry.get("cancel_running_tools"):
            if self._batch_abort_event is not None:
                self._batch_abort_event.set()
            # P1-A: Cancel live running & queued calls WITHOUT closing SchedulingTurn!
            if self._scheduling_turn is not None:
                self._scheduling_turn.scheduler.cancel_all_live()
        self._notify_boundary()

    async def abort_for_cancel(self) -> None:
        """Stop in-flight model attempt and scheduler for conversation ``cancel()``."""
        self._cancel_event.set()
        self._interrupt_event.set()
        if self._batch_abort_event is not None:
            self._batch_abort_event.set()
        if self._active_model_task is not None and not self._active_model_task.done():
            self._active_model_task.cancel()
        if self._scheduling_turn is not None:
            await self._scheduling_turn.close()
        self._notify_boundary()
        task = self._turn_task
        if task is not None and not task.done():
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass
        self._steer_queue.clear()
        self._interrupt_queue.clear()
        self.phase = "Idle"

    def start_turn(
        self,
        *,
        turn_id: str,
        request_id: str,
        fresh_turn: bool,
        recovered_pending_calls: list[dict[str, Any]] | None = None,
    ) -> asyncio.Task[None]:
        """Launch the async Turn loop task on this conversation."""
        self._cancel_event.clear()
        self._interrupt_event.clear()
        self._accepted_contract_output = None
        self._pending_reply_candidate = None
        self._active_turn_id = turn_id
        self._active_request_id = request_id
        self._pinned_core = self.host.surface
        self._seen_failed_call_refs.clear()
        if fresh_turn:
            self.quota_tracker.reset_for_fresh_turn()
            self._settle_bounce_count = 0
            self._clean_board_reminded_rev = None
        else:
            # P1-4: Resuming from Paused(quota_paused | user_interrupt | host_pause) MUST preserve Tier 1 & bounce counters!
            self.quota_tracker.resume_clock()
            # [P2-1]: When resuming a Paused turn without appending a new user message, rehydrate
            # any accepted submit_turn_output or plain-reply candidate so CompletionGate re-evaluates cleanly!
            if not recovered_pending_calls:
                msgs = load_conversation_messages(self.host.records, self.cid)
                if msgs:
                    tail = msgs[-1]
                    if (
                        tail.get("turnId") == turn_id
                        and tail.get("role") == "tool"
                        and tail.get("name") == SUBMIT_TURN_OUTPUT_NAME
                        and tail.get("isError") is not True
                        and isinstance(tail.get("callRef"), str)
                    ):
                        call_rec = self.host.records.get(f"call:{tail['callRef']}")
                        if isinstance(call_rec, dict) and call_rec.get("status") == "succeeded":
                            val = load_evidence_value(call_rec.get("evidence"), self.host.artifacts_dir)
                            self._accepted_contract_output = {"hasOutput": True, "value": clone(val)}
                    elif (
                        tail.get("turnId") == turn_id
                        and tail.get("role") == "assistant"
                        and not tail.get("toolCalls")
                        and tail.get("synthetic") is not True
                    ):
                        self._pending_reply_candidate = {
                            "kind": "reply",
                            "text": tail.get("content", ""),
                            "model": tail.get("model", ""),
                            "responseRef": tail.get("responseRef"),
                        }

        async def _runner() -> None:
            try:
                await self._run_turn_loop(
                    turn_id=turn_id,
                    request_id=request_id,
                    recovered_pending_calls=recovered_pending_calls,
                )
            finally:
                self.quota_tracker.pause_clock()
                if self._scheduling_turn is not None:
                    try:
                        await self._scheduling_turn.close()
                    except Exception:
                        pass
                    self._scheduling_turn = None
                await self.host.background_tasks.stop_turn(self.cid, turn_id)
                self._pinned_core = None
                self._active_turn_id = None
                self._active_request_id = None
                self.host.notify_state_change()
                # Drain queued followUp directives ONLY after Turn has cleanly reached Idle!
                self.host.schedule_post_turn_drain(self.cid)

        self._turn_task = asyncio.create_task(_runner())
        return self._turn_task

    async def wait_done(self) -> None:
        if self._turn_task is not None and not self._turn_task.done():
            try:
                await self._turn_task
            except (asyncio.CancelledError, Exception):
                pass

    async def _run_turn_loop(
        self,
        *,
        turn_id: str,
        request_id: str,
        recovered_pending_calls: list[dict[str, Any]] | None,
    ) -> None:
        conv = self.host.get_conversation(self.cid)
        if conv is None:
            return
        # Pin core HostSurfaceSnapshot at Turn Start (core config stays pinned for the entire turn;
        # dynamic toolGroups & overrides take effect at every BoundaryCommit).
        pinned_core = self._pinned_core if self._pinned_core is not None else self.host.surface
        self._pinned_core = pinned_core
        pinned_profile = pinned_core.profiles.get(conv["profileKey"]) or self.host.get_profile(conv["profileKey"])
        sched_cfg = pinned_profile.tool_scheduling
        scheduling_enabled = isinstance(sched_cfg, dict)
        max_conc = int(sched_cfg.get("maxConcurrentTools", 8)) if scheduling_enabled else 1

        def _get_rem_duration() -> float | None:
            live = self.host.get_conversation(self.cid)
            if live is None:
                return None
            eff_lim = self.host.effective_limits(pinned_profile)
            dur = live["activeBinding"].get("turnDurationMs", eff_lim.get("turnDurationMs"))
            return self.quota_tracker.remaining_duration_s(dur)

        self._scheduling_turn = SchedulingTurn(
            turn_id=turn_id,
            max_concurrent_tools=max_conc,
            get_remaining_duration_s=_get_rem_duration,
        )

        try:
            # If resuming after SIGKILL with unexpired pending HITL interactions, finish that batch first!
            if recovered_pending_calls:
                await self._resume_recovered_interactions(
                    turn_id=turn_id,
                    request_id=request_id,
                    pending_calls=recovered_pending_calls,
                    scheduling_enabled=scheduling_enabled,
                    pinned_profile=pinned_profile,
                )

            while not self._cancel_event.is_set():
                # ==================== PHASE 1: BoundaryCommit ====================
                self.phase = "BoundaryCommit"
                boundary = await self._boundary_commit(
                    turn_id=turn_id,
                    request_id=request_id,
                    pinned_profile=pinned_profile,
                )
                if boundary["action"] == "pause":
                    self.phase = "Paused"
                    return
                if boundary["action"] == "cancelled":
                    self.phase = "Idle"
                    return

                conv = boundary["conv"]
                if boundary.get("appended_messages"):
                    self._accepted_contract_output = None
                    self._pending_reply_candidate = None

                # [P2-1] & [P1-2]: Enter CompletionGate directly when `submit_turn_output` or plain `reply`
                # candidate is ready (including after config-only steer/interrupt preempted CompletionGate!).
                if self._accepted_contract_output is not None:
                    finished = await self._execute_completion_gate(
                        turn_id=turn_id,
                        request_id=request_id,
                        scheduling_enabled=scheduling_enabled,
                        candidate={"kind": "contract", "output": clone(self._accepted_contract_output["value"])},
                        pinned_profile=pinned_profile,
                    )
                    if finished:
                        return
                    continue

                if self._pending_reply_candidate is not None:
                    finished = await self._execute_completion_gate(
                        turn_id=turn_id,
                        request_id=request_id,
                        scheduling_enabled=scheduling_enabled,
                        candidate=clone(self._pending_reply_candidate),
                        pinned_profile=pinned_profile,
                    )
                    if finished:
                        return
                    continue

                profile = pinned_profile
                active_binding = conv["activeBinding"]
                limits = self.host.effective_limits(profile)

                # Enforce Tier 1 turn quotas BEFORE starting step!
                self.quota_tracker.check_before_step(limits, active_binding)

                model_key = active_binding.get("model", profile.models["default"])
                effort = active_binding["effort"] if "effort" in active_binding else profile.models.get("defaultEffort")
                max_out_opt = active_binding.get("maxOutputTokens")
                provider, model_entry, resolved_max_out = validate_model_for_profile(
                    profile,
                    pinned_core.providers,
                    model_key,
                    effort=effort,
                    max_output_tokens=max_out_opt,
                )
                budget = resolve_context_budget(profile, model_entry, resolved_max_out)

                def _build_step_payload() -> tuple[dict[str, Any], int, dict[str, Any], list[dict[str, Any]]]:
                    live_conv = self.host.get_conversation(self.cid) or conv
                    live_comp = load_compaction_view(self.host.records, self.cid)
                    has_compacted_span = bool(
                        isinstance(live_comp, dict)
                        and any(e.get("kind") == "compact" for e in live_comp.get("entries") or ())
                    )
                    step_surface = compose_turn_surface(pinned_core, self.host.surface)
                    step_assembled = assemble_conversation_tools(
                        profile=profile,
                        conv_record=live_conv,
                        surface=step_surface,
                        memory_overrides=self.host._memory_overrides,
                        session_overrides=load_session_overrides(self.host.records),
                        journal=self.host.journal,
                        has_compaction_view=has_compacted_span,
                        has_inbox_artifacts=has_delivered_inbox_artifacts(self.host.records, self.cid),
                        has_active_background_tasks=self.host.background_tasks.has_active_for_conversation(self.cid),
                    )
                    raw_msgs = load_conversation_messages(self.host.records, self.cid)
                    loaded_skills = load_active_skills(
                        profile,
                        active_binding.get("loadedSkills") or [],
                        skill_snapshot=self.host.skill_snapshot,
                    )
                    catalog_text = render_skill_catalog(profile)
                    sys_prompt = assemble_system_prompt(
                        profile=profile,
                        active_binding=active_binding,
                        active_tool_defs=step_assembled["tools"],
                        workspace_instructions=pinned_core.workspace_instructions,
                        loaded_skills=loaded_skills,
                        skill_catalog_text=catalog_text,
                        has_delegation=step_assembled["flags"]["has_delegation"],
                        can_spawn=step_assembled["flags"]["can_spawn"],
                        can_comm=step_assembled["flags"]["can_comm"],
                        has_submit_output=step_assembled["flags"]["has_submit_output"],
                        has_ask_user=step_assembled["flags"]["has_ask_user"],
                        has_task_board=step_assembled["flags"]["has_task_board"],
                        has_search_tools=step_assembled["flags"]["has_search_tools"],
                        scheduling_limit=step_assembled["flags"]["scheduling_limit"],
                    )
                    sched_msgs = (
                        build_scheduling_delivery_messages(
                            records=self.host.records,
                            conversation_id=self.cid,
                            turn_id=turn_id,
                        )
                        if scheduling_enabled
                        else []
                    )
                    wire_msgs = build_model_messages(
                        system_prompt=sys_prompt,
                        raw_messages=raw_msgs,
                        compaction_view=live_comp,
                        scheduling_messages=sched_msgs,
                        supports_image=model_supports_image(model_entry),
                        artifacts_dir=self.host.artifacts_dir,
                        target_model_key=model_key,
                    )
                    l7_notices = collect_layer7_notices(
                        records=self.host.records,
                        conversation_id=self.cid,
                        profile=profile,
                        raw_messages=raw_msgs,
                        active_compaction_view=live_comp,
                        announced_tool_pool=step_assembled["announced_tool_pool"],
                        has_search_tools=step_assembled["flags"]["has_search_tools"],
                    )
                    append_layer7_notices(wire_msgs, l7_notices)
                    wire_tools = step_assembled["wire_tools"]
                    step_payload = build_wire_payload(
                        model_entry=model_entry,
                        messages=wire_msgs,
                        tools=wire_tools if wire_tools else None,
                        max_output_tokens=resolved_max_out,
                        reasoning_effort=effort,
                    )
                    from ...llm.chat_completions import estimate_input_tokens
                    return step_payload, estimate_input_tokens(step_payload), step_assembled, l7_notices

                payload, est_tokens, assembled, layer7_notices = _build_step_payload()

                # ==================== PHASE 2: Compaction Watermarks ====================
                comp_cfg = (profile.context or {}).get("compaction")
                if isinstance(comp_cfg, dict):
                    if est_tokens >= budget["blockingTriggerTokens"]:
                        self.phase = "BlockingCompact"
                        was_already_running = self.host.compactor.is_running(self.cid)
                        await self.host.compactor.run_blocking(
                            self.host,
                            self.cid,
                            cancel_event=self._cancel_event,
                            interrupt_event=self._interrupt_event,
                        )
                        if self._cancel_event.is_set():
                            return
                        if self._interrupt_event.is_set():
                            # Re-enter BoundaryCommit immediately to absorb the interrupt!
                            continue
                        payload, est_tokens, assembled, layer7_notices = _build_step_payload()
                        # P1-6: If we joined an older background compaction and are STILL >= 0.95, run one fresh pass!
                        if was_already_running and est_tokens >= budget["blockingTriggerTokens"]:
                            await self.host.compactor.run_blocking(
                                self.host,
                                self.cid,
                                cancel_event=self._cancel_event,
                                interrupt_event=self._interrupt_event,
                            )
                            if self._cancel_event.is_set():
                                return
                            if self._interrupt_event.is_set():
                                continue
                            payload, est_tokens, assembled, layer7_notices = _build_step_payload()
                    elif est_tokens >= budget["softTriggerTokens"]:
                        self.host.compactor.trigger_background(self.host, self.cid)

                # ==================== PHASE 3: Sampling ====================
                self.phase = "Sampling"
                self.quota_tracker.steps += 1
                self.quota_tracker.model_calls += 1

                req_ref = new_ref()
                started_at = now()
                cred_ref = provider["auth"]["credentialRef"]
                secret = await self.host.resolve_credential_value(cred_ref)
                frozen_tool_fingerprints = dict(assembled["tool_fingerprints"])
                frozen_announced_pool = clone(assembled["announced_tool_pool"])

                def _commit_req_pending() -> None:
                    req_rec = build_request_record(
                        request_ref=req_ref,
                        purpose="turn",
                        owner={
                            "conversationId": self.cid,
                            "turnId": turn_id,
                            "requestId": request_id,
                        },
                        model_key=model_key,
                        provider_id=provider["id"],
                        payload=payload,
                        budget=budget,
                        created_at=started_at,
                        layer7_notices=layer7_notices,
                        announced_tool_pool=frozen_announced_pool,
                        tool_fingerprints=frozen_tool_fingerprints,
                    )
                    att_rec = {
                        "requestRef": req_ref,
                        "number": 1,
                        "status": "pending",
                        "conversationId": self.cid,
                        "turnId": turn_id,
                        "purpose": "turn",
                        "model": model_key,
                        "createdAt": started_at,
                    }
                    self.host.commit_accounting_changes([request_change(req_rec), attempt_change(att_rec)])

                await self.host.run_with_commit_lock(_commit_req_pending)

                def _on_delta(ev: dict[str, Any]) -> None:
                    if ev.get("type") == "delta":
                        self.host.emit_watch({
                            "type": "delta",
                            "conversationId": self.cid,
                            "turnId": turn_id,
                            "kind": ev.get("kind"),
                            "text": ev.get("text", ""),
                        })

                attempt_coro = run_model_attempt(
                    protocol=self.host.protocol,
                    provider=provider,
                    model_entry=model_entry,
                    payload=payload,
                    secret=secret,
                    stream_idle_timeout_ms=limits.get("streamIdleTimeoutMs"),
                    on_event=_on_delta,
                )
                self._active_model_task = asyncio.create_task(attempt_coro)
                try:
                    outcome = await self.quota_tracker.race_with_turn_duration(
                        self._active_model_task,
                        lambda: self.host.get_conversation(self.cid)["activeBinding"].get(
                            "turnDurationMs", limits.get("turnDurationMs")
                        ) if self.host.get_conversation(self.cid) else None,
                        self._cancel_event,
                    )
                except asyncio.CancelledError:
                    await self._record_attempt_terminal(req_ref, turn_id, model_key, started_at, "cancelled", "cancelled")
                    if self._cancel_event.is_set():
                        return
                    if self._interrupt_event.is_set():
                        # Interrupted mid-stream -> loop back to BoundaryCommit seamlessly!
                        continue
                    raise
                except ModelError as exc:
                    await self._record_attempt_terminal(req_ref, turn_id, model_key, started_at, "failed", exc.code)
                    await self._fail_turn(turn_id, request_id, exc.code, str(exc))
                    return
                finally:
                    self._active_model_task = None

                # If an interrupt landed right as sampling completed, discard unadopted response and re-enter BoundaryCommit,
                # while STILL persisting confirmed token usage on the attempt record (P1-11)!
                if self._interrupt_event.is_set() and not self._cancel_event.is_set():
                    await self._record_attempt_terminal(
                        req_ref,
                        turn_id,
                        model_key,
                        started_at,
                        "interrupted",
                        "interrupted",
                        usage=outcome.get("usage"),
                    )
                    continue

                # Persist succeeded request + attempt + assistant message (Commit 1).
                raw_tool_calls = outcome["toolCalls"]
                batch_entries: list[dict[str, Any]] = []
                for tc in raw_tool_calls:
                    cref = new_ref()
                    raw_args = tc.get("arguments", "")
                    if not isinstance(raw_args, str):
                        raw_args = json.dumps(raw_args, ensure_ascii=False, separators=(",", ":"))
                    oversized = is_oversized_raw_arguments(raw_args)
                    # P0-6: NEVER embed > 1 MiB raw arguments into JSONL call:<ref>!
                    persisted_raw = None if oversized else persist_raw_arguments(raw_args, self.host.artifacts_dir)
                    batch_entries.append({
                        "callRef": cref,
                        "callId": tc["id"],
                        "name": tc["name"],
                        "rawArguments": raw_args,
                        "persistedRawArguments": persisted_raw,
                        "isOversized": oversized,
                        "def": assembled["by_name"].get(tc["name"]),
                        # Frozen fingerprint from FrozenRequest.toolFingerprints (never recomputed after stream!)
                        "toolFingerprint": frozen_tool_fingerprints.get(tc["name"]),
                    })

                if batch_entries:
                    try:
                        self.quota_tracker.check_tool_budget(limits, len(batch_entries))
                    except ServiceError:
                        # P1-11: Persist completed attempt + usage BEFORE failing with turn-tool-limit!
                        def _commit_attempt_before_tool_limit() -> None:
                            stamp = now()
                            existing_req = self.host.records.get(f"request:{req_ref}")
                            req_val = dict(existing_req) if isinstance(existing_req, dict) else {}
                            req_val["result"] = {
                                "text": outcome["text"],
                                "blocks": outcome["blocks"],
                                "stop": outcome["stop"],
                            }
                            self.host.commit_accounting_changes([
                                request_change(req_val),
                                attempt_change({
                                    "requestRef": req_ref,
                                    "number": 1,
                                    "status": "succeeded",
                                    "responseRef": req_ref,
                                    "conversationId": self.cid,
                                    "turnId": turn_id,
                                    "purpose": "turn",
                                    "model": model_key,
                                    "text": outcome["text"],
                                    "blocks": outcome["blocks"],
                                    "stop": outcome["stop"],
                                    "usage": outcome["usage"],
                                    "createdAt": started_at,
                                    "finishedAt": stamp,
                                }),
                            ])

                        await self.host.run_with_commit_lock(_commit_attempt_before_tool_limit)
                        raise
                    self.quota_tracker.tool_calls += len(batch_entries)

                def _commit_assistant_step() -> None:
                    live_conv = self.host.get_conversation(self.cid)
                    if live_conv is None:
                        return
                    stamp = now()
                    existing_req = self.host.records.get(f"request:{req_ref}")
                    req_val = dict(existing_req) if isinstance(existing_req, dict) else {}
                    req_val["result"] = {
                        "text": outcome["text"],
                        "blocks": outcome["blocks"],
                        "stop": outcome["stop"],
                    }
                    msg_idx = live_conv["messageCount"]
                    msg_rec: dict[str, Any] = {
                        "index": msg_idx,
                        "role": "assistant",
                        "model": model_key,
                        "content": outcome["text"],
                        "blocks": outcome["blocks"],
                        "responseRef": req_ref,
                        "turnId": turn_id,
                        "requestId": request_id,
                        "createdAt": stamp,
                    }
                    if batch_entries:
                        msg_rec["toolCalls"] = [
                            {
                                "id": e["callId"],
                                "callRef": e["callRef"],
                                "name": e["name"],
                                "arguments": (
                                    json.dumps(
                                        {"_oversized": True, "bytes": len(e["rawArguments"].encode("utf-8"))},
                                        separators=(",", ":"),
                                    )
                                    if e["isOversized"]
                                    else (e["rawArguments"] if len(e["rawArguments"]) <= 4096 else e["rawArguments"][:4096])
                                ),
                            }
                            for e in batch_entries
                        ]
                    updated_conv = clone(live_conv)
                    updated_conv["messageCount"] = msg_idx + 1
                    updated_conv["updatedAt"] = stamp

                    changes: list[dict[str, Any]] = [
                        request_change(req_val),
                        attempt_change({
                            "requestRef": req_ref,
                            "number": 1,
                            "status": "succeeded",
                            "responseRef": req_ref,
                            "conversationId": self.cid,
                            "turnId": turn_id,
                            "purpose": "turn",
                            "model": model_key,
                            "text": outcome["text"],
                            "blocks": outcome["blocks"],
                            "stop": outcome["stop"],
                            "usage": outcome["usage"],
                            "createdAt": started_at,
                            "finishedAt": stamp,
                        }),
                        message_change(self.cid, msg_rec),
                        conversation_change(updated_conv),
                    ]
                    for e in batch_entries:
                        call_rec: dict[str, Any] = {
                            "callRef": e["callRef"],
                            "callId": e["callId"],
                            "conversationId": self.cid,
                            "name": e["name"],
                            "rawArguments": e["persistedRawArguments"],
                            **({"argumentsOversized": True} if e["isOversized"] else {}),
                            **({"toolFingerprint": e["toolFingerprint"]} if e.get("toolFingerprint") is not None else {}),
                            "prepared": None,
                            "status": "running",
                            "dispatchStarted": False,
                            "turnId": turn_id,
                            "requestId": request_id,
                            "createdAt": stamp,
                        }
                        if scheduling_enabled:
                            call_rec["schedule"] = {"batchRef": req_ref, "callId": e["callId"]}
                        changes.append(call_change(call_rec))
                    self.host.commit_changes(changes)

                await self.host.run_with_commit_lock(_commit_assistant_step)

                # ==================== PHASE 4..7: Tool Batch Execution ====================
                if batch_entries:
                    await self._execute_tool_batch(
                        turn_id=turn_id,
                        request_id=request_id,
                        response_ref=req_ref,
                        batch_entries=batch_entries,
                        scheduling_enabled=scheduling_enabled,
                        profile=profile,
                        pinned_core=pinned_core,
                    )
                    if self._cancel_event.is_set():
                        return

                    # If `submit_turn_output` was accepted, loop back through BoundaryCommit -> CompletionGate!
                    continue

                # ==================== PHASE 8: No Tool Calls -> CompletionGate ====================
                self._pending_reply_candidate = {
                    "kind": "reply",
                    "text": outcome["text"],
                    "model": model_key,
                    "responseRef": req_ref,
                }
                finished = await self._execute_completion_gate(
                    turn_id=turn_id,
                    request_id=request_id,
                    scheduling_enabled=scheduling_enabled,
                    candidate=clone(self._pending_reply_candidate),
                    pinned_profile=pinned_profile,
                )
                if finished:
                    return
                continue

        except ServiceError as exc:
            if not self._cancel_event.is_set():
                await self._fail_turn(turn_id, request_id, exc.code, str(exc))
        except asyncio.CancelledError:
            return
        except Exception as exc:
            if not self._cancel_event.is_set():
                await self._fail_turn(turn_id, request_id, "internal-error", str(exc))
        finally:
            self._pinned_core = None

    async def _boundary_commit(
        self,
        *,
        turn_id: str,
        request_id: str,
        pinned_profile: Any = None,
    ) -> dict[str, Any]:
        """Single-writer funnel: absorb stagedBackfills, inbox, steer, interrupt, and Tier 3 token check."""
        def _commit() -> dict[str, Any]:
            if self._cancel_event.is_set():
                return {"action": "cancelled"}
            conv = self.host.get_conversation(self.cid)
            if conv is None or conv["lifecycle"] == "closed":
                return {"action": "cancelled"}

            profile = pinned_profile if pinned_profile is not None else self.host.get_profile(conv["profileKey"])
            limits = self.host.effective_limits(profile)
            updated = clone(conv)
            changes: list[dict[str, Any]] = []
            cursor = updated["messageCount"]
            stamp = now()

            # 1. Claim queued inbox messages (and post_event deliveries) as paired synthetic exchanges
            self._inbox_wake_pending = False
            inbox_ch, inbox_ex = claim_inbox_changes_and_exchanges(self.host.records, self.cid)
            if inbox_ch:
                changes.extend(inbox_ch)
                for ex in inbox_ex:
                    a_msg, t_msg = materialize_synthetic_pair(
                        ex, start_index=cursor, turn_id=turn_id, request_id=request_id
                    )
                    changes.append(message_change(self.cid, a_msg))
                    changes.append(message_change(self.cid, t_msg))
                    cursor += 2

            # 2. Drain stagedBackfills (from sideband / conversation_ask)
            staged = list(updated.get("stagedBackfills") or [])
            if staged:
                for ex in staged:
                    a_msg, t_msg = materialize_synthetic_pair(
                        ex, start_index=cursor, turn_id=turn_id, request_id=request_id
                    )
                    changes.append(message_change(self.cid, a_msg))
                    changes.append(message_change(self.cid, t_msg))
                    cursor += 2
                updated["stagedBackfills"] = []

            # 2.5. P0-4 / P1-3: Durably materialize any undelivered late-settled scheduled tool results!
            sched_call_ch, sched_msgs, cursor = materialize_late_scheduling_results(
                self.host.records,
                conversation_id=self.cid,
                turn_id=turn_id,
                request_id=request_id,
                next_msg_index=cursor,
            )
            if sched_call_ch:
                changes.extend(sched_call_ch)
                for sm in sched_msgs:
                    changes.append(message_change(self.cid, sm))

            # 3. Drain active interrupt directives (takes precedence over steer!)
            should_pause_interrupt = False
            if self._interrupt_queue:
                pending_ints = list(self._interrupt_queue)
                self._interrupt_queue.clear()
                self._interrupt_event.clear()
                for item in pending_ints:
                    behaviors = item.get("behaviors") or []
                    if not behaviors:
                        should_pause_interrupt = True
                    else:
                        should_pause_interrupt = False
                        updated["activeBinding"] = _apply_binding_behaviors(updated["activeBinding"], behaviors)
                        for b in behaviors:
                            if b.get("type") == "message":
                                changes.append(
                                    message_change(
                                        self.cid,
                                        {
                                            "index": cursor,
                                            "role": "user",
                                            "content": b["content"],
                                            **({"parts": b["parts"]} if b.get("parts") else {}),
                                            "turnId": turn_id,
                                            "requestId": item["request_id"],
                                            "createdAt": stamp,
                                        },
                                    )
                                )
                                cursor += 1
                    # Mark durable pending-directive record as absorbed!
                    pd_key = f"conv:{self.cid}:pending-directive:{item['request_id']}"
                    pd = self.host.records.get(pd_key)
                    if isinstance(pd, dict) and pd.get("status") == "queued":
                        changes.append(pending_directive_change({**pd, "status": "absorbed", "absorbedAt": stamp}))

            # 4. Drain steer directives (NEVER drain followUpQueue mid-Turn! P0-6!)
            if self._steer_queue and not should_pause_interrupt:
                pending_steers = list(self._steer_queue)
                self._steer_queue.clear()
                for item in pending_steers:
                    behaviors = item.get("behaviors") or []
                    updated["activeBinding"] = _apply_binding_behaviors(updated["activeBinding"], behaviors)
                    for b in behaviors:
                        if b.get("type") == "message":
                            changes.append(
                                message_change(
                                    self.cid,
                                    {
                                        "index": cursor,
                                        "role": "user",
                                        "content": b["content"],
                                        **({"parts": b["parts"]} if b.get("parts") else {}),
                                        "turnId": turn_id,
                                        "requestId": item["request_id"],
                                        "createdAt": stamp,
                                    },
                                )
                            )
                            cursor += 1
                    pd_key = f"conv:{self.cid}:pending-directive:{item['request_id']}"
                    pd = self.host.records.get(pd_key)
                    if isinstance(pd, dict) and pd.get("status") == "queued":
                        changes.append(pending_directive_change({**pd, "status": "absorbed", "absorbedAt": stamp}))

            # 5. Check pause from empty interrupt([])
            if should_pause_interrupt:
                updated["messageCount"] = cursor
                updated["lifecycle"] = "paused"
                updated["pauseReason"] = "user_interrupt"
                updated.pop("pauseNote", None)
                updated["updatedAt"] = stamp
                changes.append(conversation_change(updated))
                self.host.commit_changes(changes)
                return {"action": "pause", "conv": updated}

            # 6. Check Tier 3 cumulative maxSessionTokens watermark -> Paused(quota_paused)
            max_sess_tok = limits.get("maxSessionTokens")
            if max_sess_tok is not None:
                usage_now = project_usage(self.host.records)["totals"]["tokens"]["total"]
                if usage_now >= max_sess_tok:
                    updated["messageCount"] = cursor
                    updated["lifecycle"] = "paused"
                    updated["pauseReason"] = "quota_paused"
                    updated.pop("pauseNote", None)
                    updated["updatedAt"] = stamp
                    changes.append(conversation_change(updated))
                    self.host.commit_changes(changes)
                    return {"action": "pause", "conv": updated}

            appended_messages = cursor > conv["messageCount"]
            cleared_pause = False
            if "pauseReason" in updated or "pauseNote" in updated:
                updated.pop("pauseReason", None)
                updated.pop("pauseNote", None)
                cleared_pause = True
            if changes or cleared_pause:
                updated["messageCount"] = cursor
                updated["updatedAt"] = stamp
                changes.append(conversation_change(updated))
                self.host.commit_changes(changes)

            return {"action": "continue", "conv": updated, "appended_messages": appended_messages}

        return await self.host.run_with_commit_lock(_commit)

    async def _execute_tool_batch(
        self,
        *,
        turn_id: str,
        request_id: str,
        response_ref: str,
        batch_entries: list[dict[str, Any]],
        scheduling_enabled: bool,
        profile: Any,
        pinned_core: HostSurfaceSnapshot | None = None,
    ) -> None:
        self.phase = "BatchAdmit"
        scheduling_turn = self._scheduling_turn
        assert scheduling_turn is not None
        batch_abort = asyncio.Event()
        self._batch_abort_event = batch_abort

        batch_terminal: dict[str, dict[str, Any]] = {}
        non_ack_refs: set[str] = set()
        all_call_futures: list[asyncio.Future[None]] = []
        scheduled_batch: list[ScheduledCall] = []
        serial_set = set((profile.tool_scheduling or {}).get("serialTools") or [])
        limits = self.host.effective_limits(profile)
        loop = asyncio.get_running_loop()

        def _write_call_terminal_locked(
            entry: dict[str, Any],
            *,
            status: str,
            content: str,
            is_error: bool,
            parts: list[dict[str, Any]] | None = None,
            prepared: Any = None,
            evidence: dict[str, Any] | None = None,
            continuation: dict[str, Any] | None = None,
            discovery: dict[str, Any] | None = None,
            error: dict[str, Any] | None = None,
            interaction_id: str | None = None,
            dispatch_started: bool | None = None,
        ) -> None:
            existing = self.host.records.get(f"call:{entry['callRef']}")
            existing_dict = dict(existing) if isinstance(existing, dict) else {}
            order = next_schedule_terminal_order(self.host.records, turn_id) if scheduling_enabled else None
            next_rec: dict[str, Any] = {
                "callRef": entry["callRef"],
                "callId": entry["callId"],
                "conversationId": self.cid,
                "name": entry["name"],
                "rawArguments": entry["persistedRawArguments"],
                "prepared": (
                    reference_prepared(prepared, self.host.artifacts_dir)
                    if prepared is not None
                    else existing_dict.get("prepared")
                ),
                "status": status,
                "dispatchStarted": (
                    dispatch_started
                    if dispatch_started is not None
                    else bool(existing_dict.get("dispatchStarted", False))
                ),
                "turnId": turn_id,
                "requestId": request_id,
                "receiptContent": content,
                "receiptIsError": is_error,
                "createdAt": existing_dict.get("createdAt", now()),
                "finishedAt": now(),
            }
            eff_fp = existing_dict.get("toolFingerprint") or entry.get("toolFingerprint")
            if eff_fp is not None:
                next_rec["toolFingerprint"] = eff_fp
            if parts:
                next_rec["receiptParts"] = parts
            if existing_dict.get("argumentsOversized") or entry.get("isOversized"):
                next_rec["argumentsOversized"] = True
            if evidence is not None:
                next_rec["evidence"] = evidence
            if continuation is not None:
                next_rec["continuation"] = continuation
            if discovery is not None:
                next_rec["discovery"] = discovery
            if error is not None:
                next_rec["error"] = error
            eff_inter = interaction_id if interaction_id is not None else existing_dict.get("interactionId")
            if eff_inter is not None:
                next_rec["interactionId"] = eff_inter
            if scheduling_enabled:
                prev_sched = dict(existing_dict.get("schedule") or {"batchRef": response_ref, "callId": entry["callId"]})
                prev_sched["content"] = content
                if parts:
                    prev_sched["parts"] = parts
                if order is not None:
                    prev_sched["terminalOrder"] = order
                next_rec["schedule"] = prev_sched
            self.host.commit_changes([call_change(next_rec)])

        async def commit_call_terminal(
            entry: dict[str, Any],
            *,
            status: str,
            content: str,
            is_error: bool,
            parts: list[dict[str, Any]] | None = None,
            prepared: Any = None,
            evidence: dict[str, Any] | None = None,
            continuation: dict[str, Any] | None = None,
            discovery: dict[str, Any] | None = None,
            error: dict[str, Any] | None = None,
            interaction_id: str | None = None,
            dispatch_started: bool | None = None,
        ) -> None:
            await self.host.run_with_commit_lock(
                lambda: _write_call_terminal_locked(
                    entry,
                    status=status,
                    content=content,
                    is_error=is_error,
                    parts=parts,
                    prepared=prepared,
                    evidence=evidence,
                    continuation=continuation,
                    discovery=discovery,
                    error=error,
                    interaction_id=interaction_id,
                    dispatch_started=dispatch_started,
                )
            )
            batch_terminal[entry["callRef"]] = {
                "content": content,
                "isError": is_error,
                **({"parts": parts} if parts else {}),
            }
            scheduling_turn.notify()

        def fail_immediately(entry: dict[str, Any], code: str, message: str) -> None:
            fut: asyncio.Future[None] = loop.create_future()
            all_call_futures.append(fut)

            async def _run() -> None:
                try:
                    await commit_call_terminal(
                        entry,
                        status="failed",
                        content=error_content(code, message),
                        is_error=True,
                        error={"code": code, "message": message},
                        dispatch_started=False,
                    )
                finally:
                    if not fut.done():
                        fut.set_result(None)

            asyncio.create_task(_run())

        # P1-R4-1: Unified cancelQueued factory for EVERY scheduled branch (domain AND non-domain)!
        def make_cancel_queued(
            entry: dict[str, Any],
            prepared: Any,
            fut: asyncio.Future[None],
            cleanup: Callable[[], None] | None = None,
        ) -> Callable[[], None]:
            def _cancel() -> None:
                if cleanup is not None:
                    cleanup()

                async def _settle() -> None:
                    try:
                        await commit_call_terminal(
                            entry,
                            status="not-executed",
                            content=error_content("cancelled", "Queued tool call was cancelled."),
                            is_error=True,
                            error={"code": "cancelled"},
                            prepared=prepared,
                            dispatch_started=False,
                        )
                    finally:
                        non_ack_refs.discard(entry["callRef"])
                        if not fut.done():
                            fut.set_result(None)

                asyncio.create_task(_settle())

            return _cancel

        try:
            # Lane 5 exclusivity check: `submit_turn_output` MUST be called alone in its own batch!
            has_submit = any(e["name"] == SUBMIT_TURN_OUTPUT_NAME for e in batch_entries)
            if has_submit and len(batch_entries) > 1:
                for entry in batch_entries:
                    fail_immediately(
                        entry,
                        "invalid-tool-batch",
                        "submit_turn_output must be called alone in its own tool batch without sibling tool calls.",
                    )
                await asyncio.gather(*all_call_futures)
                await self._commit_batch_receipts(turn_id, request_id, batch_entries, batch_terminal, scheduling_enabled)
                return

            # Build ScheduledCall for every tool call in the batch.
            for entry in batch_entries:
                if entry["isOversized"]:
                    fail_immediately(entry, "tool-arguments-too-large", "Tool arguments exceed the 1 MiB byte bound.")
                    continue
                tdef = entry["def"]
                if tdef is None:
                    fail_immediately(entry, "unknown-tool", f"Tool '{entry['name']}' is not available on this conversation.")
                    continue

                # 1. Lane 5 (`submit_turn_output`)
                if tdef.system == "submit-output":
                    non_ack_refs.add(entry["callRef"])
                    fut = loop.create_future()
                    all_call_futures.append(fut)

                    async def _start_submit(
                        call_cancel: asyncio.Event,
                        _e: dict[str, Any] = entry,
                        _fut: asyncio.Future[None] = fut,
                    ) -> None:
                        try:
                            if call_cancel.is_set() or batch_abort.is_set():
                                if not self._cancel_event.is_set():
                                    await commit_call_terminal(
                                        _e,
                                        status="not-executed",
                                        content=error_content("cancelled", "Tool call cancelled before execution started."),
                                        is_error=True,
                                        error={"code": "cancelled"},
                                        dispatch_started=False,
                                    )
                                return
                            # P0-4: If earlier scheduled tools settled while submit_turn_output waited, let the model review them!
                            if scheduling_enabled and collect_undelivered_late_settled(
                                self.host.records, conversation_id=self.cid, turn_id=turn_id
                            ):
                                await commit_call_terminal(
                                    _e,
                                    status="failed",
                                    content=error_content(
                                        "pending-tool-results",
                                        "Earlier scheduled tool calls have now settled; review their results before submitting final output.",
                                    ),
                                    is_error=True,
                                    error={"code": "pending-tool-results"},
                                    dispatch_started=True,
                                )
                                return
                            policy = profile.completion
                            conv = self.host.get_conversation(self.cid)
                            ev = await evaluate_turn_output(
                                policy=policy,
                                raw_arguments=_e["rawArguments"],
                                ctx=CallbackContext({
                                    "sessionId": self.host.session_id,
                                    "session_id": self.host.session_id,
                                    "conversationId": self.cid,
                                    "conversation_id": self.cid,
                                    "parentConversationId": conv.get("parentId") if conv else None,
                                    "parent_conversation_id": conv.get("parentId") if conv else None,
                                    "depth": conv.get("depth", 0) if conv else 0,
                                    "profileKey": conv.get("profileKey", "") if conv else "",
                                    "profile_key": conv.get("profileKey", "") if conv else "",
                                    "turnId": turn_id,
                                    "turn_id": turn_id,
                                    "callRef": _e["callRef"],
                                    "call_ref": _e["callRef"],
                                    **_conv_meta_pair(conv),
                                }),
                                timeout_ms=limits.get("toolExecutionTimeoutMs"),
                            )
                            if ev["accepted"]:
                                self._accepted_contract_output = {"hasOutput": True, "value": ev["output"]}
                                await commit_call_terminal(
                                    _e,
                                    status="succeeded",
                                    content=ev["receiptContent"],
                                    is_error=False,
                                    evidence={"value": ev["output"]},
                                    dispatch_started=True,
                                )
                            else:
                                await commit_call_terminal(
                                    _e,
                                    status="failed",
                                    content=ev["receiptContent"],
                                    is_error=True,
                                    error={"code": ev["code"], "message": ev["feedback"]},
                                    dispatch_started=True,
                                )
                        except asyncio.CancelledError:
                            if not self._cancel_event.is_set():
                                await commit_call_terminal(
                                    _e,
                                    status="failed",
                                    content=error_content("cancelled", "submit_turn_output cancelled."),
                                    is_error=True,
                                    error={"code": "cancelled"},
                                    dispatch_started=True,
                                )
                        finally:
                            non_ack_refs.discard(_e["callRef"])
                            if not _fut.done():
                                _fut.set_result(None)

                    scheduled_batch.append(
                        ScheduledCall(
                            call_ref=entry["callRef"],
                            mode="serial",
                            start=_start_submit,
                            cancel_queued=make_cancel_queued(entry, None, fut),
                        )
                    )
                    continue

                # Parse JSON arguments for all other tools.
                try:
                    raw_parsed = json.loads(entry["rawArguments"])
                except (ValueError, TypeError):
                    fail_immediately(entry, "invalid-arguments", "Tool arguments must be valid JSON.")
                    continue

                # 2. Lane 2 (`ask_user`)
                if tdef.system == "ask-user" or entry["name"] == ASK_USER_TOOL_NAME:
                    conv = self.host.get_conversation(self.cid)
                    if not conv or conv["activeBinding"].get("allowAskUser") is not True:
                        fail_immediately(entry, "ask-user-not-allowed", "ask_user is disabled on this conversation.")
                        continue
                    try:
                        ask_args = parse_ask_user_arguments(raw_parsed)
                    except ServiceError:
                        fail_immediately(entry, "invalid-arguments", "Invalid ask_user arguments.")
                        continue
                    non_ack_refs.add(entry["callRef"])
                    fut = loop.create_future()
                    all_call_futures.append(fut)

                    async def _start_ask(
                        call_cancel: asyncio.Event,
                        _e: dict[str, Any] = entry,
                        _args: dict[str, Any] = ask_args,
                        _fut: asyncio.Future[None] = fut,
                    ) -> None:
                        rel_wait = scheduling_turn.begin_wait()
                        exit_susp = self._enter_suspend_phase()
                        exit_hitl = self.quota_tracker.enter_hitl_wait()
                        created_inter_id: str | None = None
                        try:
                            if call_cancel.is_set() or batch_abort.is_set():
                                if not self._cancel_event.is_set():
                                    await commit_call_terminal(
                                        _e,
                                        status="not-executed",
                                        content=error_content("cancelled", "ask_user cancelled before start."),
                                        is_error=True,
                                        error={"code": "cancelled"},
                                        prepared=_args,
                                        dispatch_started=False,
                                    )
                                return
                            cfg = profile.human_interaction or {}
                            timeout_ms = _args.get("timeoutMs", cfg.get("askTimeoutMs", DEFAULT_ASK_TIMEOUT_MS))
                            timeout_behavior = cfg.get("onAskTimeout", "return_timeout_notice")
                            payload_obj: dict[str, Any] = {"question": _args["question"]}
                            for k in ("options", "multiSelect", "responseSchema"):
                                if k in _args:
                                    payload_obj[k] = _args[k]

                            # Atomic single-batch commit of BOTH interaction:<id> AND call:<ref>.interactionId BEFORE notify!
                            inter_rec, settled_fut = await self.host.interactions.create_pending(
                                conversation_id=self.cid,
                                turn_id=turn_id,
                                call_ref=_e["callRef"],
                                kind="ask_user",
                                payload=payload_obj,
                                timeout_ms=timeout_ms,
                                timeout_behavior=timeout_behavior,
                                build_extra_changes=lambda iid: [
                                    call_change({
                                        "callRef": _e["callRef"],
                                        "callId": _e["callId"],
                                        "conversationId": self.cid,
                                        "name": _e["name"],
                                        "rawArguments": _e["persistedRawArguments"],
                                        "prepared": reference_prepared(_args, self.host.artifacts_dir),
                                        "status": "running",
                                        "dispatchStarted": True,
                                        "interactionId": iid,
                                        "turnId": turn_id,
                                        "requestId": request_id,
                                        **({"schedule": {"batchRef": response_ref, "callId": _e["callId"]}} if scheduling_enabled else {}),
                                    })
                                ],
                            )
                            created_inter_id = inter_rec["interactionId"]
                            outcome = await _await_interaction_or_abort(settled_fut, call_cancel, batch_abort, self._cancel_event)
                            if outcome is None or outcome["status"] == "cancelled":
                                if not self._cancel_event.is_set():
                                    await commit_call_terminal(
                                        _e,
                                        status="failed",
                                        content=error_content("cancelled", "ask_user interaction was cancelled."),
                                        is_error=True,
                                        error={"code": "cancelled"},
                                        interaction_id=created_inter_id,
                                        prepared=_args,
                                        dispatch_started=True,
                                    )
                                return
                            if outcome["status"] == "expired":
                                rc = ask_user_fail_timeout_receipt() if timeout_behavior == "fail_tool" else ask_user_timeout_receipt()
                                await commit_call_terminal(
                                    _e,
                                    status="failed" if rc["isError"] else "succeeded",
                                    content=rc["content"],
                                    is_error=rc["isError"],
                                    error={"code": "ask-user-timed-out"} if rc["isError"] else None,
                                    evidence=None if rc["isError"] else {"value": rc["value"]},
                                    interaction_id=created_inter_id,
                                    prepared=_args,
                                    dispatch_started=True,
                                )
                                return
                            res_payload = {
                                "status": "answered",
                                "interactionId": created_inter_id,
                                **(outcome.get("resolution") or {}),
                            }
                            await commit_call_terminal(
                                _e,
                                status="succeeded",
                                content=json.dumps(res_payload, ensure_ascii=False, separators=(",", ":")),
                                is_error=False,
                                evidence={"value": res_payload},
                                interaction_id=created_inter_id,
                                prepared=_args,
                                dispatch_started=True,
                            )
                        except asyncio.CancelledError:
                            # P0-2: Cancelled by interrupt(cancel_running_tools=True) -> settle call:<ref> terminal cleanly!
                            if not self._cancel_event.is_set():
                                await commit_call_terminal(
                                    _e,
                                    status="failed",
                                    content=error_content("cancelled", "ask_user interaction was cancelled."),
                                    is_error=True,
                                    error={"code": "cancelled"},
                                    interaction_id=created_inter_id,
                                    prepared=_args,
                                    dispatch_started=created_inter_id is not None,
                                )
                        finally:
                            non_ack_refs.discard(_e["callRef"])
                            exit_hitl()
                            exit_susp()
                            rel_wait()
                            if not _fut.done():
                                _fut.set_result(None)

                    scheduled_batch.append(
                        ScheduledCall(
                            call_ref=entry["callRef"],
                            mode="suspend",
                            start=_start_ask,
                            cancel_queued=make_cancel_queued(entry, ask_args, fut),
                        )
                    )
                    continue

                # 3. Cross-conversation collaboration tools (`observe`, `spawn`, `send`, `cancel`, `ask`)
                if tdef.system == "conversation":
                    if entry["name"] == "conversation_observe":
                        try:
                            obs_args = parse_observe_arguments(raw_parsed)
                        except ServiceError:
                            fail_immediately(entry, "invalid-arguments", "Invalid conversation_observe arguments.")
                            continue
                        if not obs_args.get("wait"):
                            non_ack_refs.add(entry["callRef"])
                            fut = loop.create_future()
                            all_call_futures.append(fut)

                            async def _start_obs_now(
                                call_cancel: asyncio.Event,
                                _e: dict[str, Any] = entry,
                                _oa: dict[str, Any] = obs_args,
                                _fut: asyncio.Future[None] = fut,
                            ) -> None:
                                try:
                                    res = await run_conversation_observe(
                                        _oa,
                                        caller_id=self.cid,
                                        cancel_event=call_cancel,
                                        resolve_target_ids=lambda req: self.host.resolve_observe_targets(self.cid, req),
                                        snapshot_item=lambda i: self.host.snapshot_observe_item(i, caller_id=self.cid),
                                        has_queued_inbox=lambda i: any(
                                            m.get("wake", "always") != "never"
                                            for m in load_queued_inbox(self.host.records, i)
                                        ),
                                        has_interruptive_boundary=self.has_interruptive_boundary,
                                        subscribe_events=self.host.subscribe_state_events,
                                    )
                                    await commit_call_terminal(
                                        _e,
                                        status="succeeded",
                                        content=json.dumps(res, ensure_ascii=False, separators=(",", ":")),
                                        is_error=False,
                                        evidence={"value": res},
                                        prepared=_oa,
                                        dispatch_started=True,
                                    )
                                except asyncio.CancelledError:
                                    if not self._cancel_event.is_set():
                                        await commit_call_terminal(
                                            _e,
                                            status="failed",
                                            content=error_content("cancelled", "conversation_observe cancelled."),
                                            is_error=True,
                                            error={"code": "cancelled"},
                                            prepared=_oa,
                                            dispatch_started=True,
                                        )
                                except Exception as exc:
                                    code = exc.code if isinstance(exc, ServiceError) else "tool-error"
                                    await commit_call_terminal(
                                        _e,
                                        status="failed",
                                        content=error_content(code, str(exc)),
                                        is_error=True,
                                        error={"code": code, "message": str(exc)},
                                        prepared=_oa,
                                        dispatch_started=True,
                                    )
                                finally:
                                    non_ack_refs.discard(_e["callRef"])
                                    if not _fut.done():
                                        _fut.set_result(None)

                            scheduled_batch.append(
                                ScheduledCall(
                                    call_ref=entry["callRef"],
                                    mode="control",
                                    start=_start_obs_now,
                                    cancel_queued=make_cancel_queued(entry, obs_args, fut),
                                )
                            )
                            continue

                        # Lane 2 (`SuspendWait`): synchronous WaitGraph check at BatchAdmit!
                        try:
                            target_ids = self.host.resolve_observe_targets(self.cid, obs_args.get("conversationIds"))
                            for tid in target_ids:
                                if self.host.snapshot_observe_item(tid) is None:
                                    raise ServiceError("conversation-not-found", 404, {"conversationId": tid})
                        except ServiceError as exc:
                            fail_immediately(entry, exc.code, "Unknown target conversation for observe.")
                            continue

                        pre_release: Callable[[], None] | None = None
                        try:
                            if target_ids:
                                pre_release = self.host.wait_graph.try_acquire_wait_edge(self.cid, target_ids)
                        except ServiceError as exc:
                            fail_immediately(entry, exc.code, "Cyclic cross-conversation wait detected (deadlock-detected).")
                            continue

                        non_ack_refs.add(entry["callRef"])
                        fut = loop.create_future()
                        all_call_futures.append(fut)

                        async def _start_obs_wait(
                            call_cancel: asyncio.Event,
                            _e: dict[str, Any] = entry,
                            _oa: dict[str, Any] = obs_args,
                            _tids: list[str] = target_ids,
                            _rel: Callable[[], None] | None = pre_release,
                            _fut: asyncio.Future[None] = fut,
                        ) -> None:
                            rel_wait = scheduling_turn.begin_wait()
                            exit_susp = self._enter_suspend_phase()
                            unsub_b = self.on_boundary(lambda: self.host.notify_state_change())
                            try:
                                res = await run_conversation_observe(
                                    _oa,
                                    caller_id=self.cid,
                                    cancel_event=call_cancel,
                                    resolve_target_ids=lambda _r: _tids,
                                    snapshot_item=lambda i: self.host.snapshot_observe_item(i, caller_id=self.cid),
                                    has_queued_inbox=lambda i: any(
                                        m.get("wake", "always") != "never"
                                        for m in load_queued_inbox(self.host.records, i)
                                    ),
                                    has_interruptive_boundary=self.has_interruptive_boundary,
                                    subscribe_events=self.host.subscribe_state_events,
                                    pre_acquired_release=_rel,
                                )
                                await commit_call_terminal(
                                    _e,
                                    status="succeeded",
                                    content=json.dumps(res, ensure_ascii=False, separators=(",", ":")),
                                    is_error=False,
                                    evidence={"value": res},
                                    prepared=_oa,
                                    dispatch_started=True,
                                )
                            except asyncio.CancelledError:
                                if _rel is not None:
                                    _rel()
                                if not self._cancel_event.is_set():
                                    await commit_call_terminal(
                                        _e,
                                        status="failed",
                                        content=error_content("cancelled", "conversation_observe wait cancelled."),
                                        is_error=True,
                                        error={"code": "cancelled"},
                                        prepared=_oa,
                                        dispatch_started=True,
                                    )
                            except Exception as exc:
                                if _rel is not None:
                                    _rel()
                                code = exc.code if isinstance(exc, ServiceError) else "tool-error"
                                await commit_call_terminal(
                                    _e,
                                    status="failed",
                                    content=error_content(code, str(exc)),
                                    is_error=True,
                                    error={"code": code, "message": str(exc)},
                                    prepared=_oa,
                                    dispatch_started=True,
                                )
                            finally:
                                non_ack_refs.discard(_e["callRef"])
                                unsub_b()
                                exit_susp()
                                rel_wait()
                                if not _fut.done():
                                    _fut.set_result(None)

                        scheduled_batch.append(
                            ScheduledCall(
                                call_ref=entry["callRef"],
                                mode="suspend",
                                start=_start_obs_wait,
                                cancel_queued=make_cancel_queued(entry, obs_args, fut, cleanup=pre_release),
                            )
                        )
                        continue

                    # spawn / send / cancel (Lane 1 control) & ask (Lane 3 parallel + WaitGraph!)
                    is_ask = entry["name"] == "conversation_ask"
                    pre_ask_rel: Callable[[], None] | None = None
                    parsed_ask: dict[str, Any] | None = None
                    if is_ask:
                        try:
                            parsed_ask = parse_ask_arguments(raw_parsed)
                        except ServiceError:
                            fail_immediately(entry, "invalid-arguments", "Invalid conversation_ask arguments.")
                            continue
                        if parsed_ask["targetId"] == self.cid:
                            fail_immediately(entry, "self-target-forbidden", "A conversation cannot ask itself.")
                            continue
                        try:
                            pre_ask_rel = self.host.wait_graph.try_acquire_wait_edge(self.cid, [parsed_ask["targetId"]])
                        except ServiceError as exc:
                            fail_immediately(entry, exc.code, "Cyclic cross-conversation ask/wait detected (deadlock-detected).")
                            continue
                    if not is_ask:
                        non_ack_refs.add(entry["callRef"])
                    fut = loop.create_future()
                    all_call_futures.append(fut)

                    async def _start_conv_tool(
                        call_cancel: asyncio.Event,
                        _e: dict[str, Any] = entry,
                        _rp: Any = raw_parsed,
                        _pask: dict[str, Any] | None = parsed_ask,
                        _ask_rel: Callable[[], None] | None = pre_ask_rel,
                        _fut: asyncio.Future[None] = fut,
                    ) -> None:
                        try:
                            if call_cancel.is_set() or batch_abort.is_set():
                                await commit_call_terminal(
                                    _e,
                                    status="not-executed",
                                    content=error_content("cancelled", "Cancelled before execution."),
                                    is_error=True,
                                    error={"code": "cancelled"},
                                    prepared=_rp,
                                    dispatch_started=False,
                                )
                                return
                            if _e["name"] == "conversation_spawn":
                                parsed = parse_spawn_arguments(_rp)
                                val = await run_conversation_spawn(
                                    parsed,
                                    spawn_child=lambda a: self.host.spawn_child(
                                        self.cid, turn_id, _e["callRef"], a, call_cancel=call_cancel
                                    ),
                                )
                            elif _e["name"] == "conversation_send":
                                parsed = parse_send_arguments(_rp)
                                val = await self.host.run_with_commit_lock(
                                    lambda: run_conversation_send_locked(
                                        parsed,
                                        caller_id=self.cid,
                                        call_ref=_e["callRef"],
                                        records=self.host.records,
                                        get_conversation=self.host.get_conversation,
                                        commit_changes=self.host.commit_changes,
                                        wake_target=self.host.wake_peer,
                                    )
                                )
                                # P1-7: Always notify state listeners so suspended observe(wait=True) wakes even with autoWake=False!
                                self.host.notify_state_change()
                            elif _e["name"] == "conversation_cancel":
                                parsed = parse_cancel_arguments(_rp)
                                val = await run_conversation_cancel(
                                    parsed,
                                    caller_id=self.cid,
                                    has_conversation=lambda i: self.host.get_conversation(i) is not None,
                                    is_descendant=self.host.is_descendant,
                                    cancel_subtree=self.host.cancel_subtree,
                                )
                            else:
                                assert _pask is not None
                                val = await run_conversation_ask(
                                    _pask,
                                    caller_id=self.cid,
                                    get_conversation=self.host.get_conversation,
                                    run_peer_sideband=self.host.run_peer_sideband,
                                )
                            await commit_call_terminal(
                                _e,
                                status="succeeded",
                                content=json.dumps(val, ensure_ascii=False, separators=(",", ":")),
                                is_error=False,
                                evidence={"value": val},
                                prepared=_rp,
                                dispatch_started=True,
                            )
                        except asyncio.CancelledError:
                            if not self._cancel_event.is_set():
                                await commit_call_terminal(
                                    _e,
                                    status="failed",
                                    content=error_content("cancelled", f"{_e['name']} cancelled."),
                                    is_error=True,
                                    error={"code": "cancelled"},
                                    prepared=_rp,
                                    dispatch_started=True,
                                )
                        except Exception as exc:
                            code = exc.code if isinstance(exc, ServiceError) else "tool-error"
                            await commit_call_terminal(
                                _e,
                                status="failed",
                                content=error_content(code, str(exc)),
                                is_error=True,
                                error={"code": code, "message": str(exc)},
                                prepared=_rp,
                                dispatch_started=True,
                            )
                        finally:
                            non_ack_refs.discard(_e["callRef"])
                            if _ask_rel is not None:
                                _ask_rel()
                            if not _fut.done():
                                _fut.set_result(None)

                    scheduled_batch.append(
                        ScheduledCall(
                            call_ref=entry["callRef"],
                            mode="parallel" if is_ask else "control",
                            start=_start_conv_tool,
                            cancel_queued=make_cancel_queued(entry, raw_parsed, fut, cleanup=pre_ask_rel),
                        )
                    )
                    continue

                # 4. Other built-ins (`read_artifact`, `recall_context` -> serial; `background_task(wait)` -> suspend; rest -> control)
                if tdef.system is not None:
                    is_bg_wait = (
                        tdef.system == "background-task"
                        and isinstance(raw_parsed, dict)
                        and raw_parsed.get("action") == "wait"
                    )
                    is_serial_builtin = tdef.system in ("read-artifact", "recall")
                    non_ack_refs.add(entry["callRef"])
                    fut = loop.create_future()
                    all_call_futures.append(fut)

                    async def _start_builtin(
                        call_cancel: asyncio.Event,
                        _e: dict[str, Any] = entry,
                        _sys: str = tdef.system,
                        _rp: Any = raw_parsed,
                        _is_bw: bool = is_bg_wait,
                        _fut: asyncio.Future[None] = fut,
                    ) -> None:
                        rel_w = scheduling_turn.begin_wait() if _is_bw else None
                        exit_s = self._enter_suspend_phase() if _is_bw else None
                        try:
                            if call_cancel.is_set() or batch_abort.is_set():
                                await commit_call_terminal(
                                    _e,
                                    status="not-executed",
                                    content=error_content("cancelled", "Cancelled before execution."),
                                    is_error=True,
                                    error={"code": "cancelled"},
                                    prepared=_rp,
                                    dispatch_started=False,
                                )
                                return
                            out_content, out_ev, out_disc = await self._execute_builtin(
                                _sys,
                                _rp,
                                profile,
                                pinned_core=pinned_core,
                            )
                            await commit_call_terminal(
                                _e,
                                status="succeeded",
                                content=out_content,
                                is_error=False,
                                evidence=out_ev,
                                discovery=out_disc,
                                prepared=_rp,
                                dispatch_started=True,
                            )
                        except asyncio.CancelledError:
                            if not self._cancel_event.is_set():
                                await commit_call_terminal(
                                    _e,
                                    status="failed",
                                    content=error_content("cancelled", f"{_e['name']} cancelled."),
                                    is_error=True,
                                    error={"code": "cancelled"},
                                    prepared=_rp,
                                    dispatch_started=True,
                                )
                        except Exception as exc:
                            code = exc.code if isinstance(exc, ServiceError) else "tool-error"
                            await commit_call_terminal(
                                _e,
                                status="failed",
                                content=error_content(code, str(exc)),
                                is_error=True,
                                error={"code": code, "message": str(exc)},
                                prepared=_rp,
                                dispatch_started=True,
                            )
                        finally:
                            non_ack_refs.discard(_e["callRef"])
                            if exit_s is not None:
                                exit_s()
                            if rel_w is not None:
                                rel_w()
                            if not _fut.done():
                                _fut.set_result(None)

                    scheduled_batch.append(
                        ScheduledCall(
                            call_ref=entry["callRef"],
                            mode="suspend" if is_bg_wait else ("serial" if is_serial_builtin else "control"),
                            start=_start_builtin,
                            cancel_queued=make_cancel_queued(entry, raw_parsed, fut),
                        )
                    )
                    continue

                # 5. Domain tools (Lane 3 parallel or Lane 4 serial + ApprovalGate + Background + Tier 2 watchdog)
                violation = argument_violation(tdef.parameters, raw_parsed, "arguments", "$")
                if violation is not None:
                    fail_immediately(entry, "invalid-arguments", f"{violation['field']}: {violation['message']}")
                    continue
                prepared_args = raw_parsed
                if tdef.parse is not None:
                    try:
                        prepared_args = tdef.parse(clone(raw_parsed))
                    except Exception as exc:
                        fail_immediately(entry, "invalid-arguments", str(exc) or "Argument parse failed.")
                        continue

                mode = "serial" if tdef.name in serial_set else "parallel"
                eff_policy = tdef.approval_policy
                if eff_policy is None and isinstance(profile.human_interaction, dict):
                    eff_policy = profile.human_interaction.get("approvalPolicy")
                if eff_policy is not None and eff_policy != "never":
                    # P1-11: Hold out of premature queued ACK while approval policy is evaluated / awaiting reply!
                    non_ack_refs.add(entry["callRef"])
                if mode == "serial":
                    non_ack_refs.add(entry["callRef"])

                fut = loop.create_future()
                all_call_futures.append(fut)
                persisted_prepared = reference_prepared(prepared_args, self.host.artifacts_dir)

                async def _run_domain_body(
                    call_cancel: asyncio.Event,
                    _e: dict[str, Any] = entry,
                    _def: Any = tdef,
                    _pargs: Any = prepared_args,
                    _pprep: Any = persisted_prepared,
                ) -> None:
                    # P1-R3-2: Never dispatch or mark dispatchStarted=True if already cancelled before start!
                    if call_cancel.is_set() or batch_abort.is_set() or self._cancel_event.is_set():
                        await commit_call_terminal(
                            _e,
                            status="not-executed",
                            content=error_content("cancelled", "Tool call cancelled before execution started."),
                            is_error=True,
                            error={"code": "cancelled"},
                            prepared=_pargs,
                            dispatch_started=False,
                        )
                        return

                    # Point 2 Atomic Pre-Dispatch Re-Check + dispatchStarted=True + lease inside ONE commit_lock!
                    def _recheck_and_mark_dispatched() -> tuple[Any | None, Callable[[], None] | None, str | None, str | None]:
                        live_c = self.host.get_conversation(self.cid)
                        if live_c is None:
                            bcode, bmsg = "tool-disabled", f"Tool '{_e['name']}' is no longer available."
                            _write_call_terminal_locked(
                                _e,
                                status="not-executed",
                                content=error_content(bcode, bmsg),
                                is_error=True,
                                error={"code": bcode, "message": bmsg},
                                prepared=_pargs,
                                dispatch_started=False,
                            )
                            return None, None, bcode, bmsg
                        recheck_surface = (
                            compose_turn_surface(pinned_core, self.host.surface)
                            if pinned_core is not None
                            else self.host.surface
                        )
                        live_def, bcode, bmsg = recheck_domain_tool_dispatch(
                            surface=recheck_surface,
                            conv_record=live_c,
                            memory_overrides=self.host._memory_overrides,
                            session_overrides=load_session_overrides(self.host.records),
                            tool_name=_e["name"],
                            expected_fingerprint=_e.get("toolFingerprint"),
                        )
                        if live_def is None:
                            assert bcode is not None
                            msg = bmsg or f"Tool '{_e['name']}' blocked before dispatch."
                            _write_call_terminal_locked(
                                _e,
                                status="not-executed",
                                content=error_content(bcode, msg),
                                is_error=True,
                                error={"code": bcode, "message": msg},
                                prepared=_pargs,
                                dispatch_started=False,
                            )
                            return None, None, bcode, msg
                        existing = self.host.records.get(f"call:{_e['callRef']}")
                        base = dict(existing) if isinstance(existing, dict) else {
                            "callRef": _e["callRef"],
                            "conversationId": self.cid,
                            "name": _e["name"],
                            "rawArguments": _e["persistedRawArguments"],
                            "status": "running",
                            "turnId": turn_id,
                            "requestId": request_id,
                        }
                        if _e.get("toolFingerprint") is not None:
                            base["toolFingerprint"] = _e["toolFingerprint"]
                        base["prepared"] = _pprep
                        base["dispatchStarted"] = True
                        self.host.commit_changes([call_change(base)])
                        lease_rel = self.host.acquire_tool_lease(live_def)
                        return live_def, lease_rel, None, None

                    live_def, tool_lease, block_code, block_msg = await self.host.run_with_commit_lock(
                        _recheck_and_mark_dispatched
                    )
                    if live_def is None:
                        assert block_code is not None
                        batch_terminal[_e["callRef"]] = {
                            "content": error_content(block_code, block_msg or f"Tool '{_e['name']}' blocked."),
                            "isError": True,
                        }
                        scheduling_turn.notify()
                        return
                    assert tool_lease is not None
                    _def = live_def
                    conv = self.host.get_conversation(self.cid)

                    def _emit_tool_progress(summary: str) -> None:
                        if not isinstance(summary, str) or self._cancel_event.is_set():
                            return
                        truncated = summary[:512]
                        self.host.emit_watch({
                            "type": "tool_progress",
                            "conversationId": self.cid,
                            "turnId": turn_id,
                            "callRef": _e["callRef"],
                            "callId": _e["callId"],
                            "name": _def.name,
                            "summary": truncated,
                            "progress": truncated,
                        })

                    # Background-eligible domain tool
                    if isinstance(_def.background, dict):
                        fg_ms = _def.background.get("foregroundTimeoutMs", DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS)
                        life_ms = _def.background.get("maxLifetimeMs", DEFAULT_TOOL_MAX_LIFETIME_MS)
                        allow_detach = (
                            _def.background.get("allowDetach") is True
                            and (profile.background or {}).get("allowDetach", True) is not False
                        )

                        def _work(bg_ctx: dict[str, Any]) -> Any:
                            ctx = CallbackContext({
                                "sessionId": self.host.session_id,
                                "session_id": self.host.session_id,
                                "conversationId": self.cid,
                                "conversation_id": self.cid,
                                "parentConversationId": conv.get("parentId") if conv else None,
                                "parent_conversation_id": conv.get("parentId") if conv else None,
                                "depth": conv.get("depth", 0) if conv else 0,
                                "profileKey": conv.get("profileKey", "") if conv else "",
                                "profile_key": conv.get("profileKey", "") if conv else "",
                                **_conv_meta_pair(conv),
                                "turnId": turn_id,
                                "turn_id": turn_id,
                                "callId": _e["callId"],
                                "call_id": _e["callId"],
                                "callRef": _e["callRef"],
                                "call_ref": _e["callRef"],
                                "name": _def.name,
                                "cancelEvent": call_cancel,
                                "cancel_event": call_cancel,
                                **bg_ctx,
                            })
                            return _def.execute(clone(_pargs), ctx)

                        started_bg = self.host.background_tasks.start(
                            task_id=_e["callRef"],
                            conversation_id=self.cid,
                            turn_id=turn_id,
                            tool_name=_def.name,
                            allow_detach=allow_detach,
                            foreground_timeout_ms=fg_ms,
                            max_lifetime_ms=life_ms,
                            kind=_def.background.get("kind"),
                            to_model=_def.to_model,
                            to_model_parts=_def.to_model_parts,
                            on_progress=_emit_tool_progress,
                            on_release=tool_lease,
                            work=_work,
                        )
                        if started_bg is None:
                            tool_lease()
                            await commit_call_terminal(
                                _e,
                                status="failed",
                                content=error_content("background-capacity", "Background task capacity reached."),
                                is_error=True,
                                error={"code": "background-capacity"},
                                prepared=_pargs,
                                dispatch_started=True,
                            )
                            return
                        try:
                            fg = await started_bg["foreground"]
                        except asyncio.CancelledError:
                            if not self._cancel_event.is_set():
                                await commit_call_terminal(
                                    _e,
                                    status="failed",
                                    content=error_content("cancelled", f"Tool '{_def.name}' was cancelled."),
                                    is_error=True,
                                    error={"code": "cancelled"},
                                    prepared=_pargs,
                                    dispatch_started=True,
                                )
                            return
                        if fg["kind"] == "finished":
                            ev = store_evidence(fg["value"], self.host.artifacts_dir)
                            proj = projected_content(
                                _def,
                                ev,
                                fg["value"],
                                call_ref=_e["callRef"],
                                artifacts_dir=self.host.artifacts_dir,
                            )
                            await commit_call_terminal(
                                _e,
                                status="succeeded",
                                content=proj["content"],
                                is_error=False,
                                parts=proj["parts"],
                                evidence=ev,
                                continuation=proj["continuation"],
                                prepared=_pargs,
                                dispatch_started=True,
                            )
                        elif fg["kind"] == "handoff":
                            started_bg["publish"]()
                            rc = json.dumps({"status": "backgrounded", "taskId": _e["callRef"]}, separators=(",", ":"))
                            await commit_call_terminal(
                                _e,
                                status="backgrounded",
                                content=rc,
                                is_error=False,
                                prepared=_pargs,
                                dispatch_started=True,
                            )
                        elif fg["kind"] == "ready":
                            started_bg["publish"]()
                            ev = store_evidence(fg["value"], self.host.artifacts_dir)
                            proj = projected_content(
                                _def,
                                ev,
                                fg["value"],
                                call_ref=_e["callRef"],
                                artifacts_dir=self.host.artifacts_dir,
                            )
                            await commit_call_terminal(
                                _e,
                                status="backgrounded",
                                content=proj["content"],
                                is_error=False,
                                parts=proj["parts"],
                                evidence=ev,
                                continuation=proj["continuation"],
                                prepared=_pargs,
                                dispatch_started=True,
                            )
                        else:
                            await commit_call_terminal(
                                _e,
                                status="failed",
                                content=error_content(fg["code"], fg["message"]),
                                is_error=True,
                                error={"code": fg["code"], "message": fg["message"]},
                                prepared=_pargs,
                                dispatch_started=True,
                            )
                        return

                    # Standard domain tool with Tier 2 isolated watchdog + heartbeat() + reportProgress()
                    watchdog = ToolWatchdog(limits.get("toolExecutionTimeoutMs"))
                    finished_std = False

                    def _std_report_progress(summary: str) -> None:
                        if finished_std or call_cancel.is_set() or batch_abort.is_set():
                            return
                        _emit_tool_progress(summary)

                    try:
                        ctx = CallbackContext({
                            "sessionId": self.host.session_id,
                            "session_id": self.host.session_id,
                            "conversationId": self.cid,
                            "conversation_id": self.cid,
                            "parentConversationId": conv.get("parentId") if conv else None,
                            "parent_conversation_id": conv.get("parentId") if conv else None,
                            "depth": conv.get("depth", 0) if conv else 0,
                            "profileKey": conv.get("profileKey", "") if conv else "",
                            "profile_key": conv.get("profileKey", "") if conv else "",
                            **_conv_meta_pair(conv),
                            "turnId": turn_id,
                            "turn_id": turn_id,
                            "callId": _e["callId"],
                            "call_id": _e["callId"],
                            "callRef": _e["callRef"],
                            "call_ref": _e["callRef"],
                            "name": _def.name,
                            "cancelEvent": call_cancel,
                            "cancel_event": call_cancel,
                            "heartbeat": watchdog.heartbeat,
                            "reportProgress": _std_report_progress,
                            "report_progress": _std_report_progress,
                        })
                        raw_res = _def.execute(clone(_pargs), ctx)
                        if inspect.isawaitable(raw_res):
                            exec_task = asyncio.create_task(raw_res)
                            w_task = asyncio.create_task(watchdog.cancel_event.wait())
                            c_task = asyncio.create_task(call_cancel.wait())
                            b_task = asyncio.create_task(batch_abort.wait())
                            try:
                                done, pending = await asyncio.wait(
                                    {exec_task, w_task, c_task, b_task},
                                    return_when=asyncio.FIRST_COMPLETED,
                                )
                                for p in pending:
                                    p.cancel()
                                if exec_task in done:
                                    raw_val = exec_task.result()
                                else:
                                    exec_task.cancel()
                                    try:
                                        await exec_task
                                    except (asyncio.CancelledError, Exception):
                                        pass
                                    if watchdog.timed_out:
                                        raise ServiceError("tool-timeout", 408)
                                    raise ServiceError("cancelled", 499)
                            finally:
                                if not exec_task.done():
                                    exec_task.cancel()
                                    try:
                                        await exec_task
                                    except (asyncio.CancelledError, Exception):
                                        pass
                                w_task.cancel()
                                c_task.cancel()
                                b_task.cancel()
                        else:
                            raw_val = raw_res

                        finished_std = True
                        ev = store_evidence(raw_val, self.host.artifacts_dir)
                        proj = projected_content(
                            _def,
                            ev,
                            raw_val,
                            call_ref=_e["callRef"],
                            artifacts_dir=self.host.artifacts_dir,
                        )
                        await commit_call_terminal(
                            _e,
                            status="succeeded",
                            content=proj["content"],
                            is_error=False,
                            parts=proj["parts"],
                            evidence=ev,
                            continuation=proj["continuation"],
                            prepared=_pargs,
                            dispatch_started=True,
                        )
                    except asyncio.CancelledError:
                        finished_std = True
                        if self._cancel_event.is_set():
                            return
                        await commit_call_terminal(
                            _e,
                            status="failed",
                            content=error_content("cancelled", f"Tool '{_def.name}' was cancelled."),
                            is_error=True,
                            error={"code": "cancelled"},
                            prepared=_pargs,
                            dispatch_started=True,
                        )
                    except Exception as exc:
                        finished_std = True
                        code = (
                            "tool-timeout"
                            if watchdog.timed_out
                            else ("cancelled" if (call_cancel.is_set() or batch_abort.is_set()) else (exc.code if isinstance(exc, ServiceError) else "tool-error"))
                        )
                        msg = (
                            f"Tool '{_def.name}' exceeded toolExecutionTimeoutMs."
                            if watchdog.timed_out
                            else (str(exc) or f"Tool '{_def.name}' failed.")
                        )
                        await commit_call_terminal(
                            _e,
                            status="failed",
                            content=error_content(code, msg),
                            is_error=True,
                            error={"code": code, "message": msg},
                            prepared=_pargs,
                            dispatch_started=True,
                        )
                    finally:
                        watchdog.dispose()
                        tool_lease()

                async def _start_domain(
                    call_cancel: asyncio.Event,
                    _e: dict[str, Any] = entry,
                    _def: Any = tdef,
                    _pargs: Any = prepared_args,
                    _pprep: Any = persisted_prepared,
                    _fut: asyncio.Future[None] = fut,
                    _body: Any = _run_domain_body,
                    _mode: str = mode,
                ) -> None:
                    handed_to_monitor = False
                    try:
                        if call_cancel.is_set() or batch_abort.is_set() or self._cancel_event.is_set():
                            if not self._cancel_event.is_set():
                                await commit_call_terminal(
                                    _e,
                                    status="not-executed",
                                    content=error_content("cancelled", "Tool call cancelled before approval evaluation."),
                                    is_error=True,
                                    error={"code": "cancelled"},
                                    prepared=_pargs,
                                    dispatch_started=False,
                                )
                            return

                        # Point 1 Atomic Pre-Dispatch Re-Check BEFORE evaluate_tool_approval!
                        def _recheck_before_approval() -> tuple[Any | None, str | None, str | None]:
                            live_c = self.host.get_conversation(self.cid)
                            if live_c is None:
                                bcode, bmsg = "tool-disabled", f"Tool '{_e['name']}' is no longer available."
                                _write_call_terminal_locked(
                                    _e,
                                    status="not-executed",
                                    content=error_content(bcode, bmsg),
                                    is_error=True,
                                    error={"code": bcode, "message": bmsg},
                                    prepared=_pargs,
                                    dispatch_started=False,
                                )
                                return None, bcode, bmsg
                            recheck_surface = (
                                compose_turn_surface(pinned_core, self.host.surface)
                                if pinned_core is not None
                                else self.host.surface
                            )
                            live_def_1, bcode, bmsg = recheck_domain_tool_dispatch(
                                surface=recheck_surface,
                                conv_record=live_c,
                                memory_overrides=self.host._memory_overrides,
                                session_overrides=load_session_overrides(self.host.records),
                                tool_name=_e["name"],
                                expected_fingerprint=_e.get("toolFingerprint"),
                            )
                            if live_def_1 is None:
                                assert bcode is not None
                                msg = bmsg or f"Tool '{_e['name']}' blocked before approval."
                                _write_call_terminal_locked(
                                    _e,
                                    status="not-executed",
                                    content=error_content(bcode, msg),
                                    is_error=True,
                                    error={"code": bcode, "message": msg},
                                    prepared=_pargs,
                                    dispatch_started=False,
                                )
                                return None, bcode, msg
                            return live_def_1, None, None

                        checked_def, blk_code, blk_msg = await self.host.run_with_commit_lock(
                            _recheck_before_approval
                        )
                        if checked_def is None:
                            assert blk_code is not None
                            non_ack_refs.discard(_e["callRef"])
                            batch_terminal[_e["callRef"]] = {
                                "content": error_content(blk_code, blk_msg or f"Tool '{_e['name']}' blocked."),
                                "isError": True,
                            }
                            scheduling_turn.notify()
                            return

                        conv = self.host.get_conversation(self.cid)
                        eval_ctx = CallbackContext({
                            "sessionId": self.host.session_id,
                            "session_id": self.host.session_id,
                            "conversationId": self.cid,
                            "conversation_id": self.cid,
                            "parentConversationId": conv.get("parentId") if conv else None,
                            "parent_conversation_id": conv.get("parentId") if conv else None,
                            "depth": conv.get("depth", 0) if conv else 0,
                            "profileKey": conv.get("profileKey", "") if conv else "",
                            "profile_key": conv.get("profileKey", "") if conv else "",
                            **_conv_meta_pair(conv),
                            "turnId": turn_id,
                            "turn_id": turn_id,
                            "callId": _e["callId"],
                            "call_id": _e["callId"],
                            "callRef": _e["callRef"],
                            "call_ref": _e["callRef"],
                            "name": checked_def.name,
                            "toolName": checked_def.name,
                            "tool_name": checked_def.name,
                        })
                        prof_pol = (profile.human_interaction or {}).get("approvalPolicy")
                        approval = await evaluate_tool_approval(checked_def, _pargs, eval_ctx, prof_pol)

                        if call_cancel.is_set() or batch_abort.is_set() or self._cancel_event.is_set():
                            if not self._cancel_event.is_set():
                                await commit_call_terminal(
                                    _e,
                                    status="not-executed",
                                    content=error_content("cancelled", "Tool call cancelled during approval evaluation."),
                                    is_error=True,
                                    error={"code": "cancelled"},
                                    prepared=_pargs,
                                    dispatch_started=False,
                                )
                            return

                        if approval["action"] == "deny":
                            non_ack_refs.discard(_e["callRef"])
                            await commit_call_terminal(
                                _e,
                                status="failed",
                                content=approval_denied_receipt(approval.get("reason")),
                                is_error=True,
                                error={"code": "approval-denied", "message": approval.get("reason")},
                                prepared=_pargs,
                                dispatch_started=False,
                            )
                            return

                        if approval["action"] == "require_approval":
                            timeout_ms = (profile.human_interaction or {}).get("approvalTimeoutMs", DEFAULT_APPROVAL_TIMEOUT_MS)
                            exit_susp = self._enter_suspend_phase()
                            exit_hitl = self.quota_tracker.enter_hitl_wait()
                            payload_obj: dict[str, Any] = {
                                "toolName": _def.name,
                                "arguments": clone(_pargs),
                                "summary": approval["summary"],
                            }
                            if "metadata" in approval:
                                payload_obj["metadata"] = approval["metadata"]
                            try:
                                inter_rec, settled_fut = await self.host.interactions.create_pending(
                                    conversation_id=self.cid,
                                    turn_id=turn_id,
                                    call_ref=_e["callRef"],
                                    kind="tool_approval",
                                    payload=payload_obj,
                                    timeout_ms=timeout_ms,
                                    timeout_behavior="deny_and_fail",
                                    build_extra_changes=lambda iid: [
                                        call_change({
                                            "callRef": _e["callRef"],
                                            "callId": _e["callId"],
                                            "conversationId": self.cid,
                                            "name": _e["name"],
                                            "rawArguments": _e["persistedRawArguments"],
                                            **({"toolFingerprint": _e["toolFingerprint"]} if _e.get("toolFingerprint") is not None else {}),
                                            "prepared": _pprep,
                                            "status": "running",
                                            "dispatchStarted": False,
                                            "interactionId": iid,
                                            "turnId": turn_id,
                                            "requestId": request_id,
                                            **({"schedule": {"batchRef": response_ref, "callId": _e["callId"]}} if scheduling_enabled else {}),
                                        })
                                    ],
                                )
                            except BaseException as exc:
                                exit_hitl()
                                exit_susp()
                                non_ack_refs.discard(_e["callRef"])
                                if not self._cancel_event.is_set():
                                    code = (
                                        "cancelled"
                                        if isinstance(exc, asyncio.CancelledError)
                                        else (exc.code if isinstance(exc, ServiceError) else "tool-error")
                                    )
                                    await commit_call_terminal(
                                        _e,
                                        status="failed",
                                        content=error_content(code, "Failed to create tool approval request."),
                                        is_error=True,
                                        error={"code": code},
                                        prepared=_pargs,
                                        dispatch_started=False,
                                    )
                                return

                            # Release concurrency slot IMMEDIATELY so waiting sibling tools run at full speed!
                            scheduling_turn.scheduler.suspend_for_approval(_e["callRef"])
                            handed_to_monitor = True

                            async def _monitor_approval() -> None:
                                try:
                                    outcome = await _await_interaction_or_abort(settled_fut, call_cancel, batch_abort, self._cancel_event)
                                    exit_hitl()
                                    exit_susp()
                                    if outcome is None or outcome["status"] == "cancelled":
                                        non_ack_refs.discard(_e["callRef"])
                                        if not self._cancel_event.is_set():
                                            await commit_call_terminal(
                                                _e,
                                                status="failed",
                                                content=error_content("cancelled", "Tool approval was cancelled."),
                                                is_error=True,
                                                error={"code": "cancelled"},
                                                interaction_id=inter_rec["interactionId"],
                                                prepared=_pargs,
                                                dispatch_started=False,
                                            )
                                        scheduling_turn.scheduler.finish_without_slot(_e["callRef"])
                                        if not _fut.done():
                                            _fut.set_result(None)
                                        return
                                    if outcome["status"] == "expired":
                                        non_ack_refs.discard(_e["callRef"])
                                        await commit_call_terminal(
                                            _e,
                                            status="failed",
                                            content=approval_timeout_receipt(),
                                            is_error=True,
                                            error={"code": "approval-timed-out"},
                                            interaction_id=inter_rec["interactionId"],
                                            prepared=_pargs,
                                            dispatch_started=False,
                                        )
                                        scheduling_turn.scheduler.finish_without_slot(_e["callRef"])
                                        if not _fut.done():
                                            _fut.set_result(None)
                                        return
                                    resolution = outcome.get("resolution") or {}
                                    if resolution.get("approved") is not True:
                                        non_ack_refs.discard(_e["callRef"])
                                        reason = resolution.get("reason") if isinstance(resolution.get("reason"), str) else None
                                        await commit_call_terminal(
                                            _e,
                                            status="failed",
                                            content=approval_denied_receipt(reason),
                                            is_error=True,
                                            error={"code": "approval-denied", **({"message": reason} if reason else {})},
                                            interaction_id=inter_rec["interactionId"],
                                            prepared=_pargs,
                                            dispatch_started=False,
                                        )
                                        scheduling_turn.scheduler.finish_without_slot(_e["callRef"])
                                        if not _fut.done():
                                            _fut.set_result(None)
                                        return

                                    # Approved! P2-5: Preserve non_ack_refs for serial tools!
                                    if _mode != "serial":
                                        non_ack_refs.discard(_e["callRef"])
                                    scheduling_turn.notify()

                                    async def _run_approved(app_cancel: asyncio.Event) -> None:
                                        try:
                                            await _body(app_cancel)
                                        finally:
                                            non_ack_refs.discard(_e["callRef"])
                                            if not _fut.done():
                                                _fut.set_result(None)

                                    resumed = scheduling_turn.scheduler.resume_approved(
                                        _e["callRef"],
                                        _run_approved,
                                        cancel_queued=make_cancel_queued(_e, _pargs, _fut),
                                    )
                                    if not resumed:
                                        non_ack_refs.discard(_e["callRef"])
                                        if not self._cancel_event.is_set():
                                            await commit_call_terminal(
                                                _e,
                                                status="failed",
                                                content=error_content("cancelled", "Scheduler closed before approved tool ran."),
                                                is_error=True,
                                                error={"code": "cancelled"},
                                                interaction_id=inter_rec["interactionId"],
                                                prepared=_pargs,
                                                dispatch_started=False,
                                            )
                                        if not _fut.done():
                                            _fut.set_result(None)
                                except BaseException:
                                    exit_hitl()
                                    exit_susp()
                                    non_ack_refs.discard(_e["callRef"])
                                    if not self._cancel_event.is_set() and _e["callRef"] not in batch_terminal:
                                        try:
                                            await commit_call_terminal(
                                                _e,
                                                status="failed",
                                                content=error_content("cancelled", "Tool approval was cancelled."),
                                                is_error=True,
                                                error={"code": "cancelled"},
                                                interaction_id=inter_rec["interactionId"],
                                                prepared=_pargs,
                                                dispatch_started=False,
                                            )
                                        except Exception:
                                            pass
                                    scheduling_turn.scheduler.finish_without_slot(_e["callRef"])
                                    if not _fut.done():
                                        _fut.set_result(None)

                            asyncio.create_task(_monitor_approval())
                            return

                        # Action == 'allow'
                        if _e["callRef"] in non_ack_refs and _mode != "serial":
                            non_ack_refs.discard(_e["callRef"])
                            scheduling_turn.notify()
                        await _body(call_cancel)
                    except asyncio.CancelledError:
                        # P0-2: Cancelled during async approval_policy or execution -> settle terminal & NEVER deadlock _fut!
                        non_ack_refs.discard(_e["callRef"])
                        if not self._cancel_event.is_set() and _e["callRef"] not in batch_terminal:
                            await commit_call_terminal(
                                _e,
                                status="not-executed",
                                content=error_content("cancelled", "Tool call cancelled before execution."),
                                is_error=True,
                                error={"code": "cancelled"},
                                prepared=_pargs,
                                dispatch_started=False,
                            )
                    except Exception as exc:
                        non_ack_refs.discard(_e["callRef"])
                        if not self._cancel_event.is_set() and _e["callRef"] not in batch_terminal:
                            code = exc.code if isinstance(exc, ServiceError) else "tool-error"
                            await commit_call_terminal(
                                _e,
                                status="failed",
                                content=error_content(code, str(exc) or "Tool approval evaluation failed."),
                                is_error=True,
                                error={"code": code, "message": str(exc)},
                                prepared=_pargs,
                                dispatch_started=False,
                            )
                    finally:
                        if not handed_to_monitor:
                            non_ack_refs.discard(_e["callRef"])
                            if not _fut.done():
                                _fut.set_result(None)

                scheduled_batch.append(
                    ScheduledCall(
                        call_ref=entry["callRef"],
                        mode=mode,
                        start=_start_domain,
                        cancel_queued=make_cancel_queued(entry, prepared_args, fut),
                    )
                )

            if scheduled_batch:
                scheduling_turn.scheduler.admit(scheduled_batch)

            # ==================== PHASE: Coalescing / Wait ====================
            self.phase = "SuspendedWait" if self._active_suspend_count > 0 else "Coalescing"
            batch_refs = [e["callRef"] for e in batch_entries]
            if scheduling_enabled:
                await scheduling_turn.wait_for_round(
                    batch_refs=batch_refs,
                    non_ack_refs=non_ack_refs,
                    is_terminal=lambda r: r in batch_terminal,
                    is_error=lambda r: bool(batch_terminal.get(r, {}).get("isError", False)),
                    cancel_event=self._cancel_event,
                    batch_abort_event=batch_abort,
                    has_boundary=self.has_external_boundary,
                )
                if batch_abort.is_set() and not self._cancel_event.is_set():
                    await asyncio.gather(*all_call_futures, return_exceptions=True)
            else:
                await self.quota_tracker.race_with_turn_duration(
                    asyncio.gather(*all_call_futures),
                    lambda: self.host.get_conversation(self.cid)["activeBinding"].get(
                        "turnDurationMs", limits.get("turnDurationMs")
                    ) if self.host.get_conversation(self.cid) else None,
                    self._cancel_event,
                )

            if self._cancel_event.is_set():
                return

            # ==================== PHASE: PairReceipts ====================
            self.phase = "PairReceipts"
            await self._commit_batch_receipts(turn_id, request_id, batch_entries, batch_terminal, scheduling_enabled)
        finally:
            if self._batch_abort_event is batch_abort:
                self._batch_abort_event = None

    async def _commit_batch_receipts(
        self,
        turn_id: str,
        request_id: str,
        batch_entries: list[dict[str, Any]],
        batch_terminal: dict[str, dict[str, Any]],
        scheduling_enabled: bool,
    ) -> None:
        """Commit ALL paired ``role: 'tool'`` receipts in exact declaration order in ONE atomic batch."""
        def _write() -> None:
            conv = self.host.get_conversation(self.cid)
            if conv is None:
                return
            changes: list[dict[str, Any]] = []
            cursor = conv["messageCount"]
            stamp = now()
            for entry in batch_entries:
                term = batch_terminal.get(entry["callRef"])
                if term is not None:
                    changes.append(
                        message_change(
                            self.cid,
                            {
                                "index": cursor,
                                "role": "tool",
                                "content": term["content"],
                                **({"parts": term["parts"]} if term.get("parts") else {}),
                                "callRef": entry["callRef"],
                                "callId": entry["callId"],
                                "name": entry["name"],
                                "isError": term["isError"],
                                "turnId": turn_id,
                                "requestId": request_id,
                                "createdAt": stamp,
                            },
                        )
                    )
                    cursor += 1
                    continue
                # Still running under async scheduling: emit compact ACK!
                raw_call = self.host.records.get(f"call:{entry['callRef']}")
                ack = "running" if (isinstance(raw_call, dict) and raw_call.get("dispatchStarted")) else "queued"
                ack_content = json.dumps({"status": ack}, separators=(",", ":"))
                if scheduling_enabled and isinstance(raw_call, dict) and isinstance(raw_call.get("schedule"), dict):
                    updated_call = clone(raw_call)
                    updated_call["schedule"]["ack"] = ack
                    changes.append(call_change(updated_call))
                changes.append(
                    message_change(
                        self.cid,
                        {
                            "index": cursor,
                            "role": "tool",
                            "content": ack_content,
                            "callRef": entry["callRef"],
                            "callId": entry["callId"],
                            "name": entry["name"],
                            "isError": False,
                            "turnId": turn_id,
                            "requestId": request_id,
                            "createdAt": stamp,
                        },
                    )
                )
                cursor += 1
            upd = clone(conv)
            upd["messageCount"] = cursor
            upd["updatedAt"] = stamp
            changes.append(conversation_change(upd))
            self.host.commit_changes(changes)

        await self.host.run_with_commit_lock(_write)

    async def _execute_builtin(
        self,
        system_role: str,
        raw_parsed: Any,
        profile: Any,
        *,
        pinned_core: HostSurfaceSnapshot | None = None,
    ) -> tuple[str, dict[str, Any], dict[str, Any] | None]:
        if system_role == "read-artifact":
            if not isinstance(raw_parsed, dict) or not isinstance(raw_parsed.get("callRef"), str):
                raise ServiceError("invalid-arguments")
            offset = raw_parsed.get("offset", 0)
            limit = raw_parsed.get("limit", 8_000)
            if type(offset) is not int or offset < 0 or type(limit) is not int or limit < 1:
                raise ServiceError("invalid-arguments")
            res = read_artifact_slice(
                records=self.host.records,
                artifacts_dir=self.host.artifacts_dir,
                caller_cid=self.cid,
                call_ref=raw_parsed["callRef"],
                offset=offset,
                limit=limit,
            )
            return json.dumps(res, ensure_ascii=False, separators=(",", ":")), {"value": res}, None

        if system_role == "recall":
            parsed = parse_recall_arguments(raw_parsed)
            res = await run_recall_context(parsed, host=self.host, conversation_id=self.cid)
            return json.dumps(res, ensure_ascii=False, separators=(",", ":")), {"value": res}, None

        if system_role == "search-tools":
            if not isinstance(raw_parsed, dict) or not isinstance(raw_parsed.get("query"), str):
                raise ServiceError("invalid-arguments")
            query = raw_parsed["query"].strip().lower()
            tokens = [t for t in query.split() if t]
            limit = int(raw_parsed.get("limit", 10))
            conv = self.host.get_conversation(self.cid)
            eff_surface = (
                compose_turn_surface(pinned_core, self.host.surface)
                if pinned_core is not None
                else self.host.surface
            )
            matches: list[dict[str, Any]] = []
            admitted_names: list[str] = []
            if conv is not None:
                resolved = resolve_conversation_tool_states(
                    surface=eff_surface,
                    profile=profile,
                    conv_record=conv,
                    memory_overrides=self.host._memory_overrides,
                    session_overrides=load_session_overrides(self.host.records),
                    journal=self.host.journal,
                )
                for tdef in resolved["deferred_pool"]:
                    t_grp = tdef.group or DEFAULT_TOOL_GROUP
                    t_kind = tdef.kind or DEFAULT_TOOL_KIND
                    hay = f"{tdef.name} {tdef.description} {t_grp} {t_kind}".lower()
                    if not tokens or any(tok in hay for tok in tokens):
                        matches.append({
                            "name": tdef.name,
                            "description": tdef.description,
                            "group": t_grp,
                            "kind": t_kind,
                        })
                        admitted_names.append(tdef.name)
                    if len(matches) >= limit:
                        break
            res = {"tools": matches, "admitted": admitted_names}
            # Pure admission: persisted directly on CallRecord.discovery so admitted order is derived from physical commitSeq!
            return (
                json.dumps(res, ensure_ascii=False, separators=(",", ":")),
                {"value": res},
                {"admitted": admitted_names},
            )

        if system_role == "skill-search":
            if not isinstance(raw_parsed, dict) or not isinstance(raw_parsed.get("query"), str):
                raise ServiceError("invalid-arguments")
            limit = int(raw_parsed.get("limit", 8))
            hits = search_discoverable_skills(profile, raw_parsed["query"], limit=limit)
            res = {"skills": hits}
            return json.dumps(res, ensure_ascii=False, separators=(",", ":")), {"value": res}, None

        if system_role == "skill-load":
            if not isinstance(raw_parsed, dict) or not isinstance(raw_parsed.get("skillId"), str):
                raise ServiceError("invalid-arguments")
            sid = raw_parsed["skillId"]
            knowledge = profile.knowledge or {}
            allowed_ids = set(knowledge.get("onDemandSkills") or [])
            disc = knowledge.get("discoverableSkills") or {}
            for e in disc.get("entries") or []:
                allowed_ids.add(e["id"])
            if sid not in allowed_ids:
                raise ServiceError("invalid-arguments", 404, {"skillId": sid})
            content = load_skill_body(profile, sid, self.host.skill_snapshot)
            if content is None:
                raise ServiceError("invalid-arguments", 404, {"skillId": sid})

            def _record_skill() -> None:
                live = self.host.get_conversation(self.cid)
                if live is None:
                    return
                upd = clone(live)
                loaded = list(upd["activeBinding"].get("loadedSkills") or [])
                if sid not in loaded:
                    loaded.append(sid)
                    upd["activeBinding"]["loadedSkills"] = loaded
                    upd["updatedAt"] = now()
                    self.host.commit_changes([conversation_change(upd)])

            await self.host.run_with_commit_lock(_record_skill)
            res = {"skillId": sid, "loaded": True, "length": len(content)}
            return json.dumps(res, ensure_ascii=False, separators=(",", ":")), {"value": res}, None

        if system_role == "background-task":
            out_str = await execute_background_task_tool(self.host.background_tasks, self.cid, raw_parsed)
            return out_str, {"value": json.loads(out_str)}, None

        if system_role == "task-board":
            tb_args = parse_task_board_arguments(raw_parsed)
            if tb_args["action"] == "update":
                if tb_args.get("conversationId") is not None and tb_args["conversationId"] != self.cid:
                    raise ServiceError(
                        "board-access-denied",
                        403,
                        {"conversationId": tb_args["conversationId"], "reason": "cross-conversation-update-forbidden"},
                    )

                def _commit_board() -> dict[str, Any]:
                    live_conv = self.host.get_conversation(self.cid)
                    tb_cfg = profile.task_board
                    if live_conv is None or tb_cfg is None:
                        raise ServiceError("unknown-tool", 400)
                    existing = load_task_board(self.host.records, self.cid)
                    next_board = apply_task_board_update(
                        conversation_id=self.cid,
                        existing=existing,
                        raw_items=tb_args["items"],
                        max_items=int(tb_cfg["maxItems"]),
                        step=self.quota_tracker.steps,
                        commit_seq=self.host.journal.seq + 1,
                        msg_index=max(0, int(live_conv["messageCount"]) - 1),
                        updated_at=now(),
                    )
                    self.host.commit_changes([task_board_change(next_board)])
                    return next_board

                updated_board = await self.host.run_with_commit_lock(_commit_board)
                payload_out = {
                    "conversationId": self.cid,
                    "rev": updated_board["rev"],
                    "activeHeadline": updated_board["activeHeadline"],
                    "summary": updated_board["summary"],
                    "items": updated_board["items"],
                }
                return json.dumps(payload_out, ensure_ascii=False, separators=(",", ":")), {"value": payload_out}, None

            target_id = tb_args.get("conversationId") or self.cid
            target_conv = self.host.get_conversation(target_id)
            if target_conv is None:
                raise ServiceError("conversation-not-found", 404, {"conversationId": target_id})
            target_prof = (
                self.host.get_profile(target_conv["profileKey"])
                if target_conv["profileKey"] in self.host.profiles
                else None
            )
            if not can_read_conversation_task_board(
                caller_id=self.cid,
                target_id=target_id,
                caller_profile=profile,
                target_profile=target_prof,
                is_descendant=self.host.is_descendant,
            ):
                raise ServiceError("board-access-denied", 403, {"conversationId": target_id})
            board = load_task_board(self.host.records, target_id)
            payload_out = {
                "conversationId": target_id,
                "rev": board["rev"] if board is not None else 0,
                "activeHeadline": board["activeHeadline"] if board is not None else None,
                "summary": board["summary"] if board is not None else empty_task_board_summary(0),
                "items": board["items"] if board is not None else [],
            }
            return json.dumps(payload_out, ensure_ascii=False, separators=(",", ":")), {"value": payload_out}, None

        raise ServiceError("unknown-tool", 400)

    async def _run_completion_gate(self, *, turn_id: str, scheduling_enabled: bool) -> str:
        """Drain running background tools before accepting completion; preempt immediately on any failure!"""
        self.phase = "CompletionGate"
        if not scheduling_enabled or self._scheduling_turn is None:
            if self.has_external_boundary():
                return "boundary-preempted"
            return "drained"

        def _running_refs() -> list[str]:
            refs: list[str] = []
            for key, val in self.host.records.items():
                if not key.startswith("call:") or not isinstance(val, dict):
                    continue
                if val.get("conversationId") == self.cid and val.get("turnId") == turn_id and val.get("status") == "running":
                    refs.append(val["callRef"])
            return refs

        def _has_new_failure() -> bool:
            for key, val in self.host.records.items():
                if not key.startswith("call:") or not isinstance(val, dict):
                    continue
                if val.get("conversationId") != self.cid or val.get("turnId") != turn_id:
                    continue
                sched = val.get("schedule")
                if not isinstance(sched, dict) or sched.get("ack") not in ("running", "queued"):
                    continue
                if sched.get("delivered") is True:
                    continue
                if val.get("status") == "failed" and val["callRef"] not in self._seen_failed_call_refs:
                    self._seen_failed_call_refs.add(val["callRef"])
                    return True
            return False

        gate = await self._scheduling_turn.drain_for_completion_gate(
            running_refs_fn=_running_refs,
            has_new_failure_fn=_has_new_failure,
            cancel_event=self._cancel_event,
            has_interrupt_or_steer=self.has_external_boundary,
        )
        # P0-4: Even when all drained tools SUCCEEDED, if ANY late result has not yet been delivered to the model,
        # re-enter BoundaryCommit -> Sampling so the model sees every late-settled result before finalizing!
        if gate == "drained" and collect_undelivered_late_settled(
            self.host.records, conversation_id=self.cid, turn_id=turn_id
        ):
            return "late-results"
        return gate

    async def _drain_active_children_for_gate(self, *, limits: dict[str, int]) -> str:
        """Suspend zero-slot while direct ``active`` child conversations finish."""
        while True:
            if self._cancel_event.is_set():
                return "cancelled"
            if self.has_external_boundary():
                return "boundary-preempted"
            active_children = [
                c
                for c in self.host.conversations.children_of(self.cid, include_closed=False)
                if c.get("lifecycle") == "active"
            ]
            if not active_children:
                return "drained"

            wake_ev = asyncio.Event()
            unsub_state = self.host.subscribe_state_events(wake_ev.set)
            unsub_bound = self.on_boundary(wake_ev.set)
            exit_susp = self._enter_suspend_phase()
            try:
                active_again = any(
                    c.get("lifecycle") == "active"
                    for c in self.host.conversations.children_of(self.cid, include_closed=False)
                )
                if not active_again or self.has_external_boundary() or self._cancel_event.is_set():
                    continue
                wait_task = asyncio.create_task(wake_ev.wait())
                try:
                    await self.quota_tracker.race_with_turn_duration(
                        wait_task,
                        lambda: self.host.get_conversation(self.cid)["activeBinding"].get(
                            "turnDurationMs", limits.get("turnDurationMs")
                        ) if self.host.get_conversation(self.cid) else None,
                        self._cancel_event,
                    )
                finally:
                    if not wait_task.done():
                        wait_task.cancel()
                        try:
                            await wait_task
                        except (asyncio.CancelledError, Exception):
                            pass
            finally:
                exit_susp()
                unsub_bound()
                unsub_state()

    async def _execute_completion_gate(
        self,
        *,
        turn_id: str,
        request_id: str,
        scheduling_enabled: bool,
        candidate: dict[str, Any],
        pinned_profile: Any = None,
    ) -> bool:
        """Full 5-step CompletionGate: drain tools & active children, strict/TaskBoard checks, and settle policy."""
        self.phase = "CompletionGate"

        def _clear_candidates() -> None:
            self._accepted_contract_output = None
            self._pending_reply_candidate = None

        # 1. Drain scheduled tools
        gate = await self._run_completion_gate(turn_id=turn_id, scheduling_enabled=scheduling_enabled)
        if gate == "cancelled":
            _clear_candidates()
            return True
        if gate in ("failure-preempted", "late-results"):
            _clear_candidates()
            return False
        if gate != "drained":
            # External boundary (e.g. steer/interrupt): preserve candidate so config-only directives re-enter CompletionGate!
            return False

        live_conv = self.host.get_conversation(self.cid)
        if live_conv is None or live_conv["lifecycle"] == "closed":
            _clear_candidates()
            return True
        profile = pinned_profile if pinned_profile is not None else self.host.get_profile(live_conv["profileKey"])
        limits = self.host.effective_limits(profile)

        # 2. Drain direct active child conversations
        child_gate = await self._drain_active_children_for_gate(limits=limits)
        if child_gate == "cancelled":
            _clear_candidates()
            return True
        if child_gate != "drained" or self.has_external_boundary():
            return False

        live_conv = self.host.get_conversation(self.cid)
        if live_conv is None or live_conv["lifecycle"] == "closed":
            _clear_candidates()
            return True
        profile = pinned_profile if pinned_profile is not None else self.host.get_profile(live_conv["profileKey"])

        # 3. Strict mode plain-reply rejection -> paired synthetic reminder
        if candidate["kind"] == "reply" and profile.completion.get("mode") == "strict":
            def _append_strict_reminder() -> None:
                cur = self.host.get_conversation(self.cid)
                if cur is None:
                    return
                ex = build_synthetic_exchange(
                    tool_name=SYNTHETIC_COMPLETION_REMINDER_TOOL,
                    arguments={"mode": "strict", "requiredTool": SUBMIT_TURN_OUTPUT_NAME},
                    result={
                        "error": {
                            "code": "completion-output-required",
                            "message": (
                                f"This conversation uses strict completion mode. "
                                f"Call `{SUBMIT_TURN_OUTPUT_NAME}` alone in its own tool batch "
                                f"with JSON matching the output schema to complete the turn."
                            ),
                        }
                    },
                    is_error=True,
                )
                idx = cur["messageCount"]
                a_msg, t_msg = materialize_synthetic_pair(
                    ex, start_index=idx, turn_id=turn_id, request_id=request_id
                )
                upd = clone(cur)
                upd["messageCount"] = idx + 2
                upd["updatedAt"] = now()
                self.host.commit_changes([
                    message_change(self.cid, a_msg),
                    message_change(self.cid, t_msg),
                    conversation_change(upd),
                ])

            await self.host.run_with_commit_lock(_append_strict_reminder)
            _clear_candidates()
            return False

        # 4. TaskBoard requireCleanOnSettle check (bounded once per board rev)
        if profile.task_board is not None and profile.task_board.get("requireCleanOnSettle") is True:
            board = load_task_board(self.host.records, self.cid)
            if board is not None:
                in_progress_ids = [
                    item["id"]
                    for item in board["items"]
                    if item["status"] == "in_progress"
                ]
                if in_progress_ids and self._clean_board_reminded_rev != board["rev"]:
                    self._clean_board_reminded_rev = board["rev"]

                    def _append_board_reminder() -> None:
                        cur = self.host.get_conversation(self.cid)
                        if cur is None:
                            return
                        ex = build_task_board_clean_reminder_exchange(
                            rev=board["rev"],
                            in_progress_ids=in_progress_ids,
                        )
                        idx = cur["messageCount"]
                        a_msg, t_msg = materialize_synthetic_pair(
                            ex, start_index=idx, turn_id=turn_id, request_id=request_id
                        )
                        upd = clone(cur)
                        upd["messageCount"] = idx + 2
                        upd["updatedAt"] = now()
                        self.host.commit_changes([
                            message_change(self.cid, a_msg),
                            message_change(self.cid, t_msg),
                            conversation_change(upd),
                        ])

                    await self.host.run_with_commit_lock(_append_board_reminder)
                    _clear_candidates()
                    return False

        # 5. Universal settle policy (onBeforeSettle / activeBinding.settlePreset)
        active_binding = live_conv["activeBinding"]
        has_explicit_preset = "settlePreset" in active_binding
        raw_preset = active_binding.get("settlePreset")
        if has_explicit_preset and raw_preset is None:
            active_preset_name: str | None = None
            policy_fn = None
        elif isinstance(raw_preset, str):
            active_preset_name = raw_preset
            policy_fn = (profile.completion.get("settlePresets") or {}).get(raw_preset)
        else:
            active_preset_name = None
            policy_fn = profile.completion.get("onBeforeSettle")

        resolved_output: Any = (
            clone(candidate["output"])
            if candidate["kind"] == "contract"
            else candidate["text"]
        )
        max_bounces = int(profile.completion.get("maxSettleBounces", DEFAULT_MAX_SETTLE_BOUNCES))

        if policy_fn is not None:
            settle_signal = _SettleSignal()
            if self._cancel_event.is_set() or self._interrupt_event.is_set():
                settle_signal.set()
            unsub_bound = self.on_boundary(
                lambda: settle_signal.set()
                if (self._cancel_event.is_set() or self._interrupt_event.is_set())
                else None
            )

            async def _probe(opts: dict[str, Any] | None = None, **kwargs: Any) -> CallbackContext:
                merged = {**(opts or {}), **kwargs}
                prompt = merged.get("prompt")
                if not isinstance(prompt, str) or not prompt.strip():
                    raise ServiceError("invalid-sideband", 400, {"field": "prompt"})
                if "toolsMode" in merged and "tools_mode" in merged and merged["toolsMode"] != merged["tools_mode"]:
                    raise ServiceError("invalid-sideband", 400, {"field": "toolsMode"})
                tools_mode = merged.get("toolsMode", merged.get("tools_mode", "inherit"))
                if tools_mode not in ("inherit", "disabled"):
                    raise ServiceError("invalid-sideband", 400, {"field": "toolsMode", "value": tools_mode})
                output_schema = merged.get("outputSchema", merged.get("output_schema"))
                if output_schema is not None and (
                    not isinstance(output_schema, dict) or output_schema.get("type") != "object"
                ):
                    raise ServiceError("invalid-sideband", 400, {"field": "outputSchema"})
                if settle_signal.is_set():
                    raise ServiceError("cancelled", 499)

                sb_task = asyncio.create_task(
                    run_sideband(
                        host=self.host,
                        conversation_id=self.cid,
                        directive_prompt=prompt,
                        purpose="probe",
                        model=merged.get("model"),
                        effort=merged.get("effort"),
                        max_output_tokens=merged.get("maxOutputTokens", merged.get("max_output_tokens")),
                        output_schema=output_schema,
                        tools_mode=tools_mode,
                    )
                )
                sig_task = asyncio.create_task(settle_signal.wait())
                try:
                    done, pending = await asyncio.wait(
                        {sb_task, sig_task},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    for p in pending:
                        p.cancel()
                    if sb_task in done:
                        sb_res = sb_task.result()
                    else:
                        sb_task.cancel()
                        try:
                            await sb_task
                        except (asyncio.CancelledError, Exception):
                            pass
                        raise ServiceError("cancelled", 499)
                finally:
                    if not sb_task.done():
                        sb_task.cancel()
                        try:
                            await sb_task
                        except (asyncio.CancelledError, Exception):
                            pass
                    sig_task.cancel()

                assert sb_res is not None
                out_val = sb_res["output"] if output_schema is not None else sb_res["text"]
                return CallbackContext({
                    "output": out_val,
                    "rawText": sb_res["text"],
                    "raw_text": sb_res["text"],
                    "text": sb_res["text"],
                    "snapshotSeq": sb_res["snapshotSeq"],
                    "snapshot_seq": sb_res["snapshotSeq"],
                    "requestRef": sb_res["requestRef"],
                    "request_ref": sb_res["requestRef"],
                    **({"usage": clone(sb_res["usage"])} if "usage" in sb_res and sb_res["usage"] is not None else {}),
                })

            board_snap = load_task_board(self.host.records, self.cid)
            settle_ctx = CallbackContext({
                "sessionId": self.host.session_id,
                "session_id": self.host.session_id,
                "conversationId": self.cid,
                "conversation_id": self.cid,
                "parentConversationId": live_conv.get("parentId"),
                "parent_conversation_id": live_conv.get("parentId"),
                "depth": live_conv.get("depth", 0),
                "profileKey": live_conv["profileKey"],
                "profile_key": live_conv["profileKey"],
                "turnId": turn_id,
                "turn_id": turn_id,
                "candidate": CallbackContext(clone(candidate)),
                "bounceCount": self._settle_bounce_count,
                "bounce_count": self._settle_bounce_count,
                "maxSettleBounces": max_bounces,
                "max_settle_bounces": max_bounces,
                "preset": active_preset_name,
                **_conv_meta_pair(live_conv),
                "taskBoard": board_snap,
                "task_board": clone(board_snap) if board_snap is not None else None,
                "signal": settle_signal,
                "cancelEvent": settle_signal,
                "cancel_event": settle_signal,
                "probe": _probe,
            })

            async def _invoke_policy() -> Any:
                raw_dec = policy_fn(settle_ctx)
                if inspect.isawaitable(raw_dec):
                    return await raw_dec
                return raw_dec

            pol_task = asyncio.create_task(_invoke_policy())
            int_task = asyncio.create_task(self._interrupt_event.wait())

            async def _pol_or_interrupt() -> Any:
                done, pending = await asyncio.wait(
                    {pol_task, int_task},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for p in pending:
                    p.cancel()
                if pol_task in done:
                    return pol_task.result()
                settle_signal.set()
                pol_task.cancel()
                try:
                    await pol_task
                except (asyncio.CancelledError, Exception):
                    pass
                return None

            raced_task = asyncio.create_task(_pol_or_interrupt())
            try:
                decision = await self.quota_tracker.race_with_turn_duration(
                    raced_task,
                    lambda: self.host.get_conversation(self.cid)["activeBinding"].get(
                        "turnDurationMs", limits.get("turnDurationMs")
                    ) if self.host.get_conversation(self.cid) else None,
                    self._cancel_event,
                )
            finally:
                # [P1-3]: Always set settle_signal so any in-flight ctx.probe() aborts immediately!
                settle_signal.set()
                unsub_bound()
                for t in (raced_task, pol_task, int_task):
                    if not t.done():
                        t.cancel()
                        try:
                            await t
                        except (asyncio.CancelledError, Exception):
                            pass

            if self._cancel_event.is_set():
                _clear_candidates()
                return True
            if decision is None or self._interrupt_event.is_set() or self.has_external_boundary():
                # Preserve candidate across boundary preemption so config-only steer/interrupt re-evaluates cleanly!
                return False

            if not isinstance(decision, dict) or decision.get("action") not in ("settle", "continue", "pause"):
                _clear_candidates()
                raise ServiceError(
                    "invalid-settle-decision",
                    500,
                    {"reason": "Settle policy must return a dict with action in ('settle', 'continue', 'pause')."},
                )

            act = decision["action"]
            if act == "continue":
                feedback = decision.get("feedback")
                if not isinstance(feedback, str) or not feedback.strip():
                    _clear_candidates()
                    raise ServiceError("invalid-settle-decision", 500, {"field": "feedback"})
                source = decision.get("source")
                if source is not None and not isinstance(source, str):
                    _clear_candidates()
                    raise ServiceError("invalid-settle-decision", 500, {"field": "source"})

                if self._settle_bounce_count < max_bounces:
                    self._settle_bounce_count += 1
                    bounce_num = self._settle_bounce_count

                    def _commit_bounce() -> None:
                        cur = self.host.get_conversation(self.cid)
                        if cur is None:
                            return
                        ex = build_settle_feedback_exchange(
                            feedback=feedback,
                            bounce_number=bounce_num,
                            source=source,
                        )
                        idx = cur["messageCount"]
                        a_msg, t_msg = materialize_synthetic_pair(
                            ex, start_index=idx, turn_id=turn_id, request_id=request_id
                        )
                        upd = clone(cur)
                        upd["messageCount"] = idx + 2
                        upd["updatedAt"] = now()
                        self.host.commit_changes([
                            message_change(self.cid, a_msg),
                            message_change(self.cid, t_msg),
                            conversation_change(upd),
                        ])

                    await self.host.run_with_commit_lock(_commit_bounce)
                    _clear_candidates()
                    return False
                # bounce_count >= max_bounces -> fall through and settle cleanly!

            elif act == "pause":
                reason = decision.get("reason")
                if reason is not None and not isinstance(reason, str):
                    _clear_candidates()
                    raise ServiceError("invalid-settle-decision", 500, {"field": "reason"})
                note = reason.strip() if isinstance(reason, str) and reason.strip() else None

                def _commit_host_pause() -> None:
                    cur = self.host.get_conversation(self.cid)
                    if cur is None:
                        return
                    upd = clone(cur)
                    upd["lifecycle"] = "paused"
                    upd["pauseReason"] = "host_pause"
                    if note is not None:
                        upd["pauseNote"] = note
                    else:
                        upd.pop("pauseNote", None)
                    upd["updatedAt"] = now()
                    self.host.commit_changes([conversation_change(upd)])

                await self.host.run_with_commit_lock(_commit_host_pause)
                _clear_candidates()
                self.phase = "Paused"
                return True

            else:
                norm_val = decision.get("normalizedOutput", decision.get("normalized_output", _UNSET))
                if norm_val is not _UNSET:
                    try:
                        json.dumps(norm_val, ensure_ascii=False, allow_nan=False)
                    except (TypeError, ValueError):
                        _clear_candidates()
                        raise ServiceError("invalid-normalized-output", 500) from None
                    resolved_output = clone(norm_val)

        output_kind = (
            "contract"
            if candidate["kind"] == "contract"
            else ("reply" if isinstance(resolved_output, str) else "contract")
        )
        keep_response_ref = (
            candidate.get("responseRef")
            if (
                candidate["kind"] == "reply"
                and isinstance(resolved_output, str)
                and resolved_output == candidate["text"]
            )
            else None
        )
        _clear_candidates()
        await self._complete_turn(
            turn_id=turn_id,
            request_id=request_id,
            output=resolved_output,
            response_ref=keep_response_ref,
            output_kind=output_kind,
        )
        return True

    async def _resume_recovered_interactions(
        self,
        *,
        turn_id: str,
        request_id: str,
        pending_calls: list[dict[str, Any]],
        scheduling_enabled: bool,
        pinned_profile: Any = None,
    ) -> None:
        """Resume unexpired pending ask_user / tool_approval interactions after SIGKILL recovery (P0-C!)."""
        conv = self.host.get_conversation(self.cid)
        if conv is None:
            return
        profile = pinned_profile if pinned_profile is not None else self.host.get_profile(conv["profileKey"])
        limits = self.host.effective_limits(profile)
        serial_set = set((profile.tool_scheduling or {}).get("serialTools") or [])
        assert self._scheduling_turn is not None
        loop = asyncio.get_running_loop()

        exit_susp = self._enter_suspend_phase()
        exit_hitl = self.quota_tracker.enter_hitl_wait()
        try:
            # Wait for all recovered pending interactions to settle, executing approved domain tools via TurnScheduler!
            futs: list[asyncio.Future[None]] = []
            for item in pending_calls:
                call_rec = item["call"]
                inter_rec = item["interaction"]
                settled_fut = item["settled"]
                fut: asyncio.Future[None] = loop.create_future()
                futs.append(fut)

                async def _handle_one(
                    _call: dict[str, Any] = call_rec,
                    _inter: dict[str, Any] = inter_rec,
                    _sfut: asyncio.Future[dict[str, Any]] = settled_fut,
                    _dfut: asyncio.Future[None] = fut,
                ) -> None:
                    try:
                        outcome = await _await_interaction_or_abort(_sfut, self._cancel_event, asyncio.Event(), self._cancel_event)
                        kind = _inter["kind"]
                        if kind == "ask_user":
                            cfg = profile.human_interaction or {}
                            tb = cfg.get("onAskTimeout", "return_timeout_notice")
                            if outcome is None or outcome["status"] == "cancelled":
                                status, content, is_err, err_obj, ev_obj = (
                                    "failed",
                                    error_content("cancelled", "ask_user cancelled."),
                                    True,
                                    {"code": "cancelled"},
                                    None,
                                )
                            elif outcome["status"] == "expired":
                                rc = ask_user_fail_timeout_receipt() if tb == "fail_tool" else ask_user_timeout_receipt()
                                status = "failed" if rc["isError"] else "succeeded"
                                content, is_err = rc["content"], rc["isError"]
                                err_obj = {"code": "ask-user-timed-out"} if is_err else None
                                ev_obj = None if is_err else {"value": rc["value"]}
                            else:
                                payload = {"status": "answered", "interactionId": _inter["interactionId"], **(outcome.get("resolution") or {})}
                                status = "succeeded"
                                content = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
                                is_err, err_obj, ev_obj = False, None, {"value": payload}
                            await self._commit_recovered_call_terminal(
                                _call, status=status, content=content, is_error=is_err, error=err_obj, evidence=ev_obj
                            )
                            return

                        # kind == "tool_approval"
                        if outcome is None or outcome["status"] == "cancelled":
                            await self._commit_recovered_call_terminal(
                                _call,
                                status="failed",
                                content=error_content("cancelled", "Tool approval cancelled."),
                                is_error=True,
                                error={"code": "cancelled"},
                            )
                            return
                        if outcome["status"] == "expired":
                            await self._commit_recovered_call_terminal(
                                _call,
                                status="failed",
                                content=approval_timeout_receipt(),
                                is_error=True,
                                error={"code": "approval-timed-out"},
                            )
                            return
                        res_obj = outcome.get("resolution") or {}
                        if res_obj.get("approved") is not True:
                            reason = res_obj.get("reason") if isinstance(res_obj.get("reason"), str) else None
                            await self._commit_recovered_call_terminal(
                                _call,
                                status="failed",
                                content=approval_denied_receipt(reason),
                                is_error=True,
                                error={"code": "approval-denied", **({"message": reason} if reason else {})},
                            )
                            return

                        # Approved after SIGKILL recovery! Point 3 atomic pre-dispatch re-check inside commit_lock!
                        pargs = resolve_prepared_reference(_call.get("prepared"), self.host.artifacts_dir)
                        exec_done: asyncio.Future[None] = loop.create_future()

                        async def _exec_recovered(call_cancel: asyncio.Event) -> None:
                            # P1-10: Full Tier 2 ToolWatchdog + heartbeat() + CancelledError + Point 3 re-check!
                            watchdog = ToolWatchdog(limits.get("toolExecutionTimeoutMs"))
                            tool_lease: Callable[[], None] | None = None
                            try:
                                if call_cancel.is_set() or self._cancel_event.is_set():
                                    if not self._cancel_event.is_set():
                                        await self._commit_recovered_call_terminal(
                                            _call,
                                            status="not-executed",
                                            content=error_content("cancelled", "Cancelled before execution."),
                                            is_error=True,
                                            error={"code": "cancelled"},
                                            dispatch_started=False,
                                        )
                                    return

                                # Point 3 Atomic Pre-Dispatch Re-Check + dispatchStarted=True + lease inside ONE commit_lock!
                                def _recheck_and_mark_recovered() -> tuple[Any | None, Callable[[], None] | None]:
                                    live_c = self.host.get_conversation(self.cid)
                                    if live_c is None:
                                        bcode, bmsg = "tool-disabled", f"Tool '{_call['name']}' is no longer available."
                                        latest = self.host.records.get(f"call:{_call['callRef']}")
                                        upd = dict(latest) if isinstance(latest, dict) else dict(_call)
                                        upd["status"] = "not-executed"
                                        upd["dispatchStarted"] = False
                                        upd["error"] = {"code": bcode, "message": bmsg}
                                        upd["receiptContent"] = error_content(bcode, bmsg)
                                        upd["receiptIsError"] = True
                                        upd["finishedAt"] = now()
                                        self.host.commit_changes([call_change(upd)])
                                        return None, None
                                    live_def, bcode, bmsg = recheck_domain_tool_dispatch(
                                        surface=self.host.surface,
                                        conv_record=live_c,
                                        memory_overrides=self.host._memory_overrides,
                                        session_overrides=load_session_overrides(self.host.records),
                                        tool_name=_call["name"],
                                        expected_fingerprint=_call.get("toolFingerprint"),
                                    )
                                    if live_def is None:
                                        assert bcode is not None
                                        msg = bmsg or f"Tool '{_call['name']}' blocked before dispatch."
                                        latest = self.host.records.get(f"call:{_call['callRef']}")
                                        upd = dict(latest) if isinstance(latest, dict) else dict(_call)
                                        upd["status"] = "not-executed"
                                        upd["dispatchStarted"] = False
                                        upd["error"] = {"code": bcode, "message": msg}
                                        upd["receiptContent"] = error_content(bcode, msg)
                                        upd["receiptIsError"] = True
                                        upd["finishedAt"] = now()
                                        self.host.commit_changes([call_change(upd)])
                                        return None, None
                                    latest = self.host.records.get(f"call:{_call['callRef']}")
                                    upd = dict(latest) if isinstance(latest, dict) else dict(_call)
                                    upd["dispatchStarted"] = True
                                    self.host.commit_changes([call_change(upd)])
                                    return live_def, self.host.acquire_tool_lease(live_def)

                                live_tdef, tool_lease = await self.host.run_with_commit_lock(
                                    _recheck_and_mark_recovered
                                )
                                if live_tdef is None:
                                    return

                                live_c = self.host.get_conversation(self.cid)
                                rec_call_id = _call.get("callId") or (_call.get("schedule") or {}).get("callId") or ""

                                def _rec_report_progress(summary: str) -> None:
                                    if not isinstance(summary, str) or self._cancel_event.is_set() or call_cancel.is_set():
                                        return
                                    truncated = summary[:512]
                                    self.host.emit_watch({
                                        "type": "tool_progress",
                                        "conversationId": self.cid,
                                        "turnId": turn_id,
                                        "callRef": _call["callRef"],
                                        "callId": rec_call_id,
                                        "name": live_tdef.name,
                                        "summary": truncated,
                                        "progress": truncated,
                                    })

                                rec_meta = _conv_meta_pair(live_c)
                                ctx = CallbackContext({
                                    "sessionId": self.host.session_id,
                                    "session_id": self.host.session_id,
                                    "conversationId": self.cid,
                                    "conversation_id": self.cid,
                                    "parentConversationId": live_c.get("parentId") if live_c else None,
                                    "parent_conversation_id": live_c.get("parentId") if live_c else None,
                                    "depth": live_c.get("depth", 0) if live_c else 0,
                                    "profileKey": live_c.get("profileKey", "") if live_c else "",
                                    "profile_key": live_c.get("profileKey", "") if live_c else "",
                                    **rec_meta,
                                    "turnId": turn_id,
                                    "turn_id": turn_id,
                                    "callId": rec_call_id,
                                    "call_id": rec_call_id,
                                    "callRef": _call["callRef"],
                                    "call_ref": _call["callRef"],
                                    "name": live_tdef.name,
                                    "cancelEvent": call_cancel,
                                    "cancel_event": call_cancel,
                                    "heartbeat": watchdog.heartbeat,
                                    "reportProgress": _rec_report_progress,
                                    "report_progress": _rec_report_progress,
                                })
                                raw_r = live_tdef.execute(clone(pargs), ctx)
                                if inspect.isawaitable(raw_r):
                                    exec_task = asyncio.create_task(raw_r)
                                    w_task = asyncio.create_task(watchdog.cancel_event.wait())
                                    c_task = asyncio.create_task(call_cancel.wait())
                                    sc_task = asyncio.create_task(self._cancel_event.wait())
                                    try:
                                        done, pending = await asyncio.wait(
                                            {exec_task, w_task, c_task, sc_task},
                                            return_when=asyncio.FIRST_COMPLETED,
                                        )
                                        for p in pending:
                                            p.cancel()
                                        if exec_task in done:
                                            val = exec_task.result()
                                        else:
                                            exec_task.cancel()
                                            try:
                                                await exec_task
                                            except (asyncio.CancelledError, Exception):
                                                pass
                                            if watchdog.timed_out:
                                                raise ServiceError("tool-timeout", 408)
                                            raise ServiceError("cancelled", 499)
                                    finally:
                                        if not exec_task.done():
                                            exec_task.cancel()
                                            try:
                                                await exec_task
                                            except (asyncio.CancelledError, Exception):
                                                pass
                                        w_task.cancel()
                                        c_task.cancel()
                                        sc_task.cancel()
                                else:
                                    val = raw_r
                                ev = store_evidence(val, self.host.artifacts_dir)
                                proj = projected_content(
                                    live_tdef,
                                    ev,
                                    val,
                                    call_ref=_call["callRef"],
                                    artifacts_dir=self.host.artifacts_dir,
                                )
                                await self._commit_recovered_call_terminal(
                                    _call,
                                    status="succeeded",
                                    content=proj["content"],
                                    is_error=False,
                                    parts=proj["parts"],
                                    evidence=ev,
                                    dispatch_started=True,
                                )
                            except asyncio.CancelledError:
                                if not self._cancel_event.is_set():
                                    await self._commit_recovered_call_terminal(
                                        _call,
                                        status="failed",
                                        content=error_content("cancelled", f"Tool '{_call['name']}' was cancelled."),
                                        is_error=True,
                                        error={"code": "cancelled"},
                                        dispatch_started=True,
                                    )
                            except Exception as exc:
                                code = (
                                    "tool-timeout"
                                    if watchdog.timed_out
                                    else (exc.code if isinstance(exc, ServiceError) else "tool-error")
                                )
                                await self._commit_recovered_call_terminal(
                                    _call,
                                    status="failed",
                                    content=error_content(code, str(exc)),
                                    is_error=True,
                                    error={"code": code, "message": str(exc)},
                                    dispatch_started=True,
                                )
                            finally:
                                watchdog.dispose()
                                if tool_lease is not None:
                                    tool_lease()
                                if not exec_done.done():
                                    exec_done.set_result(None)

                        def _cancel_recovered_queued(
                            _c: dict[str, Any] = _call,
                            _ed: asyncio.Future[None] = exec_done,
                        ) -> None:
                            async def _settle() -> None:
                                try:
                                    if not self._cancel_event.is_set():
                                        await self._commit_recovered_call_terminal(
                                            _c,
                                            status="not-executed",
                                            content=error_content("cancelled", "Recovered tool call cancelled while queued."),
                                            is_error=True,
                                            error={"code": "cancelled"},
                                            dispatch_started=False,
                                        )
                                finally:
                                    if not _ed.done():
                                        _ed.set_result(None)

                            asyncio.create_task(_settle())

                        mode = "serial" if _call["name"] in serial_set else "parallel"
                        self._scheduling_turn.scheduler.admit([
                            ScheduledCall(
                                call_ref=_call["callRef"],
                                mode=mode,
                                start=_exec_recovered,
                                cancel_queued=_cancel_recovered_queued,
                            )
                        ])
                        await exec_done
                    finally:
                        if not _dfut.done():
                            _dfut.set_result(None)

                asyncio.create_task(_handle_one())

            if futs:
                await asyncio.gather(*futs)

            # Now pair ALL remaining unpaired toolCalls from the last assistant message in declaration order!
            if not self._cancel_event.is_set():
                await self.host.run_with_commit_lock(
                    lambda: self.host.pair_unpaired_calls_locked(self.cid, turn_id, request_id)
                )
        finally:
            exit_hitl()
            exit_susp()

    async def _commit_recovered_call_terminal(
        self,
        call_rec: dict[str, Any],
        *,
        status: str,
        content: str,
        is_error: bool,
        parts: list[dict[str, Any]] | None = None,
        error: dict[str, Any] | None = None,
        evidence: dict[str, Any] | None = None,
        dispatch_started: bool | None = None,
    ) -> None:
        def _write() -> None:
            latest = self.host.records.get(f"call:{call_rec['callRef']}")
            upd = dict(latest) if isinstance(latest, dict) else dict(call_rec)
            upd["status"] = status
            upd["receiptContent"] = content
            upd["receiptIsError"] = is_error
            if parts:
                upd["receiptParts"] = parts
            upd["finishedAt"] = now()
            if dispatch_started is not None:
                upd["dispatchStarted"] = dispatch_started
            if error is not None:
                upd["error"] = error
            if evidence is not None:
                upd["evidence"] = evidence
            self.host.commit_changes([call_change(upd)])

        await self.host.run_with_commit_lock(_write)

    async def _record_attempt_terminal(
        self,
        req_ref: str,
        turn_id: str,
        model_key: str,
        started_at: str,
        status: str,
        code: str,
        usage: dict[str, Any] | None = None,
    ) -> None:
        def _write() -> None:
            rec: dict[str, Any] = {
                "requestRef": req_ref,
                "number": 1,
                "status": status,
                "conversationId": self.cid,
                "turnId": turn_id,
                "purpose": "turn",
                "model": model_key,
                "error": {"code": code},
                "createdAt": started_at,
                "finishedAt": now(),
            }
            if isinstance(usage, dict) and usage:
                rec["usage"] = usage
            self.host.commit_accounting_changes([attempt_change(rec)])

        await self.host.run_with_commit_lock(_write)

    async def _complete_turn(
        self,
        *,
        turn_id: str,
        request_id: str,
        output: Any,
        response_ref: str | None,
        output_kind: str | None = None,
    ) -> None:
        def _write() -> None:
            conv = self.host.get_conversation(self.cid)
            if conv is None:
                return
            stamp = now()
            turns = load_conversation_turns(self.host.records, self.cid)
            existing_turn = next((t for t in turns if t["turnId"] == turn_id), None)
            turn_rec: dict[str, Any] = {
                **(existing_turn or {
                    "turnId": turn_id,
                    "conversationId": self.cid,
                    "requestId": request_id,
                    "createdAt": stamp,
                }),
                "status": "completed",
                "output": output,
                **({"outputKind": output_kind} if output_kind is not None else {}),
                "finishedAt": stamp,
            }
            if response_ref is not None and isinstance(output, str):
                turn_rec["responseRef"] = response_ref
            else:
                turn_rec.pop("responseRef", None)

            upd_conv = clone(conv)
            upd_conv.pop("pauseReason", None)
            upd_conv.pop("pauseNote", None)
            # Ephemeral child closes immediately upon turn completion to free maxActiveChildren!
            if upd_conv.get("retention") == "ephemeral":
                upd_conv["lifecycle"] = "closed"
                upd_conv["closedAt"] = stamp
            else:
                upd_conv["lifecycle"] = "idle"
            upd_conv["updatedAt"] = stamp

            changes = [turn_change(turn_rec), conversation_change(upd_conv)]
            self.host.commit_with_timeline_point(changes, kind="conversation-turn")

        await self.host.run_with_commit_lock(_write)
        self.phase = "Closed" if (self.host.get_conversation(self.cid) or {}).get("lifecycle") == "closed" else "Idle"

    async def _fail_turn(self, turn_id: str, request_id: str, code: str, message: str) -> None:
        def _write() -> None:
            conv = self.host.get_conversation(self.cid)
            if conv is None:
                return
            stamp = now()
            turns = load_conversation_turns(self.host.records, self.cid)
            existing_turn = next((t for t in turns if t["turnId"] == turn_id), None)
            turn_rec: dict[str, Any] = {
                **(existing_turn or {
                    "turnId": turn_id,
                    "conversationId": self.cid,
                    "requestId": request_id,
                    "createdAt": stamp,
                }),
                "status": "failed",
                "code": code,
                "error": {"code": code, "message": message},
                "finishedAt": stamp,
            }
            upd_conv = clone(conv)
            upd_conv.pop("pauseReason", None)
            upd_conv.pop("pauseNote", None)
            if upd_conv.get("retention") == "ephemeral":
                upd_conv["lifecycle"] = "closed"
                upd_conv["closedAt"] = stamp
            else:
                upd_conv["lifecycle"] = "idle"
            upd_conv["updatedAt"] = stamp

            changes = [turn_change(turn_rec), conversation_change(upd_conv)]
            self.host.commit_with_timeline_point(changes, kind="conversation-turn")

        await self.host.run_with_commit_lock(_write)
        self.phase = "Closed" if (self.host.get_conversation(self.cid) or {}).get("lifecycle") == "closed" else "Idle"


async def _await_interaction_or_abort(
    settled_fut: asyncio.Future[dict[str, Any]],
    call_cancel: asyncio.Event,
    batch_abort: asyncio.Event,
    turn_cancel: asyncio.Event,
) -> dict[str, Any] | None:
    if settled_fut.done():
        return settled_fut.result()
    if call_cancel.is_set() or batch_abort.is_set() or turn_cancel.is_set():
        return None
    w_call = asyncio.create_task(call_cancel.wait())
    w_batch = asyncio.create_task(batch_abort.wait())
    w_turn = asyncio.create_task(turn_cancel.wait())
    try:
        done, pending = await asyncio.wait(
            {settled_fut, w_call, w_batch, w_turn},
            return_when=asyncio.FIRST_COMPLETED,
        )
        for p in pending:
            if p is not settled_fut:
                p.cancel()
        if settled_fut in done:
            return settled_fut.result()
        return None
    finally:
        w_call.cancel()
        w_batch.cancel()
        w_turn.cancel()
