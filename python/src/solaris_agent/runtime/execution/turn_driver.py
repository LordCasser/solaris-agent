"""Lean eleven-phase ConversationTurnDriver orchestrating ReActLoop phases across execution submodules."""

import asyncio
import contextvars
from typing import Any, Callable

from ...errors import ServiceError
from ...records.conversation import load_conversation_messages, turn_key
from ...surface.binding_fallback import (
    DEFAULT_BINDING_FALLBACK,
    raise_for_binding_fallback_failure,
    resolve_binding_with_fallback,
)
from ...surface.snapshot import IN_COMMIT_LOCK_SESSIONS, HostSurfaceSnapshot
from ...util.json_copy import clone
from ..collaboration.inbox import load_queued_inbox
from ..context.selection import (
    resolve_context_budget,
    resolve_effective_effort,
    validate_model_for_profile,
)
from ..scheduler.scheduling_turn import SchedulingTurn
from ..tools.evidence import load_evidence_value
from ..tools.submit_turn_output import SUBMIT_TURN_OUTPUT_NAME
from .boundary import CallbackContext, apply_binding_behaviors, run_boundary_commit
from .dispatch import execute_tool_batch
from .quotas import TurnQuotaTracker
from .recovery_hitl import resume_recovered_interactions
from .sampling import apply_compaction_watermarks, build_step_payload, execute_sampling_step
from .settle import execute_completion_gate, fail_turn

__all__ = [
    "CallbackContext",
    "ConversationTurnDriver",
    "apply_binding_behaviors",
]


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
        self._abort_lock = asyncio.Lock()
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
        self.in_delegation_gate_wait = False
        self._cancelled_partial_output: tuple[str, dict[str, Any]] | None = None

    def set_cancelled_partial_output(
        self,
        turn_id: str,
        draft: dict[str, Any] | None,
    ) -> None:
        """Store finalized partial-output draft for a cancelled sampling attempt on ``turn_id``."""
        if draft is None:
            self._cancelled_partial_output = None
        else:
            self._cancelled_partial_output = (turn_id, draft)

    def take_cancelled_partial_output(self, turn_id: str) -> dict[str, Any] | None:
        """Consume and return the cancelled partial-output draft if it matches ``turn_id``."""
        entry = self._cancelled_partial_output
        if entry is None or entry[0] != turn_id:
            return None
        self._cancelled_partial_output = None
        return entry[1]

    def clear_cancelled_partial_output(self) -> None:
        """Discard any transient cancelled partial-output draft."""
        self._cancelled_partial_output = None

    @property
    def phase(self) -> str:
        return self._phase

    @phase.setter
    def phase(self, new_phase: str) -> None:
        if self._phase == new_phase:
            return
        self._phase = new_phase
        if getattr(self.host, "_closed", False) or not self.host.has_watch_subscribers_for(
            "conversation_state"
        ):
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

    def has_wakeable_inbox(self) -> bool:
        if not self._inbox_wake_pending:
            return False
        return any(
            m.get("wake", "always") != "never"
            for m in load_queued_inbox(self.host._journal.records, self.cid)
        )

    def has_external_boundary(self) -> bool:
        if self._steer_queue or self._interrupt_queue or self._cancel_event.is_set():
            return True
        return self.has_wakeable_inbox()

    def has_interruptive_boundary(self) -> bool:
        """Config-only steer MUST NOT wake ``conversation_observe(wait=True)``."""
        if self._cancel_event.is_set() or bool(self._interrupt_queue):
            return True
        return any(item.get("has_message", False) for item in self._steer_queue)

    def has_round_interrupt_boundary(self) -> bool:
        """Boundary predicate for ``SchedulingTurn.wait_for_round``: excludes config-only steer."""
        return self.has_interruptive_boundary() or self.has_wakeable_inbox()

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
        if not self._cancel_event.is_set():
            self.clear_cancelled_partial_output()
        if self._active_model_task is not None and not self._active_model_task.done():
            self._active_model_task.cancel()
        if entry.get("cancel_running_tools"):
            if self._batch_abort_event is not None:
                self._batch_abort_event.set()
            if self._scheduling_turn is not None:
                self._scheduling_turn.scheduler.cancel_all_live()
        self._notify_boundary()

    async def abort_for_cancel(self) -> None:
        """Stop in-flight model attempt and scheduler for conversation ``cancel()`` / ``close()``."""
        async with self._abort_lock:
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
            self._inbox_wake_pending = False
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
        conv0 = self.host.get_conversation(self.cid)
        if conv0 is None or conv0.get("lifecycle") == "closed" or self.host.is_closing(self.cid):
            raise ServiceError("conversation-closed", 409, {"conversationId": self.cid})
        self._cancel_event.clear()
        self._interrupt_event.clear()
        self.clear_cancelled_partial_output()
        self._accepted_contract_output = None
        self._pending_reply_candidate = None
        self._active_turn_id = turn_id
        self._active_request_id = request_id
        self._pinned_core = self.host._surface
        self._seen_failed_call_refs.clear()
        if fresh_turn:
            self.quota_tracker.reset_for_fresh_turn()
            self._settle_bounce_count = 0
            self._clean_board_reminded_rev = None
        else:
            self.quota_tracker.resume_clock()
            if not recovered_pending_calls:
                tail = self.host._journal.get_last_conversation_message(self.cid)
                if tail is not None:
                    if (
                        tail.get("turnId") == turn_id
                        and tail.get("role") == "tool"
                        and tail.get("name") == SUBMIT_TURN_OUTPUT_NAME
                        and tail.get("isError") is not True
                        and isinstance(tail.get("callRef"), str)
                    ):
                        call_rec = self.host._journal.records.get(f"call:{tail['callRef']}")
                        if isinstance(call_rec, dict) and call_rec.get("status") == "succeeded":
                            val = load_evidence_value(call_rec.get("evidence"), self.host.artifacts_dir)
                            self._accepted_contract_output = {"hasOutput": True, "value": clone(val)}
                    elif (
                        tail.get("turnId") == turn_id
                        and tail.get("role") == "assistant"
                        and not tail.get("toolCalls")
                    ):
                        self._pending_reply_candidate = {
                            "kind": "reply",
                            "text": tail.get("content", ""),
                            "model": tail.get("model", ""),
                            "responseRef": tail.get("responseRef"),
                        }

        async def _runner() -> None:
            current_task = asyncio.current_task()
            try:
                await self._run_turn_loop(
                    turn_id=turn_id,
                    request_id=request_id,
                    recovered_pending_calls=recovered_pending_calls,
                )
            finally:
                if self._turn_task is current_task:
                    self.quota_tracker.pause_clock()
                    sched = self._scheduling_turn
                    self._scheduling_turn = None
                    if sched is not None:
                        try:
                            await sched.close()
                        except Exception:
                            pass
                    live_conv_end = self.host.get_conversation(self.cid)
                    if live_conv_end is None or live_conv_end.get("lifecycle") == "closed":
                        await self.host.background_tasks.stop_conversation(self.cid)
                    elif self._turn_task is current_task:
                        await self.host.background_tasks.stop_turn(self.cid, turn_id)
                    if self._turn_task is current_task:
                        self._pinned_core = None
                        self._active_turn_id = None
                        self._active_request_id = None
                        self._turn_task = None
                    self.host.notify_state_change()
                    live_conv_post = self.host.get_conversation(self.cid)
                    if (
                        self._turn_task is None
                        and not self._cancel_event.is_set()
                        and not self.host.is_closing(self.cid)
                        and live_conv_post is not None
                        and live_conv_post.get("lifecycle") != "closed"
                    ):
                        self.host.schedule_post_turn_drain(self.cid)

        # Launch with a clean IN_COMMIT_LOCK_SESSIONS context so start_turn() can be called
        # synchronously inside _commit_lock without leaking lock ownership into async callbacks.
        task_ctx = contextvars.copy_context()
        task_ctx.run(IN_COMMIT_LOCK_SESSIONS.set, frozenset())
        self._turn_task = asyncio.create_task(_runner(), context=task_ctx)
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
        def _verify_turn_live() -> dict[str, Any] | None:
            if self._cancel_event.is_set() or self.host.is_closing(self.cid):
                return None
            live_c = self.host.get_conversation(self.cid)
            if live_c is None or live_c.get("lifecycle") == "closed":
                return None
            live_t = self.host._journal.records.get(turn_key(self.cid, turn_id))
            if not isinstance(live_t, dict) or live_t.get("status") != "running":
                return None
            return live_c

        conv = await self.host.run_with_commit_lock(_verify_turn_live)
        if conv is None:
            return
        pinned_core = self._pinned_core if self._pinned_core is not None else self.host._surface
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
            if recovered_pending_calls:
                await resume_recovered_interactions(
                    self,
                    turn_id=turn_id,
                    request_id=request_id,
                    pending_calls=recovered_pending_calls,
                    scheduling_enabled=scheduling_enabled,
                    pinned_profile=pinned_profile,
                )

            while not self._cancel_event.is_set():
                # Phase 1: BoundaryCommit
                self.clear_cancelled_partial_output()
                self.phase = "BoundaryCommit"
                boundary = await run_boundary_commit(
                    self,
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

                if self._accepted_contract_output is not None:
                    finished = await execute_completion_gate(
                        self,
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
                    finished = await execute_completion_gate(
                        self,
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
                self.quota_tracker.check_before_step(limits, active_binding)

                res_b = resolve_binding_with_fallback(
                    surface=pinned_core,
                    policy=getattr(self.host, "binding_fallback", DEFAULT_BINDING_FALLBACK),
                    phase="execution",
                    session_id=self.host.session_id,
                    conversation_id=self.cid,
                    profile_id=conv["profileKey"],
                    current_binding=active_binding,
                )
                if not res_b["ok"]:
                    raise_for_binding_fallback_failure(
                        res_b,
                        phase="execution",
                        session_id=self.host.session_id,
                        conversation_id=self.cid,
                        profile_id=conv["profileKey"],
                    )
                model_key = res_b["model"]
                effort = res_b["effort"]
                provider = res_b["provider"]
                model_entry = res_b["entry"]
                resolved_max_out = res_b["resolvedMaxOutputTokens"]
                budget = resolve_context_budget(profile, model_entry, resolved_max_out)

                def _rebuild() -> tuple[dict[str, Any], int, int, dict[str, Any], list[dict[str, Any]]]:
                    return build_step_payload(
                        self,
                        conv=conv,
                        turn_id=turn_id,
                        pinned_core=pinned_core,
                        profile=profile,
                        active_binding=active_binding,
                        provider=provider,
                        model_key=model_key,
                        model_entry=model_entry,
                        resolved_max_out=resolved_max_out,
                        effort=effort,
                        scheduling_enabled=scheduling_enabled,
                    )

                payload, raw_est, effective_est, assembled, layer7_notices = _rebuild()

                # Phase 2: Compaction Watermarks
                wm_action, payload, raw_est, effective_est, assembled, layer7_notices = await apply_compaction_watermarks(
                    self,
                    profile=profile,
                    budget=budget,
                    payload=payload,
                    raw_est=raw_est,
                    effective_est=effective_est,
                    assembled=assembled,
                    layer7_notices=layer7_notices,
                    rebuild_payload=_rebuild,
                )
                if wm_action == "return":
                    return
                if wm_action == "continue":
                    continue

                # Phase 3: Sampling
                step_res = await execute_sampling_step(
                    self,
                    turn_id=turn_id,
                    request_id=request_id,
                    profile=profile,
                    provider=provider,
                    model_key=model_key,
                    model_entry=model_entry,
                    payload=payload,
                    raw_est=raw_est,
                    effective_est=effective_est,
                    budget=budget,
                    assembled=assembled,
                    layer7_notices=layer7_notices,
                    limits=limits,
                    scheduling_enabled=scheduling_enabled,
                    rebuild_payload=_rebuild,
                    fail_turn_fn=lambda tid, rid, code, msg, det=None: fail_turn(
                        self, tid, rid, code, msg, details=det
                    ),
                )
                if step_res["action"] == "return":
                    return
                if step_res["action"] == "continue":
                    continue

                # Phases 4..7: Tool Batch Execution
                if step_res["action"] == "batch":
                    await execute_tool_batch(
                        self,
                        turn_id=turn_id,
                        request_id=request_id,
                        response_ref=step_res["response_ref"],
                        batch_entries=step_res["batch_entries"],
                        scheduling_enabled=scheduling_enabled,
                        profile=profile,
                        pinned_core=pinned_core,
                        remaining_input_tokens=step_res.get("remaining_input_tokens"),
                    )
                    if self._cancel_event.is_set():
                        return
                    continue

                # Phase 8: No Tool Calls -> CompletionGate
                self._pending_reply_candidate = step_res["candidate"]
                finished = await execute_completion_gate(
                    self,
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
                await fail_turn(
                    self,
                    turn_id,
                    request_id,
                    exc.code,
                    str(exc),
                    details=exc.details,
                )
        except asyncio.CancelledError:
            return
        except Exception as exc:
            if not self._cancel_event.is_set():
                await fail_turn(self, turn_id, request_id, "internal-error", str(exc))
        finally:
            if self._turn_task is asyncio.current_task():
                self._pinned_core = None
