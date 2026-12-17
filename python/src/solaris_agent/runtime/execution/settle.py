"""CompletionGate (drain tools/delegations with 4-level priority & SIGTTIN, strict/TaskBoard, settle policy, WUNTRACED) and turn termination."""

import asyncio
import inspect
import json
from typing import Any, Callable

from ...definitions.profile import DEFAULT_MAX_SETTLE_BOUNCES
from ...errors import ServiceError
from ...records.conversation import (
    build_cancelled_inbox_tombstone,
    build_cancelled_pending_directive_tombstone,
    conversation_change,
    inbox_change,
    load_pending_directives,
    maybe_reset_foreground_on_close,
    message_change,
    pending_directive_change,
    turn_change,
    turn_key,
)
from ...records.delegation import (
    ABNORMAL_DELEGATION_STATUSES,
    OPEN_DELEGATION_STATUSES,
    SETTLED_DELEGATION_STATUSES,
    build_completed_delegation_outcome,
    build_failed_delegation_outcome,
    load_delegations_for_delegator_turn,
    load_open_delegations_for_turn,
)
from ...records.interaction import load_interactions
from ...records.runtime_event import (
    build_settle_feedback_event,
    build_strict_mode_nudge_event,
    materialize_runtime_event,
    materialize_staged_events_locked,
)
from ...records.task_board import load_task_board
from ...util.json_copy import clone
from ...util.time import now
from ..collaboration.inbox import load_queued_inbox
from ..collaboration.settlement import (
    build_pause_delegation_settlements,
    build_turn_terminal_delegation_settlements,
)
from ..context.schedule_projection import collect_undelivered_late_settled
from ..sideband import run_sideband
from ..taskboard import check_task_board_clean_on_settle
from ..tools.submit_turn_output import SUBMIT_TURN_OUTPUT_NAME
from .boundary import CallbackContext, conv_meta_pair
from .commit_batches import commit_bounded_settlement_batches

_UNSET = object()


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


async def drain_scheduled_tools_for_gate(
    driver: Any,
    *,
    turn_id: str,
    scheduling_enabled: bool,
) -> str:
    """Drain running background tools before accepting completion; preempt immediately on any failure."""
    driver.phase = "CompletionGate"
    if not scheduling_enabled or driver._scheduling_turn is None:
        if driver.has_external_boundary():
            return "boundary-preempted"
        return "drained"

    host = driver.host
    cid = driver.cid

    def _running_refs() -> list[str]:
        sec = getattr(host._journal, "secondary_meta", None)
        if sec is not None:
            refs: list[str] = []
            for cref in sec.active_running_calls:
                entry = sec.active_calls.get(cref)
                if entry is not None:
                    cm = entry[1]
                    if cm.get("conversationId") == cid and cm.get("turnId") == turn_id:
                        refs.append(cref)
            return refs
        refs = []
        for key in host._journal.records:
            if not key.startswith("call:"):
                continue
            val = host._journal.records.get(key)
            if isinstance(val, dict) and val.get("conversationId") == cid and val.get("turnId") == turn_id and val.get("status") == "running":
                refs.append(val["callRef"])
        return refs

    def _has_new_failure() -> bool:
        sec = getattr(host._journal, "secondary_meta", None)
        if sec is not None:
            for cref, (_seq, cm) in sec.active_calls.items():
                if cm.get("conversationId") != cid or cm.get("turnId") != turn_id:
                    continue
                if cm.get("scheduleAck") not in ("running", "queued"):
                    continue
                if cm.get("scheduleDelivered") is True:
                    continue
                if cm.get("status") == "failed" and cref not in driver._seen_failed_call_refs:
                    driver._seen_failed_call_refs.add(cref)
                    return True
            return False
        for key in host._journal.records:
            if not key.startswith("call:"):
                continue
            val = host._journal.records.get(key)
            if not isinstance(val, dict):
                continue
            if val.get("conversationId") != cid or val.get("turnId") != turn_id:
                continue
            sched = val.get("schedule")
            if not isinstance(sched, dict) or sched.get("ack") not in ("running", "queued"):
                continue
            if sched.get("delivered") is True:
                continue
            if val.get("status") == "failed" and val["callRef"] not in driver._seen_failed_call_refs:
                driver._seen_failed_call_refs.add(val["callRef"])
                return True
        return False

    gate = await driver._scheduling_turn.drain_for_completion_gate(
        running_refs_fn=_running_refs,
        has_new_failure_fn=_has_new_failure,
        cancel_event=driver._cancel_event,
        has_interrupt_or_steer=driver.has_external_boundary,
    )
    if gate == "drained" and collect_undelivered_late_settled(
        host._journal.records, conversation_id=cid, turn_id=turn_id
    ):
        return "late-results"
    return gate


def _is_delegation_hitl_blocked(
    host: Any,
    delegation: dict[str, Any],
    visited: frozenset[str],
) -> bool:
    """POSIX ``SIGTTIN`` strict non-empty transitive HITL predicate for one open delegation."""
    if delegation.get("status") not in OPEN_DELEGATION_STATUSES:
        return False
    target_cid = delegation.get("targetConversationId")
    if not isinstance(target_cid, str) or not target_cid or target_cid in visited:
        return False
    target_conv = host.get_conversation(target_cid)
    if not isinstance(target_conv, dict) or target_conv.get("lifecycle") != "active":
        return False

    # Condition 1: target itself has >= 1 pending HITL interaction:*
    if load_interactions(host._journal.records, conversation_id=target_cid, status="pending"):
        return True

    # Condition 2: target is in_delegation_gate_wait, its active turn's open delegation set is
    # STRICTLY NON-EMPTY, and EVERY open delegation is recursively HITL-blocked.
    target_drv = host.drivers.get(target_cid)
    if target_drv is None or not getattr(target_drv, "in_delegation_gate_wait", False):
        return False
    target_turn_id = target_conv.get("activeTurnId") or getattr(target_drv, "_active_turn_id", None)
    if not isinstance(target_turn_id, str) or not target_turn_id:
        return False
    child_open = load_open_delegations_for_turn(host._journal.records, target_cid, target_turn_id)
    if not child_open:
        return False
    next_visited = visited | {target_cid}
    return all(_is_delegation_hitl_blocked(host, cd, next_visited) for cd in child_open)


async def drain_delegations_for_gate(
    driver: Any,
    *,
    turn_id: str,
    limits: dict[str, Any],
) -> str:
    """CompletionGate Step ②: 4-level delegation gate with POSIX SIGTTIN clock freeze and turnDurationMs race.

    Returns one of ``'drained' | 'reenter-boundary' | 'boundary-preempted' | 'cancelled'``.
    """
    host = driver.host
    cid = driver.cid

    def _classify() -> tuple[str, list[dict[str, Any]]]:
        if driver._cancel_event.is_set():
            return "cancelled", []
        if driver.has_round_interrupt_boundary():
            return "boundary-preempted", []
        dels = load_delegations_for_delegator_turn(host._journal.records, cid, turn_id)
        if not dels:
            return "drained", []

        # Priority 1: any unseen ABNORMAL/PAUSED settled delegation immediately preempts.
        for d in dels:
            if (
                d.get("status") in ABNORMAL_DELEGATION_STATUSES
                and d.get("deliveredToDelegator") is not True
                and d.get("observedByDelegator") is not True
            ):
                return "reenter-boundary", []

        # Priority 2: any open (queued/running) delegation -> enter/hold SuspendedWait.
        open_dels = [d for d in dels if d.get("status") in OPEN_DELEGATION_STATUSES]
        if open_dels:
            return "wait", open_dels

        # Priority 3: all delegations settled; if any unseen -> single batch ReenterBoundary.
        for d in dels:
            if (
                d.get("status") in SETTLED_DELEGATION_STATUSES
                and d.get("deliveredToDelegator") is not True
                and d.get("observedByDelegator") is not True
            ):
                return "reenter-boundary", []

        # Priority 4: all settled and already delivered/observed -> zero extra sampling.
        return "drained", []

    first_state, first_open = _classify()
    if first_state != "wait":
        return first_state

    exit_hitl_cb: Callable[[], None] | None = None
    exit_susp = driver._enter_suspend_phase()
    driver.in_delegation_gate_wait = True
    host.notify_state_change()

    def _sync_hitl_freeze(open_dels: list[dict[str, Any]]) -> None:
        nonlocal exit_hitl_cb
        all_hitl = bool(open_dels) and all(
            _is_delegation_hitl_blocked(host, d, frozenset({cid})) for d in open_dels
        )
        if all_hitl and exit_hitl_cb is None:
            exit_hitl_cb = driver.quota_tracker.enter_hitl_wait()
        elif not all_hitl and exit_hitl_cb is not None:
            cb = exit_hitl_cb
            exit_hitl_cb = None
            cb()

    try:
        _sync_hitl_freeze(first_open)
        while True:
            wake_ev = asyncio.Event()
            unsub_state = host.subscribe_state_events(wake_ev.set)
            unsub_bound = driver.on_boundary(wake_ev.set)
            try:
                state, open_dels = _classify()
                if state != "wait":
                    return state
                _sync_hitl_freeze(open_dels)
                wait_task = asyncio.create_task(wake_ev.wait())
                try:
                    await driver.quota_tracker.race_with_turn_duration(
                        wait_task,
                        lambda: host.get_conversation(cid)["activeBinding"].get(
                            "turnDurationMs", limits.get("turnDurationMs")
                        ) if host.get_conversation(cid) else None,
                        driver._cancel_event,
                    )
                finally:
                    if not wait_task.done():
                        wait_task.cancel()
                        try:
                            await wait_task
                        except (asyncio.CancelledError, Exception):
                            pass
            finally:
                unsub_bound()
                unsub_state()
    finally:
        if exit_hitl_cb is not None:
            cb = exit_hitl_cb
            exit_hitl_cb = None
            cb()
        driver.in_delegation_gate_wait = False
        exit_susp()
        host.notify_state_change()


async def execute_completion_gate(
    driver: Any,
    *,
    turn_id: str,
    request_id: str,
    scheduling_enabled: bool,
    candidate: dict[str, Any],
    pinned_profile: Any = None,
) -> bool:
    """Full 5-step CompletionGate: drain tools & per-turn delegations, strict/TaskBoard checks, and settle policy."""
    host = driver.host
    cid = driver.cid
    driver.phase = "CompletionGate"

    def _clear_candidates() -> None:
        driver._accepted_contract_output = None
        driver._pending_reply_candidate = None

    # 1. Drain scheduled tools
    gate = await drain_scheduled_tools_for_gate(
        driver, turn_id=turn_id, scheduling_enabled=scheduling_enabled
    )
    if gate == "cancelled":
        _clear_candidates()
        return True
    if gate in ("failure-preempted", "late-results"):
        _clear_candidates()
        return False
    if gate != "drained":
        return False

    live_conv = host.get_conversation(cid)
    if live_conv is None or live_conv["lifecycle"] == "closed" or host.is_closing(cid):
        _clear_candidates()
        return True
    profile = pinned_profile if pinned_profile is not None else host.get_profile(live_conv["profileKey"])
    limits = host.effective_limits(profile)

    # 2. Drain per-turn formal delegations (4-level priority + SIGTTIN)
    deleg_gate = await drain_delegations_for_gate(driver, turn_id=turn_id, limits=limits)
    if deleg_gate == "cancelled":
        _clear_candidates()
        return True
    if deleg_gate == "reenter-boundary":
        _clear_candidates()
        return False
    if deleg_gate != "drained" or driver.has_external_boundary():
        return False

    live_conv = host.get_conversation(cid)
    if live_conv is None or live_conv["lifecycle"] == "closed" or host.is_closing(cid):
        _clear_candidates()
        return True
    profile = pinned_profile if pinned_profile is not None else host.get_profile(live_conv["profileKey"])

    # 3. Strict mode plain-reply rejection -> native role: "event" strict_mode_nudge
    if candidate["kind"] == "reply" and profile.completion.get("mode") == "strict":
        def _append_strict_reminder() -> bool:
            cur = host.get_conversation(cid)
            if cur is None or cur.get("lifecycle") == "closed" or host.is_closing(cid):
                return False
            ev = build_strict_mode_nudge_event(
                message=(
                    f"This conversation uses strict completion mode. "
                    f"Call `{SUBMIT_TURN_OUTPUT_NAME}` alone in its own tool batch "
                    f"with JSON matching the output schema to complete the turn."
                ),
            )
            idx = cur["messageCount"]
            ev_msg = materialize_runtime_event(
                ev, index=idx, turn_id=turn_id, request_id=request_id
            )
            upd = clone(cur)
            upd["messageCount"] = idx + 1
            upd["updatedAt"] = now()
            host.commit_changes([
                message_change(cid, ev_msg),
                conversation_change(upd),
            ])
            return True

        wrote_reminder = await host.run_with_commit_lock(_append_strict_reminder)
        _clear_candidates()
        return not wrote_reminder

    # 4. TaskBoard requireCleanOnSettle check (bounded once per board rev)
    reminded, next_rev = await check_task_board_clean_on_settle(
        host=host,
        conversation_id=cid,
        profile=profile,
        turn_id=turn_id,
        request_id=request_id,
        last_reminded_rev=driver._clean_board_reminded_rev,
    )
    driver._clean_board_reminded_rev = next_rev
    if reminded:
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
        if driver._cancel_event.is_set() or driver._interrupt_event.is_set():
            settle_signal.set()
        unsub_bound = driver.on_boundary(
            lambda: settle_signal.set()
            if (driver._cancel_event.is_set() or driver._interrupt_event.is_set())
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
                    host=host,
                    conversation_id=cid,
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

        board_snap = load_task_board(host._journal.records, cid)
        settle_ctx = CallbackContext({
            "sessionId": host.session_id,
            "session_id": host.session_id,
            "conversationId": cid,
            "conversation_id": cid,
            "parentConversationId": live_conv.get("parentId"),
            "parent_conversation_id": live_conv.get("parentId"),
            "depth": live_conv.get("depth", 0),
            "profileKey": live_conv["profileKey"],
            "profile_key": live_conv["profileKey"],
            "turnId": turn_id,
            "turn_id": turn_id,
            "candidate": CallbackContext(clone(candidate)),
            "bounceCount": driver._settle_bounce_count,
            "bounce_count": driver._settle_bounce_count,
            "maxSettleBounces": max_bounces,
            "max_settle_bounces": max_bounces,
            "preset": active_preset_name,
            **conv_meta_pair(live_conv),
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
        int_task = asyncio.create_task(driver._interrupt_event.wait())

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
            decision = await driver.quota_tracker.race_with_turn_duration(
                raced_task,
                lambda: host.get_conversation(cid)["activeBinding"].get(
                    "turnDurationMs", limits.get("turnDurationMs")
                ) if host.get_conversation(cid) else None,
                driver._cancel_event,
            )
        finally:
            settle_signal.set()
            unsub_bound()
            for t in (raced_task, pol_task, int_task):
                if not t.done():
                    t.cancel()
                    try:
                        await t
                    except (asyncio.CancelledError, Exception):
                        pass

        if driver._cancel_event.is_set():
            _clear_candidates()
            return True
        if decision is None or driver._interrupt_event.is_set() or driver.has_external_boundary():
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

            if driver._settle_bounce_count < max_bounces:
                driver._settle_bounce_count += 1
                bounce_num = driver._settle_bounce_count

                def _commit_bounce() -> bool:
                    cur = host.get_conversation(cid)
                    if cur is None or cur.get("lifecycle") == "closed" or host.is_closing(cid):
                        return False
                    ev = build_settle_feedback_event(
                        feedback=feedback,
                        bounce_count=bounce_num,
                        max_bounces=max_bounces,
                        preset=active_preset_name,
                    )
                    idx = cur["messageCount"]
                    ev_msg = materialize_runtime_event(
                        ev, index=idx, turn_id=turn_id, request_id=request_id
                    )
                    upd = clone(cur)
                    upd["messageCount"] = idx + 1
                    upd["updatedAt"] = now()
                    host.commit_changes([
                        message_change(cid, ev_msg),
                        conversation_change(upd),
                    ])
                    return True

                wrote_bounce = await host.run_with_commit_lock(_commit_bounce)
                _clear_candidates()
                return not wrote_bounce

        elif act == "pause":
            reason = decision.get("reason")
            if reason is not None and not isinstance(reason, str):
                _clear_candidates()
                raise ServiceError("invalid-settle-decision", 500, {"field": "reason"})
            note = reason.strip() if isinstance(reason, str) and reason.strip() else None

            def _commit_host_pause() -> bool:
                cur = host.get_conversation(cid)
                if cur is None or cur.get("lifecycle") == "closed" or host.is_closing(cid):
                    return False
                stamp = now()
                upd = clone(cur)
                upd["lifecycle"] = "paused"
                upd["activeTurnId"] = turn_id
                upd["pauseReason"] = "host_pause"
                if note is not None:
                    upd["pauseNote"] = note
                else:
                    upd.pop("pauseNote", None)
                upd["updatedAt"] = stamp
                pause_del_ch, pause_del_refs = build_pause_delegation_settlements(
                    host._journal.records,
                    target_cid=cid,
                    pause_reason="host_pause",
                    pause_note=note,
                    stamp=stamp,
                )
                host.commit_changes([conversation_change(upd), *pause_del_ch])
                if pause_del_refs:
                    host.wait_graph.remove_delegations(pause_del_refs)
                return True

            paused_ok = await host.run_with_commit_lock(_commit_host_pause)
            _clear_candidates()
            driver.clear_cancelled_partial_output()
            if paused_ok:
                driver.phase = "Paused"
                host.notify_state_change()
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
    await complete_turn(
        driver,
        turn_id=turn_id,
        request_id=request_id,
        output=resolved_output,
        response_ref=keep_response_ref,
        output_kind=output_kind,
    )
    return True


def _apply_ephemeral_auto_close_locked(
    host: Any,
    driver: Any,
    cid: str,
    upd_conv: dict[str, Any],
    *,
    stamp: str,
) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    """Apply complete ephemeral auto-close state transitions and return ``(fg_change, tombstone_changes)``."""
    upd_conv["lifecycle"] = "closed"
    upd_conv["closedAt"] = stamp
    upd_conv["stagedEvents"] = []
    upd_conv.pop("activeTurnId", None)
    driver._steer_queue.clear()
    driver._interrupt_queue.clear()
    driver._interrupt_event.clear()
    driver._inbox_wake_pending = False

    tombstones: list[dict[str, Any]] = []
    for pd in load_pending_directives(host._journal.records, cid, only_queued=True):
        tombstones.append(
            pending_directive_change(build_cancelled_pending_directive_tombstone(pd, cancelled_at=stamp))
        )
    for im in load_queued_inbox(host._journal.records, cid):
        tombstones.append(
            inbox_change(cid, build_cancelled_inbox_tombstone(im, cancelled_at=stamp))
        )
    fg_ch = maybe_reset_foreground_on_close(host._journal.records, {cid}, stamp=stamp)
    return fg_ch, tombstones


async def complete_turn(
    driver: Any,
    *,
    turn_id: str,
    request_id: str,
    output: Any,
    response_ref: str | None,
    output_kind: str | None = None,
) -> None:
    host = driver.host
    cid = driver.cid

    def _write() -> bool:
        conv = host.get_conversation(cid)
        if conv is None or conv.get("lifecycle") == "closed" or host.is_closing(cid):
            return False
        raw_turn = host._journal.records.get(turn_key(cid, turn_id))
        existing_turn = raw_turn if isinstance(raw_turn, dict) else None
        if existing_turn is None or existing_turn.get("status") != "running":
            return False
        stamp = now()
        turn_rec: dict[str, Any] = {
            **existing_turn,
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
        upd_conv.pop("activeTurnId", None)
        root_cid = host.root_conversation_id() if hasattr(host, "root_conversation_id") else "main"
        is_ephemeral = (upd_conv.get("retention") == "ephemeral") and (cid != root_cid)
        fg_ch: dict[str, Any] | None = None
        tombstone_changes: list[dict[str, Any]] = []
        staged_msg_changes: list[dict[str, Any]] = []
        staged_start_cursor = int(upd_conv.get("messageCount", 0))

        if is_ephemeral:
            fg_ch, tombstone_changes = _apply_ephemeral_auto_close_locked(
                host, driver, cid, upd_conv, stamp=stamp
            )
        else:
            # Global invariant: lifecycle == "idle" => len(stagedEvents) == 0
            staged = list(upd_conv.get("stagedEvents") or [])
            if staged:
                staged_msg_changes, next_cursor = materialize_staged_events_locked(
                    cid,
                    staged,
                    start_index=staged_start_cursor,
                    turn_id=turn_id,
                    request_id=request_id,
                )
                upd_conv["messageCount"] = next_cursor
            upd_conv["stagedEvents"] = []
            upd_conv["lifecycle"] = "idle"
        upd_conv["updatedAt"] = stamp

        # Atomic delegation settlement (real completed outcome precedes ephemeral closed!)
        is_structured = output_kind == "contract"
        summary_text: str | None = None
        if is_structured:
            last_msg = host._journal.get_last_conversation_message(cid)
            if (
                isinstance(last_msg, dict)
                and last_msg.get("role") == "assistant"
                and last_msg.get("turnId") == turn_id
                and isinstance(last_msg.get("content"), str)
                and last_msg["content"].strip()
            ):
                summary_text = last_msg["content"]
        del_outcome = build_completed_delegation_outcome(
            output=output,
            is_structured_submit=is_structured,
            summary_text=summary_text,
        )
        del_changes, remove_wait_refs = build_turn_terminal_delegation_settlements(
            host._journal.records,
            target_cid=cid,
            target_turn_id=turn_id,
            status="completed",
            outcome=del_outcome,
            also_closing_target=is_ephemeral,
            stamp=stamp,
        )

        if is_ephemeral:
            p1 = [turn_change(turn_rec), conversation_change(upd_conv)]
            if fg_ch is not None:
                p1.append(fg_ch)
            commit_bounded_settlement_batches(
                host,
                phase1_priority=p1,
                phase3_settlements=[*del_changes, *tombstone_changes],
                emit_safe_point=True,
                kind="conversation-turn",
            )
        else:
            changes = [
                turn_change(turn_rec),
                conversation_change(upd_conv),
                *staged_msg_changes,
                *del_changes,
            ]
            host.commit_with_timeline_point(changes, kind="conversation-turn")
        if remove_wait_refs:
            host.wait_graph.remove_delegations(remove_wait_refs)
        return True

    wrote = await host.run_with_commit_lock(_write)
    driver.clear_cancelled_partial_output()
    if wrote:
        driver.phase = "Closed" if (host.get_conversation(cid) or {}).get("lifecycle") == "closed" else "Idle"
        host.notify_state_change()


async def fail_turn(
    driver: Any,
    turn_id: str,
    request_id: str,
    code: str,
    message: str,
    details: dict[str, Any] | None = None,
) -> None:
    host = driver.host
    cid = driver.cid

    def _write() -> bool:
        conv = host.get_conversation(cid)
        if conv is None or conv.get("lifecycle") == "closed" or host.is_closing(cid):
            return False
        raw_turn = host._journal.records.get(turn_key(cid, turn_id))
        existing_turn = raw_turn if isinstance(raw_turn, dict) else None
        if existing_turn is None or existing_turn.get("status") != "running":
            return False
        stamp = now()
        err_obj: dict[str, Any] = {"code": code, "message": message}
        if isinstance(details, dict) and details:
            err_obj["details"] = clone(details)
        turn_rec: dict[str, Any] = {
            **existing_turn,
            "status": "failed",
            "code": code,
            "error": err_obj,
            "finishedAt": stamp,
        }
        upd_conv = clone(conv)
        upd_conv.pop("pauseReason", None)
        upd_conv.pop("pauseNote", None)
        upd_conv.pop("activeTurnId", None)
        root_cid = host.root_conversation_id() if hasattr(host, "root_conversation_id") else "main"
        is_ephemeral = (upd_conv.get("retention") == "ephemeral") and (cid != root_cid)
        fg_ch: dict[str, Any] | None = None
        tombstone_changes: list[dict[str, Any]] = []
        staged_msg_changes: list[dict[str, Any]] = []
        if is_ephemeral:
            fg_ch, tombstone_changes = _apply_ephemeral_auto_close_locked(
                host, driver, cid, upd_conv, stamp=stamp
            )
        else:
            staged = list(upd_conv.get("stagedEvents") or [])
            if staged:
                staged_msg_changes, next_cursor = materialize_staged_events_locked(
                    cid,
                    staged,
                    start_index=int(upd_conv.get("messageCount", 0)),
                    turn_id=turn_id,
                    request_id=request_id,
                )
                upd_conv["messageCount"] = next_cursor
            upd_conv["stagedEvents"] = []
            upd_conv["lifecycle"] = "idle"
        upd_conv["updatedAt"] = stamp

        del_outcome = build_failed_delegation_outcome(code, message, details)
        del_changes, remove_wait_refs = build_turn_terminal_delegation_settlements(
            host._journal.records,
            target_cid=cid,
            target_turn_id=turn_id,
            status="failed",
            outcome=del_outcome,
            also_closing_target=is_ephemeral,
            stamp=stamp,
        )

        if is_ephemeral:
            p1 = [turn_change(turn_rec), conversation_change(upd_conv)]
            if fg_ch is not None:
                p1.append(fg_ch)
            commit_bounded_settlement_batches(
                host,
                phase1_priority=p1,
                phase3_settlements=[*del_changes, *tombstone_changes],
                emit_safe_point=True,
                kind="conversation-turn",
            )
        else:
            changes = [
                turn_change(turn_rec),
                conversation_change(upd_conv),
                *staged_msg_changes,
                *del_changes,
            ]
            host.commit_with_timeline_point(changes, kind="conversation-turn")
        if remove_wait_refs:
            host.wait_graph.remove_delegations(remove_wait_refs)
        return True

    wrote = await host.run_with_commit_lock(_write)
    driver.clear_cancelled_partial_output()
    if wrote:
        driver.phase = "Closed" if (host.get_conversation(cid) or {}).get("lifecycle") == "closed" else "Idle"
        host.notify_state_change()
