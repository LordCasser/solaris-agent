"""FrozenRequest assembly, compaction watermarks, retryable model attempt streaming, and Commit 1 persistence."""

import asyncio
import json
import math
from typing import Any, Callable

from ...definitions.profile import resolve_model_retry, resolve_recall_options
from ...definitions.provider import (
    model_binding_hash,
    model_supports_image,
    resolve_effective_provider,
    strip_model_transport_overrides,
)
from ...errors import ModelError, ServiceError
from ...llm.attempt import (
    build_attempt_retry_event,
    run_model_attempt,
)
from ...llm.estimate import estimate_input_tokens
from ...llm.transport_diagnostics import public_diagnostics
from ...records.attempt import attempt_change, attempt_key, request_change
from ...records.conversation import (
    conversation_change,
    load_active_window_messages,
    load_compaction_view,
    load_session_overrides,
    message_change,
)
from ...records.partial_output import PartialOutputBuffer
from ...surface.skills import load_active_skills
from ...surface.snapshot import HostSurfaceSnapshot, compose_turn_surface
from ...util.ids import new_ref
from ...util.json_copy import clone, sanitize_utf8
from ...util.time import now
from ..context.messages import assemble_system_prompt, build_model_messages
from ..context.request import (
    append_layer7_notices,
    build_request_record,
    build_wire_payload,
    collect_layer7_notices,
)
from ..context.schedule_projection import build_scheduling_delivery_messages
from ..context.selection import resolve_input_token_calibration_ratio
from ..context.tool_assembly import assemble_conversation_tools
from ..model_error_policy import DEFAULT_MODEL_ERROR_POLICY, evaluate_model_error_policy
from ..tools.arguments import (
    is_oversized_raw_arguments,
    persist_raw_arguments,
    select_message_tool_arguments,
)
from ..tools.evidence import has_own_persisted_artifacts, has_transferred_artifacts
from ..tools.records import call_change, resolve_call_replay

_INLINE_RESPONSE_BODY_BYTES = 8192


def build_step_payload(
    driver: Any,
    *,
    conv: dict[str, Any],
    turn_id: str,
    pinned_core: HostSurfaceSnapshot,
    profile: Any,
    active_binding: dict[str, Any],
    provider: dict[str, Any],
    model_key: str,
    model_entry: dict[str, Any],
    resolved_max_out: int,
    effort: str | None,
    scheduling_enabled: bool,
) -> tuple[dict[str, Any], int, int, dict[str, Any], list[dict[str, Any]]]:
    """Assemble FrozenRequest payload with pinnedCore + live dynamic toolGroups, Layer 7 notices, and O(1) calibration."""
    host = driver.host
    cid = driver.cid
    live_conv = host.get_conversation(cid) or conv
    live_comp = load_compaction_view(host._journal.records, cid)
    has_compacted_span = bool(
        isinstance(live_comp, dict)
        and any(e.get("kind") == "compact" for e in live_comp.get("entries") or ())
    )
    step_surface = compose_turn_surface(pinned_core, host._surface)
    step_assembled = assemble_conversation_tools(
        profile=profile,
        conv_record=live_conv,
        surface=step_surface,
        memory_overrides=host._memory_overrides,
        session_overrides=load_session_overrides(host._journal.records),
        journal=host._journal,
        has_compaction_view=has_compacted_span,
        has_inbox_artifacts=has_transferred_artifacts(host._journal.records, cid),
        has_own_persisted_artifacts=has_own_persisted_artifacts(host._journal.records, cid),
        has_active_background_tasks=host.background_tasks.has_active_for_conversation(cid),
    )
    _, spine_max_bytes = resolve_recall_options(getattr(profile, "context", None))
    raw_msgs = load_active_window_messages(
        host._journal.records,
        cid,
        live_comp,
        include_compacted=has_compacted_span and spine_max_bytes > 0,
    )
    loaded_skills = load_active_skills(
        active_binding.get("loadedSkills") or [],
        profile=profile,
        surface=pinned_core,
    )
    catalog_text = step_assembled["skill_disclosure"]["catalog_text"]
    sys_prompt = assemble_system_prompt(
        profile=profile,
        active_binding=active_binding,
        active_tool_defs=step_assembled["tools"],
        workspace_instructions=pinned_core.workspace_instructions,
        loaded_skills=loaded_skills,
        skill_catalog_text=catalog_text,
        has_delegation=step_assembled["flags"]["has_delegation"],
        can_spawn=step_assembled["flags"]["can_spawn"],
        can_configure=step_assembled["flags"]["can_configure"],
        can_manage_children=step_assembled["flags"]["can_manage_children"],
        can_comm=step_assembled["flags"]["can_comm"],
        has_submit_output=step_assembled["flags"]["has_submit_output"],
        has_ask_user=step_assembled["flags"]["has_ask_user"],
        has_task_board=step_assembled["flags"]["has_task_board"],
        has_recall_context=step_assembled["flags"]["has_recall_context"],
        deferred_catalog_text=step_assembled["deferred_catalog_text"],
        scheduling_limit=step_assembled["flags"]["scheduling_limit"],
    )
    sched_msgs = (
        build_scheduling_delivery_messages(
            records=host._journal.records,
            conversation_id=cid,
            turn_id=turn_id,
        )
        if scheduling_enabled
        else []
    )
    active_binding_hash = model_binding_hash(model_key, provider, model_entry)
    wire_msgs = build_model_messages(
        system_prompt=sys_prompt,
        raw_messages=raw_msgs,
        compaction_view=live_comp,
        scheduling_messages=sched_msgs,
        supports_image=model_supports_image(model_entry),
        artifacts_dir=host.artifacts_dir,
        target_model_key=model_key,
        target_model_binding_hash=active_binding_hash,
        spine_max_bytes=spine_max_bytes,
    )
    l7_notices = collect_layer7_notices(
        records=host._journal.records,
        conversation_id=cid,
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
        active_model_key=model_key,
        active_model_binding_hash=active_binding_hash,
    )
    eff_provider = resolve_effective_provider(provider, model_entry)
    raw_est = estimate_input_tokens(step_payload, eff_provider.get("type"))
    cal_ratio = resolve_input_token_calibration_ratio(
        host._journal,
        cid,
        model_key,
        active_binding_hash,
        live_comp,
    )
    effective_est = math.ceil(raw_est * cal_ratio) if cal_ratio > 1.0 else raw_est
    return step_payload, raw_est, effective_est, step_assembled, l7_notices


async def apply_compaction_watermarks(
    driver: Any,
    *,
    profile: Any,
    budget: dict[str, int],
    payload: dict[str, Any],
    raw_est: int,
    effective_est: int,
    assembled: dict[str, Any],
    layer7_notices: list[dict[str, Any]],
    rebuild_payload: Callable[[], tuple[dict[str, Any], int, int, dict[str, Any], list[dict[str, Any]]]],
) -> tuple[str, dict[str, Any], int, int, dict[str, Any], list[dict[str, Any]]]:
    """Phase 2: trigger soft background compaction, await blocking compaction, and enforce pre-send window cap."""
    comp_cfg = (profile.context or {}).get("compaction")
    if isinstance(comp_cfg, dict):
        host = driver.host
        cid = driver.cid
        if effective_est >= budget["blockingTriggerTokens"]:
            driver.phase = "BlockingCompact"
            was_already_running = host.compactor.is_running(cid)
            await host.compactor.run_blocking(
                host,
                cid,
                cancel_event=driver._cancel_event,
                interrupt_event=driver._interrupt_event,
            )
            if driver._cancel_event.is_set():
                return "return", payload, raw_est, effective_est, assembled, layer7_notices
            if driver._interrupt_event.is_set():
                return "continue", payload, raw_est, effective_est, assembled, layer7_notices
            payload, raw_est, effective_est, assembled, layer7_notices = rebuild_payload()
            if was_already_running and effective_est >= budget["blockingTriggerTokens"]:
                await host.compactor.run_blocking(
                    host,
                    cid,
                    cancel_event=driver._cancel_event,
                    interrupt_event=driver._interrupt_event,
                )
                if driver._cancel_event.is_set():
                    return "return", payload, raw_est, effective_est, assembled, layer7_notices
                if driver._interrupt_event.is_set():
                    return "continue", payload, raw_est, effective_est, assembled, layer7_notices
                payload, raw_est, effective_est, assembled, layer7_notices = rebuild_payload()
        elif effective_est >= budget["softTriggerTokens"]:
            host.compactor.trigger_background(host, cid)

    if effective_est > budget["availableInputTokens"]:
        raise ServiceError(
            "context-overflow",
            400,
            {
                "estimatedInputTokens": effective_est,
                "availableInputTokens": budget["availableInputTokens"],
            },
        )

    return "proceed", payload, raw_est, effective_est, assembled, layer7_notices


async def record_attempt_terminal(
    driver: Any,
    req_ref: str,
    turn_id: str,
    model_key: str,
    started_at: str,
    status: str,
    code: str,
    *,
    attempt_number: int = 1,
    usage: dict[str, Any] | None = None,
    final_fields: list[str] | None = None,
    details: dict[str, Any] | None = None,
) -> int:
    """Persist terminal ``attempt:<req_ref>:<attempt_number>`` and return its commitSeq."""
    if getattr(driver.host, "_closed", False):
        return 0

    def _write() -> int:
        if getattr(driver.host, "_closed", False):
            return 0
        att_key = attempt_key(req_ref, attempt_number)
        journal = getattr(driver.host, "_journal", None)
        if journal is not None:
            sec = getattr(journal, "secondary_meta", None)
            if sec is not None:
                att_meta = sec.attempts_latest.get(att_key)
                if not isinstance(att_meta, dict) or att_meta.get("status") != "pending":
                    return int(getattr(journal, "seq", 0))
            else:
                att_rec = journal.records.get(att_key)
                if not isinstance(att_rec, dict) or att_rec.get("status") != "pending":
                    return int(getattr(journal, "seq", 0))
        err_obj: dict[str, Any] = {"code": code}
        if isinstance(details, dict) and details:
            err_obj["details"] = clone(details)
        rec: dict[str, Any] = {
            "requestRef": req_ref,
            "number": attempt_number,
            "status": status,
            "conversationId": driver.cid,
            "turnId": turn_id,
            "purpose": "turn",
            "model": model_key,
            "error": err_obj,
            "createdAt": started_at,
            "finishedAt": now(),
        }
        if isinstance(usage, dict) and usage:
            rec["usage"] = dict(usage)
        if isinstance(final_fields, list) and final_fields:
            rec["finalFields"] = list(final_fields)
        return int(driver.host.commit_accounting_changes([attempt_change(rec)]))

    return int(await driver.host.run_with_commit_lock(_write))


async def _sleep_backoff_for_turn(
    driver: Any,
    delay_ms: int,
    get_turn_duration_ms: Callable[[], int | None],
) -> str:
    """Sleep ``delay_ms`` racing 0ms against cancel, interrupt, and remaining ``turnDurationMs``.

    Returns one of ``'ok' | 'cancelled' | 'interrupted' | 'timeout'`` honoring strict
    preemption precedence ``cancel > interrupt > turnDurationMs``.
    """
    if driver._cancel_event.is_set():
        return "cancelled"
    if driver._interrupt_event.is_set():
        return "interrupted"
    rem_s = driver.quota_tracker.remaining_duration_s(get_turn_duration_ms())
    if rem_s is not None and rem_s <= 0:
        return "timeout"
    if delay_ms <= 0:
        return "ok"

    sleep_task: asyncio.Task[Any] = asyncio.create_task(asyncio.sleep(delay_ms / 1000.0))
    cancel_task: asyncio.Task[Any] = asyncio.create_task(driver._cancel_event.wait())
    interrupt_task: asyncio.Task[Any] = asyncio.create_task(driver._interrupt_event.wait())
    deadline_task: asyncio.Task[Any] | None = (
        asyncio.create_task(asyncio.sleep(rem_s)) if rem_s is not None else None
    )
    tasks: set[asyncio.Task[Any]] = {sleep_task, cancel_task, interrupt_task}
    if deadline_task is not None:
        tasks.add(deadline_task)

    try:
        await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    finally:
        for t in tasks:
            if not t.done():
                t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    if driver._cancel_event.is_set():
        return "cancelled"
    if driver._interrupt_event.is_set():
        return "interrupted"
    post_rem_s = driver.quota_tracker.remaining_duration_s(get_turn_duration_ms())
    if post_rem_s is not None and post_rem_s <= 0:
        return "timeout"
    if deadline_task is not None and deadline_task.done() and not deadline_task.cancelled():
        return "timeout"
    return "ok"


async def execute_sampling_step(
    driver: Any,
    *,
    turn_id: str,
    request_id: str,
    profile: Any,
    provider: dict[str, Any],
    model_key: str,
    model_entry: dict[str, Any],
    payload: dict[str, Any],
    raw_est: int,
    effective_est: int | None = None,
    budget: dict[str, int],
    assembled: dict[str, Any],
    layer7_notices: list[dict[str, Any]],
    limits: dict[str, Any],
    scheduling_enabled: bool,
    rebuild_payload: Callable[[], tuple[dict[str, Any], int, int, dict[str, Any], list[dict[str, Any]]]],
    fail_turn_fn: Callable[..., Any],
) -> dict[str, Any]:
    """Phase 3: persist pending request/attempt(s), stream with bounded retry + single overflow compact retry, and Commit 1."""
    host = driver.host
    cid = driver.cid

    driver.clear_cancelled_partial_output()
    driver.phase = "Sampling"
    driver.quota_tracker.steps += 1

    retry_policy = resolve_model_retry(limits)
    max_attempts = int(retry_policy["maxAttempts"])
    max_model_calls = limits.get("maxTurnModelCalls")

    req_ref = new_ref()
    active_binding_hash = model_binding_hash(model_key, provider, model_entry)
    eff_provider = resolve_effective_provider(provider, model_entry)
    stripped_entry = strip_model_transport_overrides(model_entry)
    cred_ref = eff_provider["auth"]["credentialRef"]
    cur_payload = payload
    cur_raw_est = raw_est
    cur_eff_est = effective_est if effective_est is not None else raw_est
    cur_assembled = assembled
    cur_layer7_notices = layer7_notices
    frozen_tool_fingerprints = dict(cur_assembled["tool_fingerprints"])
    frozen_announced_pool = clone(cur_assembled["announced_tool_pool"])
    overflow_retried = False

    def _get_turn_duration_ms() -> int | None:
        live = host.get_conversation(cid)
        if live is None:
            return None
        eff_lim = (
            host.effective_limits(host.get_profile(live["profileKey"]))
            if hasattr(host, "effective_limits") and hasattr(host, "get_profile")
            else limits
        )
        return live["activeBinding"].get("turnDurationMs", eff_lim.get("turnDurationMs"))

    def _is_cancelled_or_closing() -> bool:
        return driver._cancel_event.is_set() or (
            hasattr(host, "is_closing") and host.is_closing(cid)
        )

    attempt_number = 1
    started_at = ""
    outcome: dict[str, Any] | None = None
    partial_buf: PartialOutputBuffer | None = None

    async def _handle_preemption(
        usage: dict[str, Any] | None,
        final_fields: list[str] | None,
    ) -> dict[str, Any] | None:
        if _is_cancelled_or_closing():
            driver.set_cancelled_partial_output(
                turn_id,
                partial_buf.finalize() if partial_buf is not None else None,
            )
            await record_attempt_terminal(
                driver,
                req_ref,
                turn_id,
                model_key,
                started_at,
                "cancelled",
                "cancelled",
                attempt_number=attempt_number,
                usage=usage,
                final_fields=final_fields,
            )
            return {"action": "return"}
        if driver._interrupt_event.is_set():
            driver.clear_cancelled_partial_output()
            await record_attempt_terminal(
                driver,
                req_ref,
                turn_id,
                model_key,
                started_at,
                "cancelled",
                "cancelled",
                attempt_number=attempt_number,
                usage=usage,
                final_fields=final_fields,
            )
            if _is_cancelled_or_closing():
                return {"action": "return"}
            return {"action": "continue"}
        return None

    while True:
        driver.clear_cancelled_partial_output()
        partial_buf = None
        secret = await host.resolve_credential_value(cred_ref)
        if driver._cancel_event.is_set():
            return {"action": "return"}
        if driver._interrupt_event.is_set():
            return {"action": "continue"}
        pre_rem_s = driver.quota_tracker.remaining_duration_s(_get_turn_duration_ms())
        if pre_rem_s is not None and pre_rem_s <= 0:
            raise ServiceError("turn-duration-exceeded", 408)

        # Charge maxTurnModelCalls right before committing attempt:<ref>:<attempt_number>.
        driver.quota_tracker.model_calls += 1
        started_at = now()

        def _commit_req_pending(
            _num: int = attempt_number,
            _started: str = started_at,
        ) -> bool:
            if hasattr(host, "is_closing") and host.is_closing(cid):
                return False
            live_conv = host.get_conversation(cid)
            if live_conv is None or live_conv.get("lifecycle") == "closed":
                return False
            att_rec = {
                "requestRef": req_ref,
                "number": _num,
                "status": "pending",
                "conversationId": cid,
                "turnId": turn_id,
                "purpose": "turn",
                "model": model_key,
                "createdAt": _started,
            }
            if _num == 1:
                req_rec = build_request_record(
                    request_ref=req_ref,
                    purpose="turn",
                    owner={
                        "conversationId": cid,
                        "turnId": turn_id,
                        "requestId": request_id,
                    },
                    model_key=model_key,
                    provider_id=eff_provider["id"],
                    payload=cur_payload,
                    budget=budget,
                    created_at=_started,
                    layer7_notices=cur_layer7_notices,
                    announced_tool_pool=frozen_announced_pool,
                    tool_fingerprints=frozen_tool_fingerprints,
                    raw_estimated_input_tokens=cur_raw_est,
                    model_binding_hash=active_binding_hash,
                    provider_type=eff_provider.get("type"),
                )
                host.commit_accounting_changes([request_change(req_rec), attempt_change(att_rec)])
            else:
                host.commit_accounting_changes([attempt_change(att_rec)])
            return True

        committed_pending = await host.run_with_commit_lock(_commit_req_pending)
        if not committed_pending:
            return {"action": "return"}
        preempted = await _handle_preemption(None, None)
        if preempted is not None:
            return preempted

        stream_usage: dict[str, Any] = {}
        stream_final_fields: list[str] = []
        had_delta = False
        delta_seq = 0
        last_delta_kind: str | None = None
        fallback_block_index = -1
        partial_buf = PartialOutputBuffer(req_ref, attempt_number)

        def _on_delta(
            ev: dict[str, Any],
            _num: int = attempt_number,
            _pbuf: PartialOutputBuffer = partial_buf,
        ) -> None:
            nonlocal had_delta, delta_seq, last_delta_kind, fallback_block_index
            etype = ev.get("type")
            if etype == "delta":
                text = ev.get("text")
                if not isinstance(text, str) or text == "":
                    return
                kind = ev.get("kind")
                if kind not in ("text", "reasoning"):
                    kind = "text"
                raw_bidx = ev.get("blockIndex")
                if type(raw_bidx) is int and raw_bidx >= 0:
                    bidx = raw_bidx
                    last_delta_kind = kind
                    fallback_block_index = bidx
                else:
                    if last_delta_kind != kind or fallback_block_index < 0:
                        fallback_block_index += 1
                        last_delta_kind = kind
                    bidx = fallback_block_index
                had_delta = True
                delta_seq += 1
                _pbuf.push(kind, bidx, text)
                if host.has_watch_subscribers_for("delta"):
                    host.emit_watch({
                        "type": "delta",
                        "conversationId": cid,
                        "turnId": turn_id,
                        "requestRef": req_ref,
                        "attempt": _num,
                        "kind": kind,
                        "blockIndex": bidx,
                        "text": text,
                        "sequence": delta_seq,
                    })
            elif etype == "usage":
                if isinstance(ev.get("usage"), dict):
                    stream_usage.update(ev["usage"])
                if isinstance(ev.get("finalFields"), list):
                    for f in ev["finalFields"]:
                        if isinstance(f, str) and f not in stream_final_fields:
                            stream_final_fields.append(f)

        attempt_coro = run_model_attempt(
            protocol=host.protocol,
            provider=eff_provider,
            model_entry=stripped_entry,
            payload=cur_payload,
            secret=secret,
            stream_idle_timeout_ms=limits.get("streamIdleTimeoutMs"),
            on_event=_on_delta,
        )
        driver._active_model_task = asyncio.create_task(attempt_coro)
        try:
            outcome = await driver.quota_tracker.race_with_turn_duration(
                driver._active_model_task,
                _get_turn_duration_ms,
                driver._cancel_event,
            )
        except asyncio.CancelledError:
            preempted = await _handle_preemption(
                stream_usage or None,
                stream_final_fields or None,
            )
            if preempted is not None:
                return preempted
            driver.clear_cancelled_partial_output()
            await record_attempt_terminal(
                driver,
                req_ref,
                turn_id,
                model_key,
                started_at,
                "cancelled",
                "cancelled",
                attempt_number=attempt_number,
                usage=stream_usage or None,
                final_fields=stream_final_fields or None,
            )
            if _is_cancelled_or_closing():
                return {"action": "return"}
            if driver._interrupt_event.is_set():
                return {"action": "continue"}
            raise
        except ServiceError as exc:
            preempted = await _handle_preemption(
                stream_usage or None,
                stream_final_fields or None,
            )
            if preempted is not None:
                return preempted
            driver.clear_cancelled_partial_output()
            await record_attempt_terminal(
                driver,
                req_ref,
                turn_id,
                model_key,
                started_at,
                "failed",
                exc.code,
                attempt_number=attempt_number,
                usage=stream_usage or None,
                final_fields=stream_final_fields or None,
            )
            raise
        except ModelError as exc:
            # Strict terminal preemption precedence: cancel > interrupt > turnDurationMs > stream-idle-timeout
            preempted = await _handle_preemption(
                stream_usage or None,
                stream_final_fields or None,
            )
            if preempted is not None:
                return preempted
            driver.clear_cancelled_partial_output()
            rem_after_err = driver.quota_tracker.remaining_duration_s(_get_turn_duration_ms())
            if exc.code == "stream-idle-timeout" and rem_after_err is not None and rem_after_err <= 0:
                await record_attempt_terminal(
                    driver,
                    req_ref,
                    turn_id,
                    model_key,
                    started_at,
                    "failed",
                    "turn-duration-exceeded",
                    attempt_number=attempt_number,
                    usage=stream_usage or None,
                    final_fields=stream_final_fields or None,
                )
                raise ServiceError("turn-duration-exceeded", 408) from None

            sanitized_details = public_diagnostics(exc.code, exc.details)
            commit_seq = await record_attempt_terminal(
                driver,
                req_ref,
                turn_id,
                model_key,
                started_at,
                "failed",
                exc.code,
                attempt_number=attempt_number,
                usage=stream_usage or None,
                final_fields=stream_final_fields or None,
                details=sanitized_details,
            )
            # Step 1 (STRICT, before policy): preemption & close guard (cancel > interrupt > turnDurationMs > closed)
            if driver._cancel_event.is_set():
                return {"action": "return"}
            if driver._interrupt_event.is_set():
                return {"action": "continue"}
            rem_before_policy_s = driver.quota_tracker.remaining_duration_s(_get_turn_duration_ms())
            if rem_before_policy_s is not None and rem_before_policy_s <= 0:
                raise ServiceError("turn-duration-exceeded", 408) from None
            if getattr(host, "_closed", False) or (hasattr(host, "is_closing") and host.is_closing(cid)):
                return {"action": "return"}
            live_after_fail = host.get_conversation(cid)
            if live_after_fail is None or live_after_fail.get("lifecycle") == "closed":
                return {"action": "return"}

            def _get_remaining_turn_ms() -> float | None:
                rem_s = driver.quota_tracker.remaining_duration_s(_get_turn_duration_ms())
                return (rem_s * 1000.0) if rem_s is not None else None

            # Steps 2..4 (strictly OUTSIDE _commit_lock): defaultDecision -> modelErrorPolicy -> hard SDK guards
            policy_outcome = evaluate_model_error_policy(
                policy=getattr(host, "model_error_policy", DEFAULT_MODEL_ERROR_POLICY),
                session_id=host.session_id,
                conversation_id=cid,
                turn_id=turn_id,
                profile_id=profile.id,
                purpose="turn",
                request_ref=req_ref,
                model=model_key,
                provider_id=eff_provider["id"],
                protocol=eff_provider.get("type", "chat-completions"),
                attempt_number=attempt_number,
                retry_policy=retry_policy,
                had_delta=had_delta,
                overflow_compacted=overflow_retried,
                compaction_configured=isinstance((profile.context or {}).get("compaction"), dict),
                has_model_call_budget=(
                    max_model_calls is None or driver.quota_tracker.model_calls < max_model_calls
                ),
                get_remaining_turn_ms=_get_remaining_turn_ms,
                error=exc,
            )

            if driver._cancel_event.is_set():
                return {"action": "return"}
            if driver._interrupt_event.is_set():
                return {"action": "continue"}

            if policy_outcome.action == "policy_error":
                assert policy_outcome.policy_error is not None
                raise policy_outcome.policy_error from None

            if policy_outcome.action == "timeout":
                raise ServiceError("turn-duration-exceeded", 408) from None

            if policy_outcome.action == "compact_and_retry":
                overflow_retried = True
                driver.phase = "BlockingCompact"
                compacted_view: dict[str, Any] | None = None
                try:
                    compacted_view = await host.compactor.run_blocking(
                        host,
                        cid,
                        cancel_event=driver._cancel_event,
                        interrupt_event=driver._interrupt_event,
                    )
                except Exception:
                    compacted_view = None
                # STRICT preemption precedence before inspecting compacted_view: cancel > interrupt > turnDurationMs
                if driver._cancel_event.is_set():
                    return {"action": "return"}
                if driver._interrupt_event.is_set():
                    return {"action": "continue"}
                post_ov_rem = driver.quota_tracker.remaining_duration_s(_get_turn_duration_ms())
                if post_ov_rem is not None and post_ov_rem <= 0:
                    raise ServiceError("turn-duration-exceeded", 408) from None
                if compacted_view is not None:
                    cur_payload, cur_raw_est, cur_eff_est, cur_assembled, cur_layer7_notices = rebuild_payload()
                    if cur_eff_est <= budget["availableInputTokens"]:
                        req_ref = new_ref()
                        attempt_number = 1
                        frozen_tool_fingerprints = dict(cur_assembled["tool_fingerprints"])
                        frozen_announced_pool = clone(cur_assembled["announced_tool_pool"])
                        driver.phase = "Sampling"
                        continue
                await fail_turn_fn(turn_id, request_id, exc.code, str(exc), sanitized_details)
                return {"action": "return"}

            if policy_outcome.action == "retry":
                delay_ms = int(policy_outcome.delay_ms or 0)
                if not getattr(host, "_closed", False):
                    host.emit_watch(
                        build_attempt_retry_event(
                            commit_seq=commit_seq,
                            conversation_id=cid,
                            turn_id=turn_id,
                            request_ref=req_ref,
                            purpose="turn",
                            model=model_key,
                            failed_attempt=attempt_number,
                            next_attempt=attempt_number + 1,
                            max_attempts=max_attempts,
                            delay_ms=delay_ms,
                            code=exc.code,
                            had_delta=had_delta,
                            details=sanitized_details,
                        )
                    )
                sleep_status = await _sleep_backoff_for_turn(driver, delay_ms, _get_turn_duration_ms)
                if sleep_status == "cancelled":
                    return {"action": "return"}
                if sleep_status == "interrupted":
                    return {"action": "continue"}
                if sleep_status == "timeout":
                    raise ServiceError("turn-duration-exceeded", 408) from None
                attempt_number += 1
                continue

            await fail_turn_fn(turn_id, request_id, exc.code, str(exc), sanitized_details)
            return {"action": "return"}
        except Exception:
            preempted = await _handle_preemption(
                stream_usage or None,
                stream_final_fields or None,
            )
            if preempted is not None:
                return preempted
            driver.clear_cancelled_partial_output()
            await record_attempt_terminal(
                driver,
                req_ref,
                turn_id,
                model_key,
                started_at,
                "failed",
                "internal-error",
                attempt_number=attempt_number,
                usage=stream_usage or None,
                final_fields=stream_final_fields or None,
            )
            raise
        finally:
            driver._active_model_task = None

        break

    assert outcome is not None
    preempted = await _handle_preemption(
        outcome.get("usage"),
        outcome.get("finalFields"),
    )
    if preempted is not None:
        return preempted

    raw_tool_calls = outcome["toolCalls"]
    batch_entries: list[dict[str, Any]] = []
    for tc in raw_tool_calls:
        cref = new_ref()
        raw_args = tc.get("arguments", "")
        if not isinstance(raw_args, str):
            raw_args = json.dumps(raw_args, ensure_ascii=False, separators=(",", ":"))
        raw_args = sanitize_utf8(raw_args)
        oversized = is_oversized_raw_arguments(raw_args)
        persisted_raw = None if oversized else persist_raw_arguments(raw_args, host.artifacts_dir)
        tdef = cur_assembled["by_name"].get(tc["name"])
        call_replay = (
            resolve_call_replay(None, tc["name"], tdef)
            if tdef is not None
            else "unsafe"
        )
        batch_entries.append({
            "callRef": cref,
            "callId": tc["id"],
            "name": tc["name"],
            "rawArguments": raw_args,
            "persistedRawArguments": persisted_raw,
            "isOversized": oversized,
            "def": tdef,
            "replay": call_replay,
            "toolFingerprint": frozen_tool_fingerprints.get(tc["name"]),
        })

    if batch_entries:
        try:
            driver.quota_tracker.check_tool_budget(limits, len(batch_entries))
        except ServiceError:
            def _commit_attempt_before_tool_limit() -> None:
                if driver._cancel_event.is_set() or (hasattr(host, "is_closing") and host.is_closing(cid)):
                    return
                live_c = host.get_conversation(cid)
                if live_c is None or live_c.get("lifecycle") == "closed":
                    return
                stamp = now()
                existing_req = host._journal.records.get(f"request:{req_ref}")
                req_val = dict(existing_req) if isinstance(existing_req, dict) else {}
                req_val["result"] = {
                    "text": outcome["text"],
                    "blocks": outcome["blocks"],
                    "stop": outcome["stop"],
                }
                host.commit_accounting_changes([
                    request_change(req_val),
                    attempt_change({
                        "requestRef": req_ref,
                        "number": attempt_number,
                        "status": "succeeded",
                        "responseRef": req_ref,
                        "conversationId": cid,
                        "turnId": turn_id,
                        "purpose": "turn",
                        "model": model_key,
                        "text": outcome["text"],
                        "blocks": outcome["blocks"],
                        "stop": outcome["stop"],
                        "usage": outcome["usage"],
                        **({"finalFields": outcome["finalFields"]} if outcome.get("finalFields") else {}),
                        "createdAt": started_at,
                        "finishedAt": stamp,
                    }),
                ])

            await host.run_with_commit_lock(_commit_attempt_before_tool_limit)
            raise
        driver.quota_tracker.tool_calls += len(batch_entries)

    def _commit_assistant_step() -> bool:
        if driver._cancel_event.is_set() or (hasattr(host, "is_closing") and host.is_closing(cid)):
            return False
        live_conv = host.get_conversation(cid)
        if live_conv is None or live_conv.get("lifecycle") == "closed":
            return False
        stamp = now()
        existing_req = host._journal.records.get(f"request:{req_ref}")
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
            "modelBindingHash": active_binding_hash,
            "content": outcome["text"],
            "blocks": outcome["blocks"],
            "responseRef": req_ref,
            "turnId": turn_id,
            "requestId": request_id,
            "createdAt": stamp,
        }
        updated_conv = clone(live_conv)
        updated_conv["messageCount"] = msg_idx + 1
        updated_conv["updatedAt"] = stamp

        att_rec: dict[str, Any] = {
            "requestRef": req_ref,
            "number": attempt_number,
            "status": "succeeded",
            "responseRef": req_ref,
            "conversationId": cid,
            "turnId": turn_id,
            "purpose": "turn",
            "model": model_key,
            "text": outcome["text"],
            "blocks": outcome["blocks"],
            "stop": outcome["stop"],
            "usage": outcome["usage"],
            **({"finalFields": outcome["finalFields"]} if outcome.get("finalFields") else {}),
            "createdAt": started_at,
            "finishedAt": stamp,
        }

        call_changes: list[dict[str, Any]] = []
        for e in batch_entries:
            call_rec: dict[str, Any] = {
                "callRef": e["callRef"],
                "callId": e["callId"],
                "conversationId": cid,
                "name": e["name"],
                "rawArguments": e["persistedRawArguments"],
                **(
                    {
                        "argumentsOversized": True,
                        "argumentsBytes": len(e["rawArguments"].encode("utf-8")),
                    }
                    if e["isOversized"]
                    else {}
                ),
                **({"toolFingerprint": e["toolFingerprint"]} if e.get("toolFingerprint") is not None else {}),
                "prepared": None,
                "status": "running",
                "dispatchStarted": False,
                "replay": e["replay"],
                "turnId": turn_id,
                "requestId": request_id,
                "createdAt": stamp,
            }
            if scheduling_enabled:
                call_rec["schedule"] = {"batchRef": req_ref, "callId": e["callId"]}
            call_changes.append(call_change(call_rec))

        if batch_entries:
            blocks_bytes = len(
                json.dumps(
                    {"blocks": outcome["blocks"]},
                    ensure_ascii=False,
                    separators=(",", ":"),
                ).encode("utf-8")
            )
            req_shell = dict(req_val)
            if blocks_bytes <= _INLINE_RESPONSE_BODY_BYTES:
                req_shell["result"] = {"stop": outcome["stop"], "blocks": outcome["blocks"]}
            else:
                req_shell["result"] = {"stop": outcome["stop"]}
                req_shell["resultBody"] = {"artifactRef": "0" * 64, "bytes": blocks_bytes}

            att_shell = {k: v for k, v in att_rec.items() if k not in ("text", "blocks")}
            msg_shell = {k: v for k, v in msg_rec.items() if k not in ("content", "blocks")}
            msg_shell["toolCalls"] = [
                {
                    "id": e["callId"],
                    "callRef": e["callRef"],
                    "name": e["name"],
                    "arguments": "",
                }
                for e in batch_entries
            ]
            shell_changes = [
                request_change(req_shell),
                attempt_change(att_shell),
                message_change(cid, msg_shell),
                conversation_change(updated_conv),
                *call_changes,
            ]
            next_seq = getattr(host._journal, "seq", 0) + 1
            fixed_overhead = (
                len(
                    json.dumps(
                        {"version": 1, "seq": next_seq, "changes": shell_changes},
                        ensure_ascii=False,
                        separators=(",", ":"),
                    ).encode("utf-8")
                )
                + 1
            )
            selected_args = select_message_tool_arguments(batch_entries, fixed_overhead)
            msg_rec["toolCalls"] = [
                {
                    "id": e["callId"],
                    "callRef": e["callRef"],
                    "name": e["name"],
                    "arguments": selected_args[i],
                }
                for i, e in enumerate(batch_entries)
            ]

        changes: list[dict[str, Any]] = [
            request_change(req_val),
            attempt_change(att_rec),
            message_change(cid, msg_rec),
            conversation_change(updated_conv),
            *call_changes,
        ]
        host.commit_changes(changes)
        return True

    committed_step = await host.run_with_commit_lock(_commit_assistant_step)
    if not committed_step:
        if _is_cancelled_or_closing():
            await _handle_preemption(
                outcome.get("usage"),
                outcome.get("finalFields"),
            )
        else:
            driver.clear_cancelled_partial_output()
        return {"action": "return"}
    driver.clear_cancelled_partial_output()

    if batch_entries:
        return {
            "action": "batch",
            "response_ref": req_ref,
            "batch_entries": batch_entries,
            "remaining_input_tokens": max(0, budget["availableInputTokens"] - cur_eff_est),
        }
    return {
        "action": "reply",
        "candidate": {
            "kind": "reply",
            "text": outcome["text"],
            "model": model_key,
            "responseRef": req_ref,
        },
    }
