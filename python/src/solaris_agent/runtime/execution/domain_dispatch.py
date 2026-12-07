"""Domain tool dispatch: Point 1 & 2 atomic pre-dispatch re-checks, ApprovalGate monitor, background & watchdog execution."""

import asyncio
import inspect
import json
from typing import Any, Callable

from ...definitions.profile import DEFAULT_APPROVAL_TIMEOUT_MS
from ...definitions.tool import (
    DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS,
    DEFAULT_TOOL_MAX_LIFETIME_MS,
)
from ...errors import ServiceError
from ...records.conversation import load_session_overrides
from ...surface.snapshot import compose_turn_surface
from ...surface.tool_pool import recheck_domain_tool_dispatch
from ...util.json_copy import clone
from ..interaction import (
    approval_denied_receipt,
    approval_timeout_receipt,
    evaluate_tool_approval,
)
from ..scheduler.turn_scheduler import ScheduledCall
from ..tools.arguments import reference_prepared
from ..tools.evidence import store_evidence
from ..tools.projection import projected_content
from ..tools.records import call_change, error_content, resolve_call_replay
from ..tools.schema import argument_violation
from .boundary import CallbackContext, conv_meta_pair
from .quotas import ToolWatchdog
from .recovery_hitl import await_interaction_or_abort


def _build_domain_callback_ctx(
    *,
    host: Any,
    cid: str,
    conv: dict[str, Any] | None,
    turn_id: str,
    entry: dict[str, Any],
    tool_name: str,
    call_cancel: asyncio.Event,
    extra: dict[str, Any],
) -> CallbackContext:
    return CallbackContext({
        "sessionId": host.session_id,
        "session_id": host.session_id,
        "conversationId": cid,
        "conversation_id": cid,
        "parentConversationId": conv.get("parentId") if conv else None,
        "parent_conversation_id": conv.get("parentId") if conv else None,
        "depth": conv.get("depth", 0) if conv else 0,
        "profileKey": conv.get("profileKey", "") if conv else "",
        "profile_key": conv.get("profileKey", "") if conv else "",
        **conv_meta_pair(conv),
        "turnId": turn_id,
        "turn_id": turn_id,
        "callId": entry["callId"],
        "call_id": entry["callId"],
        "callRef": entry["callRef"],
        "call_ref": entry["callRef"],
        "name": tool_name,
        "cancelEvent": call_cancel,
        "cancel_event": call_cancel,
        **extra,
    })


def schedule_domain_tool_call(
    batch_ctx: Any,
    entry: dict[str, Any],
    tdef: Any,
    raw_parsed: Any,
    serial_set: set[str],
) -> None:
    """Schedule Lane 3/4 domain tool with Point 1 & 2 re-checks, ApprovalGate, Background, and Tier 2 watchdog."""
    driver = batch_ctx.driver
    host = driver.host
    cid = driver.cid

    violation = argument_violation(tdef.parameters, raw_parsed, "arguments", "$")
    if violation is not None:
        batch_ctx.fail_immediately(entry, "invalid-arguments", f"{violation['field']}: {violation['message']}")
        return
    prepared_args = raw_parsed
    if tdef.parse is not None:
        try:
            prepared_args = tdef.parse(clone(raw_parsed))
        except Exception as exc:
            batch_ctx.fail_immediately(entry, "invalid-arguments", str(exc) or "Argument parse failed.")
            return

    mode = "serial" if tdef.name in serial_set else "parallel"
    eff_policy = tdef.approval_policy
    if eff_policy is None and isinstance(batch_ctx.profile.human_interaction, dict):
        eff_policy = batch_ctx.profile.human_interaction.get("approvalPolicy")
    if eff_policy is not None and eff_policy != "never":
        batch_ctx.non_ack_refs.add(entry["callRef"])
    if mode == "serial":
        batch_ctx.non_ack_refs.add(entry["callRef"])

    fut: asyncio.Future[None] = batch_ctx.loop.create_future()
    batch_ctx.all_call_futures.append(fut)
    persisted_prepared = reference_prepared(prepared_args, host.artifacts_dir)

    async def _run_domain_body(
        call_cancel: asyncio.Event,
        _e: dict[str, Any] = entry,
        _def: Any = tdef,
        _pargs: Any = prepared_args,
        _pprep: Any = persisted_prepared,
    ) -> None:
        if call_cancel.is_set() or batch_ctx.batch_abort.is_set() or driver._cancel_event.is_set():
            if not driver._cancel_event.is_set():
                await batch_ctx.commit_call_terminal(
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
            live_c = host.get_conversation(cid)
            if live_c is None or live_c.get("lifecycle") == "closed" or host.is_closing(cid):
                return None, None, "conversation-closed", "Conversation is closed."
            recheck_surface = (
                compose_turn_surface(batch_ctx.pinned_core, host._surface)
                if batch_ctx.pinned_core is not None
                else host._surface
            )
            live_def, bcode, bmsg = recheck_domain_tool_dispatch(
                surface=recheck_surface,
                conv_record=live_c,
                memory_overrides=host._memory_overrides,
                session_overrides=load_session_overrides(host._journal.records),
                tool_name=_e["name"],
                expected_fingerprint=_e.get("toolFingerprint"),
            )
            if live_def is None:
                assert bcode is not None
                msg = bmsg or f"Tool '{_e['name']}' blocked before dispatch."
                batch_ctx.write_call_terminal_locked(
                    _e,
                    status="not-executed",
                    content=error_content(bcode, msg),
                    is_error=True,
                    error={"code": bcode, "message": msg},
                    prepared=_pargs,
                    dispatch_started=False,
                )
                return None, None, bcode, msg
            existing = host._journal.records.get(f"call:{_e['callRef']}")
            base = dict(existing) if isinstance(existing, dict) else {
                "callRef": _e["callRef"],
                "callId": _e["callId"],
                "conversationId": cid,
                "name": _e["name"],
                "rawArguments": _e["persistedRawArguments"],
                "status": "running",
                "turnId": batch_ctx.turn_id,
                "requestId": batch_ctx.request_id,
            }
            if _e.get("toolFingerprint") is not None:
                base["toolFingerprint"] = _e["toolFingerprint"]
            base["prepared"] = _pprep
            base["dispatchStarted"] = True
            base["replay"] = resolve_call_replay(recheck_surface, _e["name"], live_def)
            host.commit_changes([call_change(base)])
            lease_rel = host.acquire_tool_lease(live_def)
            return live_def, lease_rel, None, None

        live_def, tool_lease, block_code, block_msg = await host.run_with_commit_lock(
            _recheck_and_mark_dispatched
        )
        if live_def is None:
            assert block_code is not None
            if block_code != "conversation-closed":
                batch_ctx.batch_terminal[_e["callRef"]] = {
                    "content": error_content(block_code, block_msg or f"Tool '{_e['name']}' blocked."),
                    "isError": True,
                }
            batch_ctx.scheduling_turn.notify()
            return
        assert tool_lease is not None
        _def = live_def
        conv = host.get_conversation(cid)

        def _emit_tool_progress(summary: str) -> None:
            if not isinstance(summary, str) or driver._cancel_event.is_set():
                return
            truncated = summary[:512]
            host.emit_watch({
                "type": "tool_progress",
                "conversationId": cid,
                "turnId": batch_ctx.turn_id,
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
                and (batch_ctx.profile.background or {}).get("allowDetach", True) is not False
            )

            def _work(bg_ctx: dict[str, Any]) -> Any:
                ctx = _build_domain_callback_ctx(
                    host=host,
                    cid=cid,
                    conv=conv,
                    turn_id=batch_ctx.turn_id,
                    entry=_e,
                    tool_name=_def.name,
                    call_cancel=call_cancel,
                    extra=bg_ctx,
                )
                return _def.execute(clone(_pargs), ctx)

            started_bg = host.background_tasks.start(
                task_id=_e["callRef"],
                conversation_id=cid,
                turn_id=batch_ctx.turn_id,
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
                await batch_ctx.commit_call_terminal(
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
                if not driver._cancel_event.is_set():
                    await batch_ctx.commit_call_terminal(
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
                ev = store_evidence(fg["value"], host.artifacts_dir)
                proj = projected_content(
                    _def,
                    ev,
                    fg["value"],
                    session_id=host.session_id,
                    call_ref=_e["callRef"],
                    artifacts_dir=host.artifacts_dir,
                    max_output_bytes=batch_ctx.effective_output_limit,
                )
                await batch_ctx.commit_call_terminal(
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
                await batch_ctx.commit_call_terminal(
                    _e,
                    status="backgrounded",
                    content=rc,
                    is_error=False,
                    prepared=_pargs,
                    dispatch_started=True,
                )
            elif fg["kind"] == "ready":
                started_bg["publish"]()
                ev = store_evidence(fg["value"], host.artifacts_dir)
                proj = projected_content(
                    _def,
                    ev,
                    fg["value"],
                    session_id=host.session_id,
                    call_ref=_e["callRef"],
                    artifacts_dir=host.artifacts_dir,
                    max_output_bytes=batch_ctx.effective_output_limit,
                )
                await batch_ctx.commit_call_terminal(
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
                await batch_ctx.commit_call_terminal(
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
        watchdog = ToolWatchdog(batch_ctx.limits.get("toolExecutionTimeoutMs"))
        finished_std = False

        def _std_report_progress(summary: str) -> None:
            if finished_std or call_cancel.is_set() or batch_ctx.batch_abort.is_set():
                return
            _emit_tool_progress(summary)

        try:
            ctx = _build_domain_callback_ctx(
                host=host,
                cid=cid,
                conv=conv,
                turn_id=batch_ctx.turn_id,
                entry=_e,
                tool_name=_def.name,
                call_cancel=call_cancel,
                extra={
                    "heartbeat": watchdog.heartbeat,
                    "reportProgress": _std_report_progress,
                    "report_progress": _std_report_progress,
                },
            )
            raw_res = _def.execute(clone(_pargs), ctx)
            if inspect.isawaitable(raw_res):
                exec_task = asyncio.create_task(raw_res)
                w_task = asyncio.create_task(watchdog.cancel_event.wait())
                c_task = asyncio.create_task(call_cancel.wait())
                b_task = asyncio.create_task(batch_ctx.batch_abort.wait())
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
            ev = store_evidence(raw_val, host.artifacts_dir)
            proj = projected_content(
                _def,
                ev,
                raw_val,
                session_id=host.session_id,
                call_ref=_e["callRef"],
                artifacts_dir=host.artifacts_dir,
                max_output_bytes=batch_ctx.effective_output_limit,
            )
            await batch_ctx.commit_call_terminal(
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
            if driver._cancel_event.is_set():
                return
            await batch_ctx.commit_call_terminal(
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
            if driver._cancel_event.is_set() or host.is_closing(cid):
                return
            code = (
                "tool-timeout"
                if watchdog.timed_out
                else (
                    "cancelled"
                    if (call_cancel.is_set() or batch_ctx.batch_abort.is_set())
                    else (exc.code if isinstance(exc, ServiceError) else "tool-error")
                )
            )
            msg = (
                f"Tool '{_def.name}' exceeded toolExecutionTimeoutMs."
                if watchdog.timed_out
                else (str(exc) or f"Tool '{_def.name}' failed.")
            )
            await batch_ctx.commit_call_terminal(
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
            if call_cancel.is_set() or batch_ctx.batch_abort.is_set() or driver._cancel_event.is_set():
                if not driver._cancel_event.is_set():
                    await batch_ctx.commit_call_terminal(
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
                live_c = host.get_conversation(cid)
                if live_c is None or live_c.get("lifecycle") == "closed" or host.is_closing(cid):
                    return None, "conversation-closed", "Conversation is closed."
                recheck_surface = (
                    compose_turn_surface(batch_ctx.pinned_core, host._surface)
                    if batch_ctx.pinned_core is not None
                    else host._surface
                )
                live_def_1, bcode, bmsg = recheck_domain_tool_dispatch(
                    surface=recheck_surface,
                    conv_record=live_c,
                    memory_overrides=host._memory_overrides,
                    session_overrides=load_session_overrides(host._journal.records),
                    tool_name=_e["name"],
                    expected_fingerprint=_e.get("toolFingerprint"),
                )
                if live_def_1 is None:
                    assert bcode is not None
                    msg = bmsg or f"Tool '{_e['name']}' blocked before approval."
                    batch_ctx.write_call_terminal_locked(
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

            checked_def, blk_code, blk_msg = await host.run_with_commit_lock(
                _recheck_before_approval
            )
            if checked_def is None:
                assert blk_code is not None
                batch_ctx.non_ack_refs.discard(_e["callRef"])
                if blk_code != "conversation-closed":
                    batch_ctx.batch_terminal[_e["callRef"]] = {
                        "content": error_content(blk_code, blk_msg or f"Tool '{_e['name']}' blocked."),
                        "isError": True,
                    }
                batch_ctx.scheduling_turn.notify()
                return

            conv = host.get_conversation(cid)
            eval_ctx = CallbackContext({
                "sessionId": host.session_id,
                "session_id": host.session_id,
                "conversationId": cid,
                "conversation_id": cid,
                "parentConversationId": conv.get("parentId") if conv else None,
                "parent_conversation_id": conv.get("parentId") if conv else None,
                "depth": conv.get("depth", 0) if conv else 0,
                "profileKey": conv.get("profileKey", "") if conv else "",
                "profile_key": conv.get("profileKey", "") if conv else "",
                **conv_meta_pair(conv),
                "turnId": batch_ctx.turn_id,
                "turn_id": batch_ctx.turn_id,
                "callId": _e["callId"],
                "call_id": _e["callId"],
                "callRef": _e["callRef"],
                "call_ref": _e["callRef"],
                "name": checked_def.name,
                "toolName": checked_def.name,
                "tool_name": checked_def.name,
            })
            prof_pol = (batch_ctx.profile.human_interaction or {}).get("approvalPolicy")
            approval = await evaluate_tool_approval(checked_def, _pargs, eval_ctx, prof_pol)

            if call_cancel.is_set() or batch_ctx.batch_abort.is_set() or driver._cancel_event.is_set():
                if not driver._cancel_event.is_set():
                    await batch_ctx.commit_call_terminal(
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
                batch_ctx.non_ack_refs.discard(_e["callRef"])
                await batch_ctx.commit_call_terminal(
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
                timeout_ms = (batch_ctx.profile.human_interaction or {}).get(
                    "approvalTimeoutMs", DEFAULT_APPROVAL_TIMEOUT_MS
                )
                exit_susp = driver._enter_suspend_phase()
                exit_hitl = driver.quota_tracker.enter_hitl_wait()
                payload_obj: dict[str, Any] = {
                    "toolName": _def.name,
                    "arguments": clone(_pargs),
                    "summary": approval["summary"],
                }
                if "metadata" in approval:
                    payload_obj["metadata"] = approval["metadata"]
                def _build_approval_call_changes(iid: str) -> list[dict[str, Any]]:
                    existing = host._journal.records.get(f"call:{_e['callRef']}")
                    existing_dict = dict(existing) if isinstance(existing, dict) else {}
                    rec: dict[str, Any] = {
                        **existing_dict,
                        "callRef": _e["callRef"],
                        "callId": _e["callId"],
                        "conversationId": cid,
                        "name": _e["name"],
                        "rawArguments": _e["persistedRawArguments"],
                        **({"toolFingerprint": _e["toolFingerprint"]} if _e.get("toolFingerprint") is not None else {}),
                        "prepared": _pprep,
                        "status": "running",
                        "dispatchStarted": False,
                        "replay": (
                            existing_dict.get("replay")
                            or _e.get("replay")
                            or resolve_call_replay(host._surface, _e["name"], _def)
                        ),
                        "interactionId": iid,
                        "turnId": batch_ctx.turn_id,
                        "requestId": batch_ctx.request_id,
                    }
                    if batch_ctx.scheduling_enabled:
                        rec["schedule"] = existing_dict.get("schedule") or {
                            "batchRef": batch_ctx.response_ref,
                            "callId": _e["callId"],
                        }
                    return [call_change(rec)]

                try:
                    inter_rec, settled_fut = await host.interactions.create_pending(
                        conversation_id=cid,
                        turn_id=batch_ctx.turn_id,
                        call_ref=_e["callRef"],
                        kind="tool_approval",
                        payload=payload_obj,
                        timeout_ms=timeout_ms,
                        timeout_behavior="deny_and_fail",
                        build_extra_changes=_build_approval_call_changes,
                    )
                except BaseException as exc:
                    exit_hitl()
                    exit_susp()
                    batch_ctx.non_ack_refs.discard(_e["callRef"])
                    if not driver._cancel_event.is_set():
                        code = (
                            "cancelled"
                            if isinstance(exc, asyncio.CancelledError)
                            else (exc.code if isinstance(exc, ServiceError) else "tool-error")
                        )
                        await batch_ctx.commit_call_terminal(
                            _e,
                            status="failed",
                            content=error_content(code, "Failed to create tool approval request."),
                            is_error=True,
                            error={"code": code},
                            prepared=_pargs,
                            dispatch_started=False,
                        )
                    return

                batch_ctx.scheduling_turn.scheduler.suspend_for_approval(_e["callRef"])
                handed_to_monitor = True

                async def _monitor_approval() -> None:
                    try:
                        outcome = await await_interaction_or_abort(
                            settled_fut, call_cancel, batch_ctx.batch_abort, driver._cancel_event
                        )
                        exit_hitl()
                        exit_susp()
                        if outcome is None or outcome["status"] == "cancelled":
                            batch_ctx.non_ack_refs.discard(_e["callRef"])
                            if not driver._cancel_event.is_set():
                                await batch_ctx.commit_call_terminal(
                                    _e,
                                    status="failed",
                                    content=error_content("cancelled", "Tool approval was cancelled."),
                                    is_error=True,
                                    error={"code": "cancelled"},
                                    interaction_id=inter_rec["interactionId"],
                                    prepared=_pargs,
                                    dispatch_started=False,
                                )
                            batch_ctx.scheduling_turn.scheduler.finish_without_slot(_e["callRef"])
                            if not _fut.done():
                                _fut.set_result(None)
                            return
                        if outcome["status"] == "expired":
                            batch_ctx.non_ack_refs.discard(_e["callRef"])
                            if not driver._cancel_event.is_set() and not host.is_closing(cid):
                                await batch_ctx.commit_call_terminal(
                                    _e,
                                    status="failed",
                                    content=approval_timeout_receipt(),
                                    is_error=True,
                                    error={"code": "approval-timed-out"},
                                    interaction_id=inter_rec["interactionId"],
                                    prepared=_pargs,
                                    dispatch_started=False,
                                )
                            batch_ctx.scheduling_turn.scheduler.finish_without_slot(_e["callRef"])
                            if not _fut.done():
                                _fut.set_result(None)
                            return
                        resolution = outcome.get("resolution") or {}
                        if resolution.get("approved") is not True:
                            batch_ctx.non_ack_refs.discard(_e["callRef"])
                            reason = resolution.get("reason") if isinstance(resolution.get("reason"), str) else None
                            if not driver._cancel_event.is_set() and not host.is_closing(cid):
                                await batch_ctx.commit_call_terminal(
                                    _e,
                                    status="failed",
                                    content=approval_denied_receipt(reason),
                                    is_error=True,
                                    error={"code": "approval-denied", **({"message": reason} if reason else {})},
                                    interaction_id=inter_rec["interactionId"],
                                    prepared=_pargs,
                                    dispatch_started=False,
                                )
                            batch_ctx.scheduling_turn.scheduler.finish_without_slot(_e["callRef"])
                            if not _fut.done():
                                _fut.set_result(None)
                            return

                        if _mode != "serial":
                            batch_ctx.non_ack_refs.discard(_e["callRef"])
                        batch_ctx.scheduling_turn.notify()

                        async def _run_approved(app_cancel: asyncio.Event) -> None:
                            try:
                                await _body(app_cancel)
                            finally:
                                batch_ctx.non_ack_refs.discard(_e["callRef"])
                                if not _fut.done():
                                    _fut.set_result(None)

                        resumed = batch_ctx.scheduling_turn.scheduler.resume_approved(
                            _e["callRef"],
                            _run_approved,
                            cancel_queued=batch_ctx.make_cancel_queued(_e, _pargs, _fut),
                        )
                        if not resumed:
                            batch_ctx.non_ack_refs.discard(_e["callRef"])
                            if not driver._cancel_event.is_set():
                                await batch_ctx.commit_call_terminal(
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
                        batch_ctx.non_ack_refs.discard(_e["callRef"])
                        if not driver._cancel_event.is_set() and _e["callRef"] not in batch_ctx.batch_terminal:
                            try:
                                await batch_ctx.commit_call_terminal(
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
                        batch_ctx.scheduling_turn.scheduler.finish_without_slot(_e["callRef"])
                        if not _fut.done():
                            _fut.set_result(None)

                monitor_task = asyncio.create_task(_monitor_approval())
                batch_ctx.scheduling_turn.scheduler.track_approval_monitor(_e["callRef"], monitor_task)
                return

            if _e["callRef"] in batch_ctx.non_ack_refs and _mode != "serial":
                batch_ctx.non_ack_refs.discard(_e["callRef"])
                batch_ctx.scheduling_turn.notify()
            await _body(call_cancel)
        except asyncio.CancelledError:
            batch_ctx.non_ack_refs.discard(_e["callRef"])
            if not driver._cancel_event.is_set() and _e["callRef"] not in batch_ctx.batch_terminal:
                await batch_ctx.commit_call_terminal(
                    _e,
                    status="not-executed",
                    content=error_content("cancelled", "Tool call cancelled before execution."),
                    is_error=True,
                    error={"code": "cancelled"},
                    prepared=_pargs,
                    dispatch_started=False,
                )
        except Exception as exc:
            batch_ctx.non_ack_refs.discard(_e["callRef"])
            if not driver._cancel_event.is_set() and _e["callRef"] not in batch_ctx.batch_terminal:
                code = exc.code if isinstance(exc, ServiceError) else "tool-error"
                await batch_ctx.commit_call_terminal(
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
                batch_ctx.non_ack_refs.discard(_e["callRef"])
                if not _fut.done():
                    _fut.set_result(None)

    batch_ctx.scheduled_batch.append(
        ScheduledCall(
            call_ref=entry["callRef"],
            mode=mode,
            start=_start_domain,
            cancel_queued=batch_ctx.make_cancel_queued(entry, prepared_args, fut),
        )
    )
