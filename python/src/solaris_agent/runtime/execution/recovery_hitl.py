"""Point 3 recovered HITL interaction resumption and interaction abort-racing helpers (L4)."""

import asyncio
import inspect
import json
from typing import Any, Callable

from ...definitions.profile import resolve_tool_output_limit
from ...errors import ServiceError
from ...records.conversation import load_session_overrides
from ...surface.tool_pool import recheck_domain_tool_dispatch
from ...util.json_copy import clone
from ...util.time import now
from ..context.selection import resolve_conversation_context_tokens
from ..interaction import (
    approval_denied_receipt,
    approval_timeout_receipt,
    ask_user_fail_timeout_receipt,
    ask_user_timeout_receipt,
)
from ..scheduler.turn_scheduler import ScheduledCall
from ..tools.arguments import resolve_prepared_reference
from ..tools.evidence import store_evidence
from ..tools.projection import projected_content
from ..tools.records import call_change, error_content, resolve_call_replay
from .boundary import CallbackContext, conv_meta_pair
from .quotas import ToolWatchdog
from .recovery import pair_unpaired_calls_locked


async def await_interaction_or_abort(
    settled_fut: asyncio.Future[dict[str, Any]],
    call_cancel: asyncio.Event,
    batch_abort: asyncio.Event,
    turn_cancel: asyncio.Event,
) -> dict[str, Any] | None:
    if settled_fut.done():
        if settled_fut.cancelled():
            return None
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
            if settled_fut.cancelled():
                return None
            return settled_fut.result()
        return None
    finally:
        w_call.cancel()
        w_batch.cancel()
        w_turn.cancel()


async def commit_recovered_call_terminal(
    driver: Any,
    call_rec: dict[str, Any],
    *,
    status: str,
    content: str,
    is_error: bool,
    parts: list[dict[str, Any]] | None = None,
    error: dict[str, Any] | None = None,
    evidence: dict[str, Any] | None = None,
    continuation: dict[str, Any] | None = None,
    dispatch_started: bool | None = None,
) -> None:
    host = driver.host

    def _write() -> None:
        live_c = host.get_conversation(driver.cid)
        if live_c is None or live_c.get("lifecycle") == "closed" or host.is_closing(driver.cid):
            return
        latest = host._journal.records.get(f"call:{call_rec['callRef']}")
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
        if continuation is not None:
            upd["continuation"] = continuation
        host.commit_changes([call_change(upd)])

    await host.run_with_commit_lock(_write)


async def resume_recovered_interactions(
    driver: Any,
    *,
    turn_id: str,
    request_id: str,
    pending_calls: list[dict[str, Any]],
    scheduling_enabled: bool,
    pinned_profile: Any = None,
) -> None:
    """Resume unexpired pending ask_user / tool_approval interactions after SIGKILL recovery (Point 3 guard)."""
    host = driver.host
    cid = driver.cid
    conv = host.get_conversation(cid)
    if conv is None:
        return
    profile = pinned_profile if pinned_profile is not None else host.get_profile(conv["profileKey"])
    limits = host.effective_limits(profile)
    serial_set = set((profile.tool_scheduling or {}).get("serialTools") or [])
    rec_surface = (
        driver._pinned_core
        if getattr(driver, "_pinned_core", None) is not None
        else host._surface
    )
    providers_map = rec_surface.providers
    recovered_context_tokens = resolve_conversation_context_tokens(
        providers_map,
        profile,
        conv,
        surface=rec_surface,
        binding_fallback=getattr(host, "binding_fallback", "fallback"),
        session_id=getattr(host, "session_id", ""),
    )
    tail_msg = host._journal.get_last_conversation_message(cid)
    recovered_batch_size = max(1, len(pending_calls))
    if (
        isinstance(tail_msg, dict)
        and tail_msg.get("role") == "assistant"
        and isinstance(tail_msg.get("toolCalls"), list)
    ):
        recovered_batch_size = max(recovered_batch_size, len(tail_msg["toolCalls"]))
    recovered_effective_limit = resolve_tool_output_limit(
        recovered_context_tokens,
        getattr(profile, "context", None),
        recovered_batch_size,
    )
    assert driver._scheduling_turn is not None
    loop = asyncio.get_running_loop()

    exit_susp = driver._enter_suspend_phase()
    exit_hitl = driver.quota_tracker.enter_hitl_wait()
    try:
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
                    outcome = await await_interaction_or_abort(
                        _sfut, driver._cancel_event, asyncio.Event(), driver._cancel_event
                    )
                    kind = _inter["kind"]
                    if kind == "ask_user":
                        cfg = profile.human_interaction or {}
                        tb = cfg.get("onAskTimeout", "return_timeout_notice")
                        if outcome is None or outcome["status"] == "cancelled":
                            if not driver._cancel_event.is_set():
                                await commit_recovered_call_terminal(
                                    driver,
                                    _call,
                                    status="failed",
                                    content=error_content("cancelled", "ask_user cancelled."),
                                    is_error=True,
                                    error={"code": "cancelled"},
                                    evidence=None,
                                )
                            return
                        elif outcome["status"] == "expired":
                            rc = ask_user_fail_timeout_receipt() if tb == "fail_tool" else ask_user_timeout_receipt()
                            status = "failed" if rc["isError"] else "succeeded"
                            content, is_err = rc["content"], rc["isError"]
                            err_obj = {"code": "ask-user-timed-out"} if is_err else None
                            ev_obj = None if is_err else {"value": rc["value"]}
                        else:
                            payload = {
                                "status": "answered",
                                "interactionId": _inter["interactionId"],
                                **(outcome.get("resolution") or {}),
                            }
                            status = "succeeded"
                            content = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
                            is_err, err_obj, ev_obj = False, None, {"value": payload}
                        await commit_recovered_call_terminal(
                            driver, _call, status=status, content=content, is_error=is_err, error=err_obj, evidence=ev_obj
                        )
                        return

                    if outcome is None or outcome["status"] == "cancelled":
                        if not driver._cancel_event.is_set():
                            await commit_recovered_call_terminal(
                                driver,
                                _call,
                                status="failed",
                                content=error_content("cancelled", "Tool approval cancelled."),
                                is_error=True,
                                error={"code": "cancelled"},
                            )
                        return
                    if outcome["status"] == "expired":
                        await commit_recovered_call_terminal(
                            driver,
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
                        await commit_recovered_call_terminal(
                            driver,
                            _call,
                            status="failed",
                            content=approval_denied_receipt(reason),
                            is_error=True,
                            error={"code": "approval-denied", **({"message": reason} if reason else {})},
                        )
                        return

                    pargs = resolve_prepared_reference(_call.get("prepared"), host.artifacts_dir)
                    exec_done: asyncio.Future[None] = loop.create_future()

                    async def _exec_recovered(call_cancel: asyncio.Event) -> None:
                        watchdog = ToolWatchdog(limits.get("toolExecutionTimeoutMs"))
                        tool_lease: Callable[[], None] | None = None
                        try:
                            if call_cancel.is_set() or driver._cancel_event.is_set():
                                if not driver._cancel_event.is_set():
                                    await commit_recovered_call_terminal(
                                        driver,
                                        _call,
                                        status="not-executed",
                                        content=error_content("cancelled", "Cancelled before execution."),
                                        is_error=True,
                                        error={"code": "cancelled"},
                                        dispatch_started=False,
                                    )
                                return

                            def _recheck_and_mark_recovered() -> tuple[Any | None, Callable[[], None] | None]:
                                live_c = host.get_conversation(cid)
                                if live_c is None or live_c.get("lifecycle") == "closed" or host.is_closing(cid):
                                    return None, None
                                live_def, bcode, bmsg = recheck_domain_tool_dispatch(
                                    surface=host._surface,
                                    conv_record=live_c,
                                    memory_overrides=host._memory_overrides,
                                    session_overrides=load_session_overrides(host._journal.records),
                                    tool_name=_call["name"],
                                    expected_fingerprint=_call.get("toolFingerprint"),
                                )
                                if live_def is None:
                                    assert bcode is not None
                                    msg = bmsg or f"Tool '{_call['name']}' blocked before dispatch."
                                    latest = host._journal.records.get(f"call:{_call['callRef']}")
                                    upd = dict(latest) if isinstance(latest, dict) else dict(_call)
                                    upd["status"] = "not-executed"
                                    upd["dispatchStarted"] = False
                                    upd["error"] = {"code": bcode, "message": msg}
                                    upd["receiptContent"] = error_content(bcode, msg)
                                    upd["receiptIsError"] = True
                                    upd["finishedAt"] = now()
                                    host.commit_changes([call_change(upd)])
                                    return None, None
                                latest = host._journal.records.get(f"call:{_call['callRef']}")
                                upd = dict(latest) if isinstance(latest, dict) else dict(_call)
                                upd["dispatchStarted"] = True
                                upd["replay"] = resolve_call_replay(host._surface, _call["name"], live_def)
                                host.commit_changes([call_change(upd)])
                                return live_def, host.acquire_tool_lease(live_def)

                            live_tdef, tool_lease = await host.run_with_commit_lock(
                                _recheck_and_mark_recovered
                            )
                            if live_tdef is None:
                                return

                            live_c = host.get_conversation(cid)
                            rec_call_id = _call.get("callId") or (_call.get("schedule") or {}).get("callId") or ""

                            def _rec_report_progress(summary: str) -> None:
                                if not isinstance(summary, str) or driver._cancel_event.is_set() or call_cancel.is_set():
                                    return
                                truncated = summary[:512]
                                host.emit_watch({
                                    "type": "tool_progress",
                                    "conversationId": cid,
                                    "turnId": turn_id,
                                    "callRef": _call["callRef"],
                                    "callId": rec_call_id,
                                    "name": live_tdef.name,
                                    "summary": truncated,
                                    "progress": truncated,
                                })

                            ctx = CallbackContext({
                                "sessionId": host.session_id,
                                "session_id": host.session_id,
                                "conversationId": cid,
                                "conversation_id": cid,
                                "parentConversationId": live_c.get("parentId") if live_c else None,
                                "parent_conversation_id": live_c.get("parentId") if live_c else None,
                                "depth": live_c.get("depth", 0) if live_c else 0,
                                "profileKey": live_c.get("profileKey", "") if live_c else "",
                                "profile_key": live_c.get("profileKey", "") if live_c else "",
                                **conv_meta_pair(live_c),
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
                                sc_task = asyncio.create_task(driver._cancel_event.wait())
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
                            ev = store_evidence(val, host.artifacts_dir)
                            proj = projected_content(
                                live_tdef,
                                ev,
                                val,
                                session_id=host.session_id,
                                call_ref=_call["callRef"],
                                artifacts_dir=host.artifacts_dir,
                                max_output_bytes=recovered_effective_limit,
                            )
                            await commit_recovered_call_terminal(
                                driver,
                                _call,
                                status="succeeded",
                                content=proj["content"],
                                is_error=False,
                                parts=proj["parts"],
                                evidence=ev,
                                continuation=proj["continuation"],
                                dispatch_started=True,
                            )
                        except asyncio.CancelledError:
                            if not driver._cancel_event.is_set():
                                await commit_recovered_call_terminal(
                                    driver,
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
                            await commit_recovered_call_terminal(
                                driver,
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
                                if not driver._cancel_event.is_set():
                                    await commit_recovered_call_terminal(
                                        driver,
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
                    driver._scheduling_turn.scheduler.admit([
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

        if not driver._cancel_event.is_set():
            await host.run_with_commit_lock(
                lambda: pair_unpaired_calls_locked(host, cid, turn_id, request_id)
            )
    finally:
        exit_hitl()
        exit_susp()
