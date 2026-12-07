"""Built-in, HITL ask_user, submit_turn_output, and cross-conversation tool schedulers for tool batches."""

import asyncio
import json
from typing import Any, Callable

from ...definitions.profile import (
    BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES,
    DEFAULT_ASK_TIMEOUT_MS,
    DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES,
    MIN_BATCH_PER_CALL_OUTPUT_BYTES,
)
from ...definitions.skill import SKILL_INLINE_RECEIPT_BYTES, is_valid_skill_id
from ...definitions.tool import DEFAULT_TOOL_GROUP, DEFAULT_TOOL_KIND
from ...errors import ModelError, ServiceError
from ...llm.transport_diagnostics import public_diagnostics
from ...records.conversation import load_session_overrides
from ...records.delegation import load_unseen_settled_delegations_for_turn
from ...surface.skills import (
    DEFAULT_SEARCH_SKILLS_LIMIT,
    resolve_profile_allowed_skill_ids,
    search_surface_skills,
)
from ...surface.snapshot import HostSurfaceSnapshot, compose_turn_surface
from ...surface.tool_pool import resolve_conversation_tool_states
from ...util.json_copy import clone, serialized_inner_json_bytes
from ..collaboration.ask import parse_ask_arguments, run_conversation_ask
from ..collaboration.cancel import parse_cancel_arguments, run_conversation_cancel
from ..collaboration.configure import parse_configure_arguments, run_conversation_configure
from ..collaboration.delegate import parse_delegate_arguments, run_conversation_delegate_locked
from ..collaboration.inbox import load_queued_inbox
from ..collaboration.observe import parse_observe_arguments, run_conversation_observe
from ..collaboration.send import parse_send_arguments, run_conversation_send_locked
from ..collaboration.spawn import parse_spawn_arguments, run_conversation_spawn
from ..collaboration.terminate import parse_terminate_arguments, run_conversation_terminate
from .recall import format_recall_receipt, parse_recall_arguments, run_recall_context
from ..context.schedule_projection import collect_undelivered_late_settled
from ..interaction import (
    ask_user_fail_timeout_receipt,
    ask_user_timeout_receipt,
    parse_ask_user_arguments,
)
from ..scheduler.background import execute_background_task_tool
from ..scheduler.turn_scheduler import ScheduledCall
from ..taskboard import execute_task_board_tool
from ..tools.arguments import reference_prepared
from ..tools.evidence import (
    address_display,
    read_artifact_page,
    store_evidence,
)
from ..tools.projection import build_skill_overflow_preview
from ..tools.records import bounded_error_receipt_and_record, call_change, error_content
from ..tools.submit_turn_output import evaluate_turn_output
from .boundary import CallbackContext, conv_meta_pair
from .recovery_hitl import await_interaction_or_abort


def collaboration_error_receipt_and_record(
    exc: BaseException,
    *,
    caller_can_spawn: bool,
    tool_name: str = "",
) -> tuple[str, dict[str, Any]]:
    """Build bounded, sanitized, capability-aware error receipt & CallRecord.error for collaboration tools."""
    if isinstance(exc, ModelError):
        code = exc.code
        details = public_diagnostics(exc.code, exc.details)
        message = exc.code
        return bounded_error_receipt_and_record(code, message, details)

    if isinstance(exc, ServiceError):
        code = exc.code
        details = exc.details
        if code == "target-closed":
            if caller_can_spawn:
                message = (
                    "Target conversation is closed; use conversation_ask for read-only inspection "
                    "or conversation_spawn for a new task."
                )
            else:
                message = "Target conversation is closed; use conversation_ask for read-only inspection."
        elif code == "max-open-children" and tool_name == "conversation_spawn":
            message = (
                "Maximum open child conversations reached; use conversation_terminate to reclaim "
                "finished persistent child conversations."
            )
        elif code == "cannot-close-root":
            message = "Cannot close the session root conversation."
        elif code == "not-descendant":
            message = (
                f"Target conversation is not a strict descendant of the caller for {tool_name}."
                if tool_name
                else "Target conversation is not a strict descendant of the caller."
            )
        elif code == "self-target-forbidden":
            message = (
                f"A conversation cannot target itself with {tool_name}."
                if tool_name
                else "A conversation cannot target itself."
            )
        elif code == "target-paused":
            message = "Target conversation is paused and cannot accept delegated turns until resumed."
        elif code == "deadlock-detected":
            message = "Cyclic cross-conversation wait detected (deadlock-detected)."
        elif code == "invalid-arguments" and tool_name:
            message = f"Invalid {tool_name} arguments."
        else:
            message = str(exc) or code
        return bounded_error_receipt_and_record(code, message, details)

    return bounded_error_receipt_and_record("tool-error", str(exc) or "tool-error", None)


def schedule_submit_output_call(batch_ctx: Any, entry: dict[str, Any]) -> None:
    """Schedule Lane 5 ``submit_turn_output`` call."""
    driver = batch_ctx.driver
    host = driver.host
    cid = driver.cid
    batch_ctx.non_ack_refs.add(entry["callRef"])
    fut: asyncio.Future[None] = batch_ctx.loop.create_future()
    batch_ctx.all_call_futures.append(fut)

    async def _start_submit(
        call_cancel: asyncio.Event,
        _e: dict[str, Any] = entry,
        _fut: asyncio.Future[None] = fut,
    ) -> None:
        try:
            if call_cancel.is_set() or batch_ctx.batch_abort.is_set():
                if not driver._cancel_event.is_set():
                    await batch_ctx.commit_call_terminal(
                        _e,
                        status="not-executed",
                        content=error_content("cancelled", "Tool call cancelled before execution started."),
                        is_error=True,
                        error={"code": "cancelled"},
                        dispatch_started=False,
                    )
                return
            if batch_ctx.scheduling_enabled and collect_undelivered_late_settled(
                host._journal.records, conversation_id=cid, turn_id=batch_ctx.turn_id
            ):
                await batch_ctx.commit_call_terminal(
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
            policy = batch_ctx.profile.completion
            conv = host.get_conversation(cid)
            ev = await evaluate_turn_output(
                policy=policy,
                raw_arguments=_e["rawArguments"],
                ctx=CallbackContext({
                    "sessionId": host.session_id,
                    "session_id": host.session_id,
                    "conversationId": cid,
                    "conversation_id": cid,
                    "parentConversationId": conv.get("parentId") if conv else None,
                    "parent_conversation_id": conv.get("parentId") if conv else None,
                    "depth": conv.get("depth", 0) if conv else 0,
                    "profileKey": conv.get("profileKey", "") if conv else "",
                    "profile_key": conv.get("profileKey", "") if conv else "",
                    "turnId": batch_ctx.turn_id,
                    "turn_id": batch_ctx.turn_id,
                    "callRef": _e["callRef"],
                    "call_ref": _e["callRef"],
                    **conv_meta_pair(conv),
                }),
                timeout_ms=batch_ctx.limits.get("toolExecutionTimeoutMs"),
            )
            if ev["accepted"]:
                driver._accepted_contract_output = {"hasOutput": True, "value": ev["output"]}
                await batch_ctx.commit_call_terminal(
                    _e,
                    status="succeeded",
                    content=ev["receiptContent"],
                    is_error=False,
                    evidence={"value": ev["output"]},
                    dispatch_started=True,
                )
            else:
                await batch_ctx.commit_call_terminal(
                    _e,
                    status="failed",
                    content=ev["receiptContent"],
                    is_error=True,
                    error={"code": ev["code"], "message": ev["feedback"]},
                    dispatch_started=True,
                )
        except asyncio.CancelledError:
            if not driver._cancel_event.is_set():
                await batch_ctx.commit_call_terminal(
                    _e,
                    status="failed",
                    content=error_content("cancelled", "submit_turn_output cancelled."),
                    is_error=True,
                    error={"code": "cancelled"},
                    dispatch_started=True,
                )
        finally:
            batch_ctx.non_ack_refs.discard(_e["callRef"])
            if not _fut.done():
                _fut.set_result(None)

    batch_ctx.scheduled_batch.append(
        ScheduledCall(
            call_ref=entry["callRef"],
            mode="serial",
            start=_start_submit,
            cancel_queued=batch_ctx.make_cancel_queued(entry, None, fut),
        )
    )


def schedule_ask_user_call(batch_ctx: Any, entry: dict[str, Any], raw_parsed: Any) -> None:
    """Schedule Lane 2 ``ask_user`` HITL call."""
    driver = batch_ctx.driver
    host = driver.host
    cid = driver.cid
    conv = host.get_conversation(cid)
    if not conv or conv["activeBinding"].get("allowAskUser") is not True:
        batch_ctx.fail_immediately(entry, "ask-user-not-allowed", "ask_user is disabled on this conversation.")
        return
    try:
        ask_args = parse_ask_user_arguments(raw_parsed)
    except ServiceError:
        batch_ctx.fail_immediately(entry, "invalid-arguments", "Invalid ask_user arguments.")
        return
    batch_ctx.non_ack_refs.add(entry["callRef"])
    fut: asyncio.Future[None] = batch_ctx.loop.create_future()
    batch_ctx.all_call_futures.append(fut)

    async def _start_ask(
        call_cancel: asyncio.Event,
        _e: dict[str, Any] = entry,
        _args: dict[str, Any] = ask_args,
        _fut: asyncio.Future[None] = fut,
    ) -> None:
        rel_wait = batch_ctx.scheduling_turn.begin_wait()
        exit_susp = driver._enter_suspend_phase()
        exit_hitl = driver.quota_tracker.enter_hitl_wait()
        created_inter_id: str | None = None
        try:
            if call_cancel.is_set() or batch_ctx.batch_abort.is_set():
                if not driver._cancel_event.is_set():
                    await batch_ctx.commit_call_terminal(
                        _e,
                        status="not-executed",
                        content=error_content("cancelled", "ask_user cancelled before start."),
                        is_error=True,
                        error={"code": "cancelled"},
                        prepared=_args,
                        dispatch_started=False,
                    )
                return
            cfg = batch_ctx.profile.human_interaction or {}
            timeout_ms = _args.get("timeoutMs", cfg.get("askTimeoutMs", DEFAULT_ASK_TIMEOUT_MS))
            timeout_behavior = cfg.get("onAskTimeout", "return_timeout_notice")
            payload_obj: dict[str, Any] = {"question": _args["question"]}
            for k in ("options", "multiSelect", "responseSchema"):
                if k in _args:
                    payload_obj[k] = _args[k]

            def _build_ask_user_call_changes(iid: str) -> list[dict[str, Any]]:
                existing_call = host._journal.records.get(f"call:{_e['callRef']}")
                existing_dict = dict(existing_call) if isinstance(existing_call, dict) else {}
                rec: dict[str, Any] = {
                    **existing_dict,
                    "callRef": _e["callRef"],
                    "callId": _e["callId"],
                    "conversationId": cid,
                    "name": _e["name"],
                    "rawArguments": _e["persistedRawArguments"],
                    "prepared": reference_prepared(_args, host.artifacts_dir),
                    "status": "running",
                    "dispatchStarted": True,
                    "replay": existing_dict.get("replay") or _e.get("replay") or "unsafe",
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

            inter_rec, settled_fut = await host.interactions.create_pending(
                conversation_id=cid,
                turn_id=batch_ctx.turn_id,
                call_ref=_e["callRef"],
                kind="ask_user",
                payload=payload_obj,
                timeout_ms=timeout_ms,
                timeout_behavior=timeout_behavior,
                build_extra_changes=_build_ask_user_call_changes,
            )
            created_inter_id = inter_rec["interactionId"]
            outcome = await await_interaction_or_abort(
                settled_fut, call_cancel, batch_ctx.batch_abort, driver._cancel_event
            )
            if outcome is None or outcome["status"] == "cancelled":
                if not driver._cancel_event.is_set():
                    await batch_ctx.commit_call_terminal(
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
                await batch_ctx.commit_call_terminal(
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
            await batch_ctx.commit_call_terminal(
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
            if not driver._cancel_event.is_set():
                await batch_ctx.commit_call_terminal(
                    _e,
                    status="failed",
                    content=error_content("cancelled", "ask_user interaction was cancelled."),
                    is_error=True,
                    error={"code": "cancelled"},
                    interaction_id=created_inter_id,
                    prepared=_args,
                    dispatch_started=created_inter_id is not None,
                )
        except ServiceError as exc:
            if not driver._cancel_event.is_set() and exc.code != "conversation-closed":
                await batch_ctx.commit_call_terminal(
                    _e,
                    status="failed",
                    content=error_content(exc.code, str(exc)),
                    is_error=True,
                    error={"code": exc.code, "message": str(exc)},
                    interaction_id=created_inter_id,
                    prepared=_args,
                    dispatch_started=created_inter_id is not None,
                )
        finally:
            batch_ctx.non_ack_refs.discard(_e["callRef"])
            exit_hitl()
            exit_susp()
            rel_wait()
            if not _fut.done():
                _fut.set_result(None)

    batch_ctx.scheduled_batch.append(
        ScheduledCall(
            call_ref=entry["callRef"],
            mode="suspend",
            start=_start_ask,
            cancel_queued=batch_ctx.make_cancel_queued(entry, ask_args, fut),
        )
    )


def schedule_conversation_tool_call(batch_ctx: Any, entry: dict[str, Any], raw_parsed: Any) -> None:
    """Schedule cross-conversation collaboration tools (``spawn``, ``configure``, ``cancel``, ``terminate``, ``observe``, ``ask``, ``delegate``, ``send``)."""
    driver = batch_ctx.driver
    host = driver.host
    cid = driver.cid

    if entry["name"] == "conversation_observe":
        try:
            obs_args = parse_observe_arguments(raw_parsed)
        except ServiceError as exc:
            rc, err_rec = collaboration_error_receipt_and_record(
                exc,
                caller_can_spawn=batch_ctx.caller_can_spawn,
                tool_name="conversation_observe",
            )
            batch_ctx.fail_immediately_bounded(entry, rc, err_rec)
            return
        if not obs_args.get("wait"):
            batch_ctx.non_ack_refs.add(entry["callRef"])
            fut: asyncio.Future[None] = batch_ctx.loop.create_future()
            batch_ctx.all_call_futures.append(fut)

            async def _start_obs_now(
                call_cancel: asyncio.Event,
                _e: dict[str, Any] = entry,
                _oa: dict[str, Any] = obs_args,
                _fut: asyncio.Future[None] = fut,
            ) -> None:
                try:
                    if call_cancel.is_set() or batch_ctx.batch_abort.is_set():
                        if not driver._cancel_event.is_set():
                            await batch_ctx.commit_call_terminal(
                                _e,
                                status="not-executed",
                                content=error_content("cancelled", "Cancelled before execution."),
                                is_error=True,
                                error={"code": "cancelled"},
                                prepared=_oa,
                                dispatch_started=False,
                            )
                        return
                    res = await run_conversation_observe(
                        _oa,
                        caller_id=cid,
                        cancel_event=call_cancel,
                        resolve_target_ids=lambda req: host.resolve_observe_targets(cid, req),
                        snapshot_item=lambda i: host.snapshot_observe_item(i, caller_id=cid),
                        has_queued_inbox=lambda i: any(
                            m.get("wake", "always") != "never"
                            for m in load_queued_inbox(host._journal.records, i)
                        ),
                        has_interruptive_boundary=driver.has_interruptive_boundary,
                        subscribe_events=host.subscribe_state_events,
                    )
                    if not driver._cancel_event.is_set():
                        await batch_ctx.commit_call_terminal(
                            _e,
                            status="succeeded",
                            content=json.dumps(res, ensure_ascii=False, separators=(",", ":")),
                            is_error=False,
                            evidence={"value": res},
                            prepared=_oa,
                            dispatch_started=True,
                            observe_result=res,
                        )
                except asyncio.CancelledError:
                    if not driver._cancel_event.is_set():
                        await batch_ctx.commit_call_terminal(
                            _e,
                            status="failed",
                            content=error_content("cancelled", "conversation_observe cancelled."),
                            is_error=True,
                            error={"code": "cancelled"},
                            prepared=_oa,
                            dispatch_started=True,
                        )
                except Exception as exc:
                    if not driver._cancel_event.is_set():
                        rc, err_rec = collaboration_error_receipt_and_record(
                            exc,
                            caller_can_spawn=batch_ctx.caller_can_spawn,
                            tool_name="conversation_observe",
                        )
                        await batch_ctx.commit_call_terminal(
                            _e,
                            status="failed",
                            content=rc,
                            is_error=True,
                            error=err_rec,
                            prepared=_oa,
                            dispatch_started=True,
                        )
                finally:
                    batch_ctx.non_ack_refs.discard(_e["callRef"])
                    if not _fut.done():
                        _fut.set_result(None)

            batch_ctx.scheduled_batch.append(
                ScheduledCall(
                    call_ref=entry["callRef"],
                    mode="control",
                    start=_start_obs_now,
                    cancel_queued=batch_ctx.make_cancel_queued(entry, obs_args, fut),
                )
            )
            return

        try:
            target_ids = host.resolve_observe_targets(cid, obs_args.get("conversationIds"))
            for tid in target_ids:
                if host.snapshot_observe_item(tid) is None:
                    raise ServiceError("conversation-not-found", 404, {"conversationId": tid})
        except ServiceError as exc:
            rc, err_rec = collaboration_error_receipt_and_record(
                exc,
                caller_can_spawn=batch_ctx.caller_can_spawn,
                tool_name="conversation_observe",
            )
            batch_ctx.fail_immediately_bounded(entry, rc, err_rec)
            return

        pre_release: Callable[[], None] | None = None
        try:
            if target_ids:
                pre_release = host.wait_graph.try_acquire_wait_edge(cid, target_ids)
        except ServiceError as exc:
            rc, err_rec = collaboration_error_receipt_and_record(
                exc,
                caller_can_spawn=batch_ctx.caller_can_spawn,
                tool_name="conversation_observe",
            )
            batch_ctx.fail_immediately_bounded(entry, rc, err_rec)
            return

        batch_ctx.non_ack_refs.add(entry["callRef"])
        fut = batch_ctx.loop.create_future()
        batch_ctx.all_call_futures.append(fut)

        async def _start_obs_wait(
            call_cancel: asyncio.Event,
            _e: dict[str, Any] = entry,
            _oa: dict[str, Any] = obs_args,
            _tids: list[str] = target_ids,
            _rel: Callable[[], None] | None = pre_release,
            _fut: asyncio.Future[None] = fut,
        ) -> None:
            rel_wait = batch_ctx.scheduling_turn.begin_wait()
            exit_susp = driver._enter_suspend_phase()
            unsub_b = driver.on_boundary(lambda: host.notify_state_change())
            try:
                if call_cancel.is_set() or batch_ctx.batch_abort.is_set():
                    if _rel is not None:
                        _rel()
                    if not driver._cancel_event.is_set():
                        await batch_ctx.commit_call_terminal(
                            _e,
                            status="not-executed",
                            content=error_content("cancelled", "Cancelled before execution."),
                            is_error=True,
                            error={"code": "cancelled"},
                            prepared=_oa,
                            dispatch_started=False,
                        )
                    return
                res = await run_conversation_observe(
                    _oa,
                    caller_id=cid,
                    cancel_event=call_cancel,
                    resolve_target_ids=lambda _r: _tids,
                    snapshot_item=lambda i: host.snapshot_observe_item(i, caller_id=cid),
                    has_queued_inbox=lambda i: any(
                        m.get("wake", "always") != "never"
                        for m in load_queued_inbox(host._journal.records, i)
                    ),
                    has_interruptive_boundary=driver.has_interruptive_boundary,
                    subscribe_events=host.subscribe_state_events,
                    has_unseen_settled_delegation=lambda tids: any(
                        d.get("targetConversationId") in set(tids)
                        for d in load_unseen_settled_delegations_for_turn(
                            host._journal.records, cid, batch_ctx.turn_id
                        )
                    ),
                    pre_acquired_release=_rel,
                )
                if not driver._cancel_event.is_set():
                    await batch_ctx.commit_call_terminal(
                        _e,
                        status="succeeded",
                        content=json.dumps(res, ensure_ascii=False, separators=(",", ":")),
                        is_error=False,
                        evidence={"value": res},
                        prepared=_oa,
                        dispatch_started=True,
                        observe_result=res,
                    )
            except asyncio.CancelledError:
                if _rel is not None:
                    _rel()
                if not driver._cancel_event.is_set():
                    await batch_ctx.commit_call_terminal(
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
                if not driver._cancel_event.is_set():
                    rc, err_rec = collaboration_error_receipt_and_record(
                        exc,
                        caller_can_spawn=batch_ctx.caller_can_spawn,
                        tool_name="conversation_observe",
                    )
                    await batch_ctx.commit_call_terminal(
                        _e,
                        status="failed",
                        content=rc,
                        is_error=True,
                        error=err_rec,
                        prepared=_oa,
                        dispatch_started=True,
                    )
            finally:
                batch_ctx.non_ack_refs.discard(_e["callRef"])
                unsub_b()
                exit_susp()
                rel_wait()
                if not _fut.done():
                    _fut.set_result(None)

        batch_ctx.scheduled_batch.append(
            ScheduledCall(
                call_ref=entry["callRef"],
                mode="suspend",
                start=_start_obs_wait,
                cancel_queued=batch_ctx.make_cancel_queued(entry, obs_args, fut, cleanup=pre_release),
            )
        )
        return

    is_ask = entry["name"] == "conversation_ask"
    pre_ask_rel: Callable[[], None] | None = None
    parsed_ask: dict[str, Any] | None = None
    if is_ask:
        try:
            parsed_ask = parse_ask_arguments(raw_parsed)
        except ServiceError as exc:
            rc, err_rec = collaboration_error_receipt_and_record(
                exc,
                caller_can_spawn=batch_ctx.caller_can_spawn,
                tool_name="conversation_ask",
            )
            batch_ctx.fail_immediately_bounded(entry, rc, err_rec)
            return
        if parsed_ask["targetId"] == cid:
            rc, err_rec = collaboration_error_receipt_and_record(
                ServiceError("self-target-forbidden", 400, {"conversationId": cid}),
                caller_can_spawn=batch_ctx.caller_can_spawn,
                tool_name="conversation_ask",
            )
            batch_ctx.fail_immediately_bounded(entry, rc, err_rec)
            return
        try:
            pre_ask_rel = host.wait_graph.try_acquire_wait_edge(
                cid, [parsed_ask["targetId"]], include_delegations=False
            )
        except ServiceError as exc:
            rc, err_rec = collaboration_error_receipt_and_record(
                exc,
                caller_can_spawn=batch_ctx.caller_can_spawn,
                tool_name="conversation_ask",
            )
            batch_ctx.fail_immediately_bounded(entry, rc, err_rec)
            return
    if not is_ask:
        batch_ctx.non_ack_refs.add(entry["callRef"])
    fut = batch_ctx.loop.create_future()
    batch_ctx.all_call_futures.append(fut)

    async def _start_conv_tool(
        call_cancel: asyncio.Event,
        _e: dict[str, Any] = entry,
        _rp: Any = raw_parsed,
        _pask: dict[str, Any] | None = parsed_ask,
        _ask_rel: Callable[[], None] | None = pre_ask_rel,
        _fut: asyncio.Future[None] = fut,
    ) -> None:
        try:
            if call_cancel.is_set() or batch_ctx.batch_abort.is_set():
                if not driver._cancel_event.is_set():
                    await batch_ctx.commit_call_terminal(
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
                    spawn_child=lambda a: host.spawn_child(
                        cid, batch_ctx.turn_id, _e["callRef"], a, call_cancel=call_cancel
                    ),
                )
            elif _e["name"] == "conversation_configure":
                parsed = parse_configure_arguments(_rp)
                val = await run_conversation_configure(
                    parsed,
                    configure_target=lambda a: host.configure_descendant(cid, a),
                )
            elif _e["name"] == "conversation_delegate":
                parsed = parse_delegate_arguments(_rp)
                val = await host.run_with_commit_lock(
                    lambda: run_conversation_delegate_locked(
                        parsed,
                        session=host,
                        caller_id=cid,
                        caller_turn_id=batch_ctx.turn_id,
                        call_ref=_e["callRef"],
                    )
                )
                host.notify_state_change()
            elif _e["name"] == "conversation_send":
                parsed = parse_send_arguments(_rp)
                val = await host.run_with_commit_lock(
                    lambda: run_conversation_send_locked(
                        parsed,
                        caller_id=cid,
                        call_ref=_e["callRef"],
                        records=host._journal.records,
                        get_conversation=host.get_conversation,
                        commit_changes=host.commit_changes,
                        wake_target=host.wake_peer,
                        is_target_closing=host.is_closing,
                    )
                )
                host.notify_state_change()
            elif _e["name"] == "conversation_cancel":
                parsed = parse_cancel_arguments(_rp)
                val = await run_conversation_cancel(
                    parsed,
                    caller_id=cid,
                    cancel_subtree=host.cancel_subtree,
                )
            elif _e["name"] == "conversation_terminate":
                parsed = parse_terminate_arguments(_rp)
                val = await run_conversation_terminate(
                    parsed,
                    caller_id=cid,
                    terminate_subtree=host.terminate_subtree,
                )
            else:
                assert _pask is not None
                val = await run_conversation_ask(
                    _pask,
                    caller_id=cid,
                    get_conversation=host.get_conversation,
                    run_peer_sideband=host.run_peer_sideband,
                )
            if not driver._cancel_event.is_set():
                await batch_ctx.commit_call_terminal(
                    _e,
                    status="succeeded",
                    content=json.dumps(val, ensure_ascii=False, separators=(",", ":")),
                    is_error=False,
                    evidence={"value": val},
                    prepared=_rp,
                    dispatch_started=True,
                )
        except asyncio.CancelledError:
            if not driver._cancel_event.is_set():
                await batch_ctx.commit_call_terminal(
                    _e,
                    status="failed",
                    content=error_content("cancelled", f"{_e['name']} cancelled."),
                    is_error=True,
                    error={"code": "cancelled"},
                    prepared=_rp,
                    dispatch_started=True,
                )
        except Exception as exc:
            if not driver._cancel_event.is_set():
                rc, err_rec = collaboration_error_receipt_and_record(
                    exc,
                    caller_can_spawn=batch_ctx.caller_can_spawn,
                    tool_name=_e["name"],
                )
                await batch_ctx.commit_call_terminal(
                    _e,
                    status="failed",
                    content=rc,
                    is_error=True,
                    error=err_rec,
                    prepared=_rp,
                    dispatch_started=True,
                )
        finally:
            batch_ctx.non_ack_refs.discard(_e["callRef"])
            if _ask_rel is not None:
                _ask_rel()
            if not _fut.done():
                _fut.set_result(None)

    batch_ctx.scheduled_batch.append(
        ScheduledCall(
            call_ref=entry["callRef"],
            mode="parallel" if is_ask else "control",
            start=_start_conv_tool,
            cancel_queued=batch_ctx.make_cancel_queued(entry, raw_parsed, fut, cleanup=pre_ask_rel),
        )
    )


def schedule_builtin_call(batch_ctx: Any, entry: dict[str, Any], tdef: Any, raw_parsed: Any) -> None:
    """Schedule built-in tools (``read_artifact``, ``recall``, ``search_tools``, skills, ``background_task``, ``task_board``)."""
    driver = batch_ctx.driver
    is_bg_wait = (
        tdef.system == "background-task"
        and isinstance(raw_parsed, dict)
        and raw_parsed.get("action") == "wait"
    )
    is_serial_builtin = tdef.system in ("read-artifact", "recall")
    batch_ctx.non_ack_refs.add(entry["callRef"])
    fut: asyncio.Future[None] = batch_ctx.loop.create_future()
    batch_ctx.all_call_futures.append(fut)

    async def _start_builtin(
        call_cancel: asyncio.Event,
        _e: dict[str, Any] = entry,
        _sys: str = tdef.system,
        _rp: Any = raw_parsed,
        _is_bw: bool = is_bg_wait,
        _fut: asyncio.Future[None] = fut,
    ) -> None:
        rel_w = batch_ctx.scheduling_turn.begin_wait() if _is_bw else None
        exit_s = driver._enter_suspend_phase() if _is_bw else None
        try:
            if call_cancel.is_set() or batch_ctx.batch_abort.is_set():
                if not driver._cancel_event.is_set():
                    await batch_ctx.commit_call_terminal(
                        _e,
                        status="not-executed",
                        content=error_content("cancelled", "Cancelled before execution."),
                        is_error=True,
                        error={"code": "cancelled"},
                        prepared=_rp,
                        dispatch_started=False,
                    )
                return
            out_content, out_ev, out_disc, out_cont = await execute_builtin_tool(
                driver,
                _sys,
                _rp,
                batch_ctx.profile,
                call_ref=_e["callRef"],
                pinned_core=batch_ctx.pinned_core,
                effective_output_limit=batch_ctx.effective_output_limit,
                batch_size=batch_ctx.batch_size,
            )
            if not driver._cancel_event.is_set():
                await batch_ctx.commit_call_terminal(
                    _e,
                    status="succeeded",
                    content=out_content,
                    is_error=False,
                    evidence=out_ev,
                    continuation=out_cont,
                    discovery=out_disc,
                    prepared=_rp,
                    dispatch_started=True,
                )
        except asyncio.CancelledError:
            if not driver._cancel_event.is_set():
                await batch_ctx.commit_call_terminal(
                    _e,
                    status="failed",
                    content=error_content("cancelled", f"{_e['name']} cancelled."),
                    is_error=True,
                    error={"code": "cancelled"},
                    prepared=_rp,
                    dispatch_started=True,
                )
        except Exception as exc:
            if not driver._cancel_event.is_set():
                code = exc.code if isinstance(exc, ServiceError) else "tool-error"
                await batch_ctx.commit_call_terminal(
                    _e,
                    status="failed",
                    content=error_content(code, str(exc)),
                    is_error=True,
                    error={"code": code, "message": str(exc)},
                    prepared=_rp,
                    dispatch_started=True,
                )
        finally:
            batch_ctx.non_ack_refs.discard(_e["callRef"])
            if exit_s is not None:
                exit_s()
            if rel_w is not None:
                rel_w()
            if not _fut.done():
                _fut.set_result(None)

    batch_ctx.scheduled_batch.append(
        ScheduledCall(
            call_ref=entry["callRef"],
            mode="suspend" if is_bg_wait else ("serial" if is_serial_builtin else "control"),
            start=_start_builtin,
            cancel_queued=batch_ctx.make_cancel_queued(entry, raw_parsed, fut),
        )
    )


async def execute_builtin_tool(
    driver: Any,
    system_role: str,
    raw_parsed: Any,
    profile: Any,
    *,
    call_ref: str = "",
    pinned_core: HostSurfaceSnapshot | None = None,
    effective_output_limit: int = DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES,
    batch_size: int = 1,
) -> tuple[str, dict[str, Any], dict[str, Any] | None, dict[str, Any] | None]:
    host = driver.host
    cid = driver.cid

    if system_role == "read-artifact":
        if not isinstance(raw_parsed, dict):
            raise ServiceError("invalid-arguments", 400)
        extra = set(raw_parsed) - {"artifactRef", "offset", "limit"}
        if extra:
            raise ServiceError("invalid-arguments", 400, {"unknownFields": sorted(extra)})
        artifact_ref = raw_parsed.get("artifactRef")
        if not isinstance(artifact_ref, str) or not artifact_ref:
            raise ServiceError("invalid-arguments", 400, {"field": "artifactRef"})
        offset = raw_parsed["offset"] if "offset" in raw_parsed else 0
        if type(offset) is not int or offset < 0:
            raise ServiceError("invalid-arguments", 400, {"field": "offset"})
        if "limit" in raw_parsed:
            limit: int | None = raw_parsed["limit"]
            if type(limit) is not int or limit < 1:
                raise ServiceError("invalid-arguments", 400, {"field": "limit"})
        else:
            limit = None
        page, encoded = read_artifact_page(
            records=host._journal.records,
            artifacts_dir=host.artifacts_dir,
            caller_cid=cid,
            artifact_ref=artifact_ref,
            offset=offset,
            limit=limit,
            max_limit=effective_output_limit,
        )
        # Terminal self-capping bypass: inline <= effective_output_limit serialized JSON bytes,
        # NEVER re-truncated, NO secondary artifact file, NO continuation!
        return encoded, {"value": page}, None, None

    if system_role == "recall":
        parsed = parse_recall_arguments(raw_parsed)
        res = await run_recall_context(parsed, host=host, conversation_id=cid)
        receipt, ev, cont = format_recall_receipt(
            res,
            artifacts_dir=host.artifacts_dir,
            session_id=host.session_id,
            call_ref=call_ref,
            effective_output_limit=effective_output_limit,
        )
        return receipt, ev, None, cont

    if system_role == "search-tools":
        if not isinstance(raw_parsed, dict) or not isinstance(raw_parsed.get("query"), str):
            raise ServiceError("invalid-arguments")
        query = raw_parsed["query"].strip().lower()
        tokens = [t for t in query.split() if t]
        limit = int(raw_parsed.get("limit", 10))
        conv = host.get_conversation(cid)
        eff_surface = (
            compose_turn_surface(pinned_core, host._surface)
            if pinned_core is not None
            else host._surface
        )
        matches: list[dict[str, Any]] = []
        admitted_names: list[str] = []
        if conv is not None:
            resolved = resolve_conversation_tool_states(
                surface=eff_surface,
                profile=profile,
                conv_record=conv,
                memory_overrides=host._memory_overrides,
                session_overrides=load_session_overrides(host._journal.records),
                journal=host._journal,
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
        return (
            json.dumps(res, ensure_ascii=False, separators=(",", ":")),
            {"value": res},
            {"admitted": admitted_names},
            None,
        )

    if system_role == "skill-search":
        if not isinstance(raw_parsed, dict):
            raise ServiceError("invalid-arguments", 400)
        extra = set(raw_parsed) - {"query", "prefix", "limit"}
        if extra:
            raise ServiceError("invalid-arguments", 400, {"unknownFields": sorted(extra)})
        query_val = raw_parsed.get("query")
        prefix_val = raw_parsed.get("prefix") if "prefix" in raw_parsed else None
        limit_val = raw_parsed["limit"] if "limit" in raw_parsed else DEFAULT_SEARCH_SKILLS_LIMIT
        conv = host.get_conversation(cid)
        loaded_skills = list((conv or {}).get("activeBinding", {}).get("loadedSkills") or ())
        eff_surface = pinned_core if pinned_core is not None else host._surface
        res = search_surface_skills(
            profile=profile,
            loaded_skill_ids=loaded_skills,
            surface=eff_surface,
            query=query_val,
            prefix=prefix_val,
            limit=limit_val,
        )
        return json.dumps(res, ensure_ascii=False, separators=(",", ":")), {"value": res}, None, None

    if system_role == "skill-load":
        if not isinstance(raw_parsed, dict):
            raise ServiceError("invalid-arguments", 400)
        extra = set(raw_parsed) - {"id"}
        if extra or "id" not in raw_parsed:
            raise ServiceError("invalid-arguments", 400)
        sid = raw_parsed.get("id")
        if not is_valid_skill_id(sid):
            raise ServiceError("invalid-arguments", 400, {"field": "id"})
        assert isinstance(sid, str)

        eff_surface = pinned_core if pinned_core is not None else host._surface
        allowed_ids = set(resolve_profile_allowed_skill_ids(profile, eff_surface.skills))
        if sid not in allowed_ids or sid not in eff_surface.skills:
            raise ServiceError("skill-not-found", 404, {"skillId": sid})

        sdef = eff_surface.skills[sid]
        body = sdef.body
        skill_name = sdef.name if sdef.name is not None else sid.rsplit("/", 1)[-1]
        skill_desc = sdef.description
        compatibility = sdef.compatibility
        res_paths = [r.path for r in sdef.resources] if sdef.resources else []

        # KV-Cache-Safe tail tool receipt: NEVER mutates activeBinding["loadedSkills"] or System Prompt Layer 3!
        receipt_obj: dict[str, Any] = {
            "id": sid,
            "name": skill_name,
            "description": skill_desc,
        }
        if compatibility:
            receipt_obj["compatibility"] = compatibility
        if res_paths:
            receipt_obj["resources"] = res_paths
        receipt_obj["content"] = body

        skill_inline_limit = min(
            max(SKILL_INLINE_RECEIPT_BYTES, effective_output_limit),
            max(
                MIN_BATCH_PER_CALL_OUTPUT_BYTES,
                BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES // max(1, batch_size),
            ),
        )
        encoded = json.dumps(receipt_obj, ensure_ascii=False, separators=(",", ":"))
        if serialized_inner_json_bytes(encoded) <= skill_inline_limit:
            ev = store_evidence(receipt_obj, host.artifacts_dir)
            return encoded, ev, None, None

        # Overflow (> skill_inline_limit): persist raw UTF-8 body via address_display as p1. artifact + <= effective_output_limit preview JSON!
        continuation, body_bytes = address_display(
            body,
            host.artifacts_dir,
            session_id=host.session_id,
            call_ref=call_ref,
            kind="projection",
        )
        preview_obj, preview_encoded = build_skill_overflow_preview(
            skill_id=sid,
            name=skill_name,
            description=skill_desc,
            compatibility=compatibility,
            resources=res_paths or None,
            body_bytes=body_bytes,
            artifact_ref=continuation["p1"],
            max_json_bytes=effective_output_limit,
        )
        return preview_encoded, {"value": preview_obj}, None, continuation

    if system_role == "background-task":
        out_str = await execute_background_task_tool(host.background_tasks, cid, raw_parsed)
        return out_str, {"value": json.loads(out_str)}, None, None

    if system_role == "task-board":
        tb_content, tb_ev, tb_disc = await execute_task_board_tool(
            host=host,
            conversation_id=cid,
            profile=profile,
            raw_parsed=raw_parsed,
            current_step=driver.quota_tracker.steps,
        )
        return tb_content, tb_ev, tb_disc, None

    raise ServiceError("unknown-tool", 400)
