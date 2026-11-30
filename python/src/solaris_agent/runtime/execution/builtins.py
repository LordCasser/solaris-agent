"""Built-in, HITL ask_user, submit_turn_output, and cross-conversation tool schedulers for tool batches."""

import asyncio
import json
from typing import Any, Callable

from ...definitions.profile import DEFAULT_ASK_TIMEOUT_MS
from ...definitions.tool import DEFAULT_TOOL_GROUP, DEFAULT_TOOL_KIND
from ...errors import ServiceError
from ...records.conversation import conversation_change, load_session_overrides
from ...surface.skills import load_skill_body, search_discoverable_skills
from ...surface.snapshot import HostSurfaceSnapshot, compose_turn_surface
from ...surface.tool_pool import resolve_conversation_tool_states
from ...util.json_copy import clone
from ...util.time import now
from ..collaboration.ask import parse_ask_arguments, run_conversation_ask
from ..collaboration.cancel import parse_cancel_arguments, run_conversation_cancel
from ..collaboration.inbox import load_queued_inbox
from ..collaboration.observe import parse_observe_arguments, run_conversation_observe
from ..collaboration.send import parse_send_arguments, run_conversation_send_locked
from ..collaboration.spawn import parse_spawn_arguments, run_conversation_spawn
from .recall import parse_recall_arguments, run_recall_context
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
from ..tools.evidence import read_artifact_slice
from ..tools.records import call_change, error_content
from ..tools.submit_turn_output import evaluate_turn_output
from .boundary import CallbackContext, conv_meta_pair
from .recovery import await_interaction_or_abort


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
                host.records, conversation_id=cid, turn_id=batch_ctx.turn_id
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

            inter_rec, settled_fut = await host.interactions.create_pending(
                conversation_id=cid,
                turn_id=batch_ctx.turn_id,
                call_ref=_e["callRef"],
                kind="ask_user",
                payload=payload_obj,
                timeout_ms=timeout_ms,
                timeout_behavior=timeout_behavior,
                build_extra_changes=lambda iid: [
                    call_change({
                        "callRef": _e["callRef"],
                        "callId": _e["callId"],
                        "conversationId": cid,
                        "name": _e["name"],
                        "rawArguments": _e["persistedRawArguments"],
                        "prepared": reference_prepared(_args, host.artifacts_dir),
                        "status": "running",
                        "dispatchStarted": True,
                        "interactionId": iid,
                        "turnId": batch_ctx.turn_id,
                        "requestId": batch_ctx.request_id,
                        **(
                            {"schedule": {"batchRef": batch_ctx.response_ref, "callId": _e["callId"]}}
                            if batch_ctx.scheduling_enabled
                            else {}
                        ),
                    })
                ],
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
    """Schedule cross-conversation collaboration tools (``observe``, ``spawn``, ``send``, ``cancel``, ``ask``)."""
    driver = batch_ctx.driver
    host = driver.host
    cid = driver.cid

    if entry["name"] == "conversation_observe":
        try:
            obs_args = parse_observe_arguments(raw_parsed)
        except ServiceError:
            batch_ctx.fail_immediately(entry, "invalid-arguments", "Invalid conversation_observe arguments.")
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
                    res = await run_conversation_observe(
                        _oa,
                        caller_id=cid,
                        cancel_event=call_cancel,
                        resolve_target_ids=lambda req: host.resolve_observe_targets(cid, req),
                        snapshot_item=lambda i: host.snapshot_observe_item(i, caller_id=cid),
                        has_queued_inbox=lambda i: any(
                            m.get("wake", "always") != "never"
                            for m in load_queued_inbox(host.records, i)
                        ),
                        has_interruptive_boundary=driver.has_interruptive_boundary,
                        subscribe_events=host.subscribe_state_events,
                    )
                    await batch_ctx.commit_call_terminal(
                        _e,
                        status="succeeded",
                        content=json.dumps(res, ensure_ascii=False, separators=(",", ":")),
                        is_error=False,
                        evidence={"value": res},
                        prepared=_oa,
                        dispatch_started=True,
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
                    code = exc.code if isinstance(exc, ServiceError) else "tool-error"
                    await batch_ctx.commit_call_terminal(
                        _e,
                        status="failed",
                        content=error_content(code, str(exc)),
                        is_error=True,
                        error={"code": code, "message": str(exc)},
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
            batch_ctx.fail_immediately(entry, exc.code, "Unknown target conversation for observe.")
            return

        pre_release: Callable[[], None] | None = None
        try:
            if target_ids:
                pre_release = host.wait_graph.try_acquire_wait_edge(cid, target_ids)
        except ServiceError as exc:
            batch_ctx.fail_immediately(entry, exc.code, "Cyclic cross-conversation wait detected (deadlock-detected).")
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
                res = await run_conversation_observe(
                    _oa,
                    caller_id=cid,
                    cancel_event=call_cancel,
                    resolve_target_ids=lambda _r: _tids,
                    snapshot_item=lambda i: host.snapshot_observe_item(i, caller_id=cid),
                    has_queued_inbox=lambda i: any(
                        m.get("wake", "always") != "never"
                        for m in load_queued_inbox(host.records, i)
                    ),
                    has_interruptive_boundary=driver.has_interruptive_boundary,
                    subscribe_events=host.subscribe_state_events,
                    pre_acquired_release=_rel,
                )
                await batch_ctx.commit_call_terminal(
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
                code = exc.code if isinstance(exc, ServiceError) else "tool-error"
                await batch_ctx.commit_call_terminal(
                    _e,
                    status="failed",
                    content=error_content(code, str(exc)),
                    is_error=True,
                    error={"code": code, "message": str(exc)},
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
        except ServiceError:
            batch_ctx.fail_immediately(entry, "invalid-arguments", "Invalid conversation_ask arguments.")
            return
        if parsed_ask["targetId"] == cid:
            batch_ctx.fail_immediately(entry, "self-target-forbidden", "A conversation cannot ask itself.")
            return
        try:
            pre_ask_rel = host.wait_graph.try_acquire_wait_edge(cid, [parsed_ask["targetId"]])
        except ServiceError as exc:
            batch_ctx.fail_immediately(entry, exc.code, "Cyclic cross-conversation ask/wait detected (deadlock-detected).")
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
            elif _e["name"] == "conversation_send":
                parsed = parse_send_arguments(_rp)
                val = await host.run_with_commit_lock(
                    lambda: run_conversation_send_locked(
                        parsed,
                        caller_id=cid,
                        call_ref=_e["callRef"],
                        records=host.records,
                        get_conversation=host.get_conversation,
                        commit_changes=host.commit_changes,
                        wake_target=host.wake_peer,
                    )
                )
                host.notify_state_change()
            elif _e["name"] == "conversation_cancel":
                parsed = parse_cancel_arguments(_rp)
                val = await run_conversation_cancel(
                    parsed,
                    caller_id=cid,
                    has_conversation=lambda i: host.get_conversation(i) is not None,
                    is_descendant=host.is_descendant,
                    cancel_subtree=host.cancel_subtree,
                )
            else:
                assert _pask is not None
                val = await run_conversation_ask(
                    _pask,
                    caller_id=cid,
                    get_conversation=host.get_conversation,
                    run_peer_sideband=host.run_peer_sideband,
                )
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
            out_content, out_ev, out_disc = await execute_builtin_tool(
                driver,
                _sys,
                _rp,
                batch_ctx.profile,
                pinned_core=batch_ctx.pinned_core,
            )
            await batch_ctx.commit_call_terminal(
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
    pinned_core: HostSurfaceSnapshot | None = None,
) -> tuple[str, dict[str, Any], dict[str, Any] | None]:
    host = driver.host
    cid = driver.cid

    if system_role == "read-artifact":
        if not isinstance(raw_parsed, dict) or not isinstance(raw_parsed.get("callRef"), str):
            raise ServiceError("invalid-arguments")
        offset = raw_parsed.get("offset", 0)
        limit = raw_parsed.get("limit", 8_000)
        if type(offset) is not int or offset < 0 or type(limit) is not int or limit < 1:
            raise ServiceError("invalid-arguments")
        res = read_artifact_slice(
            records=host.records,
            artifacts_dir=host.artifacts_dir,
            caller_cid=cid,
            call_ref=raw_parsed["callRef"],
            offset=offset,
            limit=limit,
        )
        return json.dumps(res, ensure_ascii=False, separators=(",", ":")), {"value": res}, None

    if system_role == "recall":
        parsed = parse_recall_arguments(raw_parsed)
        res = await run_recall_context(parsed, host=host, conversation_id=cid)
        return json.dumps(res, ensure_ascii=False, separators=(",", ":")), {"value": res}, None

    if system_role == "search-tools":
        if not isinstance(raw_parsed, dict) or not isinstance(raw_parsed.get("query"), str):
            raise ServiceError("invalid-arguments")
        query = raw_parsed["query"].strip().lower()
        tokens = [t for t in query.split() if t]
        limit = int(raw_parsed.get("limit", 10))
        conv = host.get_conversation(cid)
        eff_surface = (
            compose_turn_surface(pinned_core, host.surface)
            if pinned_core is not None
            else host.surface
        )
        matches: list[dict[str, Any]] = []
        admitted_names: list[str] = []
        if conv is not None:
            resolved = resolve_conversation_tool_states(
                surface=eff_surface,
                profile=profile,
                conv_record=conv,
                memory_overrides=host._memory_overrides,
                session_overrides=load_session_overrides(host.records),
                journal=host.journal,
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
        content = load_skill_body(profile, sid, host.skill_snapshot)
        if content is None:
            raise ServiceError("invalid-arguments", 404, {"skillId": sid})

        def _record_skill() -> None:
            live = host.get_conversation(cid)
            if live is None:
                return
            upd = clone(live)
            loaded = list(upd["activeBinding"].get("loadedSkills") or [])
            if sid not in loaded:
                loaded.append(sid)
                upd["activeBinding"]["loadedSkills"] = loaded
                upd["updatedAt"] = now()
                host.commit_changes([conversation_change(upd)])

        await host.run_with_commit_lock(_record_skill)
        res = {"skillId": sid, "loaded": True, "length": len(content)}
        return json.dumps(res, ensure_ascii=False, separators=(",", ":")), {"value": res}, None

    if system_role == "background-task":
        out_str = await execute_background_task_tool(host.background_tasks, cid, raw_parsed)
        return out_str, {"value": json.loads(out_str)}, None

    if system_role == "task-board":
        return await execute_task_board_tool(
            host=host,
            conversation_id=cid,
            profile=profile,
            raw_parsed=raw_parsed,
            current_step=driver.quota_tracker.steps,
        )

    raise ServiceError("unknown-tool", 400)
