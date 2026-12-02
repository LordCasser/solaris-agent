"""FrozenRequest assembly, compaction watermarks, model attempt streaming, and Commit 1 persistence."""

import asyncio
import json
from typing import Any, Callable

from ...definitions.provider import model_supports_image
from ...errors import ModelError, ServiceError
from ...llm.chat_completions import estimate_input_tokens
from ...records.attempt import attempt_change, request_change
from ...records.conversation import (
    conversation_change,
    load_active_window_messages,
    load_compaction_view,
    load_conversation_messages,
    load_session_overrides,
    message_change,
)
from ...surface.skills import load_active_skills
from ...surface.snapshot import HostSurfaceSnapshot, compose_turn_surface
from ...util.ids import new_ref
from ...util.json_copy import clone
from ...util.time import now
from ..context.messages import assemble_system_prompt, build_model_messages
from ..context.request import (
    append_layer7_notices,
    build_request_record,
    build_wire_payload,
    collect_layer7_notices,
)
from ..context.schedule_projection import build_scheduling_delivery_messages
from ..tools.arguments import is_oversized_raw_arguments, persist_raw_arguments
from ..tools.evidence import has_delivered_inbox_artifacts, has_own_persisted_artifacts
from ..tools.records import call_change
from ...llm.attempt import run_model_attempt
from ..context.tool_assembly import assemble_conversation_tools


def build_step_payload(
    driver: Any,
    *,
    conv: dict[str, Any],
    turn_id: str,
    pinned_core: HostSurfaceSnapshot,
    profile: Any,
    active_binding: dict[str, Any],
    model_key: str,
    model_entry: dict[str, Any],
    resolved_max_out: int,
    effort: str | None,
    scheduling_enabled: bool,
) -> tuple[dict[str, Any], int, dict[str, Any], list[dict[str, Any]]]:
    """Assemble FrozenRequest payload with pinnedCore + live dynamic toolGroups and Layer 7 notices."""
    host = driver.host
    cid = driver.cid
    live_conv = host.get_conversation(cid) or conv
    live_comp = load_compaction_view(host.records, cid)
    has_compacted_span = bool(
        isinstance(live_comp, dict)
        and any(e.get("kind") == "compact" for e in live_comp.get("entries") or ())
    )
    step_surface = compose_turn_surface(pinned_core, host.surface)
    step_assembled = assemble_conversation_tools(
        profile=profile,
        conv_record=live_conv,
        surface=step_surface,
        memory_overrides=host._memory_overrides,
        session_overrides=load_session_overrides(host.records),
        journal=host.journal,
        has_compaction_view=has_compacted_span,
        has_inbox_artifacts=has_delivered_inbox_artifacts(host.records, cid),
        has_own_persisted_artifacts=has_own_persisted_artifacts(host.records, cid),
        has_active_background_tasks=host.background_tasks.has_active_for_conversation(cid),
    )
    raw_msgs = load_active_window_messages(host.records, cid, live_comp)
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
        can_comm=step_assembled["flags"]["can_comm"],
        has_submit_output=step_assembled["flags"]["has_submit_output"],
        has_ask_user=step_assembled["flags"]["has_ask_user"],
        has_task_board=step_assembled["flags"]["has_task_board"],
        has_search_tools=step_assembled["flags"]["has_search_tools"],
        scheduling_limit=step_assembled["flags"]["scheduling_limit"],
    )
    sched_msgs = (
        build_scheduling_delivery_messages(
            records=host.records,
            conversation_id=cid,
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
        artifacts_dir=host.artifacts_dir,
        target_model_key=model_key,
    )
    l7_notices = collect_layer7_notices(
        records=host.records,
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
    )
    return step_payload, estimate_input_tokens(step_payload), step_assembled, l7_notices


async def apply_compaction_watermarks(
    driver: Any,
    *,
    profile: Any,
    budget: dict[str, int],
    payload: dict[str, Any],
    est_tokens: int,
    assembled: dict[str, Any],
    layer7_notices: list[dict[str, Any]],
    rebuild_payload: Callable[[], tuple[dict[str, Any], int, dict[str, Any], list[dict[str, Any]]]],
) -> tuple[str, dict[str, Any], int, dict[str, Any], list[dict[str, Any]]]:
    """Phase 2: trigger soft (0.75) background compaction or await blocking (0.95) compaction."""
    comp_cfg = (profile.context or {}).get("compaction")
    if not isinstance(comp_cfg, dict):
        return "proceed", payload, est_tokens, assembled, layer7_notices

    host = driver.host
    cid = driver.cid
    if est_tokens >= budget["blockingTriggerTokens"]:
        driver.phase = "BlockingCompact"
        was_already_running = host.compactor.is_running(cid)
        await host.compactor.run_blocking(
            host,
            cid,
            cancel_event=driver._cancel_event,
            interrupt_event=driver._interrupt_event,
        )
        if driver._cancel_event.is_set():
            return "return", payload, est_tokens, assembled, layer7_notices
        if driver._interrupt_event.is_set():
            return "continue", payload, est_tokens, assembled, layer7_notices
        payload, est_tokens, assembled, layer7_notices = rebuild_payload()
        if was_already_running and est_tokens >= budget["blockingTriggerTokens"]:
            await host.compactor.run_blocking(
                host,
                cid,
                cancel_event=driver._cancel_event,
                interrupt_event=driver._interrupt_event,
            )
            if driver._cancel_event.is_set():
                return "return", payload, est_tokens, assembled, layer7_notices
            if driver._interrupt_event.is_set():
                return "continue", payload, est_tokens, assembled, layer7_notices
            payload, est_tokens, assembled, layer7_notices = rebuild_payload()
    elif est_tokens >= budget["softTriggerTokens"]:
        host.compactor.trigger_background(host, cid)

    return "proceed", payload, est_tokens, assembled, layer7_notices


async def record_attempt_terminal(
    driver: Any,
    req_ref: str,
    turn_id: str,
    model_key: str,
    started_at: str,
    status: str,
    code: str,
    usage: dict[str, Any] | None = None,
    final_fields: list[str] | None = None,
) -> None:
    def _write() -> None:
        rec: dict[str, Any] = {
            "requestRef": req_ref,
            "number": 1,
            "status": status,
            "conversationId": driver.cid,
            "turnId": turn_id,
            "purpose": "turn",
            "model": model_key,
            "error": {"code": code},
            "createdAt": started_at,
            "finishedAt": now(),
        }
        if isinstance(usage, dict) and usage:
            rec["usage"] = usage
        if isinstance(final_fields, list) and final_fields:
            rec["finalFields"] = list(final_fields)
        driver.host.commit_accounting_changes([attempt_change(rec)])

    await driver.host.run_with_commit_lock(_write)


async def execute_sampling_step(
    driver: Any,
    *,
    turn_id: str,
    request_id: str,
    provider: dict[str, Any],
    model_key: str,
    model_entry: dict[str, Any],
    payload: dict[str, Any],
    budget: dict[str, int],
    assembled: dict[str, Any],
    layer7_notices: list[dict[str, Any]],
    limits: dict[str, int],
    scheduling_enabled: bool,
    fail_turn_fn: Callable[[str, str, str, str], Any],
) -> dict[str, Any]:
    """Phase 3: persist pending request/attempt, stream model attempt, check tool budget, and Commit 1."""
    host = driver.host
    cid = driver.cid

    driver.phase = "Sampling"
    driver.quota_tracker.steps += 1
    driver.quota_tracker.model_calls += 1

    req_ref = new_ref()
    started_at = now()
    cred_ref = provider["auth"]["credentialRef"]
    secret = await host.resolve_credential_value(cred_ref)
    frozen_tool_fingerprints = dict(assembled["tool_fingerprints"])
    frozen_announced_pool = clone(assembled["announced_tool_pool"])

    def _commit_req_pending() -> None:
        req_rec = build_request_record(
            request_ref=req_ref,
            purpose="turn",
            owner={
                "conversationId": cid,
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
            "conversationId": cid,
            "turnId": turn_id,
            "purpose": "turn",
            "model": model_key,
            "createdAt": started_at,
        }
        host.commit_accounting_changes([request_change(req_rec), attempt_change(att_rec)])

    await host.run_with_commit_lock(_commit_req_pending)

    stream_usage: dict[str, Any] = {}
    stream_final_fields: list[str] = []

    def _on_delta(ev: dict[str, Any]) -> None:
        etype = ev.get("type")
        if etype == "delta":
            host.emit_watch({
                "type": "delta",
                "conversationId": cid,
                "turnId": turn_id,
                "kind": ev.get("kind"),
                "text": ev.get("text", ""),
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
        provider=provider,
        model_entry=model_entry,
        payload=payload,
        secret=secret,
        stream_idle_timeout_ms=limits.get("streamIdleTimeoutMs"),
        on_event=_on_delta,
    )
    driver._active_model_task = asyncio.create_task(attempt_coro)
    try:
        outcome = await driver.quota_tracker.race_with_turn_duration(
            driver._active_model_task,
            lambda: host.get_conversation(cid)["activeBinding"].get(
                "turnDurationMs", limits.get("turnDurationMs")
            ) if host.get_conversation(cid) else None,
            driver._cancel_event,
        )
    except asyncio.CancelledError:
        await record_attempt_terminal(
            driver,
            req_ref,
            turn_id,
            model_key,
            started_at,
            "cancelled",
            "cancelled",
            usage=stream_usage or None,
            final_fields=stream_final_fields or None,
        )
        if driver._cancel_event.is_set():
            return {"action": "return"}
        if driver._interrupt_event.is_set():
            return {"action": "continue"}
        raise
    except ModelError as exc:
        await record_attempt_terminal(
            driver,
            req_ref,
            turn_id,
            model_key,
            started_at,
            "failed",
            exc.code,
            usage=stream_usage or None,
            final_fields=stream_final_fields or None,
        )
        await fail_turn_fn(turn_id, request_id, exc.code, str(exc))
        return {"action": "return"}
    finally:
        driver._active_model_task = None

    if driver._interrupt_event.is_set() and not driver._cancel_event.is_set():
        await record_attempt_terminal(
            driver,
            req_ref,
            turn_id,
            model_key,
            started_at,
            "interrupted",
            "interrupted",
            usage=outcome.get("usage"),
            final_fields=outcome.get("finalFields"),
        )
        return {"action": "continue"}

    raw_tool_calls = outcome["toolCalls"]
    batch_entries: list[dict[str, Any]] = []
    for tc in raw_tool_calls:
        cref = new_ref()
        raw_args = tc.get("arguments", "")
        if not isinstance(raw_args, str):
            raw_args = json.dumps(raw_args, ensure_ascii=False, separators=(",", ":"))
        oversized = is_oversized_raw_arguments(raw_args)
        persisted_raw = None if oversized else persist_raw_arguments(raw_args, host.artifacts_dir)
        batch_entries.append({
            "callRef": cref,
            "callId": tc["id"],
            "name": tc["name"],
            "rawArguments": raw_args,
            "persistedRawArguments": persisted_raw,
            "isOversized": oversized,
            "def": assembled["by_name"].get(tc["name"]),
            "toolFingerprint": frozen_tool_fingerprints.get(tc["name"]),
        })

    if batch_entries:
        try:
            driver.quota_tracker.check_tool_budget(limits, len(batch_entries))
        except ServiceError:
            def _commit_attempt_before_tool_limit() -> None:
                stamp = now()
                existing_req = host.records.get(f"request:{req_ref}")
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
                        "number": 1,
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

    def _commit_assistant_step() -> None:
        live_conv = host.get_conversation(cid)
        if live_conv is None:
            return
        stamp = now()
        existing_req = host.records.get(f"request:{req_ref}")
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
            message_change(cid, msg_rec),
            conversation_change(updated_conv),
        ]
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
                "turnId": turn_id,
                "requestId": request_id,
                "createdAt": stamp,
            }
            if scheduling_enabled:
                call_rec["schedule"] = {"batchRef": req_ref, "callId": e["callId"]}
            changes.append(call_change(call_rec))
        host.commit_changes(changes)

    await host.run_with_commit_lock(_commit_assistant_step)

    if batch_entries:
        return {"action": "batch", "response_ref": req_ref, "batch_entries": batch_entries}
    return {
        "action": "reply",
        "candidate": {
            "kind": "reply",
            "text": outcome["text"],
            "model": model_key,
            "responseRef": req_ref,
        },
    }
