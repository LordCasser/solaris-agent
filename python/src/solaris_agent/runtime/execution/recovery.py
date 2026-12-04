"""Two-phase explicit crash recovery convergence (SIGKILL) and Point 3 recovered HITL resumption."""

import asyncio
import inspect
import json
from typing import Any, Callable

from ...definitions.profile import resolve_tool_output_limit
from ...errors import ServiceError
from ...records.attempt import attempt_change
from ...records.conversation import (
    CONVERSATION_PREFIX,
    conversation_change,
    inbox_change,
    load_conversation_messages,
    load_conversation_turns,
    load_pending_directives,
    load_session_overrides,
    maybe_reset_foreground_on_close,
    message_change,
    message_key,
    pending_directive_change,
    turn_change,
    turn_key,
)
from ...records.interaction import interaction_change, load_interactions
from ...surface.tool_pool import recheck_domain_tool_dispatch
from ...util.ids import new_ref
from ...util.json_copy import clone
from ...util.time import expired, now
from ..collaboration.inbox import load_queued_inbox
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
from ..tools.records import call_change, error_content
from .boundary import CallbackContext, conv_meta_pair
from .quotas import ToolWatchdog


async def await_interaction_or_abort(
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


def pair_unpaired_calls_locked(host: Any, cid: str, turn_id: str, request_id: str) -> None:
    """Pair ALL unpaired assistant toolCalls in original declaration order using persisted CallRecords."""
    conv = host.get_conversation(cid)
    if (
        not isinstance(conv, dict)
        or conv.get("lifecycle") == "closed"
        or (hasattr(host, "is_closing") and host.is_closing(cid))
    ):
        return
    sec = getattr(host.journal, "secondary_meta", None)
    if sec is not None:
        unpaired_refs, assistant_indices = sec.find_unpaired_tool_refs(cid)
        if not unpaired_refs:
            return
        msgs = [
            m
            for idx in assistant_indices
            if isinstance((m := host.journal.records.get(message_key(cid, idx))), dict)
        ]
        paired_refs: set[str] = set()
    else:
        msgs = load_conversation_messages(host.journal.records, cid)
        paired_refs = {m.get("callRef") for m in msgs if m.get("role") == "tool" and m.get("callRef")}
        unpaired_refs = None
    call_mark_changes: list[dict[str, Any]] = []
    receipt_changes: list[dict[str, Any]] = []
    cursor = conv["messageCount"]
    stamp = now()
    for m in msgs:
        if m.get("role") == "assistant" and m.get("toolCalls"):
            for tc in m["toolCalls"]:
                cref = tc.get("callRef")
                if not cref or cref in paired_refs:
                    continue
                if unpaired_refs is not None and cref not in unpaired_refs:
                    continue
                call_obj = host.journal.records.get(f"call:{cref}")
                rc_parts: list[dict[str, Any]] | None = None
                if isinstance(call_obj, dict) and call_obj.get("status") != "running":
                    rc = call_obj.get("receiptContent") or error_content(
                        "interrupted-by-crash", "Recovered terminal call."
                    )
                    is_err = bool(
                        call_obj.get("receiptIsError", call_obj.get("status") in ("failed", "not-executed"))
                    )
                    if isinstance(call_obj.get("receiptParts"), list) and call_obj["receiptParts"]:
                        rc_parts = call_obj["receiptParts"]
                else:
                    rc = error_content("interrupted-by-crash", "Tool call interrupted by process crash.")
                    is_err = True
                if isinstance(call_obj, dict):
                    sched = call_obj.get("schedule")
                    if (
                        isinstance(sched, dict)
                        and sched.get("ack") in ("running", "queued")
                        and sched.get("delivered") is not True
                    ):
                        upd_call = clone(call_obj)
                        upd_call["schedule"].pop("content", None)
                        upd_call["schedule"].pop("parts", None)
                        upd_call["schedule"]["delivered"] = True
                        call_mark_changes.append(call_change(upd_call))
                paired_refs.add(cref)
                receipt_changes.append(
                    message_change(
                        cid,
                        {
                            "index": cursor,
                            "role": "tool",
                            "content": rc,
                            **({"parts": rc_parts} if rc_parts else {}),
                            "callRef": cref,
                            "callId": tc["id"],
                            "name": tc["name"],
                            "isError": is_err,
                            "turnId": m.get("turnId") or turn_id,
                            "requestId": m.get("requestId") or request_id,
                            "createdAt": stamp,
                        },
                    )
                )
                cursor += 1
    if receipt_changes:
        upd = clone(conv)
        upd["messageCount"] = cursor
        upd["updatedAt"] = stamp
        receipt_changes.append(conversation_change(upd))
        combined = [*call_mark_changes, *receipt_changes]
        row_bytes = (
            len(
                json.dumps(
                    {"version": 1, "seq": 0, "changes": combined},
                    ensure_ascii=False,
                    separators=(",", ":"),
                ).encode("utf-8")
            )
            + 1
        )
        if not call_mark_changes or row_bytes <= 768 * 1024:
            host.commit_changes(combined)
        else:
            chunk: list[dict[str, Any]] = []
            chunk_bytes = 64
            for ch in call_mark_changes:
                item_bytes = (
                    len(json.dumps(ch, ensure_ascii=False, separators=(",", ":")).encode("utf-8")) + 1
                )
                if chunk and chunk_bytes + item_bytes > 512 * 1024:
                    host.commit_changes(chunk)
                    chunk = []
                    chunk_bytes = 64
                chunk.append(ch)
                chunk_bytes += item_bytes
            if chunk:
                host.commit_changes(chunk)
            host.commit_changes(receipt_changes)


async def recover_session(host: Any) -> dict[str, Any]:
    """Explicit deterministic 2-phase recovery after cold open / SIGKILL."""
    host._ensure_open()
    expired_hitl_recs: list[dict[str, Any]] = []
    resume_launches: list[dict[str, Any]] = []
    idle_to_drain: list[str] = []

    def _commit() -> dict[str, Any]:
        stamp = now()
        changes: list[dict[str, Any]] = []
        live_running_cids = {cid for cid, d in host.drivers.items() if d.is_running}
        closing_cids = {
            cid
            for cid, cnt in getattr(host, "_closing_conversations", {}).items()
            if cnt > 0
        }
        skip_cids = live_running_cids | closing_cids

        pending_all = [
            rec
            for rec in load_interactions(host.journal.records, status="pending")
            if rec["conversationId"] not in skip_cids
        ]
        expired_ids: dict[str, dict[str, Any]] = {}
        unexpired_by_id: dict[str, dict[str, Any]] = {}
        unexpired_by_cid: dict[str, list[dict[str, Any]]] = {}

        for rec in pending_all:
            if expired(rec["expiresAt"]):
                exp_rec = {**rec, "status": "expired", "settledAt": stamp}
                changes.append(interaction_change(exp_rec))
                expired_ids[rec["interactionId"]] = exp_rec
                expired_hitl_recs.append(exp_rec)
            else:
                unexpired_by_id[rec["interactionId"]] = rec
                unexpired_by_cid.setdefault(rec["conversationId"], []).append(rec)

        updated_calls: dict[str, dict[str, Any]] = {}
        sec = getattr(host.journal, "secondary_meta", None)
        running_call_keys = (
            [f"call:{cref}" for cref in list(sec.active_running_calls)]
            if sec is not None
            else [k for k in host.journal.records if k.startswith("call:")]
        )
        for key in running_call_keys:
            val = host.journal.records.get(key)
            if not isinstance(val, dict):
                continue
            if val.get("conversationId") in skip_cids:
                continue
            if val.get("status") != "running":
                continue
            iid = val.get("interactionId")
            if iid and iid in unexpired_by_id:
                continue
            if iid and iid in expired_ids:
                exp_inter = expired_ids[iid]
                if exp_inter["kind"] == "tool_approval":
                    upd_call = {
                        **val,
                        "status": "failed",
                        "error": {"code": "approval-timed-out"},
                        "receiptContent": approval_timeout_receipt(),
                        "receiptIsError": True,
                        "finishedAt": stamp,
                    }
                else:
                    tb = exp_inter.get("timeoutBehavior", "return_timeout_notice")
                    rc = ask_user_fail_timeout_receipt() if tb == "fail_tool" else ask_user_timeout_receipt()
                    upd_call = {
                        **val,
                        "status": "failed" if rc["isError"] else "succeeded",
                        "receiptContent": rc["content"],
                        "receiptIsError": rc["isError"],
                        **(
                            {"error": {"code": "ask-user-timed-out"}}
                            if rc["isError"]
                            else {"evidence": {"value": rc["value"]}}
                        ),
                        "finishedAt": stamp,
                    }
            else:
                dispatched = bool(val.get("dispatchStarted", False))
                status = "failed" if dispatched else "not-executed"
                code = "interrupted-by-crash"
                upd_call = {
                    **val,
                    "status": status,
                    "error": {"code": code},
                    "receiptContent": error_content(code, "Tool call interrupted by process crash."),
                    "receiptIsError": True,
                    "finishedAt": stamp,
                }
            updated_calls[val["callRef"]] = upd_call
            changes.append(call_change(upd_call))

        # Settle any orphaned pending attempt:* records (any number >= 1) on non-live, non-closing conversations.
        if sec is not None:
            for att_key, att_meta in list(sec.attempts_latest.items()):
                if att_meta.get("status") != "pending":
                    continue
                if att_meta.get("conversationId") in skip_cids:
                    continue
                att_seq = sec.latest_non_null_seq.get(att_key)
                if att_seq is None:
                    att_seq = sec.latest_seq.get(att_key)
                full_att = (
                    host.journal.read_record_at_seq(att_key, att_seq)
                    if att_seq is not None and hasattr(host.journal, "read_record_at_seq")
                    else None
                )
                if not isinstance(full_att, dict):
                    full_att = host.journal.records.get(att_key)
                if (
                    isinstance(full_att, dict)
                    and full_att.get("status") == "pending"
                    and full_att.get("conversationId") not in skip_cids
                    and isinstance(full_att.get("requestRef"), str)
                    and type(full_att.get("number")) is int
                ):
                    changes.append(
                        attempt_change({
                            **full_att,
                            "status": "interrupted",
                            "error": {"code": "interrupted-by-crash"},
                            "finishedAt": stamp,
                        })
                    )
        else:
            for att_key in list(host.journal.records):
                if not att_key.startswith("attempt:"):
                    continue
                full_att = host.journal.records.get(att_key)
                if (
                    isinstance(full_att, dict)
                    and full_att.get("status") == "pending"
                    and full_att.get("conversationId") not in skip_cids
                    and isinstance(full_att.get("requestRef"), str)
                    and type(full_att.get("number")) is int
                ):
                    changes.append(
                        attempt_change({
                            **full_att,
                            "status": "interrupted",
                            "error": {"code": "interrupted-by-crash"},
                            "finishedAt": stamp,
                        })
                    )

        recovered_convs: list[str] = []
        ephemeral_closed_ids: set[str] = set()
        compatible = host.implementation_info()["compatible"]
        conv_keys = (
            list(sec.active_conversation_keys)
            if sec is not None
            else [k for k in host.journal.records if k.startswith(CONVERSATION_PREFIX)]
        )
        for key in conv_keys:
            val = host.journal.records.get(key)
            if not isinstance(val, dict):
                continue
            cid = val["conversationId"]
            if cid in skip_cids:
                continue
            live_pending = unexpired_by_cid.get(cid, [])
            live_call_refs = {p["callRef"] for p in live_pending}

            unpaired_assistant_msgs: list[dict[str, Any]] = []
            if sec is not None:
                unpaired_refs, assistant_indices = sec.find_unpaired_tool_refs(cid)
                has_unpaired = bool(unpaired_refs)
                has_live_unpaired = bool(unpaired_refs & live_call_refs)
                if has_unpaired and not (has_live_unpaired and live_pending):
                    unpaired_assistant_msgs = [
                        m
                        for idx in assistant_indices
                        if isinstance((m := host.journal.records.get(message_key(cid, idx))), dict)
                    ]
                paired_refs: set[str] = set()
            else:
                msgs = load_conversation_messages(host.journal.records, cid)
                paired_refs = {m.get("callRef") for m in msgs if m.get("role") == "tool" and m.get("callRef")}
                unpaired_refs = set()
                has_unpaired = False
                has_live_unpaired = False
                for m in msgs:
                    if m.get("role") == "assistant" and m.get("toolCalls"):
                        for tc in m["toolCalls"]:
                            cref = tc.get("callRef")
                            if cref and cref not in paired_refs:
                                has_unpaired = True
                                unpaired_refs.add(cref)
                                if cref in live_call_refs:
                                    has_live_unpaired = True
                unpaired_assistant_msgs = msgs

            running_tid = host.journal.active_running_turn_id(cid) if sec is not None else None
            if sec is not None:
                raw_rt = host.journal.records.get(turn_key(cid, running_tid)) if running_tid else None
                running_turn = raw_rt if isinstance(raw_rt, dict) and raw_rt.get("status") == "running" else None
            else:
                turns = load_conversation_turns(host.journal.records, cid)
                running_turn = next((t for t in reversed(turns) if t.get("status") == "running"), None)

            if has_live_unpaired and live_pending:
                if compatible:
                    t_id = running_turn["turnId"] if running_turn else live_pending[0]["turnId"]
                    r_id = running_turn["requestId"] if running_turn else new_ref()
                    if running_turn is None and not isinstance(host.journal.records.get(turn_key(cid, t_id)), dict):
                        changes.append(
                            turn_change({
                                "turnId": t_id,
                                "conversationId": cid,
                                "requestId": r_id,
                                "status": "running",
                                "createdAt": stamp,
                            })
                        )
                    pending_items = []
                    for inter in live_pending:
                        c_obj = host.journal.records.get(f"call:{inter['callRef']}")
                        if isinstance(c_obj, dict):
                            fut = host.interactions.attach_recovered_pending(inter)
                            pending_items.append({"call": clone(c_obj), "interaction": clone(inter), "settled": fut})
                    resume_launches.append({
                        "cid": cid,
                        "turn_id": t_id,
                        "request_id": r_id,
                        "pending_calls": pending_items,
                    })
                    recovered_convs.append(cid)
                    continue
                if val.get("lifecycle") != "paused" or val.get("pauseReason") != "implementation-drift":
                    upd = clone(val)
                    upd["lifecycle"] = "paused"
                    upd["pauseReason"] = "implementation-drift"
                    upd.pop("pauseNote", None)
                    upd["updatedAt"] = stamp
                    changes.append(conversation_change(upd))
                recovered_convs.append(cid)
                continue

            cursor = val["messageCount"]
            added_receipts = False
            if has_unpaired:
                for m in unpaired_assistant_msgs:
                    if m.get("role") == "assistant" and m.get("toolCalls"):
                        for tc in m["toolCalls"]:
                            cref = tc.get("callRef")
                            if not cref or cref in paired_refs or cref not in unpaired_refs:
                                continue
                            paired_refs.add(cref)
                            c_obj = updated_calls.get(cref) or host.journal.records.get(f"call:{cref}")
                            if isinstance(c_obj, dict):
                                c_sched = c_obj.get("schedule")
                                if (
                                    isinstance(c_sched, dict)
                                    and c_sched.get("ack") in ("running", "queued")
                                    and c_sched.get("delivered") is not True
                                ):
                                    if cref in updated_calls:
                                        next_sched = {
                                            k: v
                                            for k, v in c_sched.items()
                                            if k not in ("content", "parts")
                                        }
                                        next_sched["delivered"] = True
                                        updated_calls[cref]["schedule"] = next_sched
                                    else:
                                        upd_sched_call = clone(c_obj)
                                        upd_sched_call["schedule"].pop("content", None)
                                        upd_sched_call["schedule"].pop("parts", None)
                                        upd_sched_call["schedule"]["delivered"] = True
                                        updated_calls[cref] = upd_sched_call
                                        changes.append(call_change(upd_sched_call))
                            rc_parts: list[dict[str, Any]] | None = None
                            if isinstance(c_obj, dict) and isinstance(c_obj.get("receiptContent"), str):
                                rc = c_obj["receiptContent"]
                                is_err = bool(
                                    c_obj.get(
                                        "receiptIsError",
                                        c_obj.get("status") in ("failed", "not-executed"),
                                    )
                                )
                                if isinstance(c_obj.get("receiptParts"), list) and c_obj["receiptParts"]:
                                    rc_parts = c_obj["receiptParts"]
                            else:
                                rc = error_content("interrupted-by-crash", "Tool call interrupted by process crash.")
                                is_err = True
                            changes.append(
                                message_change(
                                    cid,
                                    {
                                        "index": cursor,
                                        "role": "tool",
                                        "content": rc,
                                        **({"parts": rc_parts} if rc_parts else {}),
                                        "callRef": cref,
                                        "callId": tc["id"],
                                        "name": tc["name"],
                                        "isError": is_err,
                                        "turnId": m.get("turnId") or (running_turn["turnId"] if running_turn else "recovered"),
                                        "requestId": m.get("requestId") or (running_turn.get("requestId") if running_turn else "recovered"),
                                        "createdAt": stamp,
                                    },
                                )
                            )
                            cursor += 1
                            added_receipts = True

            if val["lifecycle"] == "active":
                had_offline_expired = any(r["conversationId"] == cid for r in expired_hitl_recs)
                if had_offline_expired and running_turn is not None and host.implementation_info()["compatible"]:
                    if added_receipts:
                        upd = clone(val)
                        upd["messageCount"] = cursor
                        upd["updatedAt"] = stamp
                        changes.append(conversation_change(upd))
                    resume_launches.append({
                        "cid": cid,
                        "turn_id": running_turn["turnId"],
                        "request_id": running_turn["requestId"],
                        "pending_calls": None,
                    })
                    recovered_convs.append(cid)
                    continue

                if running_turn is not None:
                    changes.append(
                        turn_change({
                            **running_turn,
                            "status": "failed",
                            "code": "interrupted-by-crash",
                            "error": {"code": "interrupted-by-crash", "message": "Turn interrupted by crash."},
                            "finishedAt": stamp,
                        })
                    )
                upd = clone(val)
                upd["messageCount"] = cursor
                upd.pop("pauseReason", None)
                upd.pop("pauseNote", None)
                if upd.get("retention") == "ephemeral":
                    upd["lifecycle"] = "closed"
                    upd["closedAt"] = stamp
                    upd["stagedBackfills"] = []
                    for pd in load_pending_directives(host.journal.records, cid, only_queued=True):
                        changes.append(
                            pending_directive_change({**pd, "status": "cancelled", "cancelledAt": stamp})
                        )
                    for im in load_queued_inbox(host.journal.records, cid):
                        changes.append(
                            inbox_change(cid, {**im, "status": "cancelled", "cancelledAt": stamp})
                        )
                    ephemeral_closed_ids.add(cid)
                else:
                    upd["lifecycle"] = "idle"
                upd["updatedAt"] = stamp
                changes.append(conversation_change(upd))
                recovered_convs.append(cid)
                if upd["lifecycle"] == "idle":
                    idle_to_drain.append(cid)
            elif added_receipts:
                upd = clone(val)
                upd["messageCount"] = cursor
                upd["updatedAt"] = stamp
                changes.append(conversation_change(upd))
                recovered_convs.append(cid)

            if val["lifecycle"] == "idle" and cid not in idle_to_drain:
                has_queued_pd = bool(load_pending_directives(host.journal.records, cid, only_queued=True))
                has_wake_inbox = any(
                    m.get("wake") == "always"
                    for m in load_queued_inbox(host.journal.records, cid)
                ) and not any(
                    r.get("kind") == "ask_user"
                    for r in load_interactions(host.journal.records, conversation_id=cid, status="pending")
                )
                if has_queued_pd or has_wake_inbox:
                    idle_to_drain.append(cid)

        if ephemeral_closed_ids:
            fg_ch = maybe_reset_foreground_on_close(
                host.journal.records, ephemeral_closed_ids, stamp=stamp
            )
            if fg_ch is not None:
                changes.append(fg_ch)

        if changes:
            host.commit_with_timeline_point(changes, kind="conversation-turn")

        for item in resume_launches:
            host._driver_for(item["cid"]).start_turn(
                turn_id=item["turn_id"],
                request_id=item["request_id"],
                fresh_turn=False,
                recovered_pending_calls=item["pending_calls"],
            )

        return {
            "recoveredConversations": recovered_convs,
            "expiredInteractions": [r["interactionId"] for r in expired_hitl_recs],
            "resumedInteractions": [r["interactionId"] for r in unexpired_by_id.values()],
        }

    res = await host.run_with_commit_lock(_commit)
    if expired_hitl_recs:
        host.interactions.finalize_settled_records(expired_hitl_recs)
    if host.implementation_info()["compatible"]:
        for cid in idle_to_drain:
            await host._drain_one_follow_up(cid)
    host.notify_state_change()
    return res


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
        latest = host.records.get(f"call:{call_rec['callRef']}")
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
    providers_map = (
        driver._pinned_core.providers
        if getattr(driver, "_pinned_core", None) is not None
        else host.providers
    )
    recovered_context_tokens = resolve_conversation_context_tokens(providers_map, profile, conv)
    tail_msg = host.journal.get_last_conversation_message(cid)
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
                                    surface=host.surface,
                                    conv_record=live_c,
                                    memory_overrides=host._memory_overrides,
                                    session_overrides=load_session_overrides(host.records),
                                    tool_name=_call["name"],
                                    expected_fingerprint=_call.get("toolFingerprint"),
                                )
                                if live_def is None:
                                    assert bcode is not None
                                    msg = bmsg or f"Tool '{_call['name']}' blocked before dispatch."
                                    latest = host.records.get(f"call:{_call['callRef']}")
                                    upd = dict(latest) if isinstance(latest, dict) else dict(_call)
                                    upd["status"] = "not-executed"
                                    upd["dispatchStarted"] = False
                                    upd["error"] = {"code": bcode, "message": msg}
                                    upd["receiptContent"] = error_content(bcode, msg)
                                    upd["receiptIsError"] = True
                                    upd["finishedAt"] = now()
                                    host.commit_changes([call_change(upd)])
                                    return None, None
                                latest = host.records.get(f"call:{_call['callRef']}")
                                upd = dict(latest) if isinstance(latest, dict) else dict(_call)
                                upd["dispatchStarted"] = True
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
