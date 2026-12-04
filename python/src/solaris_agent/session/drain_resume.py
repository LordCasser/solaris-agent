"""FIFO idle follow-up drain, single-target foreground-default resume, and single-lock atomic resume_all."""

import asyncio
from typing import Any

from ..errors import ServiceError
from ..records.conversation import (
    CONVERSATION_PREFIX,
    build_cancelled_pending_directive_tombstone,
    conversation_change,
    load_conversation_messages,
    load_pending_directives,
    message_change,
    pending_directive_change,
    turn_change,
    turn_key,
)
from ..records.delegation import delegation_change
from ..records.interaction import interaction_change, load_interactions
from ..records.runtime_event import build_delegation_assigned_event, materialize_runtime_event
from ..runtime.collaboration.inbox import load_queued_inbox
from ..runtime.execution.boundary import apply_binding_behaviors
from ..runtime.execution.recovery import pair_unpaired_calls_locked
from ..runtime.interaction import (
    approval_timeout_receipt,
    ask_user_fail_timeout_receipt,
    ask_user_timeout_receipt,
)
from ..runtime.tools.records import call_change
from ..surface.binding_fallback import (
    DEFAULT_BINDING_FALLBACK,
    materialize_resolved_binding,
    raise_for_binding_fallback_failure,
    resolve_binding_with_fallback,
)
from ..util.ids import new_ref
from ..util.json_copy import clone
from ..util.time import expired, now
from .directive_validate import _collect_already_settled_hitl_items_locked


async def drain_one_follow_up(session: Any, cid: str) -> None:
    """Drain consecutive leading binding-only directives and at most one message/inbox turn on an idle conversation."""
    if session._closed or session.is_closing(cid):
        return
    if not session.implementation_info()["compatible"]:
        return
    did_commit = False

    def _commit() -> None:
        nonlocal did_commit
        if session._closed or session.is_closing(cid) or not session.implementation_info()["compatible"]:
            return
        conv = session.get_conversation(cid)
        if conv is None or conv["lifecycle"] != "idle":
            return
        drv = session._driver_for(cid)
        if drv.is_running:
            return

        queued = load_pending_directives(session._journal.records, cid, only_queued=True)
        stamp = now()
        orig_model = conv["activeBinding"].get("model")
        surf = session._surface
        profile = surf.profiles.get(conv["profileKey"])
        policy = getattr(session, "binding_fallback", DEFAULT_BINDING_FALLBACK)
        upd_conv = clone(conv)
        changes: list[dict[str, Any]] = []
        absorbed_count = 0
        absorbed_req_ids: set[str] = set()
        message_pd: dict[str, Any] | None = None
        fallback_reason: str | None = None

        def _resolve_drain_binding() -> None:
            nonlocal fallback_reason
            if profile is None:
                return
            res_b = resolve_binding_with_fallback(
                surface=surf,
                policy=policy,
                phase="execution",
                session_id=session.session_id,
                conversation_id=cid,
                profile_id=conv["profileKey"],
                current_binding=upd_conv["activeBinding"],
            )
            if not res_b["ok"]:
                raise_for_binding_fallback_failure(
                    res_b,
                    phase="execution",
                    session_id=session.session_id,
                    conversation_id=cid,
                    profile_id=conv["profileKey"],
                )
            next_b, changed, fb_r = materialize_resolved_binding(upd_conv["activeBinding"], res_b)
            if changed:
                upd_conv["activeBinding"] = next_b
            if fb_r is not None:
                fallback_reason = fb_r

        _resolve_drain_binding()

        def _prune_driver_queues() -> None:
            if absorbed_req_ids:
                drv._steer_queue[:] = [
                    it for it in drv._steer_queue if it.get("request_id") not in absorbed_req_ids
                ]
                drv._interrupt_queue[:] = [
                    it for it in drv._interrupt_queue if it.get("request_id") not in absorbed_req_ids
                ]
                if not drv._interrupt_queue:
                    drv._interrupt_event.clear()

        for pd in queued:
            is_del = pd.get("kind") == "delegation" or bool(pd.get("delegationRef"))
            if is_del:
                dref = pd.get("delegationRef")
                del_rec = (
                    session._journal.records.get(f"delegation:{dref}")
                    if isinstance(dref, str) and dref
                    else None
                )
                if not isinstance(del_rec, dict) or del_rec.get("status") != "queued":
                    # Stale delegation item whose delegation was already settled; drop cleanly.
                    changes.append(
                        pending_directive_change(
                            build_cancelled_pending_directive_tombstone(pd, cancelled_at=stamp)
                        )
                    )
                    absorbed_count += 1
                    continue
                message_pd = pd
                break
            behaviors = pd.get("behaviors") or []
            has_msg = bool(pd.get("hasMessage")) or any(
                isinstance(b, dict) and b.get("type") == "message" for b in behaviors
            )
            if not has_msg:
                if behaviors:
                    upd_conv["activeBinding"] = apply_binding_behaviors(
                        upd_conv["activeBinding"],
                        behaviors,
                        providers=surf.providers,
                        profile=profile,
                    )
                    _resolve_drain_binding()
                changes.append(pending_directive_change({**pd, "status": "absorbed", "absorbedAt": stamp}))
                pd_req_id = pd.get("requestId")
                if isinstance(pd_req_id, str) and pd_req_id:
                    absorbed_req_ids.add(pd_req_id)
                absorbed_count += 1
                continue
            message_pd = pd
            break

        if message_pd is not None:
            is_del = message_pd.get("kind") == "delegation" or bool(message_pd.get("delegationRef"))
            if is_del:
                dref = message_pd["delegationRef"]
                del_rec = session._journal.records.get(f"delegation:{dref}")
                assert isinstance(del_rec, dict)
                changes.append(pending_directive_change({**message_pd, "status": "absorbed", "absorbedAt": stamp}))
                cursor = upd_conv["messageCount"]
                turn_id = new_ref()
                turn_req_id = message_pd["requestId"]
                ev_spec = build_delegation_assigned_event(
                    delegation_ref=dref,
                    from_conversation_id=message_pd["fromConversationId"],
                    from_turn_id=message_pd.get("fromTurnId", ""),
                    prompt=message_pd["prompt"],
                    artifact_refs=message_pd.get("artifactRefs"),
                    created_at=stamp,
                )
                ev_msg = materialize_runtime_event(
                    ev_spec,
                    index=cursor,
                    turn_id=turn_id,
                    request_id=turn_req_id,
                )
                changes.append(message_change(cid, ev_msg))
                cursor += 1
                upd_del = clone(del_rec)
                upd_del["status"] = "running"
                upd_del["targetTurnId"] = turn_id
                changes.append(delegation_change(upd_del))

                upd_conv["messageCount"] = cursor
                upd_conv["lifecycle"] = "active"
                upd_conv["activeTurnId"] = turn_id
                upd_conv.pop("pauseReason", None)
                upd_conv.pop("pauseNote", None)
                upd_conv["updatedAt"] = stamp
                changes.append(
                    turn_change({
                        "turnId": turn_id,
                        "conversationId": cid,
                        "requestId": turn_req_id,
                        "delegationRef": dref,
                        "status": "running",
                        "createdAt": stamp,
                    })
                )
                changes.append(conversation_change(upd_conv))
                if upd_conv["activeBinding"].get("model") != orig_model:
                    b_ch = session.build_binding_reconciliation_change(changes, stamp=stamp)
                    if b_ch is not None:
                        changes.append(b_ch)
                fb_map = {cid: fallback_reason} if fallback_reason is not None else None
                session.commit_changes(changes, fallback_reasons=fb_map)
                _prune_driver_queues()
                drv.start_turn(turn_id=turn_id, request_id=turn_req_id, fresh_turn=True)
                did_commit = True
                return

            behaviors = message_pd.get("behaviors") or []
            upd_conv["activeBinding"] = apply_binding_behaviors(
                upd_conv["activeBinding"],
                behaviors,
                providers=surf.providers,
                profile=profile,
            )
            _resolve_drain_binding()
            changes.append(pending_directive_change({**message_pd, "status": "absorbed", "absorbedAt": stamp}))
            msg_req_id = message_pd.get("requestId")
            if isinstance(msg_req_id, str) and msg_req_id:
                absorbed_req_ids.add(msg_req_id)
            cursor = upd_conv["messageCount"]
            turn_id = new_ref()
            for b in behaviors:
                if isinstance(b, dict) and b.get("type") == "message":
                    changes.append(
                        message_change(
                            cid,
                            {
                                "index": cursor,
                                "role": "user",
                                "content": b["content"],
                                **({"parts": b["parts"]} if b.get("parts") else {}),
                                "turnId": turn_id,
                                "requestId": message_pd["requestId"],
                                "createdAt": stamp,
                            },
                        )
                    )
                    cursor += 1
            upd_conv["messageCount"] = cursor
            upd_conv["lifecycle"] = "active"
            upd_conv["activeTurnId"] = turn_id
            upd_conv.pop("pauseReason", None)
            upd_conv.pop("pauseNote", None)
            upd_conv["updatedAt"] = stamp
            changes.append(
                turn_change({
                    "turnId": turn_id,
                    "conversationId": cid,
                    "requestId": message_pd["requestId"],
                    "status": "running",
                    "createdAt": stamp,
                })
            )
            changes.append(conversation_change(upd_conv))
            if upd_conv["activeBinding"].get("model") != orig_model:
                b_ch = session.build_binding_reconciliation_change(changes, stamp=stamp)
                if b_ch is not None:
                    changes.append(b_ch)
            fb_map = {cid: fallback_reason} if fallback_reason is not None else None
            session.commit_changes(changes, fallback_reasons=fb_map)
            _prune_driver_queues()
            drv.start_turn(turn_id=turn_id, request_id=message_pd["requestId"], fresh_turn=True)
            did_commit = True
            return

        wake_inbox = [m for m in load_queued_inbox(session._journal.records, cid) if m.get("wake") == "always"]
        has_pending_ask_user = (
            any(
                r.get("kind") == "ask_user"
                for r in load_interactions(session._journal.records, conversation_id=cid, status="pending")
            )
            if wake_inbox
            else False
        )
        if wake_inbox and not has_pending_ask_user:
            turn_id = new_ref()
            turn_req_id = f"event_{wake_inbox[0]['messageId'][:12]}"
            upd_conv["lifecycle"] = "active"
            upd_conv["activeTurnId"] = turn_id
            upd_conv.pop("pauseReason", None)
            upd_conv.pop("pauseNote", None)
            upd_conv["updatedAt"] = stamp
            changes.append(
                turn_change({
                    "turnId": turn_id,
                    "conversationId": cid,
                    "requestId": turn_req_id,
                    "status": "running",
                    "createdAt": stamp,
                })
            )
            changes.append(conversation_change(upd_conv))
            if upd_conv["activeBinding"].get("model") != orig_model:
                b_ch = session.build_binding_reconciliation_change(changes, stamp=stamp)
                if b_ch is not None:
                    changes.append(b_ch)
            fb_map = {cid: fallback_reason} if fallback_reason is not None else None
            session.commit_changes(changes, fallback_reasons=fb_map)
            _prune_driver_queues()
            drv.start_turn(turn_id=turn_id, request_id=turn_req_id, fresh_turn=True)
            did_commit = True
            return

        if absorbed_count > 0:
            upd_conv["lifecycle"] = "idle"
            upd_conv.pop("activeTurnId", None)
            upd_conv["updatedAt"] = stamp
            changes.append(conversation_change(upd_conv))
            if upd_conv["activeBinding"].get("model") != orig_model:
                b_ch = session.build_binding_reconciliation_change(changes, stamp=stamp)
                if b_ch is not None:
                    changes.append(b_ch)
            fb_map = {cid: fallback_reason} if fallback_reason is not None else None
            session.commit_with_timeline_point(
                changes, kind="conversation-turn", fallback_reasons=fb_map
            )
            _prune_driver_queues()
            did_commit = True

    try:
        await session.run_with_commit_lock(_commit)
    except Exception:
        return
    if did_commit:
        session.notify_state_change()


def _has_idle_drainable_work_locked(session: Any, cid: str) -> bool:
    if load_pending_directives(session._journal.records, cid, only_queued=True):
        return True
    return any(
        m.get("wake") == "always"
        for m in load_queued_inbox(session._journal.records, cid)
    ) and not any(
        r.get("kind") == "ask_user"
        for r in load_interactions(session._journal.records, conversation_id=cid, status="pending")
    )


def _preflight_paused_target_locked(
    session: Any,
    cid: str,
    conv: dict[str, Any],
) -> dict[str, Any]:
    """Validate quota + binding_fallback for one paused target with ZERO side effects."""
    if conv.get("pauseReason") == "quota_paused":
        profile = session.get_profile(conv["profileKey"])
        eff_max_tok = session.effective_limits(profile).get("maxSessionTokens")
        if type(eff_max_tok) is int and eff_max_tok > 0:
            actual_tok = session.confirmed_session_tokens_lower_bound()
            if actual_tok >= eff_max_tok:
                raise ServiceError(
                    "session-token-quota-reached",
                    429,
                    {"limit": eff_max_tok, "actual": actual_tok},
                )

    res_b = resolve_binding_with_fallback(
        surface=session._surface,
        policy=getattr(session, "binding_fallback", DEFAULT_BINDING_FALLBACK),
        phase="execution",
        session_id=session.session_id,
        conversation_id=cid,
        profile_id=conv["profileKey"],
        current_binding=conv["activeBinding"],
    )
    if not res_b["ok"]:
        raise_for_binding_fallback_failure(
            res_b,
            phase="execution",
            session_id=session.session_id,
            conversation_id=cid,
            profile_id=conv["profileKey"],
        )
    return res_b


def _build_paused_resume_plan_locked(
    session: Any,
    cid: str,
    conv: dict[str, Any],
    res_b: dict[str, Any],
    *,
    stamp: str,
) -> dict[str, Any]:
    """Prepare paused -> active transition changes and driver start args for one preflighted target."""
    upd = clone(conv)
    mat_b, mat_changed, fb_r = materialize_resolved_binding(upd["activeBinding"], res_b)
    if mat_changed:
        upd["activeBinding"] = mat_b

    sec = getattr(session._journal, "secondary_meta", None)
    if sec is not None:
        unpaired_refs, _ = sec.find_unpaired_tool_refs(cid)
    else:
        msgs_all = load_conversation_messages(session._journal.records, cid)
        paired_set = {m.get("callRef") for m in msgs_all if m.get("role") == "tool" and m.get("callRef")}
        unpaired_refs = {
            tc["callRef"]
            for m in msgs_all
            if m.get("role") == "assistant" and m.get("toolCalls")
            for tc in m["toolCalls"]
            if tc.get("callRef") and tc["callRef"] not in paired_set
        }

    pending_inters = load_interactions(session._journal.records, conversation_id=cid, status="pending")
    live_pending: list[dict[str, Any]] = []
    expired_inters: list[dict[str, Any]] = []
    for rec in pending_inters:
        if expired(rec["expiresAt"]):
            expired_inters.append(rec)
        else:
            live_pending.append(rec)

    running_tid = session._journal.active_running_turn_id(cid)
    raw_rt = session._journal.records.get(turn_key(cid, running_tid)) if running_tid else None
    running_turn = raw_rt if isinstance(raw_rt, dict) and raw_rt.get("status") == "running" else None

    changes: list[dict[str, Any]] = []
    expired_hitl_recs: list[dict[str, Any]] = []
    for rec in expired_inters:
        exp_settled = {**rec, "status": "expired", "settledAt": stamp}
        expired_hitl_recs.append(exp_settled)
        changes.append(interaction_change(exp_settled))
        c_obj = session._journal.records.get(f"call:{rec['callRef']}")
        if isinstance(c_obj, dict) and c_obj.get("status") == "running":
            if rec["kind"] == "tool_approval":
                upd_call = {
                    **c_obj,
                    "status": "failed",
                    "error": {"code": "approval-timed-out"},
                    "receiptContent": approval_timeout_receipt(),
                    "receiptIsError": True,
                    "finishedAt": stamp,
                }
            else:
                tb = rec.get("timeoutBehavior", "return_timeout_notice")
                rc = ask_user_fail_timeout_receipt() if tb == "fail_tool" else ask_user_timeout_receipt()
                upd_call = {
                    **c_obj,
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
            changes.append(call_change(upd_call))

    pending_items: list[dict[str, Any]] = []
    if unpaired_refs and live_pending:
        for inter in live_pending:
            if inter["callRef"] not in unpaired_refs:
                continue
            c_obj = session._journal.records.get(f"call:{inter['callRef']}")
            if isinstance(c_obj, dict):
                fut = session.interactions.attach_recovered_pending(inter)
                pending_items.append({"call": clone(c_obj), "interaction": clone(inter), "settled": fut})
    if unpaired_refs:
        pending_items.extend(
            _collect_already_settled_hitl_items_locked(
                session,
                cid,
                unpaired_refs,
                {item["call"]["callRef"] for item in pending_items},
            )
        )

    if running_turn is not None:
        turn_id = running_turn["turnId"]
        req_id = running_turn["requestId"]
        fresh = False
    elif pending_items:
        turn_id = pending_items[0]["interaction"]["turnId"]
        req_id = new_ref()
        fresh = False
        if not isinstance(session._journal.records.get(turn_key(cid, turn_id)), dict):
            changes.append(
                turn_change({
                    "turnId": turn_id,
                    "conversationId": cid,
                    "requestId": req_id,
                    "status": "running",
                    "createdAt": stamp,
                })
            )
    else:
        turn_id = new_ref()
        req_id = new_ref()
        fresh = True
        changes.append(
            turn_change({
                "turnId": turn_id,
                "conversationId": cid,
                "requestId": req_id,
                "status": "running",
                "createdAt": stamp,
            })
        )

    upd["lifecycle"] = "active"
    upd["activeTurnId"] = turn_id
    upd.pop("pauseReason", None)
    upd.pop("pauseNote", None)
    upd["updatedAt"] = stamp
    changes.insert(0, conversation_change(upd))
    return {
        "cid": cid,
        "turn_id": turn_id,
        "req_id": req_id,
        "fresh": fresh,
        "changes": changes,
        "model_changed": upd["activeBinding"].get("model") != conv["activeBinding"].get("model"),
        "fallback_reason": fb_r,
        "expired_hitl_recs": expired_hitl_recs,
        "unpaired_refs": unpaired_refs,
        "pending_items": pending_items,
    }


async def resume_conversation(session: Any, conversation_id: str | None = None) -> dict[str, Any]:
    """Resume a Paused conversation (5-state matrix) or drain queued directives/wake=always inbox on Idle.

    Defaults to the current foreground conversation when ``conversation_id`` is omitted.
    """
    session.ensure_compatible()
    cid = conversation_id or session.conversations.foreground().id
    should_drain = False
    expired_hitl_recs: list[dict[str, Any]] = []
    start_spec: dict[str, Any] | None = None
    pending_unwinding_task: asyncio.Task[Any] | None = None

    def _commit() -> dict[str, Any] | None:
        nonlocal should_drain, start_spec, pending_unwinding_task
        session.ensure_compatible()
        conv = session.get_conversation(cid)
        if conv is None:
            raise ServiceError("conversation-not-found", 404, {"conversationId": cid})
        if conv["lifecycle"] == "closed" or session.is_closing(cid):
            raise ServiceError("conversation-closed", 409, {"conversationId": cid})
        if conv["lifecycle"] == "idle":
            if _has_idle_drainable_work_locked(session, cid):
                should_drain = True
                return {"conversationId": cid, "status": "draining"}
            raise ServiceError("not-paused", 409, {"conversationId": cid, "lifecycle": "idle"})
        if conv["lifecycle"] != "paused":
            raise ServiceError("not-paused", 409, {"conversationId": cid, "lifecycle": conv["lifecycle"]})

        # Strictly await an unwinding paused driver OUTSIDE _commit_lock before preflight/commit.
        drv_existing = session.drivers.get(cid)
        if drv_existing is not None and drv_existing.is_running and drv_existing._turn_task is not None:
            pending_unwinding_task = drv_existing._turn_task
            return None

        res_b = _preflight_paused_target_locked(session, cid, conv)
        stamp = now()
        plan = _build_paused_resume_plan_locked(session, cid, conv, res_b, stamp=stamp)
        expired_hitl_recs.extend(plan["expired_hitl_recs"])
        changes = list(plan["changes"])
        if plan["model_changed"]:
            b_ch = session.build_binding_reconciliation_change(changes, stamp=stamp)
            if b_ch is not None:
                changes.append(b_ch)
        fb_r = plan["fallback_reason"]
        session.commit_changes(
            changes,
            fallback_reasons=({cid: fb_r} if fb_r else None),
        )
        if not plan["fresh"]:
            session.wait_graph.restore_delegation_edges_for_turn(
                session._journal.records, cid, plan["turn_id"]
            )
        if plan["unpaired_refs"] and not plan["pending_items"]:
            pair_unpaired_calls_locked(session, cid, plan["turn_id"], plan["req_id"])
        start_spec = {
            "cid": cid,
            "turn_id": plan["turn_id"],
            "req_id": plan["req_id"],
            "fresh": plan["fresh"],
            "pending_items": plan["pending_items"] or None,
        }
        return {"conversationId": cid, "turnId": plan["turn_id"], "status": "resumed"}

    while True:
        should_drain = False
        expired_hitl_recs.clear()
        start_spec = None
        pending_unwinding_task = None
        res = await session.run_with_commit_lock(_commit)
        if pending_unwinding_task is not None:
            await asyncio.gather(asyncio.shield(pending_unwinding_task), return_exceptions=True)
            session._ensure_open()
            continue
        assert res is not None
        break
    if expired_hitl_recs:
        session.interactions.finalize_settled_records(expired_hitl_recs)
    if start_spec is not None:
        session._driver_for(start_spec["cid"]).start_turn(
            turn_id=start_spec["turn_id"],
            request_id=start_spec["req_id"],
            fresh_turn=start_spec["fresh"],
            recovered_pending_calls=start_spec["pending_items"],
        )
    if should_drain:
        await session._drain_one_follow_up(cid)
    session.notify_state_change()
    return res


async def resume_all_conversations(session: Any) -> list[dict[str, Any]]:
    """Single-lock atomic whole-session resume and idle-queue drain in ASCII ``conversationId`` order."""
    session.ensure_compatible()
    expired_hitl_recs: list[dict[str, Any]] = []
    start_specs: list[dict[str, Any]] = []
    drain_cids: list[str] = []
    pending_unwinding_tasks: list[asyncio.Task[Any]] = []

    def _commit() -> list[dict[str, Any]] | None:
        session.ensure_compatible()
        candidates: list[tuple[str, dict[str, Any]]] = []
        for key in session._journal.iter_keys_with_prefix(CONVERSATION_PREFIX):
            val = session._journal.records.get(key)
            if not isinstance(val, dict):
                continue
            cid = val.get("conversationId")
            if not isinstance(cid, str) or not cid:
                continue
            if val.get("lifecycle") == "closed" or session.is_closing(cid):
                continue
            candidates.append((cid, val))
        candidates.sort(key=lambda pair: pair[0])

        paused_targets: list[tuple[str, dict[str, Any]]] = []
        idle_targets: list[str] = []
        ordered_kinds: list[tuple[str, str]] = []
        for cid, conv in candidates:
            lc = conv.get("lifecycle")
            if lc == "paused":
                paused_targets.append((cid, conv))
                ordered_kinds.append((cid, "paused"))
            elif lc == "idle" and _has_idle_drainable_work_locked(session, cid):
                idle_targets.append(cid)
                ordered_kinds.append((cid, "idle"))

        if not ordered_kinds:
            return []

        # Strictly await any unwinding paused driver(s) OUTSIDE _commit_lock before preflight/commit.
        for cid, _conv in paused_targets:
            drv_existing = session.drivers.get(cid)
            if drv_existing is not None and drv_existing.is_running and drv_existing._turn_task is not None:
                pending_unwinding_tasks.append(drv_existing._turn_task)
        if pending_unwinding_tasks:
            return None

        # Whole-batch atomic preflight BEFORE any write commit or HITL side effect!
        preflighted: dict[str, dict[str, Any]] = {}
        for cid, conv in paused_targets:
            preflighted[cid] = _preflight_paused_target_locked(session, cid, conv)

        stamp = now()
        plans: dict[str, dict[str, Any]] = {}
        all_changes: list[dict[str, Any]] = []
        fallback_reasons: dict[str, str] = {}
        any_model_changed = False

        for cid, conv in paused_targets:
            plan = _build_paused_resume_plan_locked(
                session, cid, conv, preflighted[cid], stamp=stamp
            )
            plans[cid] = plan
            expired_hitl_recs.extend(plan["expired_hitl_recs"])
            all_changes.extend(plan["changes"])
            if plan["model_changed"]:
                any_model_changed = True
            if plan["fallback_reason"]:
                fallback_reasons[cid] = plan["fallback_reason"]

        if all_changes:
            if any_model_changed:
                b_ch = session.build_binding_reconciliation_change(all_changes, stamp=stamp)
                if b_ch is not None:
                    all_changes.append(b_ch)
            session.commit_changes(
                all_changes,
                fallback_reasons=fallback_reasons or None,
            )

        for cid, _conv in paused_targets:
            plan = plans[cid]
            if not plan["fresh"]:
                session.wait_graph.restore_delegation_edges_for_turn(
                    session._journal.records, cid, plan["turn_id"]
                )
            if plan["unpaired_refs"] and not plan["pending_items"]:
                pair_unpaired_calls_locked(session, cid, plan["turn_id"], plan["req_id"])
            start_specs.append({
                "cid": cid,
                "turn_id": plan["turn_id"],
                "req_id": plan["req_id"],
                "fresh": plan["fresh"],
                "pending_items": plan["pending_items"] or None,
            })

        drain_cids.extend(idle_targets)
        results: list[dict[str, Any]] = []
        for cid, kind in ordered_kinds:
            if kind == "paused":
                results.append({
                    "conversationId": cid,
                    "turnId": plans[cid]["turn_id"],
                    "status": "resumed",
                })
            else:
                results.append({"conversationId": cid, "status": "draining"})
        return results

    while True:
        expired_hitl_recs.clear()
        start_specs.clear()
        drain_cids.clear()
        pending_unwinding_tasks.clear()
        results = await session.run_with_commit_lock(_commit)
        if pending_unwinding_tasks:
            await asyncio.gather(
                *(asyncio.shield(t) for t in pending_unwinding_tasks),
                return_exceptions=True,
            )
            session._ensure_open()
            continue
        assert results is not None
        break
    if expired_hitl_recs:
        session.interactions.finalize_settled_records(expired_hitl_recs)
    for spec in start_specs:
        session._driver_for(spec["cid"]).start_turn(
            turn_id=spec["turn_id"],
            request_id=spec["req_id"],
            fresh_turn=spec["fresh"],
            recovered_pending_calls=spec["pending_items"],
        )
    for cid in drain_cids:
        await session._drain_one_follow_up(cid)
    if results:
        session.notify_state_change()
    return results
