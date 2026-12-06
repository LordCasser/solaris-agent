"""Orthogonal Directive single-flight execution and atomic commits."""

import asyncio
from typing import Any

from ..errors import ServiceError
from ..records.conversation import (
    build_cancelled_pending_directive_tombstone,
    conversation_change,
    directive_change,
    directive_key,
    load_pending_directives,
    message_change,
    pending_directive_change,
    turn_change,
    turn_key,
)
from ..records.interaction import interaction_change, load_interactions
from ..runtime.collaboration.settlement import build_reclaimed_queued_delegation_settlements
from ..runtime.execution.boundary import (
    apply_binding_behaviors,
    project_and_validate_binding_with_fallback,
)
from ..runtime.tools.image_artifact import persist_content_parts
from ..runtime.tools.records import call_change, error_content, is_call_idempotent
from ..surface.binding_fallback import (
    DEFAULT_BINDING_FALLBACK,
    materialize_resolved_binding,
    raise_for_binding_fallback_failure,
    resolve_binding_with_fallback,
)
from ..util.ids import new_ref
from ..util.json_copy import clone
from ..util.time import expired, now
from .directive_validate import (
    _build_unpaired_receipt_messages_locked,
    _collect_already_settled_hitl_items_locked,
    _find_unpaired_tool_refs_locked,
    _settle_expired_interaction_call_locked,
    effective_directive_surface,
    normalize_and_validate_directive,
)
from .drain_resume import drain_one_follow_up


async def execute_directive_entry(
    session: Any,
    control: str,
    behaviors: list[dict[str, Any]],
    *,
    conversation_id: str | None = None,
    request_id: str | None = None,
    cancel_running_tools: bool = False,
    cascade_children: bool = True,
    reclaim_queued_inputs: bool | None = None,
) -> dict[str, Any]:
    """Unified orthogonal Directive entry with single-flight idempotency and single-batch atomic commits."""
    session._ensure_open()
    cid = conversation_id or session.conversations.foreground().id
    req_id = request_id or new_ref()
    if not isinstance(req_id, str) or not req_id:
        raise ServiceError("invalid-request-id", 400)
    dir_opts = {
        "cancelRunningTools": cancel_running_tools,
        "cascadeChildren": cascade_children,
        **(
            {"reclaimQueuedInputs": reclaim_queued_inputs}
            if reclaim_queued_inputs is not None
            else {}
        ),
    }

    if control == "cancel":
        conv_snap = session._peek_conversation(cid) if hasattr(session, "_peek_conversation") else session.get_conversation(cid)
        if conv_snap is None:
            raise ServiceError("conversation-not-found", 404, {"conversationId": cid})
        surf_snap = session._surface
        prof_snap = surf_snap.profiles.get(conv_snap["profileKey"])
        parsed_cancel = normalize_and_validate_directive(
            control="cancel",
            behaviors=behaviors,
            conv=conv_snap,
            profile=prof_snap,
            providers=surf_snap.providers,
            surface=surf_snap,
            options=dir_opts,
        )
        eff_reclaim_cancel = bool(parsed_cancel["options"]["reclaimQueuedInputs"])
        sf_key = (cid, req_id)
        existing_flight = session._in_flight_directives.get(sf_key)
        if existing_flight is not None:
            first_res = await asyncio.shield(existing_flight)
            if first_res.get("fingerprint") != parsed_cancel["fingerprint"]:
                raise ServiceError("request-id-conflict", 409, {"requestId": req_id})
            return {
                "requestId": req_id,
                "conversationId": cid,
                "control": "cancel",
                "commitSeq": first_res["commitSeq"],
                "replayed": True,
            }
        flight_fut: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        flight_fut.add_done_callback(lambda f: f.exception() if not f.cancelled() else None)
        session._in_flight_directives[sf_key] = flight_fut
        try:
            def _check_cancel_replay() -> dict[str, Any] | None:
                existing_d = session._journal.records.get(directive_key(cid, req_id))
                if isinstance(existing_d, dict):
                    if existing_d.get("fingerprint") != parsed_cancel["fingerprint"]:
                        raise ServiceError("request-id-conflict", 409, {"requestId": req_id})
                    return {
                        "requestId": req_id,
                        "conversationId": cid,
                        "control": "cancel",
                        "commitSeq": existing_d["commitSeq"],
                        "fingerprint": parsed_cancel["fingerprint"],
                        "replayed": True,
                    }
                return None

            replayed = await session.run_with_commit_lock(_check_cancel_replay)
            if replayed is not None:
                if not flight_fut.done():
                    flight_fut.set_result(replayed)
                return {k: v for k, v in replayed.items() if k != "fingerprint"}

            res = await session.cancel_conversation(
                cid,
                cascade_children=cascade_children,
                reclaim_queued_inputs=eff_reclaim_cancel,
                request_id=req_id,
                fingerprint=parsed_cancel["fingerprint"],
            )
            flight_payload = {**res, "fingerprint": parsed_cancel["fingerprint"]}
            if not flight_fut.done():
                flight_fut.set_result(flight_payload)
            return res
        except BaseException as exc:
            if not flight_fut.done():
                flight_fut.set_exception(exc)
            raise
        finally:
            if session._in_flight_directives.get(sf_key) is flight_fut:
                session._in_flight_directives.pop(sf_key, None)

    session.ensure_compatible()

    sf_key = (cid, req_id)
    existing_flight = session._in_flight_directives.get(sf_key)
    if existing_flight is not None:
        conv_snap = session.get_conversation(cid)
        if conv_snap is None:
            raise ServiceError("conversation-not-found", 404, {"conversationId": cid})
        dir_surf_snap = effective_directive_surface(session, cid, control)
        prof_snap = dir_surf_snap.profiles.get(conv_snap["profileKey"]) or session.get_profile(conv_snap["profileKey"])
        check_parsed = normalize_and_validate_directive(
            control=control,
            behaviors=behaviors,
            conv=conv_snap,
            profile=prof_snap,
            providers=dir_surf_snap.providers,
            surface=dir_surf_snap,
            options=dir_opts,
            pending_directives=load_pending_directives(session._journal.records, cid, only_queued=True),
            binding_fallback=getattr(session, "binding_fallback", DEFAULT_BINDING_FALLBACK),
            session_id=session.session_id,
        )
        first_res = await asyncio.shield(existing_flight)
        if first_res.get("fingerprint") != check_parsed["fingerprint"]:
            raise ServiceError("request-id-conflict", 409, {"requestId": req_id})
        return {
            "requestId": req_id,
            "conversationId": cid,
            "control": control,
            "commitSeq": first_res["commitSeq"],
            "replayed": True,
            **({"turnId": first_res["turnId"]} if "turnId" in first_res else {}),
        }

    flight_fut = asyncio.get_running_loop().create_future()
    flight_fut.add_done_callback(lambda f: f.exception() if not f.cancelled() else None)
    session._in_flight_directives[sf_key] = flight_fut
    try:
        res = await _execute_directive(
            session,
            cid=cid,
            req_id=req_id,
            control=control,
            behaviors=behaviors,
            cancel_running_tools=cancel_running_tools,
            cascade_children=cascade_children,
            reclaim_queued_inputs=reclaim_queued_inputs,
        )
        if not flight_fut.done():
            flight_fut.set_result(res)
        return {k: v for k, v in res.items() if k != "fingerprint"}
    except BaseException as exc:
        if not flight_fut.done():
            flight_fut.set_exception(exc)
        raise
    finally:
        if session._in_flight_directives.get(sf_key) is flight_fut:
            session._in_flight_directives.pop(sf_key, None)


async def _execute_directive(
    session: Any,
    *,
    cid: str,
    req_id: str,
    control: str,
    behaviors: list[dict[str, Any]],
    cancel_running_tools: bool,
    cascade_children: bool,
    reclaim_queued_inputs: bool | None = None,
) -> dict[str, Any]:
    cancelled_hitl: list[dict[str, Any]] = []
    should_drain_replay = False
    should_drain_after_commit = False
    pending_unwinding_task: asyncio.Task[Any] | None = None
    dir_opts = {
        "cancelRunningTools": cancel_running_tools,
        "cascadeChildren": cascade_children,
        **(
            {"reclaimQueuedInputs": reclaim_queued_inputs}
            if reclaim_queued_inputs is not None
            else {}
        ),
    }

    def _commit() -> dict[str, Any] | None:
        nonlocal should_drain_replay, should_drain_after_commit, pending_unwinding_task
        session.ensure_compatible()
        conv = session.get_conversation(cid)
        if conv is None:
            raise ServiceError("conversation-not-found", 404, {"conversationId": cid})
        if conv["lifecycle"] == "paused":
            drv_paused = session.drivers.get(cid)
            if drv_paused is not None and drv_paused.is_running and drv_paused._turn_task is not None:
                pending_unwinding_task = drv_paused._turn_task
                return None
        dir_surf = effective_directive_surface(session, cid, control)
        profile = dir_surf.profiles.get(conv["profileKey"]) or session.get_profile(conv["profileKey"])
        prior = session._journal.records.get(directive_key(cid, req_id))
        pending_q = load_pending_directives(session._journal.records, cid, only_queued=True)
        policy = getattr(session, "binding_fallback", DEFAULT_BINDING_FALLBACK)
        parsed = normalize_and_validate_directive(
            control=control,
            behaviors=behaviors,
            conv=conv,
            profile=profile,
            providers=dir_surf.providers,
            surface=dir_surf,
            options=dir_opts,
            pending_directives=pending_q,
            skip_binding_preflight=isinstance(prior, dict),
            binding_fallback=policy,
            session_id=session.session_id,
        )

        if isinstance(prior, dict):
            if prior.get("fingerprint") != parsed["fingerprint"]:
                raise ServiceError("request-id-conflict", 409, {"requestId": req_id})
            pd_rec = session._journal.records.get(f"conv:{cid}:pending-directive:{req_id}")
            if (
                isinstance(pd_rec, dict)
                and pd_rec.get("status") == "queued"
                and conv["lifecycle"] == "idle"
                and not session.is_closing(cid)
            ):
                should_drain_replay = True
            return {
                "requestId": req_id,
                "conversationId": cid,
                "control": control,
                "commitSeq": prior["commitSeq"],
                "fingerprint": parsed["fingerprint"],
                "replayed": True,
                **({"turnId": prior["turnId"]} if "turnId" in prior else {}),
            }

        if conv["lifecycle"] == "closed" or session.is_closing(cid):
            raise ServiceError("conversation-closed", 409, {"conversationId": cid})

        # Joint Preflight for paused(quota_paused): reject any waking directive
        # (everything except cancel and empty interrupt([])) with 429 session-token-quota-reached.
        is_empty_interrupt = control == "interrupt" and not parsed["behaviors"]
        if (
            conv["lifecycle"] == "paused"
            and conv.get("pauseReason") == "quota_paused"
            and not is_empty_interrupt
        ):
            eff_max_tok = session.effective_limits(profile).get("maxSessionTokens")
            if type(eff_max_tok) is int and eff_max_tok > 0:
                actual_tok = session.confirmed_session_tokens_lower_bound()
                if actual_tok >= eff_max_tok:
                    raise ServiceError(
                        "session-token-quota-reached",
                        429,
                        {"limit": eff_max_tok, "actual": actual_tok},
                    )

        drv_check = session.drivers.get(cid)
        live_surf = session._surface
        if (
            control in ("steer", "interrupt")
            and drv_check is not None
            and drv_check.is_running
            and drv_check._pinned_core is not None
            and drv_check._pinned_core is not live_surf
            and any(b.get("type") in ("model", "effort", "maxOutputTokens") for b in parsed["behaviors"])
        ):
            live_prof = live_surf.profiles.get(conv["profileKey"])
            if live_prof is None:
                raise ServiceError("profile-not-found", 404, {"profileId": conv["profileKey"]})
            live_q_lists: list[list[dict[str, Any]]] = []
            for pd in pending_q:
                if pd.get("control") == "interrupt" and (pd.get("behaviors") or []):
                    live_q_lists.append(list(pd["behaviors"]))
            for pd in pending_q:
                if pd.get("control") == "steer" and (pd.get("behaviors") or []):
                    live_q_lists.append(list(pd["behaviors"]))
            project_and_validate_binding_with_fallback(
                base_binding=conv["activeBinding"],
                queued_behavior_lists=live_q_lists,
                incoming_behaviors=parsed["behaviors"],
                profile=live_prof,
                surface=live_surf,
                binding_fallback=policy,
                session_id=session.session_id,
                conversation_id=cid,
            )

        for b in parsed["behaviors"]:
            if b["type"] == "message" and b.get("parts"):
                b["parts"] = persist_content_parts(b["parts"], session.artifacts_dir)

        stamp = now()
        drv = session._driver_for(cid)

        reclaim_q = control == "interrupt" and bool(parsed["options"].get("reclaimQueuedInputs"))

        def _append_reclaim_changes_locked(target_changes: list[dict[str, Any]]) -> list[str]:
            if not reclaim_q:
                return []
            drv._steer_queue.clear()
            if not pending_q:
                return []
            for pd in pending_q:
                target_changes.append(
                    pending_directive_change(
                        build_cancelled_pending_directive_tombstone(pd, cancelled_at=stamp)
                    )
                )
            del_ch, wg_refs = build_reclaimed_queued_delegation_settlements(
                session._journal.records, pending_q, stamp=stamp
            )
            target_changes.extend(del_ch)
            return wg_refs

        if conv["lifecycle"] == "idle" and not drv.is_running and not (control == "followUp" and pending_q):
            if control == "interrupt" and not parsed["behaviors"]:
                changes_i: list[dict[str, Any]] = []
                wg_refs_i = _append_reclaim_changes_locked(changes_i)
                d_rec = {
                    "conversationId": cid,
                    "requestId": req_id,
                    "control": control,
                    "fingerprint": parsed["fingerprint"],
                    "commitSeq": session._journal.seq + 1,
                    "createdAt": stamp,
                }
                changes_i.append(directive_change(d_rec))
                seq = session.commit_changes(changes_i)
                if wg_refs_i:
                    session.wait_graph.remove_delegations(wg_refs_i)
                return {
                    "requestId": req_id,
                    "conversationId": cid,
                    "control": control,
                    "commitSeq": seq,
                    "fingerprint": parsed["fingerprint"],
                }

            upd_conv = clone(conv)
            if isinstance(parsed.get("resolvedBinding"), dict):
                upd_conv["activeBinding"] = clone(parsed["resolvedBinding"])
            else:
                upd_conv["activeBinding"] = apply_binding_behaviors(
                    upd_conv["activeBinding"],
                    parsed["behaviors"],
                    providers=dir_surf.providers,
                    profile=profile,
                )
            fb_map_idle = (
                {cid: parsed["fallbackReason"]}
                if isinstance(parsed.get("fallbackReason"), str) and parsed["fallbackReason"]
                else None
            )
            changes: list[dict[str, Any]] = []
            wg_refs_idle = _append_reclaim_changes_locked(changes)
            cursor = upd_conv["messageCount"]
            turn_id = new_ref() if parsed["hasMessage"] else None

            for b in parsed["behaviors"]:
                if b["type"] == "message":
                    changes.append(
                        message_change(
                            cid,
                            {
                                "index": cursor,
                                "role": "user",
                                "content": b["content"],
                                **({"parts": b["parts"]} if b.get("parts") else {}),
                                "turnId": turn_id,
                                "requestId": req_id,
                                "createdAt": stamp,
                            },
                        )
                    )
                    cursor += 1

            upd_conv["messageCount"] = cursor
            upd_conv["updatedAt"] = stamp

            d_rec = {
                "conversationId": cid,
                "requestId": req_id,
                "control": control,
                "fingerprint": parsed["fingerprint"],
                "commitSeq": session._journal.seq + 1,
                "createdAt": stamp,
            }
            if turn_id is not None:
                upd_conv["lifecycle"] = "active"
                upd_conv["activeTurnId"] = turn_id
                upd_conv.pop("pauseReason", None)
                upd_conv.pop("pauseNote", None)
                d_rec["turnId"] = turn_id
                changes.append(
                    turn_change({
                        "turnId": turn_id,
                        "conversationId": cid,
                        "requestId": req_id,
                        "status": "running",
                        "createdAt": stamp,
                    })
                )

            changes.append(conversation_change(upd_conv))
            changes.append(directive_change(d_rec))
            if upd_conv["activeBinding"].get("model") != conv["activeBinding"].get("model"):
                b_ch = session.build_binding_reconciliation_change(changes, stamp=stamp)
                if b_ch is not None:
                    changes.append(b_ch)
            if turn_id is None:
                seq = session.commit_with_timeline_point(
                    changes, kind="conversation-turn", fallback_reasons=fb_map_idle
                )
            else:
                seq = session.commit_changes(changes, fallback_reasons=fb_map_idle)
                drv.start_turn(turn_id=turn_id, request_id=req_id, fresh_turn=True)
            if wg_refs_idle:
                session.wait_graph.remove_delegations(wg_refs_idle)
            return {
                "requestId": req_id,
                "conversationId": cid,
                "control": control,
                "commitSeq": seq,
                "fingerprint": parsed["fingerprint"],
                **({"turnId": turn_id} if turn_id is not None else {}),
            }

        if conv["lifecycle"] == "paused" and not drv.is_running:
            if control == "interrupt" and not parsed["behaviors"]:
                changes_p: list[dict[str, Any]] = []
                wg_refs_p = _append_reclaim_changes_locked(changes_p)
                if conv.get("pauseReason") == "implementation-drift":
                    upd_p = clone(conv)
                    upd_p["pauseReason"] = "user_interrupt"
                    upd_p.pop("pauseNote", None)
                    upd_p["updatedAt"] = stamp
                    changes_p.append(conversation_change(upd_p))
                d_rec = {
                    "conversationId": cid,
                    "requestId": req_id,
                    "control": control,
                    "fingerprint": parsed["fingerprint"],
                    "commitSeq": session._journal.seq + 1,
                    "createdAt": stamp,
                }
                changes_p.append(directive_change(d_rec))
                seq = session.commit_changes(changes_p)
                if wg_refs_p:
                    session.wait_graph.remove_delegations(wg_refs_p)
                return {
                    "requestId": req_id,
                    "conversationId": cid,
                    "control": control,
                    "commitSeq": seq,
                    "fingerprint": parsed["fingerprint"],
                }

            unpaired_refs, unpaired_assistant_indices = _find_unpaired_tool_refs_locked(session, cid)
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

            cancel_tools_on_interrupt = (
                control == "interrupt" and bool(parsed["options"].get("cancelRunningTools"))
            )
            matching_live_pending = (
                [
                    inter
                    for inter in live_pending
                    if inter["callRef"] in unpaired_refs
                    and isinstance(session._journal.records.get(f"call:{inter['callRef']}"), dict)
                ]
                if (unpaired_refs and live_pending and not cancel_tools_on_interrupt)
                else []
            )
            matching_settled_hitl = (
                _collect_already_settled_hitl_items_locked(
                    session,
                    cid,
                    unpaired_refs,
                    {inter["callRef"] for inter in matching_live_pending},
                )
                if (unpaired_refs and not cancel_tools_on_interrupt)
                else []
            )

            if matching_live_pending or matching_settled_hitl:
                max_q = session.effective_limits(profile).get("maxQueuedInputs")
                if max_q is not None and control == "followUp" and len(pending_q) >= max_q:
                    raise ServiceError("queue-full", 429, {"limit": max_q})

                upd_conv = clone(conv)
                res_b = resolve_binding_with_fallback(
                    surface=live_surf,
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
                mat_b, mat_changed, fb_r = materialize_resolved_binding(upd_conv["activeBinding"], res_b)
                if mat_changed:
                    upd_conv["activeBinding"] = mat_b
                fb_map_pending = {cid: fb_r} if fb_r else None

                changes = []
                wg_refs_paused = _append_reclaim_changes_locked(changes)
                for rec in expired_inters:
                    exp_settled = {**rec, "status": "expired", "settledAt": stamp}
                    cancelled_hitl.append(exp_settled)
                    changes.append(interaction_change(exp_settled))
                    upd_call = _settle_expired_interaction_call_locked(session, rec, stamp=stamp)
                    if upd_call is not None:
                        changes.append(call_change(upd_call))

                pending_items: list[dict[str, Any]] = []
                for inter in matching_live_pending:
                    c_obj = session._journal.records.get(f"call:{inter['callRef']}")
                    assert isinstance(c_obj, dict)
                    fut = session.interactions.attach_recovered_pending(inter)
                    pending_items.append({"call": clone(c_obj), "interaction": clone(inter), "settled": fut})
                pending_items.extend(matching_settled_hitl)

                if running_turn is not None:
                    turn_id = running_turn["turnId"]
                    turn_req_id = running_turn["requestId"]
                else:
                    turn_id = pending_items[0]["interaction"]["turnId"]
                    turn_req_id = new_ref()
                    if not isinstance(session._journal.records.get(turn_key(cid, turn_id)), dict):
                        changes.append(
                            turn_change({
                                "turnId": turn_id,
                                "conversationId": cid,
                                "requestId": turn_req_id,
                                "status": "running",
                                "createdAt": stamp,
                            })
                        )

                if pending_q:
                    max_seq = max(int(d.get("sequence", 0)) for d in pending_q)
                    if session._pending_directive_seq < max_seq:
                        session._pending_directive_seq = max_seq
                session._pending_directive_seq += 1
                pd_rec_p: dict[str, Any] = {
                    "conversationId": cid,
                    "requestId": req_id,
                    "control": control,
                    "behaviors": parsed["behaviors"],
                    "options": parsed["options"],
                    "hasMessage": parsed["hasMessage"],
                    "status": "queued",
                    "sequence": session._pending_directive_seq,
                    "createdAt": stamp,
                }
                d_rec_p: dict[str, Any] = {
                    "conversationId": cid,
                    "requestId": req_id,
                    "control": control,
                    "fingerprint": parsed["fingerprint"],
                    "commitSeq": session._journal.seq + 1,
                    "createdAt": stamp,
                }
                upd_conv["updatedAt"] = stamp
                upd_conv["lifecycle"] = "active"
                upd_conv["activeTurnId"] = turn_id
                upd_conv.pop("pauseReason", None)
                upd_conv.pop("pauseNote", None)
                changes.insert(0, conversation_change(upd_conv))
                changes.append(pending_directive_change(pd_rec_p))
                changes.append(directive_change(d_rec_p))
                if upd_conv["activeBinding"].get("model") != conv["activeBinding"].get("model"):
                    b_ch = session.build_binding_reconciliation_change(changes, stamp=stamp)
                    if b_ch is not None:
                        changes.append(b_ch)

                seq = session.commit_changes(changes, fallback_reasons=fb_map_pending)
                if wg_refs_paused:
                    session.wait_graph.remove_delegations(wg_refs_paused)
                session.wait_graph.restore_delegation_edges_for_turn(session._journal.records, cid, turn_id)
                drv.start_turn(
                    turn_id=turn_id,
                    request_id=turn_req_id,
                    fresh_turn=False,
                    recovered_pending_calls=pending_items,
                )
                if control == "steer":
                    drv.enqueue_steer({
                        "request_id": req_id,
                        "behaviors": parsed["behaviors"],
                        "has_message": parsed["hasMessage"],
                    })
                elif control == "interrupt":
                    drv.enqueue_interrupt({
                        "request_id": req_id,
                        "behaviors": parsed["behaviors"],
                        "cancel_running_tools": False,
                        "reclaim_queued_inputs": False,
                    })
                return {
                    "requestId": req_id,
                    "conversationId": cid,
                    "control": control,
                    "commitSeq": seq,
                    "fingerprint": parsed["fingerprint"],
                }

            upd_conv = clone(conv)
            if isinstance(parsed.get("resolvedBinding"), dict):
                upd_conv["activeBinding"] = clone(parsed["resolvedBinding"])
            else:
                upd_conv["activeBinding"] = apply_binding_behaviors(
                    upd_conv["activeBinding"],
                    parsed["behaviors"],
                    providers=dir_surf.providers,
                    profile=profile,
                )
            fb_map_paused = (
                {cid: parsed["fallbackReason"]}
                if isinstance(parsed.get("fallbackReason"), str) and parsed["fallbackReason"]
                else None
            )
            changes = []
            wg_refs_paused = _append_reclaim_changes_locked(changes)
            cursor = upd_conv["messageCount"]
            turn_id = running_turn["turnId"] if running_turn else new_ref()
            turn_req_id = running_turn["requestId"] if running_turn else req_id
            fresh = running_turn is None

            updated_calls: dict[str, dict[str, Any]] = {}
            if cancel_tools_on_interrupt and (unpaired_refs or pending_inters):
                hitl_ch, hitl_cancelled = session.interactions.build_cancel_changes_for_conversation(cid)
                changes.extend(hitl_ch)
                cancelled_hitl.extend(hitl_cancelled)
                cancelled_by_cref = {r["callRef"]: r for r in hitl_cancelled if isinstance(r.get("callRef"), str)}
                target_crefs = set(unpaired_refs) | set(cancelled_by_cref)
                for cref in sorted(target_crefs):
                    c_obj = session._journal.records.get(f"call:{cref}")
                    if not isinstance(c_obj, dict) or c_obj.get("status") != "running":
                        continue
                    rec_c = cancelled_by_cref.get(cref)
                    if (rec_c is not None and rec_c.get("kind") == "ask_user") or c_obj.get("name") == "ask_user":
                        upd_c = {
                            **c_obj,
                            "status": "failed",
                            "error": {"code": "cancelled"},
                            "receiptContent": error_content("cancelled", "ask_user cancelled by interrupt."),
                            "receiptIsError": True,
                            "finishedAt": stamp,
                        }
                    elif (rec_c is not None and rec_c.get("kind") == "tool_approval") or not bool(
                        c_obj.get("dispatchStarted", False)
                    ):
                        upd_c = {
                            **c_obj,
                            "status": "not-executed",
                            "dispatchStarted": False,
                            "error": {"code": "cancelled"},
                            "receiptContent": error_content("cancelled", "Tool call cancelled by interrupt."),
                            "receiptIsError": True,
                            "finishedAt": stamp,
                        }
                    elif is_call_idempotent(live_surf, c_obj.get("name", "")):
                        upd_c = {
                            **c_obj,
                            "status": "failed",
                            "error": {"code": "cancelled"},
                            "receiptContent": error_content("cancelled", "Tool call cancelled by interrupt."),
                            "receiptIsError": True,
                            "finishedAt": stamp,
                        }
                    else:
                        uncertain_msg = (
                            "Tool call was cancelled by interrupt after dispatch; "
                            "external side effect is uncertain."
                        )
                        upd_c = {
                            **c_obj,
                            "status": "failed",
                            "effectUncertain": True,
                            "error": {
                                "code": "result-unknown",
                                "message": uncertain_msg,
                                "effectUncertain": True,
                            },
                            "receiptContent": error_content("result-unknown", uncertain_msg),
                            "receiptIsError": True,
                            "finishedAt": stamp,
                        }
                    updated_calls[cref] = upd_c
            else:
                for rec in expired_inters:
                    exp_settled = {**rec, "status": "expired", "settledAt": stamp}
                    cancelled_hitl.append(exp_settled)
                    changes.append(interaction_change(exp_settled))
                    upd_c = _settle_expired_interaction_call_locked(session, rec, stamp=stamp)
                    if upd_c is not None:
                        updated_calls[rec["callRef"]] = upd_c

            if unpaired_refs:
                sched_call_chs, receipt_msg_chs, cursor = _build_unpaired_receipt_messages_locked(
                    session,
                    cid,
                    unpaired_refs=unpaired_refs,
                    assistant_indices=unpaired_assistant_indices,
                    updated_calls=updated_calls,
                    start_cursor=cursor,
                    fallback_turn_id=turn_id,
                    fallback_request_id=turn_req_id,
                    stamp=stamp,
                )
                for upd_c in updated_calls.values():
                    changes.append(call_change(upd_c))
                seen_call_ids = {f"call:{cref}" for cref in updated_calls}
                for ch_sc in sched_call_chs:
                    if ch_sc["id"] not in seen_call_ids:
                        changes.append(ch_sc)
                changes.extend(receipt_msg_chs)
            elif updated_calls:
                for upd_c in updated_calls.values():
                    changes.append(call_change(upd_c))

            for b in parsed["behaviors"]:
                if b["type"] == "message":
                    changes.append(
                        message_change(
                            cid,
                            {
                                "index": cursor,
                                "role": "user",
                                "content": b["content"],
                                **({"parts": b["parts"]} if b.get("parts") else {}),
                                "turnId": turn_id,
                                "requestId": req_id,
                                "createdAt": stamp,
                            },
                        )
                    )
                    cursor += 1

            upd_conv["messageCount"] = cursor
            upd_conv["updatedAt"] = stamp
            upd_conv["lifecycle"] = "active"
            upd_conv["activeTurnId"] = turn_id
            upd_conv.pop("pauseReason", None)
            upd_conv.pop("pauseNote", None)
            if fresh:
                changes.append(
                    turn_change({
                        "turnId": turn_id,
                        "conversationId": cid,
                        "requestId": req_id,
                        "status": "running",
                        "createdAt": stamp,
                    })
                )

            d_rec = {
                "conversationId": cid,
                "requestId": req_id,
                "control": control,
                "turnId": turn_id,
                "fingerprint": parsed["fingerprint"],
                "commitSeq": session._journal.seq + 1,
                "createdAt": stamp,
            }
            changes.append(conversation_change(upd_conv))
            changes.append(directive_change(d_rec))
            if upd_conv["activeBinding"].get("model") != conv["activeBinding"].get("model"):
                b_ch = session.build_binding_reconciliation_change(changes, stamp=stamp)
                if b_ch is not None:
                    changes.append(b_ch)
            seq = session.commit_changes(changes, fallback_reasons=fb_map_paused)
            if wg_refs_paused:
                session.wait_graph.remove_delegations(wg_refs_paused)
            if not fresh:
                session.wait_graph.restore_delegation_edges_for_turn(session._journal.records, cid, turn_id)
            drv.start_turn(turn_id=turn_id, request_id=turn_req_id, fresh_turn=fresh)
            return {
                "requestId": req_id,
                "conversationId": cid,
                "control": control,
                "turnId": turn_id,
                "commitSeq": seq,
                "fingerprint": parsed["fingerprint"],
            }

        max_q = session.effective_limits(profile).get("maxQueuedInputs")
        if max_q is not None and control == "followUp":
            if len(pending_q) >= max_q:
                raise ServiceError("queue-full", 429, {"limit": max_q})

        if pending_q:
            max_seq = max(int(d.get("sequence", 0)) for d in pending_q)
            if session._pending_directive_seq < max_seq:
                session._pending_directive_seq = max_seq
        session._pending_directive_seq += 1
        pd_rec: dict[str, Any] = {
            "conversationId": cid,
            "requestId": req_id,
            "control": control,
            "behaviors": parsed["behaviors"],
            "options": parsed["options"],
            "hasMessage": parsed["hasMessage"],
            "status": "queued",
            "sequence": session._pending_directive_seq,
            "createdAt": stamp,
        }
        d_rec = {
            "conversationId": cid,
            "requestId": req_id,
            "control": control,
            "fingerprint": parsed["fingerprint"],
            "commitSeq": session._journal.seq + 1,
            "createdAt": stamp,
        }
        changes = [pending_directive_change(pd_rec), directive_change(d_rec)]

        if control == "interrupt" and parsed["options"]["cancelRunningTools"]:
            hitl_ch, hitl_cancelled = session.interactions.build_cancel_changes_for_conversation(cid)
            changes.extend(hitl_ch)
            cancelled_hitl.extend(hitl_cancelled)

        seq = session.commit_changes(changes)

        if control == "steer":
            drv.enqueue_steer({
                "request_id": req_id,
                "behaviors": parsed["behaviors"],
                "has_message": parsed["hasMessage"],
            })
        elif control == "interrupt":
            drv.enqueue_interrupt({
                "request_id": req_id,
                "behaviors": parsed["behaviors"],
                "cancel_running_tools": parsed["options"]["cancelRunningTools"],
                "reclaim_queued_inputs": parsed["options"]["reclaimQueuedInputs"],
            })
        elif control == "followUp" and conv["lifecycle"] == "idle" and not drv.is_running:
            should_drain_after_commit = True

        return {
            "requestId": req_id,
            "conversationId": cid,
            "control": control,
            "commitSeq": seq,
            "fingerprint": parsed["fingerprint"],
        }

    while True:
        cancelled_hitl.clear()
        should_drain_replay = False
        should_drain_after_commit = False
        pending_unwinding_task = None
        res = await session.run_with_commit_lock(_commit)
        if pending_unwinding_task is not None:
            await asyncio.gather(asyncio.shield(pending_unwinding_task), return_exceptions=True)
            session._ensure_open()
            continue
        assert res is not None
        break
    if cancelled_hitl:
        session.interactions.finalize_settled_records(cancelled_hitl)
    if should_drain_replay or should_drain_after_commit:
        await drain_one_follow_up(session, cid)
    session.notify_state_change()
    return res
