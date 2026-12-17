"""Stop settlement, cascade cancellation, and convergent subtree termination (<= 512 KiB resumable batches)."""

from typing import Any

from ..errors import ServiceError
from ..records.attempt import attempt_change
from ..records.conversation import (
    build_cancelled_inbox_tombstone,
    build_cancelled_pending_directive_tombstone,
    conversation_change,
    directive_change,
    directive_key,
    inbox_change,
    load_conversation_messages,
    load_conversation_turns,
    load_pending_directives,
    maybe_reset_foreground_on_close,
    message_change,
    pending_directive_change,
    subtree_close_change,
    subtree_close_clear_change,
    subtree_close_key,
    turn_change,
)
from ..records.delegation import build_cancelled_delegation_outcome
from ..records.partial_output import materialize_turn_partial_output
from ..records.runtime_event import materialize_staged_events_locked
from ..runtime.collaboration.inbox import load_queued_inbox
from ..runtime.collaboration.settlement import (
    build_close_delegation_settlements,
    build_reclaimed_queued_delegation_settlements,
    build_turn_terminal_delegation_settlements,
)
from ..runtime.execution.commit_batches import commit_bounded_settlement_batches
from ..runtime.tools.records import call_change, error_content, is_persisted_call_replay_safe
from ..util.json_copy import clone
from ..util.time import now
from .directive_validate import canonical_directive_fingerprint

_STOP_ATTEMPT_PURPOSES: frozenset[str] = frozenset({"turn", "compaction", "recall"})


def collect_conversation_stop_settlement_locked(
    session: Any,
    tid: str,
    *,
    closing: bool,
    stamp: str,
    reclaim_queued_inputs: bool = True,
) -> dict[str, Any]:
    """Build phase-structured stop/terminate settlement changes for ``tid`` under ``_commit_lock``.

    Uses compact cancel tombstones for ``inbox:*`` & ``pending-directive:*``, enforces the
    ``ephemeral`` root guard (``tid != root_conversation_id``), honors ``reclaim_queued_inputs``
    on non-closing cancels (preserving queued ``followUp`` directives when ``False``), and
    separates Phase 1 close markers, Phase 2 atomic ``(msg, messageCount)`` bundles, and
    Phase 3 remaining settlements so callers can commit in a single batch (``<= 512 KiB``)
    or resumable ``<= 512 KiB`` batches.
    """
    conv = session._peek_conversation(tid) if hasattr(session, "_peek_conversation") else session.get_conversation(tid)
    if conv is None:
        return {
            "phase1_close_change": None,
            "phase2_msg_bundle": None,
            "phase3_settlements": [],
            "final_idle_conv_change": None,
            "cancelled_hitl": [],
            "had_business_settlement": False,
            "became_closed": False,
            "reclaimed_pds": [],
            "cancelled_running_tids": [],
            "has_preserved_follow_up": False,
            "final_lifecycle": "closed",
        }

    root_id = session.root_conversation_id()
    was_closed = conv.get("lifecycle") == "closed"
    will_be_closed = (
        was_closed
        or closing
        or (conv.get("retention") == "ephemeral" and tid != root_id)
    )
    became_closed = (not was_closed) and will_be_closed

    phase3: list[dict[str, Any]] = []
    msg_changes: list[dict[str, Any]] = []
    cancelled_hitl: list[dict[str, Any]] = []
    had_business_settlement = False
    reclaimed_pds: list[dict[str, Any]] = []
    cancelled_running_tids: list[str] = []
    has_preserved_follow_up = False

    h_ch, h_recs = session.interactions.build_cancel_changes_for_conversation(tid)
    if h_ch:
        phase3.extend(h_ch)
        cancelled_hitl.extend(h_recs)
        had_business_settlement = True

    for pd in load_pending_directives(session._journal.records, tid, only_queued=True):
        if will_be_closed or reclaim_queued_inputs or pd.get("control") != "followUp":
            phase3.append(
                pending_directive_change(
                    build_cancelled_pending_directive_tombstone(pd, cancelled_at=stamp)
                )
            )
            reclaimed_pds.append(pd)
            had_business_settlement = True
        else:
            has_preserved_follow_up = True

    if will_be_closed:
        for im in load_queued_inbox(session._journal.records, tid):
            phase3.append(
                inbox_change(tid, build_cancelled_inbox_tombstone(im, cancelled_at=stamp))
            )
            had_business_settlement = True

    active_turn_id = None
    active_req_id = None
    sec = getattr(session._journal, "secondary_meta", None)
    running_turn_ids = (
        list(sec.active_running_turns.get(tid) or ())
        if sec is not None
        else [
            t["turnId"]
            for t in load_conversation_turns(session._journal.records, tid)
            if t.get("status") == "running"
        ]
    )
    running_turns: list[dict[str, Any]] = []
    for rt_id in running_turn_ids:
        t = session._journal.records.get(f"conv:{tid}:turn:{rt_id}")
        if isinstance(t, dict) and t.get("status") == "running":
            active_turn_id = t["turnId"]
            active_req_id = t.get("requestId")
            cancelled_running_tids.append(t["turnId"])
            running_turns.append(t)
            had_business_settlement = True

    # Settle orphaned pending attempts ONLY for turn/compaction/recall (never read-only sideband/probe).
    if sec is not None:
        for att_key, att_meta in list(sec.attempts_latest.items()):
            if att_meta.get("status") != "pending":
                continue
            if att_meta.get("conversationId") != tid:
                continue
            if (att_meta.get("purpose") or "turn") not in _STOP_ATTEMPT_PURPOSES:
                continue
            att_seq = sec.latest_non_null_seq.get(att_key)
            if att_seq is None:
                att_seq = sec.latest_seq.get(att_key)
            full_att = (
                session._journal.read_record_at_seq(att_key, att_seq)
                if att_seq is not None and hasattr(session._journal, "read_record_at_seq")
                else None
            )
            if not isinstance(full_att, dict):
                full_att = session._journal.records.get(att_key)
            if (
                isinstance(full_att, dict)
                and full_att.get("status") == "pending"
                and full_att.get("conversationId") == tid
                and (full_att.get("purpose") or "turn") in _STOP_ATTEMPT_PURPOSES
                and isinstance(full_att.get("requestRef"), str)
                and type(full_att.get("number")) is int
            ):
                phase3.append(
                    attempt_change({
                        **full_att,
                        "status": "cancelled",
                        "error": {"code": "cancelled"},
                        "finishedAt": stamp,
                    })
                )
                had_business_settlement = True
    else:
        for att_key in list(session._journal.records):
            if not att_key.startswith("attempt:"):
                continue
            full_att = session._journal.records.get(att_key)
            if (
                isinstance(full_att, dict)
                and full_att.get("status") == "pending"
                and full_att.get("conversationId") == tid
                and (full_att.get("purpose") or "turn") in _STOP_ATTEMPT_PURPOSES
                and isinstance(full_att.get("requestRef"), str)
                and type(full_att.get("number")) is int
            ):
                phase3.append(
                    attempt_change({
                        **full_att,
                        "status": "cancelled",
                        "error": {"code": "cancelled"},
                        "finishedAt": stamp,
                    })
                )
                had_business_settlement = True

    settled_calls: dict[str, dict[str, Any]] = {}
    running_call_keys = (
        [f"call:{cref}" for cref in list(sec.active_running_calls)]
        if sec is not None
        else [k for k in session._journal.records if k.startswith("call:")]
    )
    for key in running_call_keys:
        val = session._journal.records.get(key)
        if not isinstance(val, dict):
            continue
        if val.get("conversationId") == tid and val.get("status") == "running":
            dispatched = bool(val.get("dispatchStarted", False))
            if not dispatched:
                rc = error_content("cancelled", "Tool call cancelled before execution started.")
                settled_calls[val["callRef"]] = {
                    **val,
                    "status": "not-executed",
                    "error": {"code": "cancelled"},
                    "receiptContent": rc,
                    "receiptIsError": True,
                    "finishedAt": stamp,
                }
            elif is_persisted_call_replay_safe(val):
                rc = error_content("cancelled", "Conversation was cancelled.")
                settled_calls[val["callRef"]] = {
                    **val,
                    "status": "failed",
                    "error": {"code": "cancelled"},
                    "receiptContent": rc,
                    "receiptIsError": True,
                    "finishedAt": stamp,
                }
            else:
                uncertain_msg = (
                    "Tool call was cancelled after dispatch started; external side effect is uncertain."
                )
                rc = error_content("result-unknown", uncertain_msg)
                settled_calls[val["callRef"]] = {
                    **val,
                    "status": "failed",
                    "effectUncertain": True,
                    "error": {
                        "code": "result-unknown",
                        "message": uncertain_msg,
                        "effectUncertain": True,
                    },
                    "receiptContent": rc,
                    "receiptIsError": True,
                    "finishedAt": stamp,
                }
            had_business_settlement = True

    upd = clone(conv)
    start_cursor = int(upd["messageCount"])
    cursor = start_cursor
    if sec is not None:
        unpaired_refs, assistant_indices = sec.find_unpaired_tool_refs(tid)
        msgs = [
            m
            for idx in assistant_indices
            if isinstance((m := session._journal.records.get(f"conv:{tid}:msg:{idx}")), dict)
        ]
        paired_refs: set[str] = set()
    else:
        msgs = load_conversation_messages(session._journal.records, tid)
        paired_refs = {m.get("callRef") for m in msgs if m.get("role") == "tool" and m.get("callRef")}
        unpaired_refs = None

    for m in msgs:
        if m.get("role") == "assistant" and m.get("toolCalls"):
            for tc in m["toolCalls"]:
                cref = tc.get("callRef")
                if cref and cref not in paired_refs and (unpaired_refs is None or cref in unpaired_refs):
                    paired_refs.add(cref)
                    call_obj = settled_calls.get(cref) or session._journal.records.get(f"call:{cref}")
                    if isinstance(call_obj, dict):
                        c_sched = call_obj.get("schedule")
                        if (
                            isinstance(c_sched, dict)
                            and c_sched.get("ack") in ("running", "queued")
                            and c_sched.get("delivered") is not True
                        ):
                            upd_sc = clone(call_obj)
                            upd_sc["schedule"].pop("content", None)
                            upd_sc["schedule"].pop("parts", None)
                            upd_sc["schedule"]["delivered"] = True
                            settled_calls[cref] = upd_sc
                            call_obj = upd_sc
                    rc_parts: list[dict[str, Any]] | None = None
                    if (
                        isinstance(call_obj, dict)
                        and call_obj.get("status") != "running"
                        and isinstance(call_obj.get("receiptContent"), str)
                    ):
                        rc = call_obj["receiptContent"]
                        is_err = bool(call_obj.get("receiptIsError", False))
                        if isinstance(call_obj.get("receiptParts"), list) and call_obj["receiptParts"]:
                            rc_parts = call_obj["receiptParts"]
                    else:
                        rc = error_content("cancelled", "Conversation was cancelled.")
                        is_err = True
                    msg_changes.append(
                        message_change(
                            tid,
                            {
                                "index": cursor,
                                "role": "tool",
                                "content": rc,
                                **({"parts": rc_parts} if rc_parts else {}),
                                "callRef": cref,
                                "callId": tc["id"],
                                "name": tc["name"],
                                "isError": is_err,
                                "turnId": m.get("turnId") or active_turn_id or "cancelled",
                                "requestId": m.get("requestId") or active_req_id or "cancelled",
                                "createdAt": stamp,
                            },
                        )
                    )
                    cursor += 1
                    had_business_settlement = True

    for sc_rec in settled_calls.values():
        phase3.append(call_change(sc_rec))

    staged = list(upd.get("stagedEvents") or [])
    had_staged = bool(staged)
    drv = session.drivers.get(tid)
    if drv is not None:
        drv._steer_queue.clear()
        drv._interrupt_queue.clear()
        drv._interrupt_event.clear()
        if will_be_closed:
            drv._inbox_wake_pending = False

    phase1_close_change: dict[str, Any] | None = None
    phase2_msg_bundle: tuple[Any, ...] | None = None
    final_idle_conv_change: dict[str, Any] | None = None
    was_closed_conv_cleanup: dict[str, Any] | None = None

    if was_closed:
        upd["stagedEvents"] = []
        upd.pop("activeTurnId", None)
        upd["updatedAt"] = stamp
        if msg_changes:
            phase2_msg_bundle = (clone(upd), msg_changes, start_cursor, stamp)
        elif had_staged or "activeTurnId" in conv:
            was_closed_conv_cleanup = conversation_change(upd)
        if had_staged:
            had_business_settlement = True
    else:
        if conv.get("lifecycle") in ("active", "paused"):
            had_business_settlement = True
        upd.pop("pauseReason", None)
        upd.pop("pauseNote", None)
        upd.pop("activeTurnId", None)
        if will_be_closed:
            if had_staged:
                had_business_settlement = True
            upd["stagedEvents"] = []
            upd["lifecycle"] = "closed"
            upd["closedAt"] = stamp
            upd["updatedAt"] = stamp
            phase1_close_change = conversation_change(clone(upd))
            if msg_changes:
                phase2_msg_bundle = (clone(upd), msg_changes, start_cursor, stamp)
        else:
            # Global invariant: lifecycle == "idle" => stagedEvents == [].
            staged_event_offset: int | None = None
            if staged:
                staged_event_offset = len(msg_changes)
                se_ch, cursor = materialize_staged_events_locked(
                    tid,
                    staged,
                    start_index=cursor,
                    turn_id=active_turn_id or "cancelled",
                    request_id=active_req_id or "cancelled",
                )
                msg_changes.extend(se_ch)
                if len(se_ch) != len(staged):
                    staged_event_offset = None
                had_business_settlement = True
            upd["stagedEvents"] = []
            upd["lifecycle"] = "idle"
            upd["messageCount"] = cursor
            upd["updatedAt"] = stamp
            if msg_changes:
                # Preserve pre-settlement non-idle lifecycle (`active`/`paused`) and
                # `activeTurnId` across Phase 2 chunks while trimming `stagedEvents`
                # monotonically so NO intermediate commit violates `idle => stagedEvents == []`
                # or transitions to `idle` before Phase 3 settles running turns & delegations.
                p2_conv = clone(conv)
                p2_conv["messageCount"] = start_cursor
                p2_conv["updatedAt"] = stamp
                if conv.get("lifecycle") == "idle":
                    p2_conv["stagedEvents"] = []
                    staged_event_offset = None
                phase2_msg_bundle = (
                    p2_conv,
                    msg_changes,
                    start_cursor,
                    stamp,
                    staged_event_offset,
                )
            final_idle_conv_change = conversation_change(upd)

    # Materialize cancelled TurnRecord(s) AFTER final ``cursor`` (including unpaired tool
    # receipts and same-batch materialized ``stagedEvents``) so ``afterMessageIndex`` is exact,
    # and strictly BEFORE any conversation cleanup or idle transition.
    for t in running_turns:
        turn_rec: dict[str, Any] = {**t, "status": "cancelled", "finishedAt": stamp}
        if drv is not None:
            draft = drv.take_cancelled_partial_output(t["turnId"])
            if draft is not None:
                turn_rec["partialOutput"] = materialize_turn_partial_output(draft, cursor)
        phase3.append(turn_change(turn_rec))
    if drv is not None:
        drv.clear_cancelled_partial_output()
    if was_closed_conv_cleanup is not None:
        phase3.append(was_closed_conv_cleanup)

    return {
        "phase1_close_change": phase1_close_change,
        "phase2_msg_bundle": phase2_msg_bundle,
        "phase3_settlements": phase3,
        "final_idle_conv_change": final_idle_conv_change,
        "cancelled_hitl": cancelled_hitl,
        "had_business_settlement": had_business_settlement,
        "became_closed": became_closed,
        "reclaimed_pds": reclaimed_pds,
        "cancelled_running_tids": cancelled_running_tids,
        "has_preserved_follow_up": has_preserved_follow_up,
        "final_lifecycle": upd.get("lifecycle", "closed"),
    }


def settle_conversation_for_stop_locked(
    session: Any,
    tid: str,
    *,
    closing: bool,
    stamp: str,
    reclaim_queued_inputs: bool = True,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], bool, bool, list[dict[str, Any]], list[str]]:
    """Flat compatibility wrapper over ``collect_conversation_stop_settlement_locked``."""
    info = collect_conversation_stop_settlement_locked(
        session,
        tid,
        closing=closing,
        stamp=stamp,
        reclaim_queued_inputs=reclaim_queued_inputs,
    )
    changes: list[dict[str, Any]] = []
    if info["phase1_close_change"] is not None:
        changes.append(info["phase1_close_change"])
    if info["phase2_msg_bundle"] is not None:
        final_conv, msg_chs, start_cursor, b_stamp = info["phase2_msg_bundle"][:4]
        changes.extend(msg_chs)
        if info["final_idle_conv_change"] is None:
            upd_c = clone(final_conv)
            upd_c["messageCount"] = start_cursor + len(msg_chs)
            upd_c["updatedAt"] = b_stamp
            changes.append(conversation_change(upd_c))
    changes.extend(info["phase3_settlements"])
    if info["final_idle_conv_change"] is not None:
        changes.append(info["final_idle_conv_change"])
    return (
        changes,
        info["cancelled_hitl"],
        info["had_business_settlement"],
        info["became_closed"],
        info["reclaimed_pds"],
        info["cancelled_running_tids"],
    )


async def cancel_session_conversation(
    session: Any,
    cid: str,
    *,
    cascade_children: bool = True,
    reclaim_queued_inputs: bool = True,
    request_id: str | None = None,
    fingerprint: str | None = None,
    required_ancestor: str | None = None,
) -> dict[str, Any]:
    """Universal cancel: allowed even when drifted, atomic descendant guard, penetrates closed intermediates, never closes persistent."""
    session._ensure_open()
    cancelled_hitl: list[dict[str, Any]] = []
    ephemeral_closed_ids: list[str] = []
    drain_targets: list[str] = []

    resolved_fp = (
        fingerprint
        if fingerprint is not None
        else (
            canonical_directive_fingerprint(
                "cancel",
                [],
                {
                    "cascadeChildren": cascade_children,
                    "reclaimQueuedInputs": reclaim_queued_inputs,
                },
            )
            if request_id is not None
            else None
        )
    )

    while True:
        def _step_locked() -> tuple[str, list[str], dict[str, Any] | None]:
            conv = (
                session._peek_conversation(cid)
                if hasattr(session, "_peek_conversation")
                else session.get_conversation(cid)
            )
            if conv is None:
                raise ServiceError("conversation-not-found", 404, {"conversationId": cid})
            if required_ancestor is not None:
                if not session.conversations.is_descendant(required_ancestor, cid):
                    raise ServiceError(
                        "not-descendant",
                        403,
                        {"callerId": required_ancestor, "targetId": cid},
                    )
            if request_id is not None:
                existing_d = session._journal.records.get(directive_key(cid, request_id))
                if isinstance(existing_d, dict):
                    if existing_d.get("fingerprint") != resolved_fp:
                        raise ServiceError("request-id-conflict", 409, {"requestId": request_id})
                    return (
                        "replayed",
                        [],
                        {
                            "requestId": request_id,
                            "conversationId": cid,
                            "control": "cancel",
                            "commitSeq": existing_d["commitSeq"],
                            "replayed": True,
                        },
                    )

            if cascade_children:
                all_ids = [n["conversationId"] for n in session.conversations._subtree_nodes(cid)]
            else:
                all_ids = [cid]

            live_ids = [
                tid
                for tid in all_ids
                if (
                    ((d := session.drivers.get(tid)) is not None and d.is_running)
                    or session.compactor.is_running(tid)
                )
            ]
            if live_ids:
                return ("quiesce", all_ids, None)

            stamp = now()
            phase1_prio: list[dict[str, Any]] = []
            phase1_rest: list[dict[str, Any]] = []
            phase2_bundles: list[tuple[Any, ...]] = []
            phase3: list[dict[str, Any]] = []
            final_idle_conv_changes: list[dict[str, Any]] = []
            final_recs: list[dict[str, Any]] = []
            cancelled_convs: list[str] = []
            closed_ephemeral: set[str] = set()
            all_reclaimed_pds: list[dict[str, Any]] = []
            cancelled_turns_by_cid: list[tuple[str, str]] = []
            step_drain_targets: list[str] = []

            for tid in all_ids:
                t_conv = (
                    session._peek_conversation(tid)
                    if hasattr(session, "_peek_conversation")
                    else session.get_conversation(tid)
                )
                was_closed = t_conv is None or t_conv.get("lifecycle") == "closed"
                info = collect_conversation_stop_settlement_locked(
                    session,
                    tid,
                    closing=False,
                    stamp=stamp,
                    reclaim_queued_inputs=reclaim_queued_inputs,
                )
                has_any_change = bool(
                    info["phase1_close_change"] is not None
                    or info["phase2_msg_bundle"] is not None
                    or info["phase3_settlements"]
                    or info["final_idle_conv_change"] is not None
                )
                if info["phase1_close_change"] is not None:
                    if tid == cid:
                        phase1_prio.append(info["phase1_close_change"])
                    else:
                        phase1_rest.append(info["phase1_close_change"])
                if info["phase2_msg_bundle"] is not None:
                    phase2_bundles.append(info["phase2_msg_bundle"])
                phase3.extend(info["phase3_settlements"])
                if info["final_idle_conv_change"] is not None:
                    final_idle_conv_changes.append(info["final_idle_conv_change"])
                cancelled_hitl.extend(info["cancelled_hitl"])
                all_reclaimed_pds.extend(info["reclaimed_pds"])
                for rt_id in info["cancelled_running_tids"]:
                    cancelled_turns_by_cid.append((tid, rt_id))
                if not was_closed or has_any_change:
                    cancelled_convs.append(tid)
                if info["became_closed"]:
                    closed_ephemeral.add(tid)
                elif info["has_preserved_follow_up"] and info["final_lifecycle"] == "idle":
                    step_drain_targets.append(tid)

            # Settle delegations atomically in exact precedence order:
            # 1. Cancelled running turns -> status "cancelled" (real terminal outcome beats ephemeral close).
            settled_del_refs: set[str] = set()
            wg_remove_refs: list[str] = []
            cancel_outcome = build_cancelled_delegation_outcome("Target turn was cancelled.")
            for tid, rt_id in cancelled_turns_by_cid:
                t_del_ch, t_wg = build_turn_terminal_delegation_settlements(
                    session._journal.records,
                    target_cid=tid,
                    target_turn_id=rt_id,
                    status="cancelled",
                    outcome=cancel_outcome,
                    also_closing_target=False,
                    stamp=stamp,
                )
                for ch in t_del_ch:
                    dref = ch["id"][len("delegation:"):]
                    if dref not in settled_del_refs:
                        settled_del_refs.add(dref)
                        phase3.append(ch)
                wg_remove_refs.extend(t_wg)

            # 2. Ephemeral targets auto-closing -> remaining open delegations -> "closed".
            if closed_ephemeral:
                c_del_ch, c_wg = build_close_delegation_settlements(
                    session._journal.records,
                    closing_cids=closed_ephemeral,
                    stamp=stamp,
                    already_settled_refs=settled_del_refs,
                )
                for ch in c_del_ch:
                    dref = ch["id"][len("delegation:"):]
                    if dref not in settled_del_refs:
                        settled_del_refs.add(dref)
                        phase3.append(ch)
                wg_remove_refs.extend(c_wg)

            # 3. Remaining reclaimed queued delegation PDs on persistent targets -> "cancelled".
            if all_reclaimed_pds:
                r_del_ch, r_wg = build_reclaimed_queued_delegation_settlements(
                    session._journal.records,
                    all_reclaimed_pds,
                    stamp=stamp,
                    already_settled_refs=settled_del_refs,
                )
                for ch in r_del_ch:
                    dref = ch["id"][len("delegation:"):]
                    if dref not in settled_del_refs:
                        settled_del_refs.add(dref)
                        phase3.append(ch)
                wg_remove_refs.extend(r_wg)

            # Transition persistent conversations to `lifecycle: "idle"` strictly AFTER ALL
            # turn, HITL, pending-directive, and delegation settlements so a crash between
            # multi-batch chunks can NEVER leave an `idle` conversation with a stranded
            # `running` turn or unsettled `delegation:*`.
            phase3.extend(final_idle_conv_changes)

            if closed_ephemeral:
                ephemeral_closed_ids.extend(closed_ephemeral)
                fg_ch = maybe_reset_foreground_on_close(
                    session._journal.records, closed_ephemeral, stamp=stamp
                )
                if fg_ch is not None:
                    phase1_prio.append(fg_ch)

            final_receipt_builder = None
            if request_id is not None:
                assert resolved_fp is not None
                fp = resolved_fp

                def _build_cancel_receipt(commit_seq: int) -> list[dict[str, Any]]:
                    return [
                        directive_change({
                            "conversationId": cid,
                            "requestId": request_id,
                            "control": "cancel",
                            "fingerprint": fp,
                            "commitSeq": commit_seq,
                            "createdAt": stamp,
                        })
                    ]

                final_receipt_builder = _build_cancel_receipt

            if phase1_prio or phase1_rest or phase2_bundles or phase3 or final_recs or final_receipt_builder is not None:
                seq = commit_bounded_settlement_batches(
                    session,
                    phase1_priority=phase1_prio,
                    phase1_rest=phase1_rest,
                    phase2_per_conv_messages=phase2_bundles,
                    phase3_settlements=phase3,
                    final_receipt_changes=final_recs,
                    final_receipt_builder=final_receipt_builder,
                    emit_safe_point=True,
                    kind="conversation-turn",
                )
            else:
                seq = session._journal.seq
            if wg_remove_refs:
                session.wait_graph.remove_delegations(list(dict.fromkeys(wg_remove_refs)))
            drain_targets.extend(step_drain_targets)
            return (
                "done",
                all_ids,
                {
                    "conversationId": cid,
                    "cancelledConversations": cancelled_convs,
                    "commitSeq": seq,
                    **({"requestId": request_id} if request_id is not None else {}),
                },
            )

        action, ids_snapshot, res = await session.run_with_commit_lock(_step_locked)
        if action == "replayed":
            assert res is not None
            return res
        if action == "done":
            assert res is not None
            break

        for tid in ids_snapshot:
            drv = session.drivers.get(tid)
            if drv is not None and drv.is_running:
                await drv.abort_for_cancel()
            await session.compactor.cancel_conversation(tid)

    if cancelled_hitl:
        session.interactions.finalize_settled_records(cancelled_hitl)
    session.notify_state_change()
    if ephemeral_closed_ids:
        await session._stop_background_tasks_shielded(ephemeral_closed_ids)
    for tid in drain_targets:
        session.schedule_post_turn_drain(tid)
    return res


async def terminate_conversation_subtree(
    session: Any,
    conversation_id: str,
    *,
    required_ancestor: str | None = None,
) -> dict[str, Any]:
    """Convergent, race-free, cancellation-safe subtree terminate kernel shared by host API & ``conversation_terminate``.

    Returns ``{"record": ConversationRecord, "closedSubtreeCount": int, "alreadyClosed": bool}``.
    """
    session.ensure_compatible()

    marked_ids: set[str] = set()

    def _mark_closing_locked(ids: list[str]) -> None:
        for cid in ids:
            if cid not in marked_ids:
                marked_ids.add(cid)
                session._closing_conversations[cid] = session._closing_conversations.get(cid, 0) + 1

    def _release_closing_sync() -> bool:
        had_marked = bool(marked_ids)
        for cid in marked_ids:
            cur = session._closing_conversations.get(cid, 0) - 1
            if cur <= 0:
                session._closing_conversations.pop(cid, None)
            else:
                session._closing_conversations[cid] = cur
        marked_ids.clear()
        return had_marked

    cancelled_hitl: list[dict[str, Any]] = []
    cleanup_bg_ids: list[str] = []
    result_payload: dict[str, Any] | None = None
    did_settle = False

    try:
        while True:
            def _step_locked() -> tuple[str, list[str], dict[str, Any] | None]:
                conv = session.get_conversation(conversation_id)
                if conv is None:
                    raise ServiceError("conversation-not-found", 404, {"conversationId": conversation_id})
                root_id = session.root_conversation_id()
                if conversation_id == root_id:
                    raise ServiceError("cannot-close-root", 409, {"conversationId": root_id})
                if required_ancestor is not None:
                    if not session.conversations.is_descendant(required_ancestor, conversation_id):
                        raise ServiceError(
                            "not-descendant",
                            403,
                            {"callerId": required_ancestor, "targetId": conversation_id},
                        )

                subtree = session.conversations._subtree_nodes(conversation_id)
                all_ids = [n["conversationId"] for n in subtree]
                _mark_closing_locked(all_ids)

                # Quiesce ALL subtree nodes (including already-closed intermediates) BEFORE fast-return!
                live_ids = [
                    tid
                    for tid in all_ids
                    if (
                        ((d := session.drivers.get(tid)) is not None and d.is_running)
                        or session.compactor.is_running(tid)
                    )
                ]
                if live_ids:
                    return ("quiesce", all_ids, None)

                stamp = now()
                phase1_prio: list[dict[str, Any]] = []
                phase1_rest: list[dict[str, Any]] = []
                phase2_bundles: list[tuple[Any, ...]] = []
                phase3: list[dict[str, Any]] = []
                had_business_settlement = False
                closed_count = 0

                for tid in all_ids:
                    info = collect_conversation_stop_settlement_locked(
                        session, tid, closing=True, stamp=stamp
                    )
                    if info["phase1_close_change"] is not None:
                        if tid == conversation_id:
                            phase1_prio.append(info["phase1_close_change"])
                        else:
                            phase1_rest.append(info["phase1_close_change"])
                    if info["phase2_msg_bundle"] is not None:
                        phase2_bundles.append(info["phase2_msg_bundle"])
                    phase3.extend(info["phase3_settlements"])
                    cancelled_hitl.extend(info["cancelled_hitl"])
                    if info["had_business_settlement"]:
                        had_business_settlement = True
                    if info["became_closed"]:
                        closed_count += 1

                # OTP DOWN: atomically settle all open delegations targeting the closed subtree.
                del_changes, wg_remove_refs = build_close_delegation_settlements(
                    session._journal.records,
                    closing_cids=set(all_ids),
                    stamp=stamp,
                )
                if del_changes:
                    phase3.extend(del_changes)
                    had_business_settlement = True

                fg_ch = maybe_reset_foreground_on_close(
                    session._journal.records, set(all_ids), stamp=stamp
                )
                if fg_ch is not None:
                    phase1_prio.append(fg_ch)

                existing_intent_ids = [
                    tid
                    for tid in all_ids
                    if isinstance(
                        (ri := session._journal.records.get(subtree_close_key(tid))),
                        dict,
                    )
                    and ri.get("status") == "closing"
                ]
                if phase1_prio or phase1_rest or phase2_bundles or phase3 or existing_intent_ids:
                    commit_bounded_settlement_batches(
                        session,
                        phase1_priority=phase1_prio,
                        phase1_rest=phase1_rest,
                        phase2_per_conv_messages=phase2_bundles,
                        phase3_settlements=phase3,
                        final_receipt_changes=(
                            [subtree_close_clear_change(tid) for tid in existing_intent_ids]
                            if existing_intent_ids
                            else None
                        ),
                        multi_batch_intent_open=[
                            subtree_close_change(conversation_id, started_at=stamp)
                        ],
                        multi_batch_intent_close=[subtree_close_clear_change(conversation_id)],
                        emit_safe_point=had_business_settlement or bool(existing_intent_ids),
                        kind="conversation-turn",
                    )

                if wg_remove_refs:
                    session.wait_graph.remove_delegations(wg_remove_refs)

                final_rec = session.get_conversation(conversation_id)
                assert final_rec is not None
                return (
                    "done",
                    all_ids,
                    {
                        "record": clone(final_rec),
                        "closedSubtreeCount": closed_count,
                        "alreadyClosed": closed_count == 0,
                    },
                )

            action, ids_snapshot, payload = await session.run_with_commit_lock(_step_locked)
            if action == "done":
                assert payload is not None
                result_payload = payload
                cleanup_bg_ids = ids_snapshot
                did_settle = True
                break

            for tid in ids_snapshot:
                drv = session.drivers.get(tid)
                if drv is not None and drv.is_running:
                    await drv.abort_for_cancel()
                await session.compactor.cancel_conversation(tid)
    finally:
        had_marked = _release_closing_sync()
        if cancelled_hitl:
            session.interactions.finalize_settled_records(cancelled_hitl)
        if did_settle or had_marked:
            session.notify_state_change()

    if cleanup_bg_ids:
        await session._stop_background_tasks_shielded(cleanup_bg_ids)
    assert result_payload is not None
    return result_payload
