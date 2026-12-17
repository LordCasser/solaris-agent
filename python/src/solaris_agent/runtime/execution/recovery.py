"""Two-phase explicit crash recovery convergence (SIGKILL)."""

import asyncio
import json
from typing import Any

from ...records.attempt import attempt_change
from ...records.conversation import (
    CONVERSATION_PREFIX,
    build_cancelled_inbox_tombstone,
    build_cancelled_pending_directive_tombstone,
    conversation_change,
    conversation_key,
    find_open_subtree_close_targets,
    find_open_subtree_reparents,
    inbox_change,
    load_conversation_messages,
    load_conversation_turns,
    load_pending_directives,
    maybe_reset_foreground_on_close,
    message_change,
    message_key,
    parse_pending_directive_key,
    pending_directive_change,
    pending_directive_key,
    subtree_close_clear_change,
    subtree_reparent_clear_change,
    turn_change,
    turn_key,
)
from ...records.delegation import (
    build_cancelled_delegation_outcome,
    build_failed_delegation_outcome,
    delegation_change,
    load_all_delegations,
    settle_delegation_record,
)
from ...records.interaction import interaction_change, load_interactions
from ...records.runtime_event import materialize_staged_events_locked
from ...util.ids import new_ref
from ...util.json_copy import clone
from ...util.time import expired, now
from ..collaboration.inbox import load_queued_inbox
from ..collaboration.settlement import (
    build_close_delegation_settlements,
    build_pause_delegation_settlements,
    build_turn_terminal_delegation_settlements,
)
from ..interaction import (
    approval_denied_receipt,
    approval_timeout_receipt,
    ask_user_fail_timeout_receipt,
    ask_user_timeout_receipt,
)
from ..tools.records import call_change, error_content, is_persisted_call_replay_safe
from .commit_batches import commit_bounded_changes, commit_bounded_settlement_batches


def pair_unpaired_calls_locked(host: Any, cid: str, turn_id: str, request_id: str) -> None:
    """Pair ALL unpaired assistant toolCalls in original declaration order using persisted CallRecords."""
    conv = host.get_conversation(cid)
    if (
        not isinstance(conv, dict)
        or conv.get("lifecycle") == "closed"
        or (hasattr(host, "is_closing") and host.is_closing(cid))
    ):
        return
    sec = getattr(host._journal, "secondary_meta", None)
    if sec is not None:
        unpaired_refs, assistant_indices = sec.find_unpaired_tool_refs(cid)
        if not unpaired_refs:
            return
        msgs = [
            m
            for idx in assistant_indices
            if isinstance((m := host._journal.records.get(message_key(cid, idx))), dict)
        ]
        paired_refs: set[str] = set()
    else:
        msgs = load_conversation_messages(host._journal.records, cid)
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
                call_obj = host._journal.records.get(f"call:{cref}")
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
        phase1_priority: list[dict[str, Any]] = []
        phase1_rest: list[dict[str, Any]] = []
        phase2_per_conv_messages: list[tuple[Any, ...]] = []
        phase3_settlements: list[dict[str, Any]] = []
        final_idle_conv_changes: list[dict[str, Any]] = []
        live_running_cids = {cid for cid, d in host.drivers.items() if d.is_running}
        closing_cids = {
            cid
            for cid, cnt in getattr(host, "_closing_conversations", {}).items()
            if cnt > 0
        }
        skip_cids = live_running_cids | closing_cids
        root_cid = host.root_conversation_id() if hasattr(host, "root_conversation_id") else None

        sec = getattr(host._journal, "secondary_meta", None)
        conv_keys = (
            list(sec.active_conversation_keys)
            if sec is not None
            else [k for k in host._journal.records if k.startswith(CONVERSATION_PREFIX)]
        )

        # Converge any interrupted chunked `subtree-reparent:<targetId>` intent BEFORE
        # main recovery so all descendants have exact tightened depth/remainingDepth.
        open_reparents = find_open_subtree_reparents(host._journal.records)
        reparent_recovered_cids: list[str] = []
        if open_reparents:
            children_by_parent: dict[str, list[str]] = {}
            for key in conv_keys:
                val = host._journal.records.get(key)
                if not isinstance(val, dict):
                    continue
                p_id = val.get("parentId")
                if isinstance(p_id, str) and p_id:
                    children_by_parent.setdefault(p_id, []).append(val["conversationId"])
            for kids in children_by_parent.values():
                kids.sort()

            for target_id, rep_rec in sorted(open_reparents.items()):
                sub_ids: list[str] = []
                scan_q: list[str] = [target_id]
                scan_seen: set[str] = set()
                while scan_q:
                    cur_s = scan_q.pop(0)
                    if cur_s in scan_seen:
                        continue
                    scan_seen.add(cur_s)
                    sub_ids.append(cur_s)
                    scan_q.extend(children_by_parent.get(cur_s, ()))
                if set(sub_ids) & skip_cids:
                    continue

                target_conv = host._journal.records.get(conversation_key(target_id))
                reparent_changes: list[dict[str, Any]] = []
                if isinstance(target_conv, dict):
                    exp_parent = rep_rec.get("newParentId")
                    exp_depth = rep_rec.get("newDepth")
                    exp_rem = rep_rec.get("newRemainingDepth")
                    eff_depth = exp_depth if type(exp_depth) is int else target_conv["depth"]
                    eff_rem = exp_rem if type(exp_rem) is int else target_conv["remainingDepth"]
                    eff_parent = exp_parent if isinstance(exp_parent, str) else target_conv.get("parentId")
                    if (
                        target_conv.get("parentId") != eff_parent
                        or target_conv.get("depth") != eff_depth
                        or target_conv.get("remainingDepth") != eff_rem
                    ):
                        upd_t = clone(target_conv)
                        upd_t["parentId"] = eff_parent
                        upd_t["depth"] = eff_depth
                        upd_t["remainingDepth"] = eff_rem
                        upd_t["updatedAt"] = stamp
                        reparent_changes.append(conversation_change(upd_t))
                        if target_id not in reparent_recovered_cids:
                            reparent_recovered_cids.append(target_id)

                    bfs_q: list[tuple[str, int, int]] = [(target_id, eff_rem, eff_depth)]
                    bfs_seen: set[str] = {target_id}
                    while bfs_q:
                        cur_cid, parent_rem, parent_depth = bfs_q.pop(0)
                        for child_id in children_by_parent.get(cur_cid, ()):
                            if child_id in bfs_seen:
                                continue
                            bfs_seen.add(child_id)
                            child_rec = host._journal.records.get(conversation_key(child_id))
                            if not isinstance(child_rec, dict):
                                continue
                            child_prof = host._surface.profiles.get(child_rec["profileKey"])
                            own_max = (
                                (child_prof.delegation or {}).get("maxDepth", 0)
                                if child_prof is not None
                                else child_rec["remainingDepth"]
                            )
                            next_depth = parent_depth + 1
                            next_rem = min(child_rec["remainingDepth"], max(0, parent_rem - 1), own_max)
                            if (
                                child_rec.get("depth") != next_depth
                                or child_rec.get("remainingDepth") != next_rem
                            ):
                                upd_c = clone(child_rec)
                                upd_c["depth"] = next_depth
                                upd_c["remainingDepth"] = next_rem
                                upd_c["updatedAt"] = stamp
                                reparent_changes.append(conversation_change(upd_c))
                                if child_id not in reparent_recovered_cids:
                                    reparent_recovered_cids.append(child_id)
                            bfs_q.append((child_id, next_rem, next_depth))

                if target_id not in reparent_recovered_cids:
                    reparent_recovered_cids.append(target_id)
                commit_bounded_changes(
                    host,
                    reparent_changes,
                    tail_changes=[subtree_reparent_clear_change(target_id)],
                    emit_safe_point=True,
                    kind="conversation-turn",
                )

        open_subtree_targets = find_open_subtree_close_targets(host._journal.records)
        subtree_close_cids: set[str] = set()
        subtree_members_by_target: dict[str, set[str]] = {t: {t} for t in open_subtree_targets}
        if open_subtree_targets:
            for key in conv_keys:
                val = host._journal.records.get(key)
                if not isinstance(val, dict):
                    continue
                cid_i = val["conversationId"]
                cur_id: str | None = cid_i
                seen_anc: set[str] = set()
                while isinstance(cur_id, str) and cur_id and cur_id not in seen_anc:
                    if cur_id in open_subtree_targets:
                        subtree_members_by_target[cur_id].add(cid_i)
                        if cid_i not in skip_cids:
                            subtree_close_cids.add(cid_i)
                    seen_anc.add(cur_id)
                    c_rec = host._journal.records.get(conversation_key(cur_id))
                    if not isinstance(c_rec, dict):
                        break
                    p_id = c_rec.get("parentId")
                    cur_id = p_id if isinstance(p_id, str) and p_id else None

        closed_cids_on_disk: set[str] = set()
        for key in conv_keys:
            val = host._journal.records.get(key)
            if isinstance(val, dict):
                cid = val["conversationId"]
                if cid not in skip_cids and (
                    val.get("lifecycle") == "closed" or cid in subtree_close_cids
                ):
                    closed_cids_on_disk.add(cid)

        pending_all = [
            rec
            for rec in load_interactions(host._journal.records, status="pending")
            if rec["conversationId"] not in skip_cids
        ]
        expired_ids: dict[str, dict[str, Any]] = {}
        cancelled_closed_inter_ids: dict[str, dict[str, Any]] = {}
        unexpired_by_id: dict[str, dict[str, Any]] = {}
        unexpired_by_cid: dict[str, list[dict[str, Any]]] = {}
        closed_swept_cids: set[str] = set()

        for rec in pending_all:
            rec_cid = rec["conversationId"]
            if rec_cid in closed_cids_on_disk:
                cancel_rec = {**rec, "status": "cancelled", "settledAt": stamp}
                phase3_settlements.append(interaction_change(cancel_rec))
                cancelled_closed_inter_ids[rec["interactionId"]] = cancel_rec
                expired_hitl_recs.append(cancel_rec)
                closed_swept_cids.add(rec_cid)
            elif expired(rec["expiresAt"]):
                exp_rec = {**rec, "status": "expired", "settledAt": stamp}
                phase3_settlements.append(interaction_change(exp_rec))
                expired_ids[rec["interactionId"]] = exp_rec
                expired_hitl_recs.append(exp_rec)
            else:
                unexpired_by_id[rec["interactionId"]] = rec
                unexpired_by_cid.setdefault(rec_cid, []).append(rec)

        updated_calls: dict[str, dict[str, Any]] = {}
        running_call_keys = (
            [f"call:{cref}" for cref in list(sec.active_running_calls)]
            if sec is not None
            else [k for k in host._journal.records if k.startswith("call:")]
        )
        for key in running_call_keys:
            val = host._journal.records.get(key)
            if not isinstance(val, dict):
                continue
            call_cid = val.get("conversationId")
            if call_cid in skip_cids:
                continue
            if val.get("status") != "running":
                continue
            iid = val.get("interactionId")
            if iid and iid in unexpired_by_id:
                continue
            resolved_inter: dict[str, Any] | None = None
            if iid and call_cid not in closed_cids_on_disk:
                settled_inter = host._journal.records.get(f"interaction:{iid}")
                if isinstance(settled_inter, dict) and settled_inter.get("status") == "resolved":
                    call_conv = (
                        host._journal.records.get(f"conversation:{call_cid}")
                        if isinstance(call_cid, str)
                        else None
                    )
                    if isinstance(call_conv, dict) and call_conv.get("lifecycle") == "paused":
                        if not (
                            settled_inter.get("kind") == "tool_approval"
                            and bool(val.get("dispatchStarted", False))
                        ):
                            continue
                    resolved_inter = settled_inter
            if iid and iid in cancelled_closed_inter_ids:
                c_inter = cancelled_closed_inter_ids[iid]
                if c_inter.get("kind") == "tool_approval":
                    upd_call = {
                        **val,
                        "status": "not-executed",
                        "error": {"code": "cancelled"},
                        "receiptContent": error_content(
                            "cancelled", "Tool approval cancelled because conversation closed."
                        ),
                        "receiptIsError": True,
                        "finishedAt": stamp,
                    }
                else:
                    upd_call = {
                        **val,
                        "status": "failed",
                        "error": {"code": "cancelled"},
                        "receiptContent": error_content(
                            "cancelled", "ask_user cancelled because conversation closed."
                        ),
                        "receiptIsError": True,
                        "finishedAt": stamp,
                    }
            elif iid and iid in expired_ids:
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
            elif resolved_inter is not None and resolved_inter.get("kind") == "ask_user":
                res_obj = resolved_inter.get("resolution")
                res_payload = {
                    "status": "answered",
                    "interactionId": iid,
                    **(res_obj if isinstance(res_obj, dict) else {}),
                }
                upd_call = {
                    **val,
                    "status": "succeeded",
                    "receiptContent": json.dumps(res_payload, ensure_ascii=False, separators=(",", ":")),
                    "receiptIsError": False,
                    "evidence": {"value": res_payload},
                    "finishedAt": stamp,
                }
                upd_call.pop("error", None)
            elif (
                resolved_inter is not None
                and resolved_inter.get("kind") == "tool_approval"
                and isinstance(resolved_inter.get("resolution"), dict)
                and resolved_inter["resolution"].get("approved") is False
            ):
                res_obj = resolved_inter["resolution"]
                reason = res_obj.get("reason") if isinstance(res_obj.get("reason"), str) else None
                upd_call = {
                    **val,
                    "status": "failed",
                    "error": {"code": "approval-denied", **({"message": reason} if reason else {})},
                    "receiptContent": approval_denied_receipt(reason),
                    "receiptIsError": True,
                    "finishedAt": stamp,
                }
            else:
                dispatched = bool(val.get("dispatchStarted", False))
                if not dispatched:
                    upd_call = {
                        **val,
                        "status": "not-executed",
                        "error": {"code": "not-executed"},
                        "receiptContent": error_content(
                            "not-executed", "Tool call was interrupted before execution started."
                        ),
                        "receiptIsError": True,
                        "finishedAt": stamp,
                    }
                elif is_persisted_call_replay_safe(val):
                    upd_call = {
                        **val,
                        "status": "failed",
                        "error": {"code": "interrupted-by-crash"},
                        "receiptContent": error_content(
                            "interrupted-by-crash", "Tool call interrupted by process crash."
                        ),
                        "receiptIsError": True,
                        "finishedAt": stamp,
                    }
                else:
                    uncertain_msg = (
                        "Tool call was interrupted by process crash after dispatch started; "
                        "external side effect is uncertain."
                    )
                    upd_call = {
                        **val,
                        "status": "failed",
                        "effectUncertain": True,
                        "error": {
                            "code": "interrupted-unknown",
                            "message": uncertain_msg,
                            "effectUncertain": True,
                        },
                        "receiptContent": error_content("interrupted-unknown", uncertain_msg),
                        "receiptIsError": True,
                        "finishedAt": stamp,
                    }
            updated_calls[val["callRef"]] = upd_call
            phase3_settlements.append(call_change(upd_call))
            if call_cid in closed_cids_on_disk:
                closed_swept_cids.add(call_cid)

        # Settle any orphaned pending attempt:* records (any number >= 1) on non-live, non-closing conversations.
        if sec is not None:
            for att_key, att_meta in list(sec.attempts_latest.items()):
                if att_meta.get("status") != "pending":
                    continue
                att_cid = att_meta.get("conversationId")
                if att_cid in skip_cids:
                    continue
                att_seq = sec.latest_non_null_seq.get(att_key)
                if att_seq is None:
                    att_seq = sec.latest_seq.get(att_key)
                full_att = (
                    host._journal.read_record_at_seq(att_key, att_seq)
                    if att_seq is not None and hasattr(host._journal, "read_record_at_seq")
                    else None
                )
                if not isinstance(full_att, dict):
                    full_att = host._journal.records.get(att_key)
                if (
                    isinstance(full_att, dict)
                    and full_att.get("status") == "pending"
                    and full_att.get("conversationId") not in skip_cids
                    and isinstance(full_att.get("requestRef"), str)
                    and type(full_att.get("number")) is int
                ):
                    phase3_settlements.append(
                        attempt_change({
                            **full_att,
                            "status": "failed",
                            "error": {"code": "interrupted-by-crash"},
                            "finishedAt": stamp,
                        })
                    )
                    if att_cid in closed_cids_on_disk:
                        closed_swept_cids.add(att_cid)
        else:
            for att_key in list(host._journal.records):
                if not att_key.startswith("attempt:"):
                    continue
                full_att = host._journal.records.get(att_key)
                if (
                    isinstance(full_att, dict)
                    and full_att.get("status") == "pending"
                    and full_att.get("conversationId") not in skip_cids
                    and isinstance(full_att.get("requestRef"), str)
                    and type(full_att.get("number")) is int
                ):
                    phase3_settlements.append(
                        attempt_change({
                            **full_att,
                            "status": "failed",
                            "error": {"code": "interrupted-by-crash"},
                            "finishedAt": stamp,
                        })
                    )
                    if full_att.get("conversationId") in closed_cids_on_disk:
                        closed_swept_cids.add(full_att["conversationId"])

        recovered_convs: list[str] = list(reparent_recovered_cids)
        ephemeral_closed_ids: set[str] = set()
        settled_delegation_refs: set[str] = set()
        cancelled_pd_keys: set[str] = set()
        paused_surviving_turns: set[tuple[str, str]] = set()
        skipped_paused_inter_ids: set[str] = set()
        compatible = host.implementation_info()["compatible"]
        for key in conv_keys:
            val = host._journal.records.get(key)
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
                        if isinstance((m := host._journal.records.get(message_key(cid, idx))), dict)
                    ]
                paired_refs: set[str] = set()
            else:
                msgs = load_conversation_messages(host._journal.records, cid)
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

            running_tid = host._journal.active_running_turn_id(cid) if sec is not None else None
            if sec is not None:
                raw_rt = host._journal.records.get(turn_key(cid, running_tid)) if running_tid else None
                running_turn = raw_rt if isinstance(raw_rt, dict) and raw_rt.get("status") == "running" else None
            else:
                turns = load_conversation_turns(host._journal.records, cid)
                running_turn = next((t for t in reversed(turns) if t.get("status") == "running"), None)

            resolved_unpaired_items: list[tuple[dict[str, Any], dict[str, Any]]] = []
            if has_unpaired and val.get("lifecycle") == "paused" and cid not in subtree_close_cids:
                for cref in sorted(unpaired_refs):
                    if cref in live_call_refs:
                        continue
                    c_chk = host._journal.records.get(f"call:{cref}")
                    if (
                        isinstance(c_chk, dict)
                        and c_chk.get("status") == "running"
                        and isinstance(c_chk.get("interactionId"), str)
                    ):
                        i_chk = host._journal.records.get(f"interaction:{c_chk['interactionId']}")
                        if isinstance(i_chk, dict) and i_chk.get("status") == "resolved":
                            resolved_unpaired_items.append((c_chk, i_chk))

            if (has_live_unpaired and live_pending) or resolved_unpaired_items:
                if val.get("lifecycle") == "paused" and val.get("pauseReason") != "implementation-drift":
                    # Preserve explicit user_interrupt / quota_paused / host_pause — NEVER silently wake!
                    for inter in live_pending:
                        skipped_paused_inter_ids.add(inter["interactionId"])
                    if running_turn is not None and val.get("activeTurnId") in (None, running_turn["turnId"]):
                        paused_surviving_turns.add((cid, running_turn["turnId"]))
                    continue
                if compatible:
                    first_inter_tid = (
                        live_pending[0]["turnId"]
                        if (has_live_unpaired and live_pending)
                        else resolved_unpaired_items[0][1]["turnId"]
                    )
                    t_id = running_turn["turnId"] if running_turn else first_inter_tid
                    r_id = running_turn["requestId"] if running_turn else new_ref()
                    if running_turn is None and not isinstance(host._journal.records.get(turn_key(cid, t_id)), dict):
                        phase3_settlements.append(
                            turn_change({
                                "turnId": t_id,
                                "conversationId": cid,
                                "requestId": r_id,
                                "status": "running",
                                "createdAt": stamp,
                            })
                        )
                    if (
                        val.get("lifecycle") != "active"
                        or val.get("activeTurnId") != t_id
                        or "pauseReason" in val
                        or "pauseNote" in val
                    ):
                        upd = clone(val)
                        upd["lifecycle"] = "active"
                        upd["activeTurnId"] = t_id
                        upd.pop("pauseReason", None)
                        upd.pop("pauseNote", None)
                        upd["updatedAt"] = stamp
                        phase1_rest.append(conversation_change(upd))
                    pending_items = []
                    for inter in live_pending:
                        c_obj = host._journal.records.get(f"call:{inter['callRef']}")
                        if isinstance(c_obj, dict):
                            fut = host.interactions.attach_recovered_pending(inter)
                            pending_items.append({"call": clone(c_obj), "interaction": clone(inter), "settled": fut})
                    if resolved_unpaired_items:
                        loop_now = asyncio.get_running_loop()
                        for c_obj, settled_inter in resolved_unpaired_items:
                            done_fut: asyncio.Future[dict[str, Any]] = loop_now.create_future()
                            done_fut.set_result(clone(settled_inter))
                            pending_items.append(
                                {"call": clone(c_obj), "interaction": clone(settled_inter), "settled": done_fut}
                            )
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
                    phase1_rest.append(conversation_change(upd))
                # Recovery delegation case (3): WUNTRACED pause settles running & queued delegations.
                p_del_changes, _ = build_pause_delegation_settlements(
                    host._journal.records,
                    target_cid=cid,
                    pause_reason="implementation-drift",
                    stamp=stamp,
                )
                for ch in p_del_changes:
                    ch_id = ch["id"]
                    if ch_id.startswith("delegation:"):
                        dref = ch_id[len("delegation:"):]
                        if dref in settled_delegation_refs:
                            continue
                        settled_delegation_refs.add(dref)
                    elif parse_pending_directive_key(ch_id) is not None:
                        if ch_id in cancelled_pd_keys:
                            continue
                        cancelled_pd_keys.add(ch_id)
                    phase3_settlements.append(ch)
                if running_turn is not None and val.get("activeTurnId") in (None, running_turn["turnId"]):
                    paused_surviving_turns.add((cid, running_turn["turnId"]))
                recovered_convs.append(cid)
                continue

            start_cursor = int(val["messageCount"])
            cursor = start_cursor
            conv_msg_changes: list[dict[str, Any]] = []
            if has_unpaired:
                for m in unpaired_assistant_msgs:
                    if m.get("role") == "assistant" and m.get("toolCalls"):
                        for tc in m["toolCalls"]:
                            cref = tc.get("callRef")
                            if not cref or cref in paired_refs or cref not in unpaired_refs:
                                continue
                            paired_refs.add(cref)
                            c_obj = updated_calls.get(cref) or host._journal.records.get(f"call:{cref}")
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
                                        phase3_settlements.append(call_change(upd_sched_call))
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
                            conv_msg_changes.append(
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

            added_receipts = bool(conv_msg_changes)

            # Resumable batched close recovery: sweep any leftover work on an already-'closed'
            # conversation OR seal & sweep any descendant covered by an open durable subtree-close intent.
            if val["lifecycle"] == "closed" or cid in subtree_close_cids:
                becoming_closed = val.get("lifecycle") != "closed"
                closed_dirty = becoming_closed or added_receipts or (cid in closed_swept_cids)
                if sec is not None:
                    running_tids = list(sec.active_running_turns.get(cid, ()))
                    closed_running_turns = [
                        t
                        for tid in running_tids
                        if isinstance((t := host._journal.records.get(turn_key(cid, tid))), dict)
                        and t.get("status") == "running"
                    ]
                else:
                    closed_running_turns = [
                        t for t in load_conversation_turns(host._journal.records, cid) if t.get("status") == "running"
                    ]
                for rt in closed_running_turns:
                    phase3_settlements.append(
                        turn_change({
                            **rt,
                            "status": "cancelled",
                            "code": "cancelled",
                            "error": {"code": "cancelled", "message": "Conversation closed."},
                            "finishedAt": stamp,
                        })
                    )
                    closed_dirty = True
                for pd in load_pending_directives(host._journal.records, cid, only_queued=True):
                    pd_k = pending_directive_key(cid, pd["requestId"])
                    if pd_k not in cancelled_pd_keys:
                        phase3_settlements.append(
                            pending_directive_change(
                                build_cancelled_pending_directive_tombstone(pd, cancelled_at=stamp)
                            )
                        )
                        cancelled_pd_keys.add(pd_k)
                        closed_dirty = True
                for im in load_queued_inbox(host._journal.records, cid):
                    phase3_settlements.append(
                        inbox_change(cid, build_cancelled_inbox_tombstone(im, cancelled_at=stamp))
                    )
                    closed_dirty = True
                needs_conv_cleanup = becoming_closed or bool(
                    val.get("stagedEvents")
                    or val.get("activeTurnId") is not None
                    or val.get("pauseReason") is not None
                    or val.get("pauseNote") is not None
                )
                if added_receipts or needs_conv_cleanup:
                    upd = clone(val)
                    if becoming_closed:
                        upd["lifecycle"] = "closed"
                        upd["closedAt"] = val.get("closedAt") or stamp
                    upd.pop("activeTurnId", None)
                    upd.pop("pauseReason", None)
                    upd.pop("pauseNote", None)
                    upd["stagedEvents"] = []
                    upd["updatedAt"] = stamp
                    if added_receipts:
                        if becoming_closed:
                            p1_conv = clone(upd)
                            p1_conv["messageCount"] = start_cursor
                            phase1_rest.append(conversation_change(p1_conv))
                        phase2_per_conv_messages.append((upd, conv_msg_changes, start_cursor, stamp))
                    elif becoming_closed:
                        phase1_rest.append(conversation_change(upd))
                    else:
                        phase1_priority.append(conversation_change(upd))
                    closed_dirty = True
                if closed_dirty:
                    recovered_convs.append(cid)
                continue

            if val["lifecycle"] == "active":
                had_offline_expired = any(r["conversationId"] == cid for r in expired_hitl_recs)
                if had_offline_expired and running_turn is not None and host.implementation_info()["compatible"]:
                    if added_receipts or val.get("activeTurnId") != running_turn["turnId"]:
                        upd = clone(val)
                        upd["activeTurnId"] = running_turn["turnId"]
                        upd["updatedAt"] = stamp
                        if added_receipts:
                            phase2_per_conv_messages.append((upd, conv_msg_changes, start_cursor, stamp))
                        else:
                            phase1_rest.append(conversation_change(upd))
                    resume_launches.append({
                        "cid": cid,
                        "turn_id": running_turn["turnId"],
                        "request_id": running_turn["requestId"],
                        "pending_calls": None,
                    })
                    recovered_convs.append(cid)
                    continue

                is_ephemeral = (val.get("retention") == "ephemeral") and (cid != root_cid)
                if running_turn is not None:
                    phase3_settlements.append(
                        turn_change({
                            **running_turn,
                            "status": "failed",
                            "code": "interrupted-by-crash",
                            "error": {"code": "interrupted-by-crash", "message": "Turn interrupted by crash."},
                            "finishedAt": stamp,
                        })
                    )
                    # Recovery delegation cases (1) & (2): running delegation -> failed;
                    # if ephemeral auto-closing, other queued delegations -> closed.
                    t_del_changes, _ = build_turn_terminal_delegation_settlements(
                        host._journal.records,
                        target_cid=cid,
                        target_turn_id=running_turn["turnId"],
                        status="failed",
                        outcome=build_failed_delegation_outcome(
                            "interrupted-by-crash", "Turn interrupted by crash."
                        ),
                        also_closing_target=is_ephemeral,
                        stamp=stamp,
                    )
                    for ch in t_del_changes:
                        dref = ch["id"][len("delegation:"):]
                        if dref in settled_delegation_refs:
                            continue
                        settled_delegation_refs.add(dref)
                        phase3_settlements.append(ch)
                elif is_ephemeral:
                    c_del_changes, _ = build_close_delegation_settlements(
                        host._journal.records,
                        closing_cids={cid},
                        stamp=stamp,
                        already_settled_refs=settled_delegation_refs,
                    )
                    for ch in c_del_changes:
                        dref = ch["id"][len("delegation:"):]
                        settled_delegation_refs.add(dref)
                        phase3_settlements.append(ch)

                upd = clone(val)
                upd.pop("pauseReason", None)
                upd.pop("pauseNote", None)
                upd.pop("activeTurnId", None)
                if is_ephemeral:
                    upd["lifecycle"] = "closed"
                    upd["closedAt"] = stamp
                    upd["stagedEvents"] = []
                    upd["updatedAt"] = stamp
                    for pd in load_pending_directives(host._journal.records, cid, only_queued=True):
                        pd_k = pending_directive_key(cid, pd["requestId"])
                        if pd_k not in cancelled_pd_keys:
                            phase3_settlements.append(
                                pending_directive_change(
                                    build_cancelled_pending_directive_tombstone(pd, cancelled_at=stamp)
                                )
                            )
                            cancelled_pd_keys.add(pd_k)
                    for im in load_queued_inbox(host._journal.records, cid):
                        phase3_settlements.append(
                            inbox_change(cid, build_cancelled_inbox_tombstone(im, cancelled_at=stamp))
                        )
                    ephemeral_closed_ids.add(cid)
                    if conv_msg_changes:
                        p1_conv = clone(upd)
                        p1_conv["messageCount"] = start_cursor
                        phase1_priority.append(conversation_change(p1_conv))
                        phase2_per_conv_messages.append((upd, conv_msg_changes, start_cursor, stamp))
                    else:
                        upd["messageCount"] = start_cursor
                        phase1_priority.append(conversation_change(upd))
                else:
                    # Global invariant: lifecycle == "idle" => stagedEvents == [].
                    staged = list(upd.get("stagedEvents") or [])
                    staged_event_offset: int | None = None
                    if staged:
                        staged_event_offset = len(conv_msg_changes)
                        se_ch, cursor = materialize_staged_events_locked(
                            cid,
                            staged,
                            start_index=cursor,
                            turn_id=running_turn["turnId"] if running_turn else "recovered",
                            request_id=running_turn.get("requestId", "recovered") if running_turn else "recovered",
                        )
                        conv_msg_changes.extend(se_ch)
                        if len(se_ch) != len(staged):
                            staged_event_offset = None
                    upd["lifecycle"] = "idle"
                    upd["stagedEvents"] = []
                    upd["messageCount"] = cursor
                    upd["updatedAt"] = stamp
                    if conv_msg_changes:
                        p2_conv = clone(val)
                        p2_conv["messageCount"] = start_cursor
                        p2_conv["updatedAt"] = stamp
                        phase2_per_conv_messages.append(
                            (p2_conv, conv_msg_changes, start_cursor, stamp, staged_event_offset)
                        )
                    final_idle_conv_changes.append(conversation_change(upd))
                recovered_convs.append(cid)
                if upd["lifecycle"] == "idle":
                    idle_to_drain.append(cid)
            elif added_receipts or (val.get("lifecycle") == "idle" and val.get("stagedEvents")):
                upd = clone(val)
                if val.get("lifecycle") == "idle" and upd.get("stagedEvents"):
                    se_ch, cursor = materialize_staged_events_locked(
                        cid,
                        list(upd.get("stagedEvents") or []),
                        start_index=cursor,
                        turn_id="recovered",
                        request_id="recovered",
                    )
                    conv_msg_changes.extend(se_ch)
                    upd["stagedEvents"] = []
                upd["updatedAt"] = stamp
                if conv_msg_changes:
                    phase2_per_conv_messages.append((upd, conv_msg_changes, start_cursor, stamp))
                else:
                    upd["messageCount"] = start_cursor
                    phase1_rest.append(conversation_change(upd))
                recovered_convs.append(cid)

            if (
                val.get("lifecycle") == "paused"
                and running_turn is not None
                and val.get("activeTurnId") == running_turn["turnId"]
            ):
                paused_surviving_turns.add((cid, running_turn["turnId"]))

            if val["lifecycle"] == "idle" and cid not in idle_to_drain:
                has_queued_pd = bool(load_pending_directives(host._journal.records, cid, only_queued=True))
                has_wake_inbox = any(
                    m.get("wake") == "always"
                    for m in load_queued_inbox(host._journal.records, cid)
                ) and not any(
                    r.get("kind") == "ask_user"
                    for r in load_interactions(host._journal.records, conversation_id=cid, status="pending")
                )
                if has_queued_pd or has_wake_inbox:
                    idle_to_drain.append(cid)

        # Sweep any open delegations still targeting already-'closed' conversations (mid-close crash recovery).
        if closed_cids_on_disk:
            closed_del_changes, _ = build_close_delegation_settlements(
                host._journal.records,
                closing_cids=closed_cids_on_disk,
                stamp=stamp,
                already_settled_refs=settled_delegation_refs,
            )
            for ch in closed_del_changes:
                dref = ch["id"][len("delegation:"):]
                settled_delegation_refs.add(dref)
                phase3_settlements.append(ch)
                t_cid = ch["value"].get("targetConversationId")
                if isinstance(t_cid, str) and t_cid in closed_cids_on_disk and t_cid not in recovered_convs:
                    recovered_convs.append(t_cid)

        # Recovery delegation case (4): any still-queued delegation whose delegator turn
        # is no longer actively running (or paused mid-turn with a non-terminal running turn)
        # after recovery -> cancelled + reclaim its queued PD.
        surviving_turns: set[tuple[str, str]] = {
            (item["cid"], item["turn_id"]) for item in resume_launches
        } | paused_surviving_turns
        for lcid in live_running_cids:
            ltid = host._journal.active_running_turn_id(lcid) if sec is not None else None
            if not ltid:
                lconv = host.get_conversation(lcid)
                if isinstance(lconv, dict):
                    ltid = lconv.get("activeTurnId")
            if isinstance(ltid, str) and ltid:
                surviving_turns.add((lcid, ltid))

        dead_del_outcome = build_cancelled_delegation_outcome(
            "Delegator turn is no longer active after crash recovery."
        )
        for d in load_all_delegations(host._journal.records, statuses=frozenset({"queued"})):
            dref = d["delegationRef"]
            if dref in settled_delegation_refs:
                continue
            if d.get("status") != "queued":
                continue
            d_pair = (d.get("delegatorConversationId"), d.get("delegatorTurnId"))
            if d_pair in surviving_turns:
                continue
            upd_d = settle_delegation_record(
                d, status="cancelled", outcome=dead_del_outcome, settled_at=stamp
            )
            phase3_settlements.append(delegation_change(upd_d))
            settled_delegation_refs.add(dref)
            t_cid = d.get("targetConversationId")
            if isinstance(t_cid, str) and t_cid:
                for pd in load_pending_directives(host._journal.records, t_cid, only_queued=True):
                    if pd.get("delegationRef") == dref:
                        pd_k = pending_directive_key(t_cid, pd["requestId"])
                        if pd_k not in cancelled_pd_keys:
                            phase3_settlements.append(
                                pending_directive_change(
                                    build_cancelled_pending_directive_tombstone(pd, cancelled_at=stamp)
                                )
                            )
                            cancelled_pd_keys.add(pd_k)

        closed_for_fg = ephemeral_closed_ids | closed_cids_on_disk
        if closed_for_fg:
            fg_ch = maybe_reset_foreground_on_close(
                host._journal.records, closed_for_fg, stamp=stamp
            )
            if fg_ch is not None:
                phase1_priority.append(fg_ch)

        clear_subtree_targets = [
            t
            for t in sorted(open_subtree_targets)
            if not (subtree_members_by_target.get(t, {t}) & skip_cids)
        ]
        final_subtree_clears = [subtree_close_clear_change(t) for t in clear_subtree_targets]

        phase3_settlements.extend(final_idle_conv_changes)

        if (
            phase1_priority
            or phase1_rest
            or phase2_per_conv_messages
            or phase3_settlements
            or final_subtree_clears
        ):
            commit_bounded_settlement_batches(
                host,
                phase1_priority=phase1_priority,
                phase1_rest=phase1_rest,
                phase2_per_conv_messages=phase2_per_conv_messages,
                phase3_settlements=phase3_settlements,
                final_receipt_changes=final_subtree_clears or None,
                emit_safe_point=True,
                kind="conversation-turn",
            )

        # Rebuild in-memory wait_graph activeDelegation mirror edges from post-recovery truth.
        host.wait_graph.rebuild_delegation_edges(host._journal.records)

        for item in resume_launches:
            host._driver_for(item["cid"]).start_turn(
                turn_id=item["turn_id"],
                request_id=item["request_id"],
                fresh_turn=False,
                recovered_pending_calls=item["pending_calls"],
            )

        return {
            "recoveredConversations": list(dict.fromkeys(recovered_convs)),
            "expiredInteractions": [r["interactionId"] for r in expired_hitl_recs],
            "resumedInteractions": [
                r["interactionId"]
                for r in unexpired_by_id.values()
                if r["interactionId"] not in skipped_paused_inter_ids
            ],
        }

    res = await host.run_with_commit_lock(_commit)
    if expired_hitl_recs:
        host.interactions.finalize_settled_records(expired_hitl_recs)
    if host.implementation_info()["compatible"]:
        for cid in idle_to_drain:
            await host._drain_one_follow_up(cid)
    host.notify_state_change()
    return res
