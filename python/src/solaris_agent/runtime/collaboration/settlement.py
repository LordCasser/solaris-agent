"""Centralized atomic delegation settlement helpers (Turn terminal, OTP DOWN, WUNTRACED, reclaim, QNX)."""

import json
from typing import Any, Callable, Mapping

from ...records.conversation import (
    build_cancelled_pending_directive_tombstone,
    conversation_change,
    load_pending_directives,
    message_change,
    pending_directive_change,
)
from ...records.delegation import (
    OPEN_DELEGATION_STATUSES,
    build_cancelled_delegation_outcome,
    build_closed_delegation_outcome,
    build_paused_delegation_outcome,
    delegation_change,
    load_all_delegations,
    settle_delegation_record,
)
from ...records.runtime_event import materialize_runtime_event
from ...util.json_copy import clone

CLOSE_BATCH_CAP_BYTES = 524_288  # 512 KiB
_ROW_ENVELOPE_OVERHEAD_BYTES = 128
_TIMELINE_ENVELOPE_OVERHEAD_BYTES = 2048


def _dedup_changes_last_wins(changes: list[dict[str, Any]]) -> list[dict[str, Any]]:
    last_idx: dict[str, int] = {}
    for i, ch in enumerate(changes):
        last_idx[ch["id"]] = i
    return [ch for i, ch in enumerate(changes) if last_idx[ch["id"]] == i]


def _serialized_change_bytes(ch: dict[str, Any]) -> int:
    return len(json.dumps(ch, ensure_ascii=False, separators=(",", ":")).encode("utf-8")) + 1


def _serialized_row_bytes(changes: list[dict[str, Any]]) -> int:
    return (
        len(
            json.dumps(
                {"version": 1, "seq": 0, "changes": changes},
                ensure_ascii=False,
                separators=(",", ":"),
            ).encode("utf-8")
        )
        + 1
    )


def commit_bounded_settlement_batches(
    host: Any,
    *,
    phase1_priority: list[dict[str, Any]] | None = None,
    phase1_rest: list[dict[str, Any]] | None = None,
    phase2_per_conv_messages: list[tuple[dict[str, Any], list[dict[str, Any]], int, str]] | None = None,
    phase3_settlements: list[dict[str, Any]] | None = None,
    final_receipt_changes: list[dict[str, Any]] | None = None,
    final_receipt_builder: Callable[[int], list[dict[str, Any]]] | None = None,
    multi_batch_intent_open: list[dict[str, Any]] | None = None,
    multi_batch_intent_close: list[dict[str, Any]] | None = None,
    emit_safe_point: bool = True,
    kind: str = "conversation-turn",
    cap_bytes: int = CLOSE_BATCH_CAP_BYTES,
) -> int:
    """Commit stop/close/recovery settlements in a single atomic batch when ``<= 512 KiB``, or strictly ordered ``<= 512 KiB`` resumable batches.

    Resumable multi-batch atomicity invariants when total size exceeds ``cap_bytes``:
      1. Phase 1 marks all non-closed subtree nodes ``closed``/``stagedEvents: []`` in ``<= cap_bytes`` batches,
         with ``phase1_priority`` (root target + foreground reset) and ``multi_batch_intent_open``
         (durable ``subtree-close:<targetId>`` intent) guaranteed in batch #1.
      2. Phase 2 commits each conversation's new messages (e.g., unpaired tool cancellation receipts)
         in the SAME atomic batch as its corresponding ``conversation:<tid>.messageCount`` increment.
      3. ``safePoint: true``, ``multi_batch_intent_close`` (clearing ``subtree-close:<targetId>``), and
         ``final_receipt_changes`` / ``final_receipt_builder`` (e.g., cancel idempotency receipt with
         exact final-batch ``commitSeq``) are committed ONLY in the final batch.
      4. Reserves ``_TIMELINE_ENVELOPE_OVERHEAD_BYTES`` (2048 B) for ``node:*``/``branch:*``/``current``/``point:*``
         so every committed physical JSONL row stays strictly ``<= cap_bytes``.
    """
    p1_prio = list(phase1_priority or ())
    p1_rest = list(phase1_rest or ())
    p2_items = list(phase2_per_conv_messages or ())
    p3_items = list(phase3_settlements or ())
    final_recs = list(final_receipt_changes or ())
    intent_open = list(multi_batch_intent_open or ())
    intent_close = list(multi_batch_intent_close or ())
    payload_cap = max(1, cap_bytes - _TIMELINE_ENVELOPE_OVERHEAD_BYTES)

    # Fast path: build combined single batch and commit atomically when <= payload_cap.
    p2_flat: list[dict[str, Any]] = []
    for final_conv, msg_chs, start_cursor, stamp in p2_items:
        p2_flat.extend(msg_chs)
        upd_c = clone(final_conv)
        upd_c["messageCount"] = start_cursor + len(msg_chs)
        upd_c["updatedAt"] = stamp
        p2_flat.append(conversation_change(upd_c))

    single_dyn_recs = (
        list(final_receipt_builder(int(host.journal.seq) + 1))
        if final_receipt_builder is not None
        else []
    )
    combined = _dedup_changes_last_wins([
        *p1_prio,
        *p1_rest,
        *p2_flat,
        *p3_items,
        *final_recs,
        *single_dyn_recs,
    ])
    if not combined:
        return int(host.journal.seq)

    if _serialized_row_bytes(combined) <= payload_cap:
        if emit_safe_point:
            return int(host.commit_with_timeline_point(combined, kind=kind))
        return int(host.commit_changes(combined))

    batches: list[list[dict[str, Any]]] = []

    def _pack_into_batches(seed: list[dict[str, Any]], items: list[dict[str, Any]]) -> None:
        cur: list[dict[str, Any]] = list(seed)
        cur_bytes = _serialized_row_bytes(cur) if cur else _ROW_ENVELOPE_OVERHEAD_BYTES
        for ch in items:
            item_b = _serialized_change_bytes(ch)
            if cur and (cur_bytes + item_b) > payload_cap:
                batches.append(_dedup_changes_last_wins(cur))
                cur = [ch]
                cur_bytes = _ROW_ENVELOPE_OVERHEAD_BYTES + item_b
            else:
                cur.append(ch)
                cur_bytes += item_b
        if cur:
            batches.append(_dedup_changes_last_wins(cur))

    # Phase 1: priority (target root closed + foreground reset) + durable intent open in batch #1,
    # then remaining close markers in <= payload_cap batches.
    p1_seed = _dedup_changes_last_wins([*p1_prio, *intent_open])
    if p1_seed or p1_rest:
        _pack_into_batches(p1_seed, p1_rest)

    # Phase 2: per-conversation message appends atomically paired with incremental messageCount.
    for final_conv, msg_chs, start_cursor, stamp in p2_items:
        if not msg_chs:
            continue
        cur_cursor = start_cursor
        sub: list[dict[str, Any]] = []
        base_conv_bytes = _serialized_change_bytes(conversation_change(final_conv)) + _ROW_ENVELOPE_OVERHEAD_BYTES
        sub_bytes = base_conv_bytes
        for idx_m, mch in enumerate(msg_chs):
            m_bytes = _serialized_change_bytes(mch)
            if sub and (sub_bytes + m_bytes) > payload_cap:
                cur_cursor += len(sub)
                step_conv = clone(final_conv)
                step_conv["messageCount"] = cur_cursor
                step_conv["updatedAt"] = stamp
                batches.append(_dedup_changes_last_wins([*sub, conversation_change(step_conv)]))
                sub = [mch]
                sub_bytes = base_conv_bytes + m_bytes
            else:
                sub.append(mch)
                sub_bytes += m_bytes
            if idx_m == len(msg_chs) - 1 and sub:
                cur_cursor += len(sub)
                step_conv = clone(final_conv)
                step_conv["messageCount"] = cur_cursor
                step_conv["updatedAt"] = stamp
                batches.append(_dedup_changes_last_wins([*sub, conversation_change(step_conv)]))
                sub = []

    # Phase 3: remaining settlements packed at <= payload_cap.
    if p3_items:
        _pack_into_batches([], p3_items)

    # Tail records committed strictly in the VERY LAST batch alongside safePoint & dynamic receipts.
    tail_final = _dedup_changes_last_wins([*final_recs, *intent_close])

    def _commit_final(batch_changes: list[dict[str, Any]]) -> int:
        if emit_safe_point:
            return int(host.commit_with_timeline_point(batch_changes, kind=kind))
        return int(host.commit_changes(batch_changes))

    if not batches:
        dyn_only = (
            list(final_receipt_builder(int(host.journal.seq) + 1))
            if final_receipt_builder is not None
            else []
        )
        final_only = _dedup_changes_last_wins([*tail_final, *dyn_only])
        if final_only:
            return _commit_final(final_only)
        return int(host.journal.seq)

    last_seq = int(host.journal.seq)
    for batch in batches[:-1]:
        last_seq = int(host.commit_changes(batch))

    last_batch = batches[-1]
    candidate_seq = int(host.journal.seq) + 1
    dyn_recs = (
        list(final_receipt_builder(candidate_seq))
        if final_receipt_builder is not None
        else []
    )
    if tail_final or dyn_recs:
        merged_last = _dedup_changes_last_wins([*last_batch, *tail_final, *dyn_recs])
        if _serialized_row_bytes(merged_last) <= payload_cap:
            return _commit_final(merged_last)
        last_seq = int(host.commit_changes(last_batch))
        final_seq = int(host.journal.seq) + 1
        dyn_final = (
            list(final_receipt_builder(final_seq))
            if final_receipt_builder is not None
            else []
        )
        tail_combined = _dedup_changes_last_wins([*tail_final, *dyn_final])
        if tail_combined:
            return _commit_final(tail_combined)
        return last_seq

    return _commit_final(last_batch)


def materialize_staged_events_locked(
    cid: str,
    staged_events: list[dict[str, Any]],
    *,
    start_index: int,
    turn_id: str | None = None,
    request_id: str | None = None,
) -> tuple[list[dict[str, Any]], int]:
    """Materialize every staged event into durable ``role: 'event'`` messages starting at ``start_index``."""
    if not staged_events:
        return [], start_index
    changes: list[dict[str, Any]] = []
    cursor = start_index
    for ev in staged_events:
        msg = materialize_runtime_event(
            ev,
            index=cursor,
            turn_id=turn_id,
            request_id=request_id,
        )
        changes.append(message_change(cid, msg))
        cursor += 1
    return changes, cursor


def build_turn_terminal_delegation_settlements(
    records: Mapping[str, Any],
    *,
    target_cid: str,
    target_turn_id: str,
    status: str,
    outcome: dict[str, Any],
    also_closing_target: bool = False,
    stamp: str,
) -> tuple[list[dict[str, Any]], list[str]]:
    """Build atomic delegation settlement changes when ``(target_cid, target_turn_id)`` reaches a terminal state.

    Returns ``(changes, wait_graph_refs_to_remove)`` covering:
      1. The delegation bound to ``(target_cid, target_turn_id)`` -> ``status`` + ``outcome``
         (for ``ephemeral`` auto-close, this real terminal status takes precedence over ``closed``).
      2. When ``also_closing_target`` is True: any OTHER open delegations targeting ``target_cid``
         -> ``status: 'closed'`` (OTP ``DOWN``).
      3. QNX initiator cleanup: ``wait_graph`` mirror refs initiated by ``(target_cid, target_turn_id)``.
    """
    changes: list[dict[str, Any]] = []
    remove_refs: list[str] = []
    settled_refs: set[str] = set()

    all_dels = load_all_delegations(records)
    for d in all_dels:
        dref = d["delegationRef"]
        d_status = d.get("status")
        if d_status not in OPEN_DELEGATION_STATUSES:
            continue

        # Target's finishing turn settles its bound running delegation first.
        if (
            d.get("targetConversationId") == target_cid
            and d.get("targetTurnId") == target_turn_id
            and d_status == "running"
        ):
            upd = settle_delegation_record(d, status=status, outcome=outcome, settled_at=stamp)
            changes.append(delegation_change(upd))
            remove_refs.append(dref)
            settled_refs.add(dref)
            continue

        # QNX isolation: initiator turn finished -> drop its outbound wait_graph mirror edges.
        if (
            d.get("delegatorConversationId") == target_cid
            and d.get("delegatorTurnId") == target_turn_id
        ):
            remove_refs.append(dref)

    if also_closing_target:
        closed_outcome = build_closed_delegation_outcome("Target conversation closed.")
        for d in all_dels:
            dref = d["delegationRef"]
            if dref in settled_refs:
                continue
            if d.get("status") not in OPEN_DELEGATION_STATUSES:
                continue
            if d.get("targetConversationId") == target_cid:
                upd = settle_delegation_record(
                    d, status="closed", outcome=closed_outcome, settled_at=stamp
                )
                changes.append(delegation_change(upd))
                remove_refs.append(dref)
                settled_refs.add(dref)
            elif d.get("delegatorConversationId") == target_cid:
                remove_refs.append(dref)

    return changes, list(dict.fromkeys(remove_refs))


def build_pause_delegation_settlements(
    records: Mapping[str, Any],
    *,
    target_cid: str,
    pause_reason: str,
    pause_note: str | None = None,
    stamp: str,
) -> tuple[list[dict[str, Any]], list[str]]:
    """POSIX ``WUNTRACED``: settle running & selectively reclaim queued delegations targeting paused ``target_cid``.

    Preserves ordinary host ``followUp`` pending-directives untouched; cancels ONLY
    queued pending-directives carrying ``delegationRef``.
    """
    changes: list[dict[str, Any]] = []
    remove_refs: list[str] = []
    settled_refs: set[str] = set()
    outcome = build_paused_delegation_outcome(pause_reason, pause_note)

    all_dels = load_all_delegations(records)
    dels_by_ref = {d["delegationRef"]: d for d in all_dels}

    for d in all_dels:
        if d.get("targetConversationId") != target_cid:
            continue
        if d.get("status") != "running":
            continue
        dref = d["delegationRef"]
        upd = settle_delegation_record(
            d,
            status="paused",
            pause_reason=pause_reason,
            outcome=outcome,
            settled_at=stamp,
        )
        changes.append(delegation_change(upd))
        remove_refs.append(dref)
        settled_refs.add(dref)

    # Selective queued delegation reclaim: ONLY pending-directives carrying delegationRef.
    for pd in load_pending_directives(records, target_cid, only_queued=True):
        dref = pd.get("delegationRef")
        if not isinstance(dref, str) or not dref:
            continue
        changes.append(
            pending_directive_change(build_cancelled_pending_directive_tombstone(pd, cancelled_at=stamp))
        )
        d = dels_by_ref.get(dref)
        if d is not None and d.get("status") in OPEN_DELEGATION_STATUSES and dref not in settled_refs:
            upd = settle_delegation_record(
                d,
                status="paused",
                pause_reason=pause_reason,
                outcome=outcome,
                settled_at=stamp,
            )
            changes.append(delegation_change(upd))
            remove_refs.append(dref)
            settled_refs.add(dref)

    # Catch any orphan queued delegation targeting target_cid even if its pd was already absent.
    for d in all_dels:
        dref = d["delegationRef"]
        if dref in settled_refs:
            continue
        if d.get("targetConversationId") == target_cid and d.get("status") == "queued":
            upd = settle_delegation_record(
                d,
                status="paused",
                pause_reason=pause_reason,
                outcome=outcome,
                settled_at=stamp,
            )
            changes.append(delegation_change(upd))
            remove_refs.append(dref)
            settled_refs.add(dref)

    # Drop live outbound wait-graph mirror edges initiated by the pausing conversation
    # (do NOT settle them: delegator may later resume and re-register edges for its turn).
    for d in all_dels:
        dref = d["delegationRef"]
        if dref in settled_refs:
            continue
        if d.get("status") in OPEN_DELEGATION_STATUSES and d.get("delegatorConversationId") == target_cid:
            remove_refs.append(dref)

    return changes, list(dict.fromkeys(remove_refs))


def build_close_delegation_settlements(
    records: Mapping[str, Any],
    *,
    closing_cids: set[str],
    stamp: str,
    already_settled_refs: set[str] | None = None,
) -> tuple[list[dict[str, Any]], list[str]]:
    """OTP ``DOWN``: settle all open delegations targeting any conversation in ``closing_cids`` as ``closed``."""
    skip = already_settled_refs or set()
    changes: list[dict[str, Any]] = []
    remove_refs: list[str] = []
    outcome = build_closed_delegation_outcome("Target conversation was closed.")

    for d in load_all_delegations(records):
        dref = d["delegationRef"]
        if d.get("status") not in OPEN_DELEGATION_STATUSES:
            continue
        if d.get("targetConversationId") in closing_cids and dref not in skip:
            upd = settle_delegation_record(d, status="closed", outcome=outcome, settled_at=stamp)
            changes.append(delegation_change(upd))
            remove_refs.append(dref)
        elif d.get("delegatorConversationId") in closing_cids:
            remove_refs.append(dref)

    return changes, list(dict.fromkeys(remove_refs))


def build_reclaimed_queued_delegation_settlements(
    records: Mapping[str, Any],
    reclaimed_pds: list[dict[str, Any]],
    *,
    stamp: str,
    already_settled_refs: set[str] | None = None,
) -> tuple[list[dict[str, Any]], list[str]]:
    """Settle open delegations whose queued ``pending-directive`` items were reclaimed as ``cancelled``."""
    skip = already_settled_refs or set()
    changes: list[dict[str, Any]] = []
    remove_refs: list[str] = []
    outcome = build_cancelled_delegation_outcome("Queued delegation was cancelled.")

    for pd in reclaimed_pds:
        dref = pd.get("delegationRef")
        if not isinstance(dref, str) or not dref or dref in skip:
            continue
        d = records.get(f"delegation:{dref}")
        if isinstance(d, dict) and d.get("status") in OPEN_DELEGATION_STATUSES:
            upd = settle_delegation_record(d, status="cancelled", outcome=outcome, settled_at=stamp)
            changes.append(delegation_change(upd))
            remove_refs.append(dref)
            skip = skip | {dref}

    return changes, remove_refs
