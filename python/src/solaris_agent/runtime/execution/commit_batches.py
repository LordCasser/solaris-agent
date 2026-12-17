"""Bounded resumable batch commit helper for stop/terminate/recovery settlements (<= 512 KiB per row)."""

import json
from typing import Any, Callable

from ...records.conversation import conversation_change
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


def _unpack_p2_item(
    item: tuple[Any, ...],
) -> tuple[dict[str, Any], list[dict[str, Any]], int, str, int | None]:
    if len(item) == 5:
        conv_tmpl, msg_chs, start_cursor, stamp, staged_offset = item
        return conv_tmpl, msg_chs, start_cursor, stamp, staged_offset
    conv_tmpl, msg_chs, start_cursor, stamp = item
    return conv_tmpl, msg_chs, start_cursor, stamp, None


def commit_bounded_settlement_batches(
    host: Any,
    *,
    phase1_priority: list[dict[str, Any]] | None = None,
    phase1_rest: list[dict[str, Any]] | None = None,
    phase2_per_conv_messages: list[tuple[Any, ...]] | None = None,
    phase3_settlements: list[dict[str, Any]] | None = None,
    final_receipt_changes: list[dict[str, Any]] | None = None,
    final_receipt_builder: Callable[[int], list[dict[str, Any]]] | None = None,
    multi_batch_intent_open: list[dict[str, Any]] | None = None,
    multi_batch_intent_close: list[dict[str, Any]] | None = None,
    emit_safe_point: bool = True,
    kind: str = "conversation-turn",
    cap_bytes: int = CLOSE_BATCH_CAP_BYTES,
) -> int:
    """Commit stop/terminate/recovery settlements in one batch when ``<= 512 KiB``, or strictly ordered ``<= 512 KiB`` resumable batches.

    Resumable multi-batch atomicity invariants when total size exceeds ``cap_bytes``:
      1. Phase 1 marks all non-closed subtree nodes ``closed``/``stagedEvents: []`` in ``<= cap_bytes`` batches,
         with ``phase1_priority`` (root target + foreground reset) and ``multi_batch_intent_open``
         (durable ``subtree-close:<targetId>`` intent) guaranteed in batch #1.
      2. Phase 2 commits each conversation's new messages (e.g., unpaired tool cancellation receipts
         and/or materialized ``stagedEvents``) in the SAME atomic batch as its corresponding
         ``conversation:<tid>.messageCount`` increment. When the 5-tuple form provides
         ``staged_event_offset``, intermediate Phase 2 chunks preserve the non-idle template
         lifecycle/``activeTurnId`` and monotonically trim ``stagedEvents[materialized_so_far:]``
         so NO batch ever violates ``lifecycle == "idle" => stagedEvents == []`` or drops tail events
         on mid-settlement crash.
      3. ``safePoint: true``, ``multi_batch_intent_close`` (clearing ``subtree-close:<targetId>``), and
         ``final_receipt_changes`` / ``final_receipt_builder`` (e.g., cancel idempotency receipt with
         exact final-batch ``commitSeq``) are committed ONLY in the final batch.
      4. Reserves ``_TIMELINE_ENVELOPE_OVERHEAD_BYTES`` (2048 B) for ``node:*``/``branch:*``/``current``/``point:*``
         so every committed physical JSONL row stays strictly ``<= cap_bytes`` (except when a single
         record plus remaining unmaterialized ``stagedEvents`` already exceeds ``cap_bytes`` on disk,
         which remains strictly below the 1 MiB journal limit).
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
    for item in p2_items:
        conv_tmpl, msg_chs, start_cursor, stamp, staged_offset = _unpack_p2_item(item)
        p2_flat.extend(msg_chs)
        upd_c = clone(conv_tmpl)
        upd_c["messageCount"] = start_cursor + len(msg_chs)
        upd_c["updatedAt"] = stamp
        if staged_offset is not None:
            raw_staged = conv_tmpl.get("stagedEvents")
            if (
                isinstance(raw_staged, list)
                and raw_staged
                and staged_offset >= 0
                and (staged_offset + len(raw_staged)) <= len(msg_chs)
            ):
                upd_c["stagedEvents"] = []
        p2_flat.append(conversation_change(upd_c))

    single_dyn_recs = (
        list(final_receipt_builder(int(host._journal.seq) + 1))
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
        return int(host._journal.seq)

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

    # Phase 2: per-conversation message appends atomically paired with incremental messageCount
    # (and monotonic prefix trimming of remaining `stagedEvents` when `staged_offset` is provided).
    for item in p2_items:
        conv_tmpl, msg_chs, start_cursor, stamp, staged_offset = _unpack_p2_item(item)
        if not msg_chs:
            continue
        raw_staged = conv_tmpl.get("stagedEvents")
        orig_staged: list[Any] = list(raw_staged) if isinstance(raw_staged, list) else []
        use_staged_trim = (
            staged_offset is not None
            and bool(orig_staged)
            and staged_offset >= 0
            and (staged_offset + len(orig_staged)) <= len(msg_chs)
        )
        if use_staged_trim:
            shell_conv = clone(conv_tmpl)
            shell_conv["stagedEvents"] = []
            shell_conv["messageCount"] = start_cursor + len(msg_chs)
            shell_conv["updatedAt"] = stamp
            base_conv_bytes = (
                _serialized_change_bytes(conversation_change(shell_conv))
                + _ROW_ENVELOPE_OVERHEAD_BYTES
            )
            rem_staged_bytes = [0] * (len(orig_staged) + 1)
            for k in range(len(orig_staged) - 1, -1, -1):
                item_raw = len(
                    json.dumps(orig_staged[k], ensure_ascii=False, separators=(",", ":")).encode("utf-8")
                )
                rem_staged_bytes[k] = rem_staged_bytes[k + 1] + item_raw + 1
        else:
            sample_conv = clone(conv_tmpl)
            sample_conv["messageCount"] = start_cursor + len(msg_chs)
            sample_conv["updatedAt"] = stamp
            base_conv_bytes = (
                _serialized_change_bytes(conversation_change(sample_conv))
                + _ROW_ENVELOPE_OVERHEAD_BYTES
            )
            rem_staged_bytes = []

        cur_cursor = start_cursor
        sub: list[dict[str, Any]] = []
        sub_msg_bytes = 0
        cur_materialized = 0

        def _flush_p2() -> None:
            nonlocal cur_cursor, sub, sub_msg_bytes
            if not sub:
                return
            cur_cursor += len(sub)
            step_conv = clone(conv_tmpl)
            step_conv["messageCount"] = cur_cursor
            step_conv["updatedAt"] = stamp
            if use_staged_trim:
                if cur_materialized >= len(orig_staged):
                    step_conv["stagedEvents"] = []
                else:
                    step_conv["stagedEvents"] = clone(orig_staged[cur_materialized:])
            batches.append(_dedup_changes_last_wins([*sub, conversation_change(step_conv)]))
            sub = []
            sub_msg_bytes = 0

        for idx_m, mch in enumerate(msg_chs):
            m_bytes = _serialized_change_bytes(mch)
            next_materialized = cur_materialized
            if use_staged_trim and staged_offset is not None and idx_m >= staged_offset:
                next_materialized = min(idx_m - staged_offset + 1, len(orig_staged))
            if sub:
                if use_staged_trim:
                    projected = (
                        sub_msg_bytes + m_bytes + base_conv_bytes + rem_staged_bytes[next_materialized]
                    )
                    exceeds = projected > payload_cap
                else:
                    exceeds = (base_conv_bytes + sub_msg_bytes + m_bytes) > payload_cap
                if exceeds:
                    _flush_p2()
            sub.append(mch)
            sub_msg_bytes += m_bytes
            cur_materialized = next_materialized
        _flush_p2()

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
            list(final_receipt_builder(int(host._journal.seq) + 1))
            if final_receipt_builder is not None
            else []
        )
        final_only = _dedup_changes_last_wins([*tail_final, *dyn_only])
        if final_only:
            return _commit_final(final_only)
        return int(host._journal.seq)

    last_seq = int(host._journal.seq)
    for batch in batches[:-1]:
        last_seq = int(host.commit_changes(batch))

    last_batch = batches[-1]
    candidate_seq = int(host._journal.seq) + 1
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
        final_seq = int(host._journal.seq) + 1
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


def commit_bounded_changes(
    host: Any,
    changes: list[dict[str, Any]],
    *,
    tail_changes: list[dict[str, Any]] | None = None,
    emit_safe_point: bool = False,
    kind: str = "conversation-turn",
    cap_bytes: int = CLOSE_BATCH_CAP_BYTES,
) -> int:
    """Commit ``changes`` in strictly ordered ``<= cap_bytes`` batches, committing ``tail_changes`` ONLY in the final batch."""
    payload_cap = max(1, cap_bytes - _TIMELINE_ENVELOPE_OVERHEAD_BYTES)
    tail = _dedup_changes_last_wins(list(tail_changes or ()))

    def _commit_final(batch: list[dict[str, Any]]) -> int:
        if emit_safe_point:
            return int(host.commit_with_timeline_point(batch, kind=kind))
        return int(host.commit_changes(batch))

    if not changes:
        if tail:
            return _commit_final(tail)
        return int(host._journal.seq)

    chunks: list[list[dict[str, Any]]] = []
    cur: list[dict[str, Any]] = []
    cur_bytes = _ROW_ENVELOPE_OVERHEAD_BYTES
    for ch in changes:
        item_b = _serialized_change_bytes(ch)
        if cur and (cur_bytes + item_b) > payload_cap:
            chunks.append(_dedup_changes_last_wins(cur))
            cur = [ch]
            cur_bytes = _ROW_ENVELOPE_OVERHEAD_BYTES + item_b
        else:
            cur.append(ch)
            cur_bytes += item_b
    if cur:
        chunks.append(_dedup_changes_last_wins(cur))

    for chunk in chunks[:-1]:
        host.commit_changes(chunk)

    last_chunk = chunks[-1]
    if tail:
        merged_last = _dedup_changes_last_wins([*last_chunk, *tail])
        if _serialized_row_bytes(merged_last) <= payload_cap:
            return _commit_final(merged_last)
        host.commit_changes(last_chunk)
        return _commit_final(tail)
    return _commit_final(last_chunk)
