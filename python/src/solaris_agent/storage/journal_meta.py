"""Unified in-memory SecondaryMetaIndex shared identically across warm, tail, cold, append, and rewind paths."""

from bisect import bisect_left
from typing import Any

from ..records.conversation import (
    CONVERSATION_PREFIX,
    SUBTREE_CLOSE_PREFIX,
    SUBTREE_REPARENT_PREFIX,
    parse_compaction_key,
    parse_inbox_key,
    parse_message_key,
    parse_pending_directive_key,
    parse_turn_key,
)
from ..records.delegation import DELEGATION_PREFIX, OPEN_DELEGATION_STATUSES
from ..records.interaction import INTERACTION_PREFIX
from ..records.summary import (
    ATTEMPT_PREFIX,
    CALL_PREFIX,
    REQUEST_PREFIX,
    SIDEBAND_PREFIX,
    is_timeline_key,
)
from ..records.timeline import (
    checked_timeline,
    is_seq_visible_in_branch,
    visible as timeline_visible,
)
from .journal_index import value_digest_of

NULL_VALUE_DIGEST = value_digest_of(None)
_EMPTY_INT_SET: frozenset[int] = frozenset()
_TERMINAL_ATTEMPT_STATUSES: frozenset[str] = frozenset(
    {"succeeded", "failed", "cancelled"}
)


class SecondaryMetaIndex:
    """Per-seq & active-branch lightweight secondary metadata index (Layer 2).

    Invariant: Tombstone commits (e.g., ``rewind`` writing ``None``) update ONLY
    the active-branch views and ``null_seqs`` — they NEVER discard earlier ``seq``
    entries in ``version_seqs``, ``msg_meta_at``, or ``calls_meta_at``. Therefore
    historical frozen-branch queries return byte-identical results with or without
    an on-disk ``index/`` sidecar.
    """

    def __init__(self) -> None:
        self.version_seqs: dict[str, list[int]] = {}
        self.null_seqs: dict[str, set[int]] = {}
        self.latest_seq: dict[str, int] = {}
        self.latest_non_null_seq: dict[str, int] = {}
        self.key_order: list[str] = []
        self.keyset: set[str] = set()

        # Messages
        self.msg_meta_at: dict[tuple[str, int, int], dict[str, Any]] = {}
        self.conv_msg_all_indices: dict[str, set[int]] = {}
        self.active_conv_messages: dict[str, dict[int, tuple[int, dict[str, Any]]]] = {}
        self._active_conv_sorted_indices: dict[str, list[int]] = {}

        # Attempts (global across all physical branches) & O(1) monotonic calibration slots
        self.attempts_latest: dict[str, dict[str, Any]] = {}
        self.attempt_commit_seq: dict[str, int] = {}
        self.active_calibration_slot: dict[str, dict[str, Any]] = {}
        self._calibration_samples_by_conv: dict[str, list[dict[str, Any]]] = {}
        self.active_compaction_commit_seq: dict[str, int] = {}
        self._compaction_history: dict[str, list[tuple[int, str]]] = {}

        # Calls
        self.calls_meta_at: dict[tuple[str, int], dict[str, Any]] = {}
        self.active_calls: dict[str, tuple[int, dict[str, Any]]] = {}
        self.active_running_calls: set[str] = set()

        # Requests (per-seq + resultBody artifact index + global latest non-null + first freeze seq)
        self.request_first_commit_seq: dict[str, int] = {}
        self.requests_latest: dict[str, tuple[int, dict[str, Any]]] = {}
        self.requests_meta_at: dict[tuple[str, int], dict[str, Any]] = {}
        self.request_refs_by_result_body: dict[str, list[tuple[str, int]]] = {}

        # Working-set & timeline tracking
        self.active_conversation_keys: set[str] = set()
        self.active_subtree_close_keys: set[str] = set()
        self.active_subtree_reparent_keys: set[str] = set()
        self.turns_meta_at: dict[tuple[str, str, int], dict[str, Any]] = {}
        self.active_turns: dict[str, dict[str, tuple[int, dict[str, Any]]]] = {}
        self.active_running_turns: dict[str, set[str]] = {}
        self.active_interactions: dict[str, tuple[int, dict[str, Any]]] = {}
        self.active_pending_interactions: set[str] = set()
        self.active_inboxes: dict[str, dict[str, tuple[int, dict[str, Any]]]] = {}
        self.active_pending_directives: dict[str, dict[str, tuple[int, dict[str, Any]]]] = {}
        self.active_queued_directives: set[str] = set()
        self.active_delegations: dict[str, tuple[int, dict[str, Any]]] = {}
        self.active_open_delegations: set[str] = set()
        self.active_delegations_by_turn: dict[tuple[str, str], set[str]] = {}
        self.active_sidebands: dict[str, tuple[int, dict[str, Any]]] = {}
        self.timeline_latest: dict[str, dict[str, Any]] = {}
        self.rewinds: list[dict[str, Any]] = []

    def clear(self) -> None:
        self.__init__()

    def apply_row(
        self,
        seq: int,
        id_pairs: list[list[str]],
        meta: dict[str, Any],
        *,
        verify_timeline_digests: bool = False,
    ) -> bool:
        """Apply one committed row's ordered ``ids`` and logical ``meta`` into the index.

        Returns ``False`` only if ``verify_timeline_digests=True`` detects a digest mismatch.
        """
        id_map: dict[str, str] | None = None
        if verify_timeline_digests:
            id_map = {pair[0]: pair[1] for pair in id_pairs}

        prev_cur = self.timeline_latest.get("current")
        prev_branch_id = prev_cur.get("branchId") if isinstance(prev_cur, dict) else None

        # Validate timeline digests upfront before mutating index state.
        tl_entries = meta.get("timeline") or ()
        if verify_timeline_digests and id_map is not None:
            for tl_pair in tl_entries:
                tl_key, tl_val = tl_pair[0], tl_pair[1]
                expected = id_map.get(tl_key)
                if expected is None or value_digest_of(tl_val) != expected:
                    return False

        row_comp_changes: dict[str, str] = {}
        for pair in id_pairs:
            identifier, digest = pair[0], pair[1]
            versions = self.version_seqs.get(identifier)
            if versions is None:
                versions = []
                self.version_seqs[identifier] = versions
                self.key_order.append(identifier)
                self.keyset.add(identifier)
            versions.append(seq)
            self.latest_seq[identifier] = seq

            if identifier.startswith("conv:") and identifier.endswith(":compaction"):
                comp_cid = parse_compaction_key(identifier)
                if comp_cid is not None:
                    row_comp_changes[comp_cid] = digest

            if digest == NULL_VALUE_DIGEST:
                self.null_seqs.setdefault(identifier, set()).add(seq)
                self._apply_tombstone(identifier)
            else:
                self.latest_non_null_seq[identifier] = seq
                if identifier.startswith(CONVERSATION_PREFIX):
                    self.active_conversation_keys.add(identifier)
                elif identifier.startswith(SUBTREE_CLOSE_PREFIX):
                    self.active_subtree_close_keys.add(identifier)
                elif identifier.startswith(SUBTREE_REPARENT_PREFIX):
                    self.active_subtree_reparent_keys.add(identifier)

        for tl_pair in tl_entries:
            self.timeline_latest[tl_pair[0]] = tl_pair[1]

        new_cur = self.timeline_latest.get("current")
        new_branch_id = new_cur.get("branchId") if isinstance(new_cur, dict) else None
        is_branch_switch = (
            isinstance(prev_branch_id, str)
            and isinstance(new_branch_id, str)
            and new_branch_id != prev_branch_id
        )

        if not is_branch_switch:
            for comp_cid, dig in row_comp_changes.items():
                if dig == NULL_VALUE_DIGEST:
                    self.active_compaction_commit_seq.pop(comp_cid, None)
                else:
                    self.active_compaction_commit_seq[comp_cid] = seq
                    self._compaction_history.setdefault(comp_cid, []).append((seq, dig))

        for m_meta in meta.get("messages") or ():
            cid = m_meta["cid"]
            idx = m_meta["index"]
            self.msg_meta_at[(cid, idx, seq)] = m_meta
            self.conv_msg_all_indices.setdefault(cid, set()).add(idx)
            conv_map = self.active_conv_messages.setdefault(cid, {})
            existed = idx in conv_map
            conv_map[idx] = (seq, m_meta)
            cached = self._active_conv_sorted_indices.get(cid)
            if cached is not None and not existed:
                if not cached or idx > cached[-1]:
                    cached.append(idx)
                else:
                    self._active_conv_sorted_indices.pop(cid, None)

        # Process requests BEFORE attempts so same-row request+attempt commits see requestCommitSeq & rawEst.
        for r_meta in meta.get("requests") or ():
            rref = r_meta.get("requestRef")
            if isinstance(rref, str) and rref:
                if rref not in self.request_first_commit_seq:
                    self.request_first_commit_seq[rref] = seq
                self.requests_latest[rref] = (seq, r_meta)
                self.requests_meta_at[(rref, seq)] = r_meta
                rb_ref = r_meta.get("resultBodyArtifactRef")
                if isinstance(rb_ref, str) and rb_ref:
                    self.request_refs_by_result_body.setdefault(rb_ref, []).append((rref, seq))

        if is_branch_switch:
            self._rebuild_active_calibration_state(
                rewind_seq=seq,
                row_comp_changes=row_comp_changes,
            )

        for a_meta in meta.get("attempts") or ():
            akey = a_meta.get("key")
            if not isinstance(akey, str) or not akey:
                ref = a_meta.get("ref")
                akey = f"{ATTEMPT_PREFIX}{ref}" if isinstance(ref, str) and ref else None
            if isinstance(akey, str) and akey:
                self.attempts_latest[akey] = a_meta
                self.attempt_commit_seq[akey] = seq
                self._maybe_record_calibration_sample(seq, a_meta)

        for c_meta in meta.get("calls") or ():
            cref = c_meta.get("callRef")
            if isinstance(cref, str) and cref:
                self.calls_meta_at[(cref, seq)] = c_meta
                self.active_calls[cref] = (seq, c_meta)
                if c_meta.get("status") == "running":
                    self.active_running_calls.add(cref)
                else:
                    self.active_running_calls.discard(cref)

        for t_meta in meta.get("turns") or ():
            cid = t_meta.get("cid")
            tid = t_meta.get("turnId")
            if isinstance(cid, str) and isinstance(tid, str):
                self.turns_meta_at[(cid, tid, seq)] = t_meta
                self.active_turns.setdefault(cid, {})[tid] = (seq, t_meta)
                running = self.active_running_turns.setdefault(cid, set())
                if t_meta.get("status") == "running":
                    running.add(tid)
                else:
                    running.discard(tid)

        for i_meta in meta.get("interactions") or ():
            ikey = i_meta.get("key")
            if isinstance(ikey, str):
                self.active_interactions[ikey] = (seq, i_meta)
                if i_meta.get("status") == "pending":
                    self.active_pending_interactions.add(ikey)
                else:
                    self.active_pending_interactions.discard(ikey)

        for inb_meta in meta.get("inboxes") or ():
            ikey = inb_meta.get("key")
            cid = inb_meta.get("cid")
            if isinstance(ikey, str) and isinstance(cid, str):
                self.active_inboxes.setdefault(cid, {})[ikey] = (seq, inb_meta)

        for pd_meta in meta.get("pendingDirectives") or ():
            pkey = pd_meta.get("key")
            cid = pd_meta.get("cid")
            if isinstance(pkey, str) and isinstance(cid, str):
                self.active_pending_directives.setdefault(cid, {})[pkey] = (seq, pd_meta)
                if pd_meta.get("status") == "queued":
                    self.active_queued_directives.add(pkey)
                else:
                    self.active_queued_directives.discard(pkey)

        for d_meta in meta.get("delegations") or ():
            dkey = d_meta.get("key")
            if isinstance(dkey, str) and dkey:
                prev_entry = self.active_delegations.get(dkey)
                if prev_entry is not None:
                    prev_m = prev_entry[1]
                    old_dcid = prev_m.get("delegatorConversationId")
                    old_dtid = prev_m.get("delegatorTurnId")
                    if (
                        isinstance(old_dcid, str)
                        and isinstance(old_dtid, str)
                        and (old_dcid, old_dtid)
                        != (d_meta.get("delegatorConversationId"), d_meta.get("delegatorTurnId"))
                    ):
                        old_bucket = self.active_delegations_by_turn.get((old_dcid, old_dtid))
                        if old_bucket is not None:
                            old_bucket.discard(dkey)
                            if not old_bucket:
                                self.active_delegations_by_turn.pop((old_dcid, old_dtid), None)
                self.active_delegations[dkey] = (seq, d_meta)
                if d_meta.get("status") in OPEN_DELEGATION_STATUSES:
                    self.active_open_delegations.add(dkey)
                else:
                    self.active_open_delegations.discard(dkey)
                dcid = d_meta.get("delegatorConversationId")
                dtid = d_meta.get("delegatorTurnId")
                if isinstance(dcid, str) and dcid and isinstance(dtid, str) and dtid:
                    self.active_delegations_by_turn.setdefault((dcid, dtid), set()).add(dkey)

        for sb_meta in meta.get("sidebands") or ():
            skey = sb_meta.get("key")
            if isinstance(skey, str):
                self.active_sidebands[skey] = (seq, sb_meta)

        for rw_meta in meta.get("rewinds") or ():
            self.rewinds.append(rw_meta)

        return True

    def _maybe_record_calibration_sample(self, att_seq: int, a_meta: dict[str, Any]) -> None:
        """Strictly O(1) monotonic calibration slot update on finalized ``input`` turn attempts (policy-free L2 index)."""
        if (a_meta.get("purpose") or "turn") != "turn":
            return
        if a_meta.get("malformed"):
            return
        if a_meta.get("status") not in _TERMINAL_ATTEMPT_STATUSES:
            return
        final_fields = a_meta.get("finalFields")
        if not isinstance(final_fields, list) or "input" not in final_fields:
            return
        a_usage = a_meta.get("usage")
        actual_input = a_usage.get("input") if isinstance(a_usage, dict) else None
        if type(actual_input) is not int or actual_input <= 0:
            return
        a_cid = a_meta.get("conversationId")
        a_model = a_meta.get("model")
        req_ref = a_meta.get("requestRef")
        att_num = a_meta.get("number")
        if (
            not isinstance(a_cid, str)
            or not a_cid
            or not isinstance(a_model, str)
            or not a_model
            or not isinstance(req_ref, str)
            or not req_ref
            or type(att_num) is not int
            or att_num < 1
        ):
            return
        req_commit_seq = self.request_first_commit_seq.get(req_ref)
        req_entry = self.requests_latest.get(req_ref)
        if req_commit_seq is None or req_entry is None:
            return
        _latest_req_seq, req_meta = req_entry
        raw_est = req_meta.get("estimatedInputTokens")
        raw_est_val = raw_est if type(raw_est) is int else None
        req_hash = req_meta.get("modelBindingHash")
        if not isinstance(req_hash, str) or not req_hash:
            req_hash = None

        sample = {
            "attSeq": att_seq,
            "requestCommitSeq": req_commit_seq,
            "attemptNumber": att_num,
            "model": a_model,
            "modelBindingHash": req_hash,
            "rawEst": raw_est_val,
            "actualInput": actual_input,
        }
        self._calibration_samples_by_conv.setdefault(a_cid, []).append(sample)

        cur_slot = self.active_calibration_slot.get(a_cid)
        if cur_slot is None or (req_commit_seq, att_num) > (
            cur_slot["requestCommitSeq"],
            cur_slot["attemptNumber"],
        ):
            self.active_calibration_slot[a_cid] = sample

    def _rebuild_active_calibration_state(
        self,
        *,
        rewind_seq: int,
        row_comp_changes: dict[str, str],
    ) -> None:
        """One-time branch-switch rebuild of per-conversation calibration slots and compaction seqs."""
        try:
            tl_idx = checked_timeline(self.timeline_latest)
            vis = timeline_visible(tl_idx)
        except Exception:
            return
        target_branch_id = vis["branchId"] if isinstance(vis, dict) else None
        visible_node_seqs = (
            {int(tl_idx["nodes"][nid]["seq"]) for nid in vis["nodes"]}
            if isinstance(vis, dict) and target_branch_id is not None
            else None
        )

        def _vis(s: int) -> bool:
            return is_seq_visible_in_branch(tl_idx, target_branch_id, visible_node_seqs, s)

        next_comp_seq: dict[str, int] = {}
        all_comp_cids = set(self._compaction_history) | set(row_comp_changes)
        for cid in all_comp_cids:
            if cid in row_comp_changes:
                dig = row_comp_changes[cid]
                if dig == NULL_VALUE_DIGEST:
                    continue
                matched_seq: int | None = None
                for hist_seq, hist_dig in reversed(self._compaction_history.get(cid, ())):
                    if hist_seq < rewind_seq and hist_dig == dig and _vis(hist_seq):
                        matched_seq = hist_seq
                        break
                next_comp_seq[cid] = matched_seq if matched_seq is not None else rewind_seq
                if matched_seq is None:
                    self._compaction_history.setdefault(cid, []).append((rewind_seq, dig))
            else:
                ck = f"conv:{cid}:compaction"
                lseq = self.latest_seq.get(ck)
                if lseq is not None and self.is_non_null_at(ck, lseq):
                    for hist_seq, _hist_dig in reversed(self._compaction_history.get(cid, ())):
                        if hist_seq <= rewind_seq and _vis(hist_seq):
                            next_comp_seq[cid] = hist_seq
                            break
        self.active_compaction_commit_seq = next_comp_seq

        next_slots: dict[str, dict[str, Any]] = {}
        for cid, samples in self._calibration_samples_by_conv.items():
            best: dict[str, Any] | None = None
            for sample in samples:
                if not (_vis(sample["attSeq"]) and _vis(sample["requestCommitSeq"])):
                    continue
                if best is None or (
                    sample["requestCommitSeq"],
                    sample["attemptNumber"],
                ) > (best["requestCommitSeq"], best["attemptNumber"]):
                    best = sample
            if best is not None:
                next_slots[cid] = best
        self.active_calibration_slot = next_slots

    def _apply_tombstone(self, identifier: str) -> None:
        if identifier.startswith(CONVERSATION_PREFIX):
            self.active_conversation_keys.discard(identifier)
            return
        if identifier.startswith(SUBTREE_CLOSE_PREFIX):
            self.active_subtree_close_keys.discard(identifier)
            return
        if identifier.startswith(SUBTREE_REPARENT_PREFIX):
            self.active_subtree_reparent_keys.discard(identifier)
            return
        if identifier.startswith(CALL_PREFIX):
            cref = identifier[len(CALL_PREFIX):]
            self.active_calls.pop(cref, None)
            self.active_running_calls.discard(cref)
            return
        if identifier.startswith(INTERACTION_PREFIX):
            self.active_interactions.pop(identifier, None)
            self.active_pending_interactions.discard(identifier)
            return
        if identifier.startswith(DELEGATION_PREFIX):
            prev_entry = self.active_delegations.pop(identifier, None)
            self.active_open_delegations.discard(identifier)
            if prev_entry is not None:
                pm = prev_entry[1]
                dcid = pm.get("delegatorConversationId")
                dtid = pm.get("delegatorTurnId")
                if isinstance(dcid, str) and isinstance(dtid, str):
                    bucket = self.active_delegations_by_turn.get((dcid, dtid))
                    if bucket is not None:
                        bucket.discard(identifier)
                        if not bucket:
                            self.active_delegations_by_turn.pop((dcid, dtid), None)
            return
        if identifier.startswith(SIDEBAND_PREFIX):
            self.active_sidebands.pop(identifier, None)
            return
        if is_timeline_key(identifier):
            self.timeline_latest.pop(identifier, None)
            return
        if identifier.startswith("conv:"):
            parsed_msg = parse_message_key(identifier)
            if parsed_msg is not None:
                cid, idx = parsed_msg
                conv_map = self.active_conv_messages.get(cid)
                if conv_map is not None and idx in conv_map:
                    conv_map.pop(idx, None)
                    self._active_conv_sorted_indices.pop(cid, None)
                return
            parsed_turn = parse_turn_key(identifier)
            if parsed_turn is not None:
                cid, tid = parsed_turn
                tmap = self.active_turns.get(cid)
                if tmap is not None:
                    tmap.pop(tid, None)
                rt = self.active_running_turns.get(cid)
                if rt is not None:
                    rt.discard(tid)
                return
            parsed_inbox = parse_inbox_key(identifier)
            if parsed_inbox is not None:
                cid, _ = parsed_inbox
                imap = self.active_inboxes.get(cid)
                if imap is not None:
                    imap.pop(identifier, None)
                return
            parsed_pd = parse_pending_directive_key(identifier)
            if parsed_pd is not None:
                cid, _ = parsed_pd
                pmap = self.active_pending_directives.get(cid)
                if pmap is not None:
                    pmap.pop(identifier, None)
                self.active_queued_directives.discard(identifier)

    def is_non_null_at(self, key: str, seq: int) -> bool:
        return seq not in self.null_seqs.get(key, _EMPTY_INT_SET)

    def latest_seq_in(self, key: str, branch_seqs: set[int] | None) -> int | None:
        """Return the highest committed ``seq`` for ``key`` visible in ``branch_seqs`` (or active)."""
        if branch_seqs is None:
            return self.latest_seq.get(key)
        versions = self.version_seqs.get(key)
        if not versions:
            return None
        for seq in reversed(versions):
            if seq in branch_seqs:
                return seq
        return None

    def latest_seq_before(self, key: str, before_seq: int) -> int | None:
        versions = self.version_seqs.get(key)
        if not versions:
            return None
        pos = bisect_left(versions, before_seq)
        if pos <= 0:
            return None
        return versions[pos - 1]

    def active_sorted_message_indices(self, cid: str) -> list[int]:
        cached = self._active_conv_sorted_indices.get(cid)
        if cached is not None:
            return cached
        conv_map = self.active_conv_messages.get(cid)
        if not conv_map:
            return []
        ordered = sorted(conv_map)
        self._active_conv_sorted_indices[cid] = ordered
        return ordered

    def get_conversation_message_slots(
        self,
        cid: str,
        branch_seqs: set[int] | None,
    ) -> list[tuple[int, int]]:
        """Return ascending ``[(msg_index, seq), ...]`` for ``cid`` on active or frozen branch."""
        if branch_seqs is None:
            conv_map = self.active_conv_messages.get(cid)
            if not conv_map:
                return []
            indices = self.active_sorted_message_indices(cid)
            return [(idx, conv_map[idx][0]) for idx in indices]

        all_indices = self.conv_msg_all_indices.get(cid)
        if not all_indices:
            return []
        slots: list[tuple[int, int]] = []
        for idx in sorted(all_indices):
            key = f"conv:{cid}:msg:{idx}"
            seq = self.latest_seq_in(key, branch_seqs)
            if seq is not None and self.is_non_null_at(key, seq):
                slots.append((idx, seq))
        return slots

    def get_conversation_message_metas(
        self,
        cid: str,
        branch_seqs: set[int] | None,
    ) -> list[dict[str, Any]]:
        """Return ascending logical ``msg_meta`` list for ``cid`` on active or frozen branch (0 pread)."""
        if branch_seqs is None:
            conv_map = self.active_conv_messages.get(cid)
            if not conv_map:
                return []
            indices = self.active_sorted_message_indices(cid)
            return [conv_map[idx][1] for idx in indices]

        all_indices = self.conv_msg_all_indices.get(cid)
        if not all_indices:
            return []
        metas: list[dict[str, Any]] = []
        for idx in sorted(all_indices):
            key = f"conv:{cid}:msg:{idx}"
            seq = self.latest_seq_in(key, branch_seqs)
            if seq is not None and self.is_non_null_at(key, seq):
                m_meta = self.msg_meta_at.get((cid, idx, seq))
                if m_meta is not None:
                    metas.append(m_meta)
        return metas

    def find_unpaired_tool_refs(self, cid: str) -> tuple[set[str], list[int]]:
        """Return ``(unpaired_call_refs, assistant_msg_indices_with_unpaired)`` in 0 preads."""
        conv_map = self.active_conv_messages.get(cid)
        if not conv_map:
            return set(), []
        indices = self.active_sorted_message_indices(cid)
        paired: set[str] = set()
        for idx in indices:
            m = conv_map[idx][1]
            if m.get("role") == "tool":
                ref = m.get("callRef") or m.get("callId")
                if ref:
                    paired.add(ref)
        unpaired: set[str] = set()
        assistant_indices: list[int] = []
        for idx in indices:
            m = conv_map[idx][1]
            if m.get("role") == "assistant":
                refs = m.get("assistantToolCallRefs")
                if not refs:
                    continue
                missing = [r for r in refs if r not in paired]
                if missing:
                    unpaired.update(missing)
                    assistant_indices.append(idx)
        return unpaired, assistant_indices
