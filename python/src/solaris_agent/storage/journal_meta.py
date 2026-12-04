"""Unified in-memory SecondaryMetaIndex shared identically across warm, tail, cold, append, and rewind paths."""

from bisect import bisect_left
from typing import Any

from ..records.conversation import (
    CONVERSATION_PREFIX,
    parse_inbox_key,
    parse_message_key,
    parse_pending_directive_key,
    parse_turn_key,
)
from ..records.interaction import INTERACTION_PREFIX
from ..records.summary import (
    ATTEMPT_PREFIX,
    CALL_PREFIX,
    REQUEST_PREFIX,
    SIDEBAND_PREFIX,
    is_timeline_key,
)
from .journal_index import value_digest_of

NULL_VALUE_DIGEST = value_digest_of(None)
_EMPTY_INT_SET: frozenset[int] = frozenset()
_TERMINAL_ATTEMPT_STATUSES: frozenset[str] = frozenset(
    {"succeeded", "failed", "cancelled", "interrupted"}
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

        # Attempts (global across all physical branches + per-conv terminal turn index for O(1) calibration)
        self.attempts_latest: dict[str, dict[str, Any]] = {}
        self.attempt_commit_seq: dict[str, int] = {}
        self.turn_attempts_by_conv: dict[str, list[tuple[int, str]]] = {}

        # Calls
        self.calls_meta_at: dict[tuple[str, int], dict[str, Any]] = {}
        self.active_calls: dict[str, tuple[int, dict[str, Any]]] = {}
        self.active_running_calls: set[str] = set()

        # Requests (per-seq + resultBody artifact index + global latest non-null)
        self.requests_latest: dict[str, tuple[int, dict[str, Any]]] = {}
        self.requests_meta_at: dict[tuple[str, int], dict[str, Any]] = {}
        self.request_refs_by_result_body: dict[str, list[tuple[str, int]]] = {}

        # Working-set & timeline tracking
        self.active_conversation_keys: set[str] = set()
        self.turns_meta_at: dict[tuple[str, str, int], dict[str, Any]] = {}
        self.active_turns: dict[str, dict[str, tuple[int, dict[str, Any]]]] = {}
        self.active_running_turns: dict[str, set[str]] = {}
        self.active_interactions: dict[str, tuple[int, dict[str, Any]]] = {}
        self.active_pending_interactions: set[str] = set()
        self.active_inboxes: dict[str, dict[str, tuple[int, dict[str, Any]]]] = {}
        self.active_pending_directives: dict[str, dict[str, tuple[int, dict[str, Any]]]] = {}
        self.active_queued_directives: set[str] = set()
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

            if digest == NULL_VALUE_DIGEST:
                self.null_seqs.setdefault(identifier, set()).add(seq)
                self._apply_tombstone(identifier)
            else:
                self.latest_non_null_seq[identifier] = seq
                if identifier.startswith(CONVERSATION_PREFIX):
                    self.active_conversation_keys.add(identifier)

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

        for a_meta in meta.get("attempts") or ():
            ref = a_meta.get("ref")
            if isinstance(ref, str) and ref:
                akey = f"{ATTEMPT_PREFIX}{ref}"
                self.attempts_latest[akey] = a_meta
                self.attempt_commit_seq[akey] = seq
                if (
                    a_meta.get("purpose", "turn") == "turn"
                    and a_meta.get("status") in _TERMINAL_ATTEMPT_STATUSES
                ):
                    a_cid = a_meta.get("conversationId")
                    a_usage = a_meta.get("usage")
                    a_in = a_usage.get("input") if isinstance(a_usage, dict) else None
                    if isinstance(a_cid, str) and a_cid and type(a_in) is int and a_in > 0:
                        self.turn_attempts_by_conv.setdefault(a_cid, []).append((seq, akey))

        for c_meta in meta.get("calls") or ():
            cref = c_meta.get("callRef")
            if isinstance(cref, str) and cref:
                self.calls_meta_at[(cref, seq)] = c_meta
                self.active_calls[cref] = (seq, c_meta)
                if c_meta.get("status") == "running":
                    self.active_running_calls.add(cref)
                else:
                    self.active_running_calls.discard(cref)

        for r_meta in meta.get("requests") or ():
            rref = r_meta.get("requestRef")
            if isinstance(rref, str) and rref:
                self.requests_latest[rref] = (seq, r_meta)
                self.requests_meta_at[(rref, seq)] = r_meta
                rb_ref = r_meta.get("resultBodyArtifactRef")
                if isinstance(rb_ref, str) and rb_ref:
                    self.request_refs_by_result_body.setdefault(rb_ref, []).append((rref, seq))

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

        for sb_meta in meta.get("sidebands") or ():
            skey = sb_meta.get("key")
            if isinstance(skey, str):
                self.active_sidebands[skey] = (seq, sb_meta)

        for tl_pair in meta.get("timeline") or ():
            tl_key, tl_val = tl_pair[0], tl_pair[1]
            if verify_timeline_digests and id_map is not None:
                expected = id_map.get(tl_key)
                if expected is None or value_digest_of(tl_val) != expected:
                    return False
            self.timeline_latest[tl_key] = tl_val

        for rw_meta in meta.get("rewinds") or ():
            self.rewinds.append(rw_meta)

        return True

    def _apply_tombstone(self, identifier: str) -> None:
        if identifier.startswith(CONVERSATION_PREFIX):
            self.active_conversation_keys.discard(identifier)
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
