//! Unified in-memory secondary metadata index (`SecondaryMetaIndex`), `CalibrationSlot`,
//! `MsgSlot`, and O(turn delegations) `active_delegations_by_turn` maintenance (Layer 2).

use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde_json::Value;

use crate::records::conversation::{parse_message_key, parse_turn_key};
use crate::records::summary::{
    ATTEMPT_PREFIX, AttemptMeta, CALL_PREFIX, CallMeta, DELEGATION_PREFIX, MessageMeta,
    REQUEST_PREFIX, RequestMeta, TurnMeta,
};
use crate::storage::journal_index::{IndexRow, NULL_VALUE_DIGEST};

/// Strictly O(1) cached physical calibration sample for a single `(branch_id, conversation_id)`,
/// monotonically advanced by `(request_commit_seq, attempt_number)` only for confirmed
/// (`"input" ∈ finalFields`) positive `usage.input` `purpose == "turn"` attempts.
///
/// Business thresholds (`MIN_CALIBRATION_RAW_TOKENS`, `MAX_CALIBRATION_RATIO`, compaction
/// barrier, model/hash routing match) are evaluated exclusively in Layer 4
/// (`runtime::context::selection::resolve_input_token_calibration_ratio`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CalibrationSlot {
    /// Freeze commit seq of the linked `request:<requestRef>` (NOT the later attempt commit seq).
    pub request_commit_seq: u64,
    /// Attempt number within that frozen request (`>= 1`).
    pub attempt_number: u64,
    /// Confirmed actual input tokens (`usage.input > 0`).
    pub actual_input: u64,
    /// Uncalibrated static input token estimate recorded on the frozen request.
    pub raw_est: u64,
    /// Model key from the attempt/request.
    pub model: String,
    /// Model binding hash from the frozen request, if recorded.
    pub model_binding_hash: Option<String>,
}

/// Per-conversation message slot anchored to its committing `seq` and post-hydration `MessageMeta`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct MsgSlot {
    pub seq: u64,
    pub meta: MessageMeta,
}

/// Unified in-memory secondary metadata index populated identically across warm prefix load,
/// tail replay, cold streaming replay, live `append`, and `rewind`.
///
/// Historical per-seq metadata and `version_seqs` are NEVER discarded when later `rewind` commits
/// write `null` tombstones, guaranteeing warm and cold frozen-branch queries return byte-identical
/// results via `visible(timeline, branch_id).seqs`.
#[derive(Default)]
pub(crate) struct SecondaryMetaIndex {
    /// All committed `(seq, change_index)` per key in ascending `seq` order.
    pub version_seqs: HashMap<String, Vec<(u64, usize)>>,
    /// Latest live (non-null) `seq` per key at the current physical head.
    pub latest_live_seq: HashMap<String, u64>,
    /// Earliest non-null (freeze) commit `seq` for `request:<ref>` (O(1) lookup).
    pub request_freeze_seq: HashMap<String, u64>,
    /// Global latest non-null `seq` for `request:<ref>` (NEVER filtered by `branch_seqs`).
    pub latest_request_seq: HashMap<String, u64>,
    /// Global latest non-null `RequestMeta` keyed by `request:<ref>`.
    pub latest_requests: HashMap<String, RequestMeta>,
    /// All historical `RequestMeta` keyed by `(request_key, seq)` for strict branch-scoped reads.
    pub request_meta_by_seq: HashMap<(String, u64), RequestMeta>,
    /// All `request:<ref>` keys ever observed in ascending order.
    pub request_keys: BTreeSet<String>,
    /// All historical `MessageMeta` keyed by `(msg_key, seq)`.
    pub msg_meta_by_seq: HashMap<(String, u64), MessageMeta>,
    /// All message keys ever seen per conversation `cid -> (index -> msg_key)`.
    pub msg_keys_by_conv: HashMap<String, BTreeMap<u64, String>>,
    /// Current active branch's live non-null messages per conversation `cid -> BTreeMap<u64, MsgSlot>`.
    pub active_msgs_by_conv: HashMap<String, BTreeMap<u64, MsgSlot>>,
    /// All historical `CallMeta` keyed by `(call_key, seq)`.
    pub call_meta_by_seq: HashMap<(String, u64), CallMeta>,
    /// Current active branch's live non-null calls `call_key -> (seq, CallMeta)`.
    pub active_calls: HashMap<String, (u64, CallMeta)>,
    /// Session-global latest non-null `AttemptMeta` keyed by `attempt:...` across all physical branches.
    pub latest_attempts: HashMap<String, AttemptMeta>,
    /// All historical `AttemptMeta` keyed by `(attempt_key, commit_seq)` for branch-scoped recovery/rewind.
    pub attempt_meta_by_seq: HashMap<(String, u64), AttemptMeta>,
    /// All attempt keys ever seen per conversation `cid -> set<attempt_key>`.
    pub attempt_keys_by_conv: HashMap<String, BTreeSet<String>>,
    /// Effective commit `seq` of the live `conv:<cid>:compaction` record on the current active branch.
    pub active_compaction_commit_seq: HashMap<String, u64>,
    /// Strictly O(1) physical calibration sample per `(branch_id, conversation_id)`.
    pub calibration_slots: HashMap<(String, String), CalibrationSlot>,
    /// All historical `TurnMeta` keyed by `(turn_key, seq)`.
    pub turn_meta_by_seq: HashMap<(String, u64), TurnMeta>,
    /// All turn keys ever seen per conversation `cid -> set<turn_key>`.
    pub turn_keys_by_conv: HashMap<String, BTreeSet<String>>,
    /// Current active branch's live non-null turns `cid -> (turn_key -> (seq, TurnMeta))`.
    pub active_turns_by_conv: HashMap<String, HashMap<String, (u64, TurnMeta)>>,
    /// O(turn delegations) in-memory bucket index: `(delegatorCid, delegatorTurnId) -> set<delegation:<callRef>>`
    /// maintained across append, tombstone/`null` removal, `rewind`, and warm-open install.
    pub active_delegations_by_turn: HashMap<(String, String), BTreeSet<String>>,
    /// Reverse lookup `delegation:<callRef> -> (delegatorCid, delegatorTurnId)` for O(1) updates/removals.
    pub active_delegation_owner: HashMap<String, (String, String)>,
    /// Monotonic watermark of `pending-directive` `sequence`.
    pub max_pending_directive_seq: u64,
    /// Monotonic watermark of `schedule.terminalOrder` per `turnId`.
    pub max_schedule_terminal_order_by_turn: BTreeMap<String, u64>,
}

impl SecondaryMetaIndex {
    pub(crate) fn clear(&mut self) {
        *self = Self::default();
    }

    /// Insert or update an active-branch `delegation:<callRef>` key in `active_delegations_by_turn`.
    pub(crate) fn upsert_active_delegation(&mut self, key: &str, value: &Value) {
        if !key.starts_with(DELEGATION_PREFIX) {
            return;
        }
        let owner = value
            .as_object()
            .and_then(|obj| {
                let cid = obj
                    .get("delegatorConversationId")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())?;
                let tid = obj
                    .get("delegatorTurnId")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())?;
                Some((cid.to_owned(), tid.to_owned()))
            });
        if let Some(prev_owner) = self.active_delegation_owner.get(key).cloned() {
            if owner.as_ref() == Some(&prev_owner) {
                return;
            }
            if let Some(bucket) = self.active_delegations_by_turn.get_mut(&prev_owner) {
                bucket.remove(key);
                if bucket.is_empty() {
                    self.active_delegations_by_turn.remove(&prev_owner);
                }
            }
            self.active_delegation_owner.remove(key);
        }
        if let Some(new_owner) = owner {
            self.active_delegations_by_turn
                .entry(new_owner.clone())
                .or_default()
                .insert(key.to_owned());
            self.active_delegation_owner
                .insert(key.to_owned(), new_owner);
        }
    }

    /// Remove a `delegation:<callRef>` key from `active_delegations_by_turn` (on `null` tombstone).
    pub(crate) fn remove_active_delegation(&mut self, key: &str) {
        if let Some(prev_owner) = self.active_delegation_owner.remove(key)
            && let Some(bucket) = self.active_delegations_by_turn.get_mut(&prev_owner)
        {
            bucket.remove(key);
            if bucket.is_empty() {
                self.active_delegations_by_turn.remove(&prev_owner);
            }
        }
    }

    /// Rebuild `active_delegations_by_turn` from the active branch's `working_set` (warm open / `rewind`).
    pub(crate) fn rebuild_active_delegations_from_working_set(
        &mut self,
        working_set: &BTreeMap<String, Value>,
    ) {
        self.active_delegations_by_turn.clear();
        self.active_delegation_owner.clear();
        for (key, val) in working_set {
            if key.starts_with(DELEGATION_PREFIX) && val.is_object() {
                self.upsert_active_delegation(key, val);
            }
        }
    }

    /// Apply one committed `IndexRow` (warm prefix, tail, cold streaming, or live append)
    /// deterministically into the unified secondary index and `order`.
    pub(crate) fn apply_row(&mut self, row: &IndexRow, order: &mut Vec<String>) {
        let seq = row.seq;
        for (change_idx, (id, digest)) in row.ids.iter().enumerate() {
            let entry = self.version_seqs.entry(id.clone()).or_insert_with(|| {
                order.push(id.clone());
                Vec::new()
            });
            entry.push((seq, change_idx));

            if digest == NULL_VALUE_DIGEST {
                self.latest_live_seq.remove(id);
                if let Some((cid, idx)) = parse_message_key(id) {
                    if let Some(cmap) = self.active_msgs_by_conv.get_mut(cid) {
                        cmap.remove(&idx);
                    }
                } else if id.starts_with(CALL_PREFIX) {
                    self.active_calls.remove(id);
                } else if id.starts_with(ATTEMPT_PREFIX) {
                    self.latest_attempts.remove(id);
                } else if id.starts_with(REQUEST_PREFIX) {
                    self.latest_request_seq.remove(id);
                    self.latest_requests.remove(id);
                } else if id.starts_with(DELEGATION_PREFIX) {
                    self.remove_active_delegation(id);
                } else if let Some((cid, _)) = parse_turn_key(id)
                    && let Some(tmap) = self.active_turns_by_conv.get_mut(cid)
                {
                    tmap.remove(id);
                }
            } else {
                self.latest_live_seq.insert(id.clone(), seq);
                if id.starts_with(REQUEST_PREFIX) {
                    self.latest_request_seq.insert(id.clone(), seq);
                }
            }
        }

        for m in &row.meta.messages {
            let key = format!("conv:{}:msg:{}", m.cid, m.index);
            self.msg_meta_by_seq.insert((key.clone(), seq), m.clone());
            self.msg_keys_by_conv
                .entry(m.cid.clone())
                .or_default()
                .insert(m.index, key);
            self.active_msgs_by_conv
                .entry(m.cid.clone())
                .or_default()
                .insert(
                    m.index,
                    MsgSlot {
                        seq,
                        meta: m.clone(),
                    },
                );
        }

        for a in &row.meta.attempts {
            self.latest_attempts.insert(a.key.clone(), a.clone());
            self.attempt_meta_by_seq
                .insert((a.key.clone(), seq), a.clone());
            if let Some(ref cid) = a.conversation_id {
                self.attempt_keys_by_conv
                    .entry(cid.clone())
                    .or_default()
                    .insert(a.key.clone());
            }
        }

        for c in &row.meta.calls {
            let key = format!("{CALL_PREFIX}{}", c.call_ref);
            self.call_meta_by_seq.insert((key.clone(), seq), c.clone());
            self.active_calls.insert(key, (seq, c.clone()));
            if let (Some(tid), Some(ord)) = (&c.turn_id, c.schedule_terminal_order) {
                let slot = self
                    .max_schedule_terminal_order_by_turn
                    .entry(tid.clone())
                    .or_insert(0);
                if ord > *slot {
                    *slot = ord;
                }
            }
        }

        for r in &row.meta.requests {
            let key = format!("{REQUEST_PREFIX}{}", r.request_ref);
            self.request_freeze_seq.entry(key.clone()).or_insert(seq);
            self.latest_request_seq.insert(key.clone(), seq);
            self.latest_requests.insert(key.clone(), r.clone());
            self.request_keys.insert(key.clone());
            self.request_meta_by_seq.insert((key, seq), r.clone());
        }

        for t in &row.meta.turns {
            let key = format!("conv:{}:turn:{}", t.cid, t.turn_id);
            self.turn_meta_by_seq.insert((key.clone(), seq), t.clone());
            self.turn_keys_by_conv
                .entry(t.cid.clone())
                .or_default()
                .insert(key.clone());
            self.active_turns_by_conv
                .entry(t.cid.clone())
                .or_default()
                .insert(key, (seq, t.clone()));
        }
    }
}
