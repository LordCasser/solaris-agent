//! 追加式 JSONL 日志：O(working_set) 惰性前缀冷开、统一内存二级索引 `SecondaryMetaIndex`、
//! 复用只读 `File` 句柄定位 `pread`（行级 SHA-256 校验）、浅结果水合与可丢弃派生索引发布。

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{File, OpenOptions};
#[cfg(test)]
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64};
#[cfg(test)]
use std::sync::atomic::Ordering;

use serde_json::Value;

use crate::errors::{Error, Result};
use crate::records::attempt::{
    UsageQuery, confirmed_session_tokens_lower_bound, project_usage_from_attempts,
};
use crate::records::binding::BINDING_KEY;
use crate::records::conversation::{
    CONVERSATION_PREFIX, SESSION_META_KEY, SUBTREE_CLOSE_PREFIX, compaction_key, conversation_key,
    foreground_conversation_id_from_meta, parse_compaction_key, parse_message_key,
    parse_pending_directive_key, parse_turn_key, root_conversation_id_from_meta,
};
use crate::records::summary::{
    ATTEMPT_PREFIX, AttemptMeta, CALL_PREFIX, CallMeta, DELEGATION_PREFIX, INTERACTION_PREFIX,
    MessageMeta, REQUEST_PREFIX, REWIND_OP_PREFIX, REWIND_PREFIX, RequestMeta, RowMeta, TurnMeta,
    extract_physical_request_result_body_refs, max_iso_timestamp, should_keep_in_working_set,
};
use crate::records::timeline::{BRANCH_PREFIX, CURRENT_KEY, TimelineIndex, checked_timeline, visible};

use super::journal_index::{
    self, GenerationWorkingSet, IndexRow, ManifestSummary, NULL_VALUE_DIGEST, open_readonly_shared,
};
use super::response;

mod codec;
mod replay;
#[cfg(test)]
mod tests;

use codec::{Sink, collect_codec_refs, encode_line, storage_failed, validate_changes, write_batch};
#[cfg(test)]
use codec::{MAX_RECORD_BYTES, decode, valid_id};

/// Minimum uncalibrated static request estimate eligible for upward calibration (`4_096`).
pub(crate) const MIN_CALIBRATION_RAW_TOKENS: u64 = 4_096;

/// Strictly O(1) cached calibration sample for a single `(branch_id, conversation_id)`,
/// monotonically advanced by `(request_commit_seq, attempt_number)` only for confirmed
/// (`"input" ∈ finalFields`) positive `usage.input` `purpose == "turn"` attempts.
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
    /// Strictly O(1) calibration slot per `(branch_id, conversation_id)`.
    pub calibration_slots: HashMap<(String, String), CalibrationSlot>,
    /// All historical `TurnMeta` keyed by `(turn_key, seq)`.
    pub turn_meta_by_seq: HashMap<(String, u64), TurnMeta>,
    /// All turn keys ever seen per conversation `cid -> set<turn_key>`.
    pub turn_keys_by_conv: HashMap<String, BTreeSet<String>>,
    /// Current active branch's live non-null turns `cid -> (turn_key -> (seq, TurnMeta))`.
    pub active_turns_by_conv: HashMap<String, HashMap<String, (u64, TurnMeta)>>,
    /// Monotonic watermark of `pending-directive` `sequence`.
    pub max_pending_directive_seq: u64,
    /// Monotonic watermark of `schedule.terminalOrder` per `turnId`.
    pub max_schedule_terminal_order_by_turn: BTreeMap<String, u64>,
}

impl SecondaryMetaIndex {
    pub(crate) fn clear(&mut self) {
        *self = Self::default();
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

/// Write-side derived index publication tracking.
#[derive(Default)]
struct Derived {
    frontier_seq: u64,
    frontier_offset: u64,
    published: bool,
    last_generation: Option<String>,
    pending_bytes: u64,
    pending_batches: u64,
    force: bool,
}

/// Options for opening a [`Journal`] with explicit session identity, artifact/index directories,
/// cooperative cancellation, or strictly read-only snapshot semantics.
#[derive(Clone, Debug, Default)]
pub struct JournalOpenOptions {
    /// Explicit session ID written into derived index manifests instead of deriving from journal filename.
    pub session_id: Option<String>,
    /// Explicit directory for externalized response bodies (`<sha256>.json`).
    pub response_artifacts_dir: Option<PathBuf>,
    /// Explicit directory for derived read index (`manifest.json` and `g/<sha256>.idx`).
    pub index_dir: Option<PathBuf>,
    /// Strictly read-only snapshot mode: never creates dirs, never opens writer, never repairs tail, never writes/deletes index.
    pub read_only: bool,
    /// Optional pre-read journal bytes for single-read TOCTOU-free read-only loading.
    pub initial_data: Option<Vec<u8>>,
    /// Optional cooperative cancellation flag polled during long cold/tail replay inside `spawn_blocking`.
    pub cancel_flag: Option<Arc<AtomicBool>>,
}

/// Single-session append-only JSONL Journal with bounded working-set projection, unified
/// `SecondaryMetaIndex`, and reusable shared read-only `File` handle for on-demand verified `pread`.
pub struct Journal {
    path: PathBuf,
    session_id_override: Option<String>,
    response_artifacts_dir_override: Option<PathBuf>,
    index_dir_override: Option<PathBuf>,
    read_only: bool,
    seq: u64,
    size: u64,
    /// Pinned byte boundary in read-only mode (all `pread`s strictly reject `offset + length > limit`).
    snapshot_limit_offset: Option<u64>,
    /// Reusable read-only `File` handle (Windows `share_mode(7)`, POSIX `O_CLOEXEC`).
    reader: Option<File>,
    /// Optional in-memory bytes when opened with `initial_data` (no disk file needed for `pread`).
    initial_data: Option<Vec<u8>>,
    /// Bounded working-set logical records (always logical and up-to-date, zero `UnsafeCell`).
    working_set: BTreeMap<String, Value>,
    /// First-insertion key order across `1..=seq`.
    order: Vec<String>,
    /// Per-commit verified index rows (`1..=seq`, offset/length/digest/ordered ids/meta).
    rows: Vec<IndexRow>,
    /// Unified in-memory secondary index (warm, cold, and live identical).
    secondary: SecondaryMetaIndex,
    handle: Option<Box<dyn Sink>>,
    faulted: bool,
    derived: Derived,
    warm_prefix_installed: bool,
    index_observations: u32,
    pread_count: AtomicU64,
}

impl Journal {
    /// Replace only this Journal's test sink; production writes retain the original sink.
    #[cfg(test)]
    pub(crate) fn fail_append(&mut self, on_sync: bool) {
        struct FailedSink {
            inner: Box<dyn Sink>,
            on_sync: bool,
        }
        impl Sink for FailedSink {
            fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
                if self.on_sync {
                    self.inner.write_all(bytes)
                } else {
                    Err(io::Error::other("injected Journal write failure"))
                }
            }
            fn sync_all(&mut self) -> io::Result<()> {
                Err(io::Error::other("injected Journal sync failure"))
            }
        }
        self.handle = Some(Box::new(FailedSink {
            inner: self.handle.take().expect("open test Journal"),
            on_sync,
        }));
    }

    #[cfg(test)]
    pub fn open(path: impl Into<PathBuf>) -> Result<Self> {
        Self::open_with(path, JournalOpenOptions::default())
    }

    /// Open a Journal with explicit layout paths, session identity, or read-only mode.
    pub fn open_with(path: impl Into<PathBuf>, opts: JournalOpenOptions) -> Result<Self> {
        let path = path.into();
        if !opts.read_only
            && let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent).map_err(|_| storage_failed())?;
        }
        let mut journal = Self::new_empty(path, &opts);
        journal.load(opts.initial_data, opts.cancel_flag.as_deref())?;
        Ok(journal)
    }

    /// Open a strictly read-only Journal bound to an ALREADY-opened `File` handle and pinned
    /// `snapshot_limit_offset`, guaranteeing zero path re-open and zero cross-recreation reads.
    pub(crate) fn open_pinned_readonly(
        path: impl Into<PathBuf>,
        file: File,
        snapshot_limit_offset: u64,
        mut opts: JournalOpenOptions,
    ) -> Result<Self> {
        opts.read_only = true;
        let mut journal = Self::new_empty(path.into(), &opts);
        journal.load_pinned_readonly(file, snapshot_limit_offset, opts.cancel_flag.as_deref())?;
        Ok(journal)
    }

    fn new_empty(path: PathBuf, opts: &JournalOpenOptions) -> Self {
        Self {
            path,
            session_id_override: opts.session_id.clone(),
            response_artifacts_dir_override: opts.response_artifacts_dir.clone(),
            index_dir_override: opts.index_dir.clone(),
            read_only: opts.read_only,
            seq: 0,
            size: 0,
            snapshot_limit_offset: None,
            reader: None,
            initial_data: None,
            working_set: BTreeMap::new(),
            order: Vec::new(),
            rows: Vec::new(),
            secondary: SecondaryMetaIndex::default(),
            handle: None,
            faulted: false,
            derived: Derived::default(),
            warm_prefix_installed: false,
            index_observations: 0,
            pread_count: AtomicU64::new(0),
        }
    }

    /// Current commit sequence number (`0` for an empty journal).
    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// End byte offset immediately after commit `seq` (`0` for `seq == 0`).
    pub(crate) fn row_end_offset(&self, seq: u64) -> Option<u64> {
        if seq == 0 {
            return Some(0);
        }
        self.rows
            .get(seq as usize - 1)
            .filter(|r| r.seq == seq)
            .map(|r| r.offset + r.length)
    }

    /// Bounded in-memory logical working set (`session:*`, `binding`, timeline records,
    /// `conversation:*`, `conv:*:board`, `conv:*:compaction`, non-terminal interactions/inboxes/
    /// pending-directives/turns/calls/attempts/sidebands). Zero `pread`, infallible.
    pub(crate) fn working_set(&self) -> &BTreeMap<String, Value> {
        &self.working_set
    }

    /// Read-only access to the unified `SecondaryMetaIndex`.
    pub(crate) fn secondary(&self) -> &SecondaryMetaIndex {
        &self.secondary
    }

    /// First-insertion key order across `1..=seq`.
    #[cfg(test)]
    pub fn order(&self) -> &[String] {
        &self.order
    }

    pub(crate) fn max_pending_directive_seq(&self) -> u64 {
        self.secondary.max_pending_directive_seq
    }

    pub(crate) fn next_schedule_terminal_order(&self, turn_id: &str) -> u64 {
        self.secondary
            .max_schedule_terminal_order_by_turn
            .get(turn_id)
            .copied()
            .unwrap_or(0)
            + 1
    }

    /// Number of on-demand `pread`s executed after load (observability for tests).
    #[cfg(test)]
    pub(crate) fn pread_count(&self) -> u64 {
        self.pread_count.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn reset_pread_count(&self) {
        self.pread_count.store(0, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn index_observations(&self) -> u32 {
        self.index_observations
    }

    #[cfg(test)]
    pub(crate) fn fast_installed(&self) -> bool {
        self.warm_prefix_installed
    }

    /// Force index publication on the next successful append (called before `rewind`).
    pub(crate) fn request_forced_publication(&mut self) {
        self.derived.force = true;
    }

    /// Look up the latest live (non-null) logical value of `id` on the current physical head:
    /// checks `working_set` first (0 `pread`), then does O(1) verified `pread` if disk-resident.
    pub(crate) fn get_record(&mut self, id: &str) -> Result<Option<Value>> {
        if let Some(val) = self.working_set.get(id) {
            return Ok(Some(val.clone()));
        }
        let Some(&seq) = self.secondary.latest_live_seq.get(id) else {
            return Ok(None);
        };
        let Some(val) = self.read_record_at_seq(id, seq)? else {
            return Ok(None);
        };
        if val.is_null() {
            Ok(None)
        } else {
            Ok(Some(val))
        }
    }

    /// Look up the latest non-null logical value of `id` visible in `branch_seqs` (`None` = active branch).
    pub(crate) fn get_record_in_branch(
        &mut self,
        id: &str,
        branch_seqs: Option<&BTreeSet<u64>>,
    ) -> Result<Option<Value>> {
        let Some(seqs) = branch_seqs else {
            return self.get_record(id);
        };
        let Some(slots) = self.secondary.version_seqs.get(id) else {
            return Ok(None);
        };
        let Some(&(seq, _)) = slots.iter().rev().find(|(s, _)| seqs.contains(s)) else {
            return Ok(None);
        };
        let Some(val) = self.read_record_at_seq(id, seq)? else {
            return Ok(None);
        };
        if val.is_null() {
            Ok(None)
        } else {
            Ok(Some(val))
        }
    }

    /// Return all active-branch `MessageMeta` slots for `cid` in ascending numeric `index` order (0 `pread`).
    pub(crate) fn active_conversation_messages_meta(
        &self,
        cid: &str,
    ) -> Option<&BTreeMap<u64, MsgSlot>> {
        self.secondary.active_msgs_by_conv.get(cid)
    }

    pub(crate) fn active_conversation_message_count(&self, cid: &str) -> u64 {
        self.secondary
            .active_msgs_by_conv
            .get(cid)
            .map_or(0, |m| m.len() as u64)
    }

    /// Resolve a branch's visible `index -> MsgSlot` map for `cid` purely from `SecondaryMetaIndex` (0 `pread`).
    /// For `branch_seqs == None` (active branch), prefer [`Self::active_conversation_messages_meta`].
    pub(crate) fn resolve_branch_messages_meta(
        &self,
        cid: &str,
        branch_seqs: Option<&BTreeSet<u64>>,
    ) -> BTreeMap<u64, MsgSlot> {
        let Some(seqs) = branch_seqs else {
            return self
                .secondary
                .active_msgs_by_conv
                .get(cid)
                .cloned()
                .unwrap_or_default();
        };
        let Some(keys_by_idx) = self.secondary.msg_keys_by_conv.get(cid) else {
            return BTreeMap::new();
        };
        let mut out = BTreeMap::new();
        for (&idx, key) in keys_by_idx {
            let Some(slots) = self.secondary.version_seqs.get(key) else {
                continue;
            };
            let Some(&(seq, _)) = slots.iter().rev().find(|(s, _)| seqs.contains(s)) else {
                continue;
            };
            if let Some(meta) = self.secondary.msg_meta_by_seq.get(&(key.clone(), seq)) {
                out.insert(
                    idx,
                    MsgSlot {
                        seq,
                        meta: meta.clone(),
                    },
                );
            }
        }
        out
    }

    /// Resolve a `call:<call_ref>` slot `(seq, &CallMeta)` visible on the target branch (0 `pread`).
    pub(crate) fn resolve_call_meta_in_branch(
        &self,
        call_ref: &str,
        branch_seqs: Option<&BTreeSet<u64>>,
    ) -> Option<(u64, &CallMeta)> {
        let key = format!("{CALL_PREFIX}{call_ref}");
        let Some(seqs) = branch_seqs else {
            return self
                .secondary
                .active_calls
                .get(&key)
                .map(|(s, m)| (*s, m));
        };
        let slots = self.secondary.version_seqs.get(&key)?;
        let &(seq, _) = slots.iter().rev().find(|(s, _)| seqs.contains(s))?;
        let meta = self.secondary.call_meta_by_seq.get(&(key, seq))?;
        Some((seq, meta))
    }

    /// Load a single message `conv:<cid>:msg:<index>` at a known commit `seq` via O(1) shallow `pread`.
    pub(crate) fn read_message_at_seq(
        &mut self,
        cid: &str,
        index: u64,
        seq: u64,
    ) -> Result<Option<Value>> {
        let key = format!("conv:{cid}:msg:{index}");
        let Some(val) = self.read_record_at_seq(&key, seq)? else {
            return Ok(None);
        };
        if val.is_null() {
            Ok(None)
        } else {
            Ok(Some(val))
        }
    }

    /// Load all active-branch messages for `cid` in ascending numeric `index` order.
    pub(crate) fn load_conversation_messages(&mut self, cid: &str) -> Result<Vec<Value>> {
        let targets: Vec<(u64, u64)> = match self.secondary.active_msgs_by_conv.get(cid) {
            Some(slots) => slots.iter().map(|(&idx, slot)| (idx, slot.seq)).collect(),
            None => return Ok(Vec::new()),
        };
        let mut out = Vec::with_capacity(targets.len());
        for (idx, seq) in targets {
            if let Some(msg) = self.read_message_at_seq(cid, idx, seq)? {
                out.push(msg);
            }
        }
        Ok(out)
    }

    /// Load ONLY the active (uncompacted + kept) message window for `cid` when `comp_view` is
    /// present, skipping compacted historical spans cleanly; falls back to all active messages when
    /// `comp_view` is `None`.
    pub(crate) fn load_conversation_active_window_messages(
        &mut self,
        cid: &str,
        comp_view: Option<&Value>,
    ) -> Result<Vec<Value>> {
        let Some(view) = comp_view else {
            return self.load_conversation_messages(cid);
        };
        let targets: Vec<(u64, u64)> = {
            let Some(slots) = self.secondary.active_msgs_by_conv.get(cid) else {
                return Ok(Vec::new());
            };
            let covered_through = view["coveredThroughMsgIndex"].as_i64().unwrap_or(-1);
            let mut needed: BTreeSet<u64> = BTreeSet::new();
            if let Some(entries) = view["entries"].as_array() {
                for entry in entries {
                    if entry["kind"].as_str() == Some("keep") {
                        if let (Some(s), Some(e)) = (
                            entry["startMsgIndex"].as_u64(),
                            entry["endMsgIndex"].as_u64(),
                        ) {
                            for (&idx, _) in slots.range(s..=e) {
                                needed.insert(idx);
                            }
                        }
                        if let Some(ranges) = entry["unitRanges"].as_object() {
                            for r in ranges.values() {
                                if let (Some(s), Some(e)) =
                                    (r["startMsgIndex"].as_u64(), r["endMsgIndex"].as_u64())
                                {
                                    for (&idx, _) in slots.range(s..=e) {
                                        needed.insert(idx);
                                    }
                                }
                            }
                        }
                    }
                }
            }
            let start_tail = if covered_through < 0 {
                0u64
            } else {
                (covered_through as u64).saturating_add(1)
            };
            for (&idx, _) in slots.range(start_tail..) {
                needed.insert(idx);
            }
            needed
                .into_iter()
                .filter_map(|idx| slots.get(&idx).map(|slot| (idx, slot.seq)))
                .collect()
        };
        let mut out = Vec::with_capacity(targets.len());
        for (idx, seq) in targets {
            if let Some(msg) = self.read_message_at_seq(cid, idx, seq)? {
                out.push(msg);
            }
        }
        Ok(out)
    }

    /// Load the last active message of `cid` (at most 1 shallow `pread`).
    pub(crate) fn load_last_conversation_message(&mut self, cid: &str) -> Result<Option<Value>> {
        let Some((idx, seq)) = self
            .secondary
            .active_msgs_by_conv
            .get(cid)
            .and_then(|slots| slots.iter().next_back().map(|(&idx, slot)| (idx, slot.seq)))
        else {
            return Ok(None);
        };
        self.read_message_at_seq(cid, idx, seq)
    }

    /// Zero-pread closed boundary index (highest exclusive message index with zero open tool calls).
    pub(crate) fn closed_boundary_index(&self, cid: &str) -> u64 {
        let Some(slots) = self.secondary.active_msgs_by_conv.get(cid) else {
            return 0;
        };
        let mut open_refs: HashSet<&str> = HashSet::new();
        let mut last_closed: u64 = 0;
        for (&idx, slot) in slots {
            match slot.meta.role.as_str() {
                "assistant" => {
                    for r in &slot.meta.assistant_tool_call_refs {
                        open_refs.insert(r.as_str());
                    }
                    if open_refs.is_empty() {
                        last_closed = idx + 1;
                    }
                }
                "tool" => {
                    if let Some(r) = slot
                        .meta
                        .call_ref
                        .as_deref()
                        .or(slot.meta.call_id.as_deref())
                    {
                        open_refs.remove(r);
                    }
                    if open_refs.is_empty() {
                        last_closed = idx + 1;
                    }
                }
                _ => {
                    if open_refs.is_empty() {
                        last_closed = idx + 1;
                    }
                }
            }
        }
        last_closed
    }

    /// Load all active-branch turns for `cid` sorted by `(createdAt, turnId)`.
    pub(crate) fn load_conversation_turns(&mut self, cid: &str) -> Result<Vec<Value>> {
        let targets: Vec<(String, u64)> = {
            let Some(tmap) = self.secondary.active_turns_by_conv.get(cid) else {
                return Ok(Vec::new());
            };
            let mut items: Vec<(&str, &str, &str, u64)> = tmap
                .iter()
                .map(|(key, (seq, meta))| {
                    (
                        meta.created_at.as_deref().unwrap_or_default(),
                        meta.turn_id.as_str(),
                        key.as_str(),
                        *seq,
                    )
                })
                .collect();
            items.sort_by(|a, b| (a.0, a.1).cmp(&(b.0, b.1)));
            items
                .into_iter()
                .map(|(_, _, key, seq)| (key.to_owned(), seq))
                .collect()
        };
        let mut out = Vec::with_capacity(targets.len());
        for (key, seq) in targets {
            if let Some(v) = self.read_record_at_seq(&key, seq)?
                && v.is_object()
            {
                out.push(v);
            }
        }
        Ok(out)
    }

    /// Load all turns for `cid` visible on the target branch (`branch_seqs == None` -> active branch)
    /// sorted by `(createdAt, turnId)`.
    pub(crate) fn load_conversation_turns_in_branch(
        &mut self,
        cid: &str,
        branch_seqs: Option<&BTreeSet<u64>>,
    ) -> Result<Vec<Value>> {
        let Some(seqs) = branch_seqs else {
            return self.load_conversation_turns(cid);
        };
        let targets: Vec<(String, u64)> = {
            let Some(keys) = self.secondary.turn_keys_by_conv.get(cid) else {
                return Ok(Vec::new());
            };
            let mut items: Vec<(&str, &str, &str, u64)> = Vec::new();
            for key in keys {
                let Some(slots) = self.secondary.version_seqs.get(key) else {
                    continue;
                };
                let Some(&(seq, _)) = slots.iter().rev().find(|(s, _)| seqs.contains(s)) else {
                    continue;
                };
                if let Some(meta) = self.secondary.turn_meta_by_seq.get(&(key.clone(), seq)) {
                    items.push((
                        meta.created_at.as_deref().unwrap_or_default(),
                        meta.turn_id.as_str(),
                        key.as_str(),
                        seq,
                    ));
                }
            }
            items.sort_by(|a, b| (a.0, a.1).cmp(&(b.0, b.1)));
            items
                .into_iter()
                .map(|(_, _, key, seq)| (key.to_owned(), seq))
                .collect()
        };
        let mut out = Vec::with_capacity(targets.len());
        for (key, seq) in targets {
            if let Some(v) = self.read_record_at_seq(&key, seq)?
                && v.is_object()
            {
                out.push(v);
            }
        }
        Ok(out)
    }

    /// Resolve all branch-visible `call:*` entries `(key, seq, &CallMeta)` in deterministic
    /// `(firstCommitSeq ASC, changeIndex ASC, key ASCII ASC)` order (`branch_seqs == None` -> active branch).
    pub(crate) fn resolve_branch_calls_meta(
        &self,
        branch_seqs: Option<&BTreeSet<u64>>,
    ) -> Vec<(String, u64, &CallMeta)> {
        let mut items: Vec<((u64, usize), String, u64, &CallMeta)> = Vec::new();
        for key in &self.order {
            if !key.starts_with(CALL_PREFIX) {
                continue;
            }
            let resolved = match branch_seqs {
                None => self.secondary.active_calls.get(key).map(|(s, m)| (*s, m)),
                Some(seqs) => self
                    .secondary
                    .version_seqs
                    .get(key)
                    .and_then(|slots| slots.iter().rev().find(|(s, _)| seqs.contains(s)))
                    .and_then(|&(seq, _)| {
                        self.secondary
                            .call_meta_by_seq
                            .get(&(key.clone(), seq))
                            .map(|meta| (seq, meta))
                    }),
            };
            if let Some((seq, meta)) = resolved {
                let first_order = self
                    .secondary
                    .version_seqs
                    .get(key)
                    .and_then(|slots| match branch_seqs {
                        None => slots.first().copied(),
                        Some(seqs) => slots.iter().find(|(s, _)| seqs.contains(s)).copied(),
                    })
                    .unwrap_or((seq, meta.change_index));
                items.push((first_order, key.clone(), seq, meta));
            }
        }
        items.sort_by(|a, b| (a.0.0, a.0.1, a.1.as_str()).cmp(&(b.0.0, b.0.1, b.1.as_str())));
        items
            .into_iter()
            .map(|(_, key, seq, meta)| (key, seq, meta))
            .collect()
    }

    /// Resolve all branch-visible `MessageMeta` entries across all conversations in deterministic
    /// `(conversationId ASCII ASC, messageIndex ASC)` order (zero `pread`).
    pub(crate) fn resolve_all_branch_messages_meta(
        &self,
        branch_seqs: Option<&BTreeSet<u64>>,
    ) -> Vec<&MessageMeta> {
        let mut out: Vec<&MessageMeta> = match branch_seqs {
            None => self
                .secondary
                .active_msgs_by_conv
                .values()
                .flat_map(|cmap| cmap.values().map(|slot| &slot.meta))
                .collect(),
            Some(seqs) => {
                let mut acc = Vec::new();
                for keys_by_idx in self.secondary.msg_keys_by_conv.values() {
                    for key in keys_by_idx.values() {
                        if let Some(slots) = self.secondary.version_seqs.get(key)
                            && let Some(&(seq, _)) =
                                slots.iter().rev().find(|(s, _)| seqs.contains(s))
                            && let Some(meta) =
                                self.secondary.msg_meta_by_seq.get(&(key.clone(), seq))
                        {
                            acc.push(meta);
                        }
                    }
                }
                acc
            }
        };
        out.sort_by(|a, b| (a.cid.as_str(), a.index).cmp(&(b.cid.as_str(), b.index)));
        out
    }

    /// Resolve all branch-visible `(commitSeq, &RequestMeta)` entries in deterministic
    /// `(commitSeq ASC, requestRef ASCII ASC)` order using the exact timeline-interval rule
    /// (`design.md` §4.3) so both timeline-node requests and non-timeline accounting requests
    /// (sideband / turn-tool-limit) stay strictly isolated per branch.
    pub(crate) fn resolve_branch_requests_meta(
        &self,
        timeline: &TimelineIndex,
        target_branch_id: Option<&str>,
        vis_seqs: Option<&BTreeSet<u64>>,
    ) -> Vec<(u64, &RequestMeta)> {
        let fallback_all = || -> Vec<(u64, &RequestMeta)> {
            let mut out: Vec<(u64, &RequestMeta)> = self
                .secondary
                .request_keys
                .iter()
                .filter_map(|req_key| {
                    let meta = self.secondary.latest_requests.get(req_key)?;
                    let seq = self
                        .secondary
                        .latest_request_seq
                        .get(req_key)
                        .copied()
                        .unwrap_or(0);
                    Some((seq, meta))
                })
                .collect();
            out.sort_by(|a, b| {
                (a.0, a.1.request_ref.as_str()).cmp(&(b.0, b.1.request_ref.as_str()))
            });
            out
        };
        let (Some(tbid), Some(seqs)) = (target_branch_id, vis_seqs) else {
            return fallback_all();
        };
        if timeline.branches.is_empty() {
            return fallback_all();
        }

        let node_seqs: HashSet<u64> = timeline.nodes.values().map(|n| n.seq).collect();
        let mut branches_by_created: Vec<(&str, u64)> = timeline
            .branches
            .iter()
            .map(|(bid, br)| (bid.as_str(), br.created_seq))
            .collect();
        branches_by_created.sort_by(|a, b| (a.1, a.0).cmp(&(b.1, b.0)));

        let write_branch = |s: u64| -> Option<&str> {
            branches_by_created
                .iter()
                .rfind(|(_, cseq)| *cseq <= s)
                .map(|(bid, _)| *bid)
        };

        let mut ancestor_cuts: HashMap<&str, u64> = HashMap::new();
        let mut visited: HashSet<&str> = HashSet::new();
        visited.insert(tbid);
        let mut curr_bid = tbid;
        while let Some(curr_b) = timeline.branches.get(curr_bid) {
            let Some(base_node) = timeline.nodes.get(&curr_b.base_head) else {
                break;
            };
            let base_seq = base_node.seq;
            let Some(anc_bid) = write_branch(base_seq) else {
                break;
            };
            if anc_bid == curr_bid || !visited.insert(anc_bid) {
                break;
            }
            ancestor_cuts.insert(anc_bid, base_seq);
            curr_bid = anc_bid;
        }

        let is_seq_visible = |s: u64| -> bool {
            if node_seqs.contains(&s) {
                seqs.contains(&s)
            } else {
                match write_branch(s) {
                    Some(wb) if wb == tbid => true,
                    Some(wb) => ancestor_cuts.get(wb).is_some_and(|&cut| s <= cut),
                    None => false,
                }
            }
        };

        let mut out: Vec<(u64, &RequestMeta)> = Vec::new();
        for req_key in &self.secondary.request_keys {
            let Some(slots) = self.secondary.version_seqs.get(req_key) else {
                continue;
            };
            let Some(&(seq, _)) = slots.iter().rev().find(|&&(s, _)| is_seq_visible(s)) else {
                continue;
            };
            if let Some(meta) = self.secondary.request_meta_by_seq.get(&(req_key.clone(), seq)) {
                out.push((seq, meta));
            }
        }
        out.sort_by(|a, b| (a.0, a.1.request_ref.as_str()).cmp(&(b.0, b.1.request_ref.as_str())));
        out
    }

    /// Strictly O(1) (zero loops, zero disk reads) upward dynamic input token calibration ratio
    /// for `cid` on the current active branch (`design.md` §4.3):
    ///
    /// Reads the single per-`(branchId, conversationId)` [`CalibrationSlot`] maintained
    /// incrementally in O(1) on append and restored once on warm open or `rewind`.
    /// Returns `clamp(actual / rawEst, 1.0, 2.5)` when:
    /// 1. `slot.request_commit_seq > max(compactionView.coveredThroughSeq, compactionViewCommitSeq)`,
    /// 2. `slot.model == active_model`,
    /// 3. `slot.raw_est >= 4_096`,
    /// 4. `slot.model_binding_hash` matches `active_model_binding_hash` when both non-empty,
    /// 5. `slot.actual_input > slot.raw_est`;
    /// otherwise falls back to `1.0`.
    pub(crate) fn resolve_input_token_calibration_ratio(
        &self,
        cid: &str,
        active_model: &str,
        active_model_binding_hash: Option<&str>,
        comp_view: Option<&Value>,
    ) -> f64 {
        let branch_id = self
            .working_set
            .get(CURRENT_KEY)
            .and_then(|c| c["branchId"].as_str())
            .unwrap_or("");
        let Some(slot) = self
            .secondary
            .calibration_slots
            .get(&(branch_id.to_owned(), cid.to_owned()))
        else {
            return 1.0;
        };

        // Condition 1: frozen request commit seq strictly newer than current compaction barrier.
        let covered_through_seq = comp_view
            .and_then(|v| v["coveredThroughSeq"].as_u64())
            .unwrap_or(0);
        let comp_view_commit_seq = self
            .secondary
            .active_compaction_commit_seq
            .get(cid)
            .copied()
            .unwrap_or(0);
        let barrier = covered_through_seq.max(comp_view_commit_seq);
        if slot.request_commit_seq <= barrier {
            return 1.0;
        }

        // Condition 2: exact active model key match.
        if slot.model != active_model {
            return 1.0;
        }

        // Condition 3 & 4: rawEst >= 4_096 and matching modelBindingHash.
        if slot.raw_est < MIN_CALIBRATION_RAW_TOKENS {
            return 1.0;
        }
        if let (Some(req_h), Some(act_h)) = (
            slot.model_binding_hash
                .as_deref()
                .filter(|s| !s.is_empty()),
            active_model_binding_hash.filter(|s| !s.is_empty()),
        ) && req_h != act_h
        {
            return 1.0;
        }

        // Condition 5: strictly upward calibration `actual > raw_est`, clamped to `[1.0, 2.5]`.
        if slot.actual_input <= slot.raw_est {
            return 1.0;
        }
        ((slot.actual_input as f64) / (slot.raw_est as f64)).clamp(1.0, 2.5)
    }

    fn compaction_barrier_for_conv(&self, cid: &str) -> u64 {
        let covered_through_seq = self
            .working_set
            .get(&compaction_key(cid))
            .and_then(|v| v["coveredThroughSeq"].as_u64())
            .unwrap_or(0);
        let comp_commit_seq = self
            .secondary
            .active_compaction_commit_seq
            .get(cid)
            .copied()
            .unwrap_or(0);
        covered_through_seq.max(comp_commit_seq)
    }

    /// Strictly O(1) incremental slot update for one newly committed `AttemptMeta` on `branch_id`.
    /// Skips unconfirmed `input`, malformed attempts, pre-compaction stale late requests, and
    /// out-of-order older `(requestCommitSeq, attemptNumber)` samples.
    fn update_calibration_slot_for_attempt_o1(&mut self, branch_id: &str, att: &AttemptMeta) {
        if att.purpose.as_deref() != Some("turn")
            || att.malformed
            || !matches!(att.status.as_str(), "succeeded" | "failed" | "cancelled")
        {
            return;
        }
        if !att.final_fields.iter().any(|f| f == "input") {
            return;
        }
        let Some(actual_input) = att.usage.input.filter(|&v| v > 0) else {
            return;
        };
        let Some(cid) = att.conversation_id.as_deref().filter(|s| !s.is_empty()) else {
            return;
        };
        let Some(model) = att.model.as_deref().filter(|s| !s.is_empty()) else {
            return;
        };

        let req_key = format!("{REQUEST_PREFIX}{}", att.request_ref);
        let Some(&req_commit_seq) = self.secondary.request_freeze_seq.get(&req_key) else {
            return;
        };
        let req_meta = self
            .secondary
            .request_meta_by_seq
            .get(&(req_key.clone(), req_commit_seq))
            .or_else(|| self.secondary.latest_requests.get(&req_key));
        let Some(req_meta) = req_meta else {
            return;
        };
        let Some(raw_est) = req_meta
            .estimated_input_tokens
            .filter(|&e| e >= MIN_CALIBRATION_RAW_TOKENS)
        else {
            return;
        };

        // Pre-compaction late arrival guard: compare frozen `request_commit_seq` against barrier.
        let barrier = self.compaction_barrier_for_conv(cid);
        if req_commit_seq <= barrier {
            return;
        }

        let slot_key = (branch_id.to_owned(), cid.to_owned());
        if let Some(existing) = self.secondary.calibration_slots.get(&slot_key)
            && (req_commit_seq, att.number)
                <= (existing.request_commit_seq, existing.attempt_number)
        {
            return;
        }
        self.secondary.calibration_slots.insert(
            slot_key,
            CalibrationSlot {
                request_commit_seq: req_commit_seq,
                attempt_number: att.number,
                actual_input,
                raw_est,
                model: model.to_owned(),
                model_binding_hash: req_meta.model_binding_hash.clone(),
            },
        );
    }

    /// One-shot zero-`pread` rebuild of `active_compaction_commit_seq` and `calibration_slots`
    /// for the current active branch (invoked once on warm prefix load or `rewind` branch switch,
    /// guaranteeing warm open, cold open, and post-rewind state are byte-identical).
    pub(super) fn rebuild_calibration_slots_for_active_branch(&mut self) {
        let timeline_opt = checked_timeline(&self.working_set).ok();
        let active_branch_id = self
            .working_set
            .get(CURRENT_KEY)
            .and_then(|c| c["branchId"].as_str())
            .unwrap_or("")
            .to_owned();

        let active_vis = timeline_opt.as_ref().and_then(|tl| {
            if tl.branches.is_empty() {
                return None;
            }
            let curr = tl.current.as_ref()?;
            let vis = visible(tl, Some(&curr.branch_id), None).ok()??;
            let vis_seqs: BTreeSet<u64> = vis
                .nodes
                .iter()
                .filter_map(|nid| tl.nodes.get(nid).map(|n| n.seq))
                .collect();
            let node_seqs: HashSet<u64> = tl.nodes.values().map(|n| n.seq).collect();
            let mut branches_by_created: Vec<(String, u64)> = tl
                .branches
                .iter()
                .map(|(bid, br)| (bid.clone(), br.created_seq))
                .collect();
            branches_by_created.sort_by(|a, b| (a.1, a.0.as_str()).cmp(&(b.1, b.0.as_str())));

            let write_branch = |s: u64| -> Option<&str> {
                branches_by_created
                    .iter()
                    .rfind(|(_, cseq)| *cseq <= s)
                    .map(|(bid, _)| bid.as_str())
            };

            let mut ancestor_cuts: HashMap<String, u64> = HashMap::new();
            let mut visited: HashSet<String> = HashSet::new();
            visited.insert(curr.branch_id.clone());
            let mut curr_bid = curr.branch_id.as_str();
            while let Some(curr_b) = tl.branches.get(curr_bid) {
                let Some(base_node) = tl.nodes.get(&curr_b.base_head) else {
                    break;
                };
                let base_seq = base_node.seq;
                let Some(anc_bid) = write_branch(base_seq).map(str::to_owned) else {
                    break;
                };
                if anc_bid == curr_bid || !visited.insert(anc_bid.clone()) {
                    break;
                }
                ancestor_cuts.insert(anc_bid.clone(), base_seq);
                curr_bid = tl
                    .branches
                    .get_key_value(&anc_bid)
                    .map(|(k, _)| k.as_str())
                    .unwrap_or("");
                if curr_bid.is_empty() {
                    break;
                }
            }
            Some((
                curr.branch_id.clone(),
                vis_seqs,
                node_seqs,
                branches_by_created,
                ancestor_cuts,
            ))
        });

        let is_seq_visible = |s: u64| -> bool {
            let Some((ref tbid, ref seqs, ref node_seqs, ref by_created, ref anc_cuts)) =
                active_vis
            else {
                return true;
            };
            if node_seqs.contains(&s) {
                seqs.contains(&s)
            } else {
                let wb = by_created
                    .iter()
                    .rfind(|(_, cseq)| *cseq <= s)
                    .map(|(bid, _)| bid.as_str());
                match wb {
                    Some(b) if b == tbid.as_str() => true,
                    Some(b) => anc_cuts.get(b).is_some_and(|&cut| s <= cut),
                    None => false,
                }
            }
        };

        // 1. Reconstruct effective compactionViewCommitSeq for every live `conv:<cid>:compaction`
        //    (finding the earliest visible commit carrying the live compaction view's digest so
        //    rewind-restored views retain their true original commit seq).
        self.secondary.active_compaction_commit_seq.clear();
        for (key, val) in &self.working_set {
            if let Some(cid) = parse_compaction_key(key)
                && val.is_object()
            {
                let live_digest = self
                    .secondary
                    .latest_live_seq
                    .get(key)
                    .and_then(|&lseq| self.rows.get((lseq as usize).saturating_sub(1)))
                    .and_then(|r| r.id_digest(key));
                let orig_seq = self
                    .secondary
                    .version_seqs
                    .get(key)
                    .and_then(|slots| {
                        if let Some(ld) = live_digest {
                            slots.iter().find_map(|&(s, _)| {
                                if !is_seq_visible(s) {
                                    return None;
                                }
                                let r = self.rows.get((s as usize).saturating_sub(1))?;
                                (r.id_digest(key) == Some(ld)).then_some(s)
                            })
                        } else {
                            slots.iter().rev().find(|&&(s, _)| is_seq_visible(s)).map(|&(s, _)| s)
                        }
                    })
                    .or_else(|| self.secondary.latest_live_seq.get(key).copied())
                    .unwrap_or(0);
                if orig_seq > 0 {
                    self.secondary
                        .active_compaction_commit_seq
                        .insert(cid.to_owned(), orig_seq);
                }
            }
        }

        // 2. Rebuild calibration_slots for `active_branch_id` across all conversations with attempts.
        self.secondary
            .calibration_slots
            .retain(|(bid, _), _| bid != &active_branch_id);

        let conv_ids: Vec<String> = self
            .secondary
            .attempt_keys_by_conv
            .keys()
            .cloned()
            .collect();
        for cid in conv_ids {
            let barrier = self.compaction_barrier_for_conv(&cid);
            let Some(att_keys) = self.secondary.attempt_keys_by_conv.get(&cid) else {
                continue;
            };
            let mut best: Option<CalibrationSlot> = None;
            for att_key in att_keys {
                let Some(slots) = self.secondary.version_seqs.get(att_key) else {
                    continue;
                };
                let Some(&(att_seq, _)) = slots.iter().rev().find(|&&(s, _)| is_seq_visible(s))
                else {
                    continue;
                };
                let Some(att_meta) = self
                    .secondary
                    .attempt_meta_by_seq
                    .get(&(att_key.clone(), att_seq))
                else {
                    continue;
                };
                if att_meta.purpose.as_deref() != Some("turn")
                    || att_meta.malformed
                    || !matches!(
                        att_meta.status.as_str(),
                        "succeeded" | "failed" | "cancelled"
                    )
                    || !att_meta.final_fields.iter().any(|f| f == "input")
                {
                    continue;
                }
                let Some(actual_input) = att_meta.usage.input.filter(|&v| v > 0) else {
                    continue;
                };
                let Some(model) = att_meta.model.as_deref().filter(|s| !s.is_empty()) else {
                    continue;
                };

                let req_key = format!("{REQUEST_PREFIX}{}", att_meta.request_ref);
                let Some(req_slots) = self.secondary.version_seqs.get(&req_key) else {
                    continue;
                };
                let Some(&(req_freeze_seq, _)) =
                    req_slots.iter().find(|&&(s, _)| is_seq_visible(s))
                else {
                    continue;
                };
                if req_freeze_seq <= barrier {
                    continue;
                }
                let req_meta = self
                    .secondary
                    .request_meta_by_seq
                    .get(&(req_key.clone(), req_freeze_seq))
                    .or_else(|| {
                        req_slots
                            .iter()
                            .rev()
                            .find(|&&(s, _)| is_seq_visible(s))
                            .and_then(|&(rs, _)| {
                                self.secondary
                                    .request_meta_by_seq
                                    .get(&(req_key.clone(), rs))
                            })
                    })
                    .or_else(|| self.secondary.latest_requests.get(&req_key));
                let Some(req_meta) = req_meta else {
                    continue;
                };
                let Some(raw_est) = req_meta
                    .estimated_input_tokens
                    .filter(|&e| e >= MIN_CALIBRATION_RAW_TOKENS)
                else {
                    continue;
                };
                let replace = match best.as_ref() {
                    None => true,
                    Some(prev) => {
                        (req_freeze_seq, att_meta.number)
                            > (prev.request_commit_seq, prev.attempt_number)
                    }
                };
                if replace {
                    best = Some(CalibrationSlot {
                        request_commit_seq: req_freeze_seq,
                        attempt_number: att_meta.number,
                        actual_input,
                        raw_est,
                        model: model.to_owned(),
                        model_binding_hash: req_meta.model_binding_hash.clone(),
                    });
                }
            }
            if let Some(slot) = best {
                self.secondary
                    .calibration_slots
                    .insert((active_branch_id.clone(), cid), slot);
            }
        }
    }

    /// Return the latest committed status for `attempt:<ref>:<num>` from `SecondaryMetaIndex`
    /// (zero `pread`, covers terminal attempts already evicted from `working_set`).
    pub(crate) fn latest_attempt_status(&self, attempt_key: &str) -> Option<&str> {
        self.secondary
            .latest_attempts
            .get(attempt_key)
            .map(|m| m.status.as_str())
    }

    /// Return the latest active turn `(turn_key, seq, &TurnMeta)` for `cid` matching `pred` (0 `pread`).
    pub(crate) fn find_last_turn_meta(
        &self,
        cid: &str,
        pred: impl Fn(&TurnMeta) -> bool,
    ) -> Option<(String, u64, &TurnMeta)> {
        let tmap = self.secondary.active_turns_by_conv.get(cid)?;
        let mut items: Vec<(&str, &str, &str, u64, &TurnMeta)> = tmap
            .iter()
            .filter(|(_, (_, m))| pred(m))
            .map(|(key, (seq, meta))| {
                (
                    meta.created_at.as_deref().unwrap_or_default(),
                    meta.turn_id.as_str(),
                    key.as_str(),
                    *seq,
                    meta,
                )
            })
            .collect();
        items.sort_by(|a, b| (a.0, a.1).cmp(&(b.0, b.1)));
        items
            .last()
            .map(|(_, _, key, seq, meta)| ((*key).to_owned(), *seq, *meta))
    }

    /// Zero-pread `usage-statistics@0.4.0` aggregation across all physical branches.
    pub(crate) fn project_usage_query(&self, query: &UsageQuery) -> Result<Value> {
        project_usage_from_attempts(
            self.secondary.latest_attempts.values(),
            &self.secondary.latest_requests,
            query,
            self.seq,
        )
    }

    /// Zero-pread `usage-statistics@0.4.0` aggregation filtered by optional `conversation_id` / `turn_id`.
    pub(crate) fn project_usage(
        &self,
        conversation_id: Option<&str>,
        turn_id: Option<&str>,
    ) -> Result<Value> {
        let query = UsageQuery {
            conversation_id: conversation_id.map(str::to_owned),
            turn_id: turn_id.map(str::to_owned),
            purpose: None,
        };
        self.project_usage_query(&query)
    }

    /// Independent `maxSessionTokens` confirmed lower-bound calculation across all physical attempts.
    pub(crate) fn confirmed_session_tokens_lower_bound(&self) -> Result<u64> {
        confirmed_session_tokens_lower_bound(
            self.secondary.latest_attempts.values(),
            &self.secondary.latest_requests,
        )
    }

    /// Zero-pread session quiescence (`point_ready`) check over `working_set` + `SecondaryMetaIndex`.
    pub(crate) fn is_point_ready(&self) -> bool {
        self.is_point_ready_with_overlay(&[])
    }

    /// Zero-clone, zero-pread `point_ready` check overlaying pending `changes` on top of
    /// `working_set` + `SecondaryMetaIndex` (eliminates O(N) `records().clone()` on every commit).
    pub(crate) fn is_point_ready_with_overlay(&self, changes: &[Value]) -> bool {
        let mut overlay: HashMap<&str, &Value> = HashMap::with_capacity(changes.len());
        for ch in changes {
            if let Some(id) = ch["id"].as_str() {
                overlay.insert(id, &ch["value"]);
            }
        }

        let mut conv_ids: BTreeSet<String> = BTreeSet::new();

        // Check existing working-set records (skipping keys overridden by `overlay`).
        for (key, val) in &self.working_set {
            if overlay.contains_key(key.as_str()) {
                continue;
            }
            if !val.is_object() {
                continue;
            }
            if !check_point_ready_non_msg_entry(key, val, &mut conv_ids) {
                return false;
            }
        }

        // Check overlaid records in `changes`.
        for (&key, &val) in &overlay {
            if !val.is_object() {
                continue;
            }
            if !check_point_ready_non_msg_entry(key, val, &mut conv_ids) {
                return false;
            }
        }

        // Check tool-call pairing closure per active conversation using `SecondaryMetaIndex` + overlay.
        let mut msg_overlays_by_conv: HashMap<&str, HashMap<u64, &Value>> = HashMap::new();
        for (&key, &val) in &overlay {
            if let Some((cid, idx)) = parse_message_key(key) {
                msg_overlays_by_conv.entry(cid).or_default().insert(idx, val);
            }
        }

        for cid in &conv_ids {
            let mut open_refs: HashSet<String> = HashSet::new();
            let base = self.secondary.active_msgs_by_conv.get(cid.as_str());
            let ov = msg_overlays_by_conv.get(cid.as_str());

            let mut all_indices: BTreeSet<u64> = BTreeSet::new();
            if let Some(b) = base {
                all_indices.extend(b.keys().copied());
            }
            if let Some(o) = ov {
                all_indices.extend(o.keys().copied());
            }

            for idx in all_indices {
                if let Some(ov_val) = ov.and_then(|o| o.get(&idx)) {
                    if !ov_val.is_object() {
                        continue;
                    }
                    match ov_val["role"].as_str() {
                        Some("assistant") => {
                            if let Some(tcs) = ov_val["toolCalls"].as_array() {
                                for tc in tcs {
                                    if let Some(r) =
                                        tc["callRef"].as_str().or_else(|| tc["id"].as_str())
                                    {
                                        open_refs.insert(r.to_owned());
                                    }
                                }
                            }
                        }
                        Some("tool") => {
                            if let Some(r) = ov_val["callRef"]
                                .as_str()
                                .or_else(|| ov_val["callId"].as_str())
                            {
                                open_refs.remove(r);
                            }
                        }
                        _ => {}
                    }
                } else if let Some(slot) = base.and_then(|b| b.get(&idx)) {
                    match slot.meta.role.as_str() {
                        "assistant" => {
                            for r in &slot.meta.assistant_tool_call_refs {
                                open_refs.insert(r.clone());
                            }
                        }
                        "tool" => {
                            if let Some(r) =
                                slot.meta.call_ref.as_deref().or(slot.meta.call_id.as_deref())
                            {
                                open_refs.remove(r);
                            }
                        }
                        _ => {}
                    }
                }
            }
            if !open_refs.is_empty() {
                return false;
            }
        }
        true
    }

    /// Return unpaired `assistant` message `(index, commit_seq)` pairs for `cid` purely
    /// from `SecondaryMetaIndex` (0 `pread` when all tool calls are paired!).
    pub(crate) fn unpaired_assistant_msg_indices(&self, cid: &str) -> Vec<(u64, u64)> {
        let Some(slots) = self.secondary.active_msgs_by_conv.get(cid) else {
            return Vec::new();
        };
        let mut paired_refs: HashSet<&str> = HashSet::new();
        for slot in slots.values() {
            if slot.meta.role == "tool"
                && let Some(r) = slot.meta.call_ref.as_deref().or(slot.meta.call_id.as_deref())
            {
                paired_refs.insert(r);
            }
        }
        let mut unpaired = Vec::new();
        for (&idx, slot) in slots {
            if slot.meta.role == "assistant"
                && slot
                    .meta
                    .assistant_tool_call_refs
                    .iter()
                    .any(|r| !paired_refs.contains(r.as_str()))
            {
                unpaired.push((idx, slot.seq));
            }
        }
        unpaired
    }

    /// Zero-pread admitted deferred tool order strictly in Journal physical `(commit_seq, change_idx)`
    /// order across active-branch `search_tools` calls.
    pub(crate) fn derive_admitted_deferred_order(
        &self,
        cid: &str,
        effective_deferred_names: &HashSet<String>,
    ) -> Vec<String> {
        if effective_deferred_names.is_empty() {
            return Vec::new();
        }
        let mut succeeded_searches: Vec<((u64, usize), &Vec<String>)> = Vec::new();
        for (key, (_, meta)) in &self.secondary.active_calls {
            if meta.conversation_id != cid || !meta.is_admitted_search_tools {
                continue;
            }
            let first_order = self
                .secondary
                .version_seqs
                .get(key)
                .and_then(|slots| {
                    slots.iter().find_map(|&(seq, _)| {
                        self.secondary
                            .call_meta_by_seq
                            .get(&(key.clone(), seq))
                            .filter(|m| m.status == "succeeded")
                            .map(|m| (seq, m.change_index))
                    })
                })
                .unwrap_or((u64::MAX, usize::MAX));
            succeeded_searches.push((first_order, &meta.admitted_tool_names));
        }
        succeeded_searches.sort_by_key(|(order, _)| *order);
        let mut ordered = Vec::new();
        let mut seen = HashSet::new();
        for (_, names) in succeeded_searches {
            for name in names {
                if effective_deferred_names.contains(name) && seen.insert(name.clone()) {
                    ordered.push(name.clone());
                }
            }
        }
        ordered
    }

    /// Zero-pread check for whether `cid` owns any closed artifact producer `call:*` on the active branch.
    pub(crate) fn has_own_persisted_artifacts(&self, cid: &str) -> bool {
        self.secondary
            .active_calls
            .values()
            .any(|(_, m)| m.conversation_id == cid && m.is_own_artifact)
    }

    /// Zero-pread check for whether any active-branch message carries an externalized `artifactRef`
    /// in `parts` (excludes inline `<= 8 KiB` images that carry only `sha256`).
    pub(crate) fn has_committed_message_image_ref(&self, artifact_ref: &str) -> bool {
        self.secondary.active_msgs_by_conv.values().any(|cmap| {
            cmap.values().any(|slot| {
                slot.meta
                    .image_artifact_refs
                    .iter()
                    .any(|r| r == artifact_ref)
            })
        })
    }

    /// Zero-pread lookup of closed artifact producer calls matching `artifact_ref` on the active
    /// branch (`continuation` matches first, then `evidence.artifactRef`), returning `(call_ref, conversation_id, digest, p1, continuation_digest, evidence_artifact_ref)`.
    pub(crate) fn find_matching_artifact_producers(&self, artifact_ref: &str) -> Vec<(&CallMeta, String)> {
        let is_p1 = artifact_ref.starts_with("p1.");
        let mut cont_matches: Vec<(&CallMeta, String)> = Vec::new();
        let mut ev_matches: Vec<(&CallMeta, String)> = Vec::new();

        // Sort deterministically by call_ref (matching previous BTreeMap key iteration order).
        let mut keys: Vec<&String> = self.secondary.active_calls.keys().collect();
        keys.sort();

        for key in keys {
            let Some((_, meta)) = self.secondary.active_calls.get(key) else {
                continue;
            };
            if !meta.is_own_artifact {
                continue;
            }
            if is_p1 {
                if meta.p1.as_deref() == Some(artifact_ref)
                    && let Some(ref digest) = meta.continuation_digest
                {
                    cont_matches.push((meta, digest.clone()));
                }
            } else {
                if meta.continuation_digest.as_deref() == Some(artifact_ref) {
                    cont_matches.push((meta, artifact_ref.to_owned()));
                } else if meta.evidence_artifact_ref.as_deref() == Some(artifact_ref) {
                    ev_matches.push((meta, artifact_ref.to_owned()));
                }
            }
        }
        cont_matches.extend(ev_matches);
        cont_matches
    }

    /// O(1) shallow lookup of the most recent durably committed `purpose == "turn"` request's
    /// `announcedToolPool` on the active branch for `cid` (at most 1 shallow `request` `pread`,
    /// zero `msg` `pread`s, never hydrates `request.messages`).
    pub(crate) fn find_last_committed_turn_announced_pool_json(
        &self,
        cid: &str,
    ) -> Result<Option<Value>> {
        let Some(slots) = self.secondary.active_msgs_by_conv.get(cid) else {
            return Ok(None);
        };
        for slot in slots.values().rev() {
            if slot.meta.role != "assistant" {
                continue;
            }
            let Some(ref rref) = slot.meta.response_ref else {
                continue;
            };
            let req_key = format!("{REQUEST_PREFIX}{rref}");
            let Some(rmeta) = self.secondary.latest_requests.get(&req_key) else {
                continue;
            };
            if rmeta.purpose.as_deref() != Some("turn")
                || !rmeta.has_result
                || !rmeta.has_announced_tool_pool
            {
                continue;
            }
            if let Some(pool) = self.read_request_announced_tool_pool(rref)? {
                return Ok(Some(pool));
            }
        }
        Ok(None)
    }

    /// Compute the deterministic O(1) `ManifestSummary` purely from `working_set` + `SecondaryMetaIndex`
    /// (ZERO `journal.jsonl` `pread`s, ZERO filesystem `mtime` dependency).
    pub(crate) fn compute_summary(&self) -> ManifestSummary {
        let meta = self.working_set.get(SESSION_META_KEY).unwrap_or(&Value::Null);
        let created_at = meta["createdAt"].as_str().unwrap_or_default().to_owned();
        let root_conversation_id = root_conversation_id_from_meta(meta);
        let foreground_conversation_id = foreground_conversation_id_from_meta(meta).to_owned();
        let root_profile_id = meta["rootProfileId"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or_else(|| {
                self.working_set
                    .get(&conversation_key(root_conversation_id))
                    .and_then(|c| c["profileKey"].as_str())
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
            })
            .or_else(|| {
                self.working_set
                    .iter()
                    .find(|(k, v)| {
                        k.starts_with(CONVERSATION_PREFIX)
                            && v.is_object()
                            && v["parentId"].is_null()
                    })
                    .and_then(|(_, v)| v["profileKey"].as_str())
                    .map(str::to_owned)
            })
            .unwrap_or_default();
        let metadata = meta.get("metadata").filter(|v| v.is_object()).cloned();
        let active_branch_id = self
            .working_set
            .get(CURRENT_KEY)
            .and_then(|c| c["branchId"].as_str())
            .filter(|s| !s.is_empty())
            .map(str::to_owned);

        let mut updated_at = created_at.clone();
        max_iso_timestamp(&mut updated_at, meta["updatedAt"].as_str());

        let mut conversation_message_counts = BTreeMap::new();
        for (k, v) in &self.working_set {
            if !v.is_object() {
                continue;
            }
            if let Some(cid) = k.strip_prefix(CONVERSATION_PREFIX) {
                let count = self
                    .secondary
                    .active_msgs_by_conv
                    .get(cid)
                    .map_or(0, |m| m.len() as u64);
                conversation_message_counts.insert(cid.to_owned(), count);
                max_iso_timestamp(&mut updated_at, v["createdAt"].as_str());
                max_iso_timestamp(&mut updated_at, v["updatedAt"].as_str());
            } else if k == BINDING_KEY || k == "session:binding" {
                max_iso_timestamp(&mut updated_at, v["boundAt"].as_str());
            } else if let Some(bid) = k.strip_prefix(BRANCH_PREFIX)
                && active_branch_id.as_deref() == Some(bid)
            {
                max_iso_timestamp(&mut updated_at, v["createdAt"].as_str());
            } else if (k.starts_with(REWIND_PREFIX) || k.starts_with(REWIND_OP_PREFIX))
                && active_branch_id.is_some()
                && v["branchId"].as_str() == active_branch_id.as_deref()
            {
                max_iso_timestamp(&mut updated_at, v["createdAt"].as_str());
            }
        }

        for cid in conversation_message_counts.keys() {
            if let Some(msgs) = self.secondary.active_msgs_by_conv.get(cid) {
                for slot in msgs.values() {
                    max_iso_timestamp(&mut updated_at, slot.meta.raw_created_at.as_deref());
                }
            }
            if let Some(turns) = self.secondary.active_turns_by_conv.get(cid) {
                for (_, tmeta) in turns.values() {
                    max_iso_timestamp(&mut updated_at, tmeta.created_at.as_deref());
                    max_iso_timestamp(&mut updated_at, tmeta.completed_at.as_deref());
                    max_iso_timestamp(&mut updated_at, tmeta.finished_at.as_deref());
                }
            }
        }

        ManifestSummary {
            created_at,
            updated_at,
            root_profile_id,
            foreground_conversation_id,
            conversation_message_counts,
            metadata,
            active_branch_id,
        }
    }

    /// Load all `interaction:*` records (pending from working set + settled on demand via `pread`).
    pub(crate) fn load_all_interactions(&mut self, conversation_id: Option<&str>) -> Result<Vec<Value>> {
        let targets: Vec<(String, u64)> = self
            .secondary
            .latest_live_seq
            .iter()
            .filter(|(key, _)| key.starts_with(INTERACTION_PREFIX))
            .map(|(key, &seq)| (key.clone(), seq))
            .collect();
        let mut items = Vec::new();
        for (key, seq) in targets {
            let Some(val) = self.read_record_at_seq(&key, seq)? else {
                continue;
            };
            if !val.is_object() {
                continue;
            }
            if let Some(cid) = conversation_id
                && val["conversationId"].as_str() != Some(cid)
            {
                continue;
            }
            items.push(val);
        }
        items.sort_by(|a, b| {
            let ka = (
                a["createdAt"].as_str().unwrap_or_default(),
                a["interactionId"].as_str().unwrap_or_default(),
            );
            let kb = (
                b["createdAt"].as_str().unwrap_or_default(),
                b["interactionId"].as_str().unwrap_or_default(),
            );
            ka.cmp(&kb)
        });
        Ok(items)
    }

    /// Reconstruct an independent logical snapshot for `(seqs, until_seq)` cleanly via `Result`
    /// (zero `panic!`, zero `UnsafeCell`).
    pub(crate) fn snapshot_checked(
        &mut self,
        seqs: Option<&BTreeSet<u64>>,
        until_seq: Option<u64>,
    ) -> Result<BTreeMap<String, Value>> {
        let until = until_seq.unwrap_or(self.seq);
        let targets: Vec<(String, u64)> = self
            .secondary
            .version_seqs
            .iter()
            .filter_map(|(id, slots)| {
                slots
                    .iter()
                    .rev()
                    .find(|&&(seq, _)| seq <= until && seqs.is_none_or(|set| set.contains(&seq)))
                    .map(|&(seq, _)| (id.clone(), seq))
            })
            .collect();
        let mut latest = BTreeMap::new();
        for (id, seq) in targets {
            if let Some(val) = self.read_record_at_seq(&id, seq)? {
                latest.insert(id, val);
            }
        }
        Ok(latest)
    }

    /// Reconstruct all latest committed records (including `Value::Null` entries) cleanly via `Result`.
    #[cfg(test)]
    pub(crate) fn all_records(&mut self) -> Result<BTreeMap<String, Value>> {
        self.snapshot_checked(None, None)
    }

    /// Return all versions `(seq, Value)` for a single `identifier` up to `until_seq`.
    #[cfg(test)]
    pub(crate) fn versions(&mut self, identifier: &str, until_seq: Option<u64>) -> Result<Vec<(u64, Value)>> {
        let until = until_seq.unwrap_or(self.seq);
        let seqs: Vec<u64> = match self.secondary.version_seqs.get(identifier) {
            Some(slots) => slots
                .iter()
                .map(|&(seq, _)| seq)
                .take_while(|&seq| seq <= until)
                .collect(),
            None => return Ok(Vec::new()),
        };
        let mut out = Vec::with_capacity(seqs.len());
        for seq in seqs {
            if let Some(val) = self.read_record_at_seq(identifier, seq)? {
                out.push((seq, val));
            }
        }
        Ok(out)
    }

    #[cfg(test)]
    pub(crate) fn first_commit_seq(&self, identifier: &str, until_seq: Option<u64>) -> Option<u64> {
        let first_seq = self
            .secondary
            .version_seqs
            .get(identifier)
            .and_then(|slots| slots.first().map(|(seq, _)| *seq))?;
        let until = until_seq.unwrap_or(self.seq);
        (first_seq <= until).then_some(first_seq)
    }

    /// Append a validated change batch to disk (`write_all + sync_all`), update working set &
    /// `SecondaryMetaIndex` incrementally (ZERO O(N) map copy), and publish `index/` on threshold
    /// or forced publication.
    pub fn append(&mut self, changes: &[Value]) -> Result<u64> {
        if self.read_only || self.handle.is_none() {
            return Err(Error::new("session-closed", 503));
        }
        if self.faulted {
            return Err(storage_failed());
        }
        validate_changes(changes)?;

        // Resolve ONLY codec-referenced keys (typically 0–2 records) — ZERO full-history clone!
        let ref_ids = collect_codec_refs(changes);
        let mut ref_records = BTreeMap::new();
        let in_batch: HashSet<&str> = changes
            .iter()
            .filter_map(|c| c["id"].as_str())
            .collect();
        for ref_id in ref_ids {
            if in_batch.contains(ref_id.as_str()) {
                continue;
            }
            if let Some(val) = self.get_record_for_codec(&ref_id)? {
                ref_records.insert(ref_id, val);
            }
        }

        let physical = response::encode_with_dir(
            changes,
            &ref_records,
            &self.path,
            self.response_artifacts_dir_override.as_deref(),
        )?;
        let req_body_refs = extract_physical_request_result_body_refs(&physical);
        let mut line = encode_line(self.seq + 1, &physical)?;
        line.push('\n');
        let handle = self.handle.as_mut().expect("checked append handle");
        if write_batch(handle, line.as_bytes()).is_err() {
            self.faulted = true;
            return Err(storage_failed());
        }
        if self.reader.is_none() {
            self.reader = open_readonly_shared(&self.path).ok();
        }
        let batch: Vec<(String, Value)> = changes
            .iter()
            .map(|change| {
                (
                    change["id"].as_str().unwrap_or_default().to_owned(),
                    change["value"].clone(),
                )
            })
            .collect();
        let offset = self.size;
        let row = self.build_row_from_logical(
            self.seq + 1,
            offset,
            line.as_bytes(),
            &batch,
            &req_body_refs,
        )?;
        self.commit_row_in_memory(row, &batch);
        self.advance_publication(line.len() as u64);
        Ok(self.seq)
    }

    pub(super) fn build_row_from_logical(
        &self,
        seq: u64,
        offset: u64,
        line_bytes: &[u8],
        batch: &[(String, Value)],
        request_result_body_refs: &HashMap<String, String>,
    ) -> Result<IndexRow> {
        let mut ids = Vec::with_capacity(batch.len());
        for (id, val) in batch {
            ids.push((id.clone(), journal_index::value_digest(val)?));
        }
        let meta = RowMeta::from_logical_batch(batch, &ids, request_result_body_refs);
        Ok(IndexRow {
            seq,
            offset,
            length: line_bytes.len() as u64,
            digest: journal_index::sha256_hex(line_bytes),
            ids,
            meta,
        })
    }

    pub(super) fn commit_row_in_memory(&mut self, row: IndexRow, batch: &[(String, Value)]) {
        let prev_branch_id = self
            .working_set
            .get(CURRENT_KEY)
            .and_then(|c| c["branchId"].as_str())
            .map(str::to_owned);
        self.secondary.apply_row(&row, &mut self.order);
        let mut touched_compactions: Vec<(String, Option<u64>)> = Vec::new();
        for (id, value) in batch {
            if parse_pending_directive_key(id).is_some()
                && let Some(pd_seq) = value.get("sequence").and_then(Value::as_u64)
                && pd_seq > self.secondary.max_pending_directive_seq
            {
                self.secondary.max_pending_directive_seq = pd_seq;
            }
            if let Some(cid) = parse_compaction_key(id) {
                if value.is_object() {
                    touched_compactions.push((
                        cid.to_owned(),
                        Some(value["coveredThroughSeq"].as_u64().unwrap_or(0).max(row.seq)),
                    ));
                } else {
                    touched_compactions.push((cid.to_owned(), None));
                }
            }
            if should_keep_in_working_set(id, value) {
                self.working_set.insert(id.clone(), value.clone());
            } else {
                self.working_set.remove(id);
            }
        }
        let new_branch_id = self
            .working_set
            .get(CURRENT_KEY)
            .and_then(|c| c["branchId"].as_str())
            .map(str::to_owned);
        let row_seq = row.seq;
        let attempts_in_row = row.meta.attempts.clone();
        self.seq = row_seq;
        self.rows.push(row);

        let branch_switched = prev_branch_id.is_some() && prev_branch_id != new_branch_id;
        if branch_switched {
            // Rewind switched active branch: rebuild active branch's calibration slots once.
            self.rebuild_calibration_slots_for_active_branch();
        } else {
            let active_branch = new_branch_id.as_deref().unwrap_or("");
            // Strict O(1) incremental compaction barrier & calibration slot maintenance.
            for (cid, new_barrier_opt) in touched_compactions {
                if let Some(new_barrier) = new_barrier_opt {
                    self.secondary
                        .active_compaction_commit_seq
                        .insert(cid.clone(), row_seq);
                    let slot_key = (active_branch.to_owned(), cid);
                    if self
                        .secondary
                        .calibration_slots
                        .get(&slot_key)
                        .is_some_and(|s| s.request_commit_seq <= new_barrier)
                    {
                        self.secondary.calibration_slots.remove(&slot_key);
                    }
                } else {
                    self.secondary.active_compaction_commit_seq.remove(&cid);
                }
            }
            for att in &attempts_in_row {
                self.update_calibration_slot_for_attempt_o1(active_branch, att);
            }
        }
    }

    pub(super) fn current_generation_working_set(&self) -> GenerationWorkingSet {
        GenerationWorkingSet {
            records: self.working_set.clone(),
            max_pending_directive_seq: self.secondary.max_pending_directive_seq,
            max_schedule_terminal_order_by_turn: self
                .secondary
                .max_schedule_terminal_order_by_turn
                .clone(),
        }
    }

    fn open_writer(&self) -> Result<Box<dyn Sink>> {
        OpenOptions::new()
            .append(true)
            .create(true)
            .open(&self.path)
            .map(|handle| Box::new(handle) as Box<dyn Sink>)
            .map_err(|_| storage_failed())
    }

    fn write_line(&mut self, bytes: &[u8]) -> Result<()> {
        let Some(handle) = self.handle.as_mut() else {
            return Err(Error::new("session-closed", 503));
        };
        write_batch(handle, bytes).map_err(|_| storage_failed())
    }

    /// Close writer & reader handles; publishes pending derived index on clean writable close.
    /// Read-only mode is a pure handle release with zero disk writes.
    pub fn close(&mut self) {
        if self.read_only {
            self.handle = None;
            self.reader = None;
            self.initial_data = None;
            return;
        }
        if self.handle.is_some() {
            self.publish_derived();
        }
        self.handle = None;
        self.reader = None;
    }

    /// Close handles immediately without publishing derived index (used on cancelled/unregistered rollback).
    pub(crate) fn close_without_publish(&mut self) {
        self.handle = None;
        self.reader = None;
        self.initial_data = None;
    }
}

fn check_point_ready_non_msg_entry(
    key: &str,
    val: &Value,
    conv_ids: &mut BTreeSet<String>,
) -> bool {
    if key.starts_with(CONVERSATION_PREFIX) {
        if val["lifecycle"].as_str() == Some("active") {
            return false;
        }
        if val
            .get("stagedEvents")
            .and_then(Value::as_array)
            .is_some_and(|arr| !arr.is_empty())
        {
            return false;
        }
        if let Some(cid) = val["conversationId"].as_str() {
            conv_ids.insert(cid.to_owned());
        }
    } else if key.starts_with(DELEGATION_PREFIX) {
        if matches!(val["status"].as_str(), Some("queued" | "running")) {
            return false;
        }
    } else if parse_turn_key(key).is_some() {
        if val["status"].as_str() == Some("running") {
            return false;
        }
    } else if key.starts_with(CALL_PREFIX) {
        if val["status"].as_str() == Some("running") {
            return false;
        }
    } else if key.starts_with(INTERACTION_PREFIX) {
        if val["status"].as_str() == Some("pending") {
            return false;
        }
    } else if key.starts_with(SUBTREE_CLOSE_PREFIX) {
        if val["status"].as_str() == Some("closing") {
            return false;
        }
    } else if parse_pending_directive_key(key).is_some()
        && val["status"].as_str() == Some("queued")
    {
        return false;
    }
    true
}
