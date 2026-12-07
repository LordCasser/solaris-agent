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
use crate::records::conversation::{parse_compaction_key, parse_pending_directive_key};
use crate::records::summary::{
    AttemptMeta, DELEGATION_PREFIX, REQUEST_PREFIX, RowMeta,
    extract_physical_request_result_body_refs, should_keep_in_working_set,
};
use crate::records::timeline::{CURRENT_KEY, checked_timeline, visible};

use super::journal_index::{self, GenerationWorkingSet, IndexRow, open_readonly_shared};
use super::response;

mod codec;
mod meta_index;
mod queries;
mod replay;
#[cfg(test)]
mod tests;

pub(crate) use codec::MAX_RECORD_BYTES;
pub(crate) use meta_index::{CalibrationSlot, MsgSlot, SecondaryMetaIndex};

use codec::{Sink, collect_codec_refs, encode_line, storage_failed, validate_changes, write_batch};
#[cfg(test)]
use codec::{decode, valid_id};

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

    /// Strictly O(1) physical calibration slot update for one newly committed `AttemptMeta` on
    /// `branch_id`. Enforces ONLY structural index invariants (`purpose == "turn"`, `!malformed`,
    /// terminal status, `"input" ∈ finalFields`, `actual_input > 0`, and strict monotonic
    /// `(requestCommitSeq, attemptNumber)`). Business thresholds (`4_096`, `2.5`, compaction
    /// barrier, model/hash match) are applied strictly in Layer 4.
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
        let Some(raw_est) = req_meta.estimated_input_tokens else {
            return;
        };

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

        // 1. Reconstruct effective compactionViewCommitSeq for every live `conv:<cid>:compaction`.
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

        // 2. Rebuild pure physical calibration_slots for `active_branch_id` across all conversations
        //    (strictly identical structural invariants to `update_calibration_slot_for_attempt_o1`,
        //    ZERO `4_096` or compaction-barrier business filtering in Layer 2!).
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
                let Some(raw_est) = req_meta.estimated_input_tokens else {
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

    pub(super) fn rebuild_active_delegations_for_active_branch(&mut self) {
        self.secondary
            .rebuild_active_delegations_from_working_set(&self.working_set);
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
        let mut touched_compactions: Vec<(String, bool)> = Vec::new();
        for (id, value) in batch {
            if parse_pending_directive_key(id).is_some()
                && let Some(pd_seq) = value.get("sequence").and_then(Value::as_u64)
                && pd_seq > self.secondary.max_pending_directive_seq
            {
                self.secondary.max_pending_directive_seq = pd_seq;
            }
            if let Some(cid) = parse_compaction_key(id) {
                touched_compactions.push((cid.to_owned(), value.is_object()));
            }
            if id.starts_with(DELEGATION_PREFIX) {
                if value.is_object() {
                    self.secondary.upsert_active_delegation(id, value);
                } else {
                    self.secondary.remove_active_delegation(id);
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
            // Rewind switched active branch: rebuild active branch's calibration & delegation indices once.
            self.rebuild_calibration_slots_for_active_branch();
            self.rebuild_active_delegations_for_active_branch();
        } else {
            let active_branch = new_branch_id.as_deref().unwrap_or("");
            // Pure O(1) physical index maintenance (compaction barrier evaluation happens in L4).
            for (cid, is_live) in touched_compactions {
                if is_live {
                    self.secondary
                        .active_compaction_commit_seq
                        .insert(cid, row_seq);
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
