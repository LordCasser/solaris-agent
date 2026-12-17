//! Layer 4 runtime session host: commit-locked [`SessionState`], [`SessionCore`],
//! [`WatchEventSink`] event boundary, and atomic [`commit_with_timeline`].
//!
//! All state held here belongs strictly to Layers 0–4 so `runtime/` never depends upward on
//! Layer 5 `observation/`, `session/`, or `server/`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use serde_json::{Value, json};
use tokio::sync::Notify;

use crate::definitions::{
    CredentialResolverFn, ProfileDefinition, ProfileLimits, ResolveSpawnFn,
};
use crate::errors::{Error, Result};
use crate::llm::Protocol;
use crate::records::binding::{BINDING_KEY, binding_record};
use crate::records::conversation::{
    CONVERSATION_PREFIX, SESSION_META_KEY, SESSION_OVERRIDES_KEY, active_subtree_close_roots,
    compact_cancelled_inbox, compact_cancelled_pending_directive, conversation_change,
    conversation_key, foreground_conversation_id_from_meta, inbox_change,
    is_under_active_subtree_close, load_pending_directives, load_queued_inbox, message_change,
    pending_directive_change, root_conversation_id_from_meta, session_meta_change,
    subtree_close_completed_change, subtree_close_intent_change, subtree_close_key,
    subtree_reparent_intent_change, subtree_reparent_tombstone_change,
};
use crate::records::timeline::{
    BRANCH_PREFIX, CURRENT_KEY, NODE_PREFIX, POINT_PREFIX, branch_record, checked_timeline,
    current_record, new_branch, new_current, new_node, new_point, node_record, point_record,
    with_head,
};
use crate::runtime::model_error_policy::ModelErrorPolicy;
use crate::runtime::scheduler::background::BackgroundTaskManager;
use crate::runtime::tools::records::{call_change, error_content};
use crate::storage::Journal;
use crate::surface::implementation::{
    check_active_branch_referential_integrity, compute_session_implementation_hash,
    extract_active_branch_seeds,
};
use crate::surface::{
    BindingFallbackPhase, BindingFallbackPolicy, CommitReentrancyGuard, HostSurfaceSnapshot,
    InFlightToolTracker, OverridesLayer,
};
use crate::util::ids::new_ref;
use crate::util::time::now;

/// Sink boundary implemented by L5 `observation::watch::WatchHub` so L4 runtime commits and
/// execution phases can emit watch events without depending upward on L5.
pub(crate) trait WatchEventSink: Send + Sync {
    fn has_subscribers(&self) -> bool {
        true
    }
    fn has_subscribers_for(&self, _event_type: &str) -> bool {
        true
    }
    fn derive_commit_events(
        &self,
        prev_records: &BTreeMap<String, Value>,
        prev_attempt_statuses: &HashMap<String, String>,
        profiles: Option<&BTreeMap<String, ProfileDefinition>>,
        fallback_reasons: &HashMap<String, &'static str>,
        changes: &[Value],
        commit_seq: u64,
    ) -> Vec<Value>;
    fn emit(&self, event: Value);
    fn emit_many(&self, events: Vec<Value>);
}

/// Target serialized byte threshold (`512 KiB`) for bounded single-batch vs recoverable chunked
/// close, cancel, ephemeral auto-close, and crash-recovery commits (well below the 1 MiB JSONL
/// single-row cap, leaving headroom for timeline node/branch/point records).
pub(crate) const BOUNDED_SETTLEMENT_CHUNK_BYTES: usize = 512 * 1024;

/// Reserved byte headroom for the JSONL row wrapper + `timeline:node:*`/`timeline:branch:*`/
/// `timeline:point:*` records appended by `commit_with_timeline` so every emitted JSONL row
/// stays strictly `<= BOUNDED_SETTLEMENT_CHUNK_BYTES` (`524_288` B) (P1-6).
const TIMELINE_ENVELOPE_OVERHEAD_BYTES: usize = 4096;

/// Paired message-receipt group committed in Phase 2 of [`BoundedSettlementPlan`].
///
/// Every `conv:<tid>:msg:<idx>` receipt in `receipts` is packed in the exact same atomic batch as
/// its matching `conversation:<tid>.messageCount` increment. When `staged_event_offset` is `Some`,
/// `receipts[offset..]` correspond 1:1 to `conv_template["stagedEvents"]`, and `conv_template`
/// retains its pre-settlement non-idle `lifecycle` (`"active"`/`"paused"`) + `activeTurnId` so
/// intermediate Phase 2 chunks monotonically trim `stagedEvents[materialized_so_far..]` without
/// ever committing `lifecycle == "idle"` with non-empty `stagedEvents` or marking the conversation
/// `idle` before Phase 3 turn/delegation settlements commit.
pub(crate) struct PairedReceiptGroup {
    pub receipts: Vec<Value>,
    pub conv_template: Value,
    pub staged_event_offset: Option<usize>,
}

impl PairedReceiptGroup {
    pub(crate) fn new(receipts: Vec<Value>, conv_template: Value) -> Self {
        Self {
            receipts,
            conv_template,
            staged_event_offset: None,
        }
    }

    pub(crate) fn with_staged_events(
        receipts: Vec<Value>,
        conv_template: Value,
        staged_event_offset: usize,
    ) -> Self {
        Self {
            receipts,
            conv_template,
            staged_event_offset: Some(staged_event_offset),
        }
    }
}

/// Structured settlement plan enforcing the 3 chunked atomic invariants whenever total serialized
/// bytes exceed [`BOUNDED_SETTLEMENT_CHUNK_BYTES`]:
/// 1. `phase1_close_seals` commits first (with target root & foreground reset in Batch 1).
/// 2. Each [`PairedReceiptGroup`] in `phase2_paired_receipt_groups` keeps every
///    `conv:<tid>:msg:<idx>` in the exact same atomic batch as its matching
///    `conversation:<tid>.messageCount` increment (and monotonically trims `stagedEvents` on
///    non-closing cancels while preserving pre-settlement non-idle lifecycle).
/// 3. `final_only_changes` (e.g. `directive:` idempotency receipt) and optional `safePoint: true`
///    are committed ONLY in the final batch.
pub(crate) struct BoundedSettlementPlan {
    pub phase1_close_seals: Vec<Value>,
    pub phase2_paired_receipt_groups: Vec<PairedReceiptGroup>,
    pub phase3_settlements: Vec<Value>,
    pub final_only_changes: Vec<Value>,
    /// Optional `(target_conversation_id, started_at)` for explicit subtree closure:
    /// when serialized size exceeds `payload_budget` (multi-chunk path), Batch 1 atomically writes
    /// `subtree-close:<targetId>` (`status: "closing"`) alongside the target root seal and
    /// foreground reset, and the FINAL batch clears it (`status: "completed"`).
    pub chunked_subtree_close_intent: Option<(String, String)>,
    /// Optional `directive:<cid>:<reqId>` idempotency record whose `commitSeq` is stamped with
    /// the exact sequence number of the FINAL batch.
    pub final_directive_receipt: Option<Value>,
    pub emit_safe_point: bool,
    pub point_kind: &'static str,
}

impl BoundedSettlementPlan {
    pub(crate) fn new(emit_safe_point: bool, point_kind: &'static str) -> Self {
        Self {
            phase1_close_seals: Vec::new(),
            phase2_paired_receipt_groups: Vec::new(),
            phase3_settlements: Vec::new(),
            final_only_changes: Vec::new(),
            chunked_subtree_close_intent: None,
            final_directive_receipt: None,
            emit_safe_point,
            point_kind,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.phase1_close_seals.is_empty()
            && self.phase2_paired_receipt_groups.is_empty()
            && self.phase3_settlements.is_empty()
            && self.final_only_changes.is_empty()
            && self.final_directive_receipt.is_none()
    }
}

fn serialized_change_bytes(ch: &Value) -> usize {
    serde_json::to_vec(ch).map_or(0, |b| b.len() + 1)
}

fn pack_into_chunks(items: Vec<Value>, max_bytes: usize, out: &mut Vec<Vec<Value>>) {
    let mut cur: Vec<Value> = Vec::new();
    let mut cur_bytes: usize = 0;
    for ch in items {
        let sz = serialized_change_bytes(&ch);
        if !cur.is_empty() && cur_bytes.saturating_add(sz) > max_bytes {
            out.push(std::mem::take(&mut cur));
            cur_bytes = 0;
        }
        cur_bytes = cur_bytes.saturating_add(sz);
        cur.push(ch);
    }
    if !cur.is_empty() {
        out.push(cur);
    }
}

fn pack_paired_receipt_group_chunks(
    grp: PairedReceiptGroup,
    payload_budget: usize,
    chunks: &mut Vec<Vec<Value>>,
) {
    if grp.receipts.is_empty() {
        return;
    }

    let orig_staged: Vec<Value> = grp
        .conv_template
        .get("stagedEvents")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let use_staged_trim = grp.staged_event_offset.is_some_and(|offset| {
        !orig_staged.is_empty() && offset.saturating_add(orig_staged.len()) <= grp.receipts.len()
    });
    let staged_offset = grp.staged_event_offset.unwrap_or(0);

    let (base_conv_bytes, rem_staged_bytes, receipt_budget) = if use_staged_trim {
        let mut shell = grp.conv_template.clone();
        shell["stagedEvents"] = json!([]);
        let base = serialized_change_bytes(&conversation_change(shell)).saturating_add(64);
        let mut rem = vec![0usize; orig_staged.len() + 1];
        for k in (0..orig_staged.len()).rev() {
            let ev_sz = serde_json::to_vec(&orig_staged[k]).map_or(0, |b| b.len() + 1);
            rem[k] = rem[k + 1].saturating_add(ev_sz);
        }
        (base, rem, 0usize)
    } else {
        let conv_overhead =
            serialized_change_bytes(&conversation_change(grp.conv_template.clone()))
                .saturating_add(64);
        (
            0usize,
            Vec::new(),
            payload_budget.saturating_sub(conv_overhead).max(4096),
        )
    };

    let mut cur_msgs: Vec<Value> = Vec::new();
    let mut cur_bytes: usize = 0;
    let mut cur_materialized: usize = 0;
    let mut max_idx_in_chunk: u64 = 0;
    let mut has_max_idx = false;

    let flush_msgs = |cur_msgs: &mut Vec<Value>,
                      cur_bytes: &mut usize,
                      cur_materialized: usize,
                      max_idx_in_chunk: u64,
                      has_max_idx: bool,
                      chunks: &mut Vec<Vec<Value>>| {
        if cur_msgs.is_empty() {
            return;
        }
        let mut conv_sub = grp.conv_template.clone();
        if has_max_idx {
            conv_sub["messageCount"] = json!(max_idx_in_chunk + 1);
        }
        if use_staged_trim {
            if cur_materialized >= orig_staged.len() {
                conv_sub["stagedEvents"] = json!([]);
            } else {
                conv_sub["stagedEvents"] = Value::Array(orig_staged[cur_materialized..].to_vec());
            }
        }
        cur_msgs.push(conversation_change(conv_sub));
        chunks.push(dedup_changes_keep_last(std::mem::take(cur_msgs)));
        *cur_bytes = 0;
    };

    for (i, r) in grp.receipts.into_iter().enumerate() {
        let sz = serialized_change_bytes(&r);
        let next_materialized = if use_staged_trim && i >= staged_offset {
            (i - staged_offset + 1).min(orig_staged.len())
        } else {
            cur_materialized
        };

        if !cur_msgs.is_empty() {
            let exceeds = if use_staged_trim {
                let projected = cur_bytes
                    .saturating_add(sz)
                    .saturating_add(base_conv_bytes)
                    .saturating_add(rem_staged_bytes[next_materialized]);
                projected > payload_budget
            } else {
                cur_bytes.saturating_add(sz) > receipt_budget
            };
            if exceeds {
                flush_msgs(
                    &mut cur_msgs,
                    &mut cur_bytes,
                    cur_materialized,
                    max_idx_in_chunk,
                    has_max_idx,
                    chunks,
                );
            }
        }
        if let Some(idx) = r.pointer("/value/index").and_then(Value::as_u64)
            && (!has_max_idx || idx > max_idx_in_chunk)
        {
            max_idx_in_chunk = idx;
            has_max_idx = true;
        }
        cur_bytes = cur_bytes.saturating_add(sz);
        cur_materialized = next_materialized;
        cur_msgs.push(r);
    }
    flush_msgs(
        &mut cur_msgs,
        &mut cur_bytes,
        cur_materialized,
        max_idx_in_chunk,
        has_max_idx,
        chunks,
    );
}

fn dedup_changes_keep_last(changes: Vec<Value>) -> Vec<Value> {
    let mut last_idx_by_id: HashMap<String, usize> = HashMap::with_capacity(changes.len());
    for (idx, ch) in changes.iter().enumerate() {
        if let Some(id) = ch.get("id").and_then(Value::as_str) {
            last_idx_by_id.insert(id.to_owned(), idx);
        }
    }
    changes
        .into_iter()
        .enumerate()
        .filter(|(idx, ch)| {
            ch.get("id")
                .and_then(Value::as_str)
                .is_none_or(|id| last_idx_by_id.get(id) == Some(idx))
        })
        .map(|(_, ch)| ch)
        .collect()
}

/// Append changes alongside timeline node, branch advance, current marker, and optional safePoint (P0-1).
pub(crate) fn commit_with_timeline(
    journal: &mut Journal,
    changes: &[Value],
    kind: &str,
    emit_safe_point: bool,
    initial_branch_id: Option<&str>,
) -> Result<u64> {
    let idx = checked_timeline(journal.working_set())?;
    let next_seq = journal.seq() + 1;
    let node_id = new_ref();
    let mut extra: Vec<Value> = Vec::new();

    if let Some(ref cur) = idx.current {
        let parent_node = idx
            .nodes
            .get(&cur.head)
            .ok_or_else(|| Error::new("corrupt-session", 503))?;
        let node = new_node(&node_id, Some(parent_node), next_seq)?;
        let cur_branch = idx
            .branches
            .get(&cur.branch_id)
            .ok_or_else(|| Error::new("corrupt-session", 503))?;
        let branch = with_head(cur_branch, &node_id)?;
        let cur_rec = new_current(&cur.branch_id, &node_id);
        extra.push(json!({"id": format!("{NODE_PREFIX}{node_id}"), "value": node_record(&node)}));
        extra.push(
            json!({"id": format!("{BRANCH_PREFIX}{}", cur.branch_id), "value": branch_record(&branch)}),
        );
        extra.push(json!({"id": CURRENT_KEY, "value": current_record(&cur_rec)}));
    } else {
        let node = new_node(&node_id, None, next_seq)?;
        let branch_id = initial_branch_id
            .map(str::to_owned)
            .unwrap_or_else(new_ref);
        let branch = new_branch(&branch_id, &node_id, &node_id, next_seq)?;
        let cur_rec = new_current(&branch_id, &node_id);
        extra.push(json!({"id": format!("{NODE_PREFIX}{node_id}"), "value": node_record(&node)}));
        extra.push(
            json!({"id": format!("{BRANCH_PREFIX}{branch_id}"), "value": branch_record(&branch)}),
        );
        extra.push(json!({"id": CURRENT_KEY, "value": current_record(&cur_rec)}));
    }

    if emit_safe_point && journal.is_point_ready_with_overlay(changes) {
        let point_id = new_ref();
        let pt = new_point(&point_id, &node_id, kind)?;
        extra.push(json!({"id": format!("{POINT_PREFIX}{point_id}"), "value": point_record(&pt)}));
    }

    let mut all = changes.to_vec();
    all.extend(extra);
    journal.append(&all)
}

/// Synchronous commit-locked session state (NEVER held across `.await`!).
pub(crate) struct SessionState {
    pub journal: Journal,
    pub surface: Arc<RwLock<Arc<HostSurfaceSnapshot>>>,
    pub event_sink: Arc<dyn WatchEventSink>,
    pub closed: bool,
    /// `true` iff this session was cold-opened (`open_session` / `fork_session`) and failed
    /// `BindingFallbackPhase::Open` compatibility; remains `true` until `Session::rebind()`.
    /// Live compatible sessions (`false`) evaluate `implementation_info` with `Execution` (and
    /// `update_surface` `BINDING_KEY` advancement with `SurfaceUpdate`).
    pub cold_open_drifted: bool,
    pub limit_overrides: BTreeMap<String, Option<u64>>,
    pub pending_directive_seq: u64,
    pub pending_spawn_ids: HashSet<String>,
    pub pending_spawn_counts_by_parent: HashMap<String, usize>,
    /// In-flight `conversation_spawn` target profile reservations (`child_cid -> profile_id`)
    /// checked by `update_surface` to prevent deleting an in-flight spawn target profile.
    pub pending_spawn_profiles: HashMap<String, String>,
    /// In-flight `conversation_spawn` target binding reservations
    /// (`child_cid -> (profile_id, model_key, Option<effort>)`) checked by `update_surface`
    /// to prevent retiring an in-flight spawn target model or narrowing its effort regardless
    /// of `binding_fallback`.
    pub pending_spawn_bindings: HashMap<String, (String, String, Option<String>)>,
    /// Transient per-commit `conversationId -> fallbackReason` tags consumed by the next
    /// commit's `conversation_binding` watch event derivation (never persisted to disk).
    pub pending_binding_fallback_reasons: HashMap<String, &'static str>,
    /// Ref-counted close barrier (`conversation_id -> active close_subtree_internal count`).
    /// While `count > 0`, mutations / spawns / wakes / sideband backfills / rewinds targeting
    /// or conflicting with the closing subtree are rejected or held until closure commits.
    pub closing_conversations: HashMap<String, usize>,
    /// Layer 3 (highest) ephemeral process-memory override layer (never persisted, cleared on close).
    pub memory_overrides: OverridesLayer,
    /// Monotonically incremented on every `Session::set_overrides` call.
    pub overrides_rev: u64,
}

impl SessionState {
    pub(crate) fn is_in_memory_conversation_closing(&self, cid: &str) -> bool {
        self.closing_conversations.get(cid).copied().unwrap_or(0) > 0
    }

    pub(crate) fn has_in_memory_closing_conversations(&self) -> bool {
        self.closing_conversations.values().any(|&n| n > 0)
    }

    pub(crate) fn is_conversation_closing(&self, cid: &str) -> bool {
        self.is_in_memory_conversation_closing(cid)
            || is_under_active_subtree_close(self.journal.working_set(), cid)
    }

    pub(crate) fn has_any_closing_conversations(&self) -> bool {
        self.has_in_memory_closing_conversations()
            || !active_subtree_close_roots(self.journal.working_set()).is_empty()
    }

    pub(crate) fn is_conv_record_closed_or_closing(&self, cid: &str, conv: &Value) -> bool {
        conv["lifecycle"].as_str() == Some("closed") || self.is_conversation_closing(cid)
    }

    pub(crate) fn is_conversation_closed_or_closing(&self, cid: &str) -> bool {
        self.is_conversation_closing(cid)
            || self
                .get_conversation(cid)
                .is_some_and(|c| c["lifecycle"].as_str() == Some("closed"))
    }

    pub(crate) fn session_overrides(&self) -> OverridesLayer {
        self.journal
            .working_set()
            .get(SESSION_OVERRIDES_KEY)
            .and_then(|v| OverridesLayer::from_json(v).ok())
            .unwrap_or_default()
    }

    pub(crate) fn get_conversation(&self, cid: &str) -> Option<Value> {
        self.journal
            .working_set()
            .get(&conversation_key(cid))
            .filter(|v| v.is_object())
            .cloned()
    }

    pub(crate) fn effective_limits(&self, profile: &ProfileDefinition) -> ProfileLimits {
        let mut lim = profile.limits.clone();
        let mut merged = self.limit_overrides.clone();
        if let Some(obj) = self
            .journal
            .working_set()
            .get(SESSION_META_KEY)
            .and_then(|m| m["limitOverrides"].as_object())
        {
            for (k, v) in obj {
                if v.is_null() && k == "maxSessionTokens" {
                    merged.insert(k.clone(), None);
                } else if let Some(n) = v.as_u64() {
                    merged.insert(k.clone(), Some(n));
                }
            }
        }
        if let Some(Some(v)) = merged.get("maxTurnSteps") {
            lim.max_turn_steps = Some(*v);
        }
        if let Some(Some(v)) = merged.get("maxTurnModelCalls") {
            lim.max_turn_model_calls = Some(*v);
        }
        if let Some(Some(v)) = merged.get("maxTurnToolCalls") {
            lim.max_turn_tool_calls = Some(*v);
        }
        if let Some(Some(v)) = merged.get("turnDurationMs") {
            lim.turn_duration_ms = Some(*v);
        }
        if let Some(Some(v)) = merged.get("maxQueuedInputs") {
            lim.max_queued_inputs = Some(*v as usize);
        }
        if let Some(Some(v)) = merged.get("streamIdleTimeoutMs") {
            lim.stream_idle_timeout_ms = Some(*v);
        }
        if let Some(Some(v)) = merged.get("toolExecutionTimeoutMs") {
            lim.tool_execution_timeout_ms = Some(*v);
        }
        if let Some(opt_v) = merged.get("maxSessionTokens") {
            lim.max_session_tokens = *opt_v;
        }
        lim
    }

    fn derive_commit_events_locked(&mut self, changes: &[Value], next_seq: u64) -> Vec<Value> {
        let fallback_reasons = std::mem::take(&mut self.pending_binding_fallback_reasons);
        if !self.event_sink.has_subscribers() {
            return Vec::new();
        }
        let mut prev_attempt_statuses: HashMap<String, String> = HashMap::new();
        for ch in changes {
            if let Some(id) = ch.get("id").and_then(Value::as_str)
                && id.starts_with("attempt:")
                && !prev_attempt_statuses.contains_key(id)
                && let Some(prev_st) = self
                    .journal
                    .working_set()
                    .get(id)
                    .and_then(|v| v["status"].as_str())
                    .or_else(|| self.journal.latest_attempt_status(id))
            {
                prev_attempt_statuses.insert(id.to_owned(), prev_st.to_owned());
            }
        }
        let snap = Arc::clone(&self.surface.read().unwrap_or_else(|e| e.into_inner()));
        self.event_sink.derive_commit_events(
            self.journal.working_set(),
            &prev_attempt_statuses,
            Some(&snap.profiles),
            &fallback_reasons,
            changes,
            next_seq,
        )
    }

    /// P0-1: Every branch-scoped commit advances the active branch's timeline node chain!
    pub(crate) fn commit_changes(&mut self, changes: &[Value]) -> Result<u64> {
        let next_seq = self.journal.seq() + 1;
        let watch_events = self.derive_commit_events_locked(changes, next_seq);
        let seq = commit_with_timeline(&mut self.journal, changes, "conversation-turn", false, None)?;
        if !watch_events.is_empty() && !self.closed {
            self.event_sink.emit_many(watch_events);
        }
        Ok(seq)
    }

    /// R2-P1-1: Session-global request/attempt accounting MUST NOT advance timeline:current.head!
    /// P2-3: Derive watch events before append and emit ONLY AFTER append succeeds and `!closed`.
    pub(crate) fn commit_accounting_changes(&mut self, changes: &[Value]) -> Result<u64> {
        let next_seq = self.journal.seq() + 1;
        let watch_events = self.derive_commit_events_locked(changes, next_seq);
        let seq = self.journal.append(changes)?;
        if !watch_events.is_empty() && !self.closed {
            self.event_sink.emit_many(watch_events);
        }
        Ok(seq)
    }

    pub(crate) fn commit_with_timeline_point(
        &mut self,
        changes: &[Value],
        kind: &str,
    ) -> Result<u64> {
        let next_seq = self.journal.seq() + 1;
        let watch_events = self.derive_commit_events_locked(changes, next_seq);
        let seq = commit_with_timeline(&mut self.journal, changes, kind, true, None)?;
        if !watch_events.is_empty() && !self.closed {
            self.event_sink.emit_many(watch_events);
        }
        Ok(seq)
    }

    /// Commit a [`BoundedSettlementPlan`] as ONE atomic batch whenever its deduplicated serialized
    /// size is `<= 512 KiB` ([`BOUNDED_SETTLEMENT_CHUNK_BYTES`]), or otherwise as deterministic
    /// `<= 512 KiB` recoverable chunks obeying all 3 close/recovery atomicity invariants.
    pub(crate) fn commit_bounded_settlement(
        &mut self,
        mut plan: BoundedSettlementPlan,
    ) -> Result<u64> {
        if plan.is_empty() {
            return Ok(self.journal.seq());
        }

        // 1. Assemble deduplicated single-batch candidate and measure serialized bytes.
        let mut combined: Vec<Value> = Vec::new();
        combined.extend(plan.phase1_close_seals.iter().cloned());
        for grp in &plan.phase2_paired_receipt_groups {
            combined.extend(grp.receipts.iter().cloned());
            combined.push(conversation_change(grp.conv_template.clone()));
        }
        combined.extend(plan.phase3_settlements.iter().cloned());
        combined.extend(plan.final_only_changes.iter().cloned());
        if let Some(ref mut drec) = plan.final_directive_receipt {
            let next_seq = self.journal.seq() + 1;
            drec["commitSeq"] = json!(next_seq);
            combined.push(crate::records::conversation::directive_change(drec.clone()));
        }
        let dedup_single = dedup_changes_keep_last(combined);
        let total_bytes: usize = dedup_single.iter().map(serialized_change_bytes).sum();
        let payload_budget =
            BOUNDED_SETTLEMENT_CHUNK_BYTES.saturating_sub(TIMELINE_ENVELOPE_OVERHEAD_BYTES);

        if total_bytes <= payload_budget {
            return if plan.emit_safe_point {
                self.commit_with_timeline_point(&dedup_single, plan.point_kind)
            } else {
                self.commit_changes(&dedup_single)
            };
        }

        // 2. Chunked recoverable path (> 512 KiB incl. timeline envelope): strictly enforce all 3 atomic invariants!
        let mut chunks: Vec<Vec<Value>> = Vec::new();

        // Invariant 1 (P1-1): For explicit subtree closures crossing multiple batches, Batch 1
        // atomically persists `subtree-close:<targetId>` (`status: "closing"`) alongside the
        // target root close seal and foreground reset; the FINAL batch clears it to `"completed"`.
        if let Some((ref target_id, ref started_at)) = plan.chunked_subtree_close_intent {
            plan.phase1_close_seals
                .insert(0, subtree_close_intent_change(target_id, started_at));
            let done_key = subtree_close_key(target_id);
            if !plan
                .final_only_changes
                .iter()
                .any(|ch| ch["id"].as_str() == Some(done_key.as_str()))
            {
                plan.final_only_changes
                    .push(subtree_close_completed_change(target_id, started_at));
            }
        }

        // Invariant 1: Phase 1 close seals first (intent + target root + foreground reset in Batch 1).
        pack_into_chunks(plan.phase1_close_seals, payload_budget, &mut chunks);

        // Invariant 2: Each unpaired tool cancel receipt or materialized `stagedEvent` MUST share
        // an atomic batch with its matching `conversation:<tid>.messageCount` increment (and on
        // non-closing cancels, monotonically trimmed `stagedEvents` while preserving non-idle
        // `lifecycle` + `activeTurnId`).
        for grp in plan.phase2_paired_receipt_groups {
            pack_paired_receipt_group_chunks(grp, payload_budget, &mut chunks);
        }

        // Phase 3: Remaining settlements (turns, calls, attempts, delegations, HITL, compact tombstones).
        pack_into_chunks(plan.phase3_settlements, payload_budget, &mut chunks);

        // Invariant 3: `final_only_changes` + `final_directive_receipt` + optional `safePoint`
        // MUST live in the FINAL batch only.
        if !plan.final_only_changes.is_empty() {
            pack_into_chunks(plan.final_only_changes, payload_budget, &mut chunks);
        }
        if let Some(mut drec) = plan.final_directive_receipt {
            let d_est = serialized_change_bytes(&crate::records::conversation::directive_change(
                drec.clone(),
            )) + 32;
            let fits_last = chunks.last().is_some_and(|last| {
                let last_bytes: usize = last.iter().map(serialized_change_bytes).sum();
                last_bytes.saturating_add(d_est) <= payload_budget
            });
            let final_seq = self.journal.seq()
                + (chunks.len() as u64)
                + if fits_last { 0 } else { 1 };
            drec["commitSeq"] = json!(final_seq);
            let d_change = crate::records::conversation::directive_change(drec);
            if fits_last {
                if let Some(last) = chunks.last_mut() {
                    last.push(d_change);
                }
            } else {
                chunks.push(vec![d_change]);
            }
        }

        let mut last_seq = self.journal.seq();
        let total_chunks = chunks.len();
        for (i, chunk) in chunks.into_iter().enumerate() {
            let chunk = dedup_changes_keep_last(chunk);
            let is_final = i + 1 == total_chunks;
            last_seq = if is_final && plan.emit_safe_point {
                self.commit_with_timeline_point(&chunk, plan.point_kind)?
            } else {
                self.commit_changes(&chunk)?
            };
        }
        Ok(last_seq)
    }

    /// Commit a `reparent` operation safely inside the caller's single [`SessionState`] lock:
    /// - Leaf target (`descendant_changes.is_empty()`): ALWAYS commit `[root_change]` in ONE atomic
    ///   batch with zero `subtree-reparent:*` barrier overhead (so even legitimately created
    ///   `> 512 KiB && < 1 MiB` large-instructions leaf conversations reparent seamlessly).
    /// - Non-leaf subtree fitting within `payload_budget` (`<= 512 KiB - overhead`): ONE atomic batch.
    /// - Large non-leaf subtree (`total_bytes > payload_budget`): write durable
    ///   `subtree-reparent:<targetId>` (`status: "reparenting"`) barrier + `conversation:<targetId>`
    ///   (splitting into Batch 0 `[intent]` + Batch 1 `[root_change]` when their combined size
    ///   exceeds `MAX_RECORD_BYTES - TIMELINE_ENVELOPE_OVERHEAD_BYTES`), followed by BFS-ordered
    ///   descendant chunks (`<= payload_budget`, allowing any single legitimate `> 512 KiB && < 1 MiB`
    ///   descendant in its own dedicated chunk) and final tombstone `subtree-reparent:<targetId> = null`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn commit_bounded_reparent(
        &mut self,
        target_id: &str,
        new_parent_id: &str,
        new_depth: u64,
        new_remaining_depth: u64,
        updated_at: &str,
        root_change: Value,
        descendant_changes: Vec<Value>,
    ) -> Result<u64> {
        if descendant_changes.is_empty() {
            return self.commit_changes(&[root_change]);
        }

        let payload_budget =
            BOUNDED_SETTLEMENT_CHUNK_BYTES.saturating_sub(TIMELINE_ENVELOPE_OVERHEAD_BYTES);
        let root_bytes = serialized_change_bytes(&root_change);
        let total_bytes = root_bytes
            + descendant_changes
                .iter()
                .map(serialized_change_bytes)
                .sum::<usize>();
        if total_bytes <= payload_budget {
            let mut single = Vec::with_capacity(1 + descendant_changes.len());
            single.push(root_change);
            single.extend(descendant_changes);
            return self.commit_changes(&single);
        }

        // Durable barrier intent + updated target root conversation record. Split Batch 0 (`intent`)
        // from Batch 1 (`root_change`) whenever `[intent, root_change]` exceeds the single-row cap.
        let intent = subtree_reparent_intent_change(
            target_id,
            new_parent_id,
            new_depth,
            new_remaining_depth,
            updated_at,
        );
        let single_row_budget =
            crate::storage::MAX_RECORD_BYTES.saturating_sub(TIMELINE_ENVELOPE_OVERHEAD_BYTES);
        let mut last_seq = if serialized_change_bytes(&intent).saturating_add(root_bytes)
            <= single_row_budget
        {
            self.commit_changes(&[intent, root_change])?
        } else {
            self.commit_changes(&[intent])?;
            self.commit_changes(&[root_change])?
        };

        // Batch 2..N: BFS-ordered descendant chunks (<= 512 KiB) + final tombstone.
        let mut chunks: Vec<Vec<Value>> = Vec::new();
        pack_into_chunks(descendant_changes, payload_budget, &mut chunks);
        let tombstone = subtree_reparent_tombstone_change(target_id);
        let tomb_bytes = serialized_change_bytes(&tombstone);
        let fits_last = chunks.last().is_some_and(|last| {
            let last_bytes: usize = last.iter().map(serialized_change_bytes).sum();
            last_bytes.saturating_add(tomb_bytes) <= payload_budget
        });
        if fits_last {
            if let Some(last) = chunks.last_mut() {
                last.push(tombstone);
            }
        } else {
            chunks.push(vec![tombstone]);
        }

        for chunk in chunks {
            last_seq = self.commit_changes(&chunk)?;
        }
        Ok(last_seq)
    }

    pub(crate) fn pair_unpaired_calls_locked(
        &mut self,
        cid: &str,
        turn_id: &str,
        request_id: &str,
    ) -> Result<()> {
        let Some(conv) = self.get_conversation(cid) else {
            return Ok(());
        };
        let unpaired = self.journal.unpaired_assistant_msg_indices(cid);
        if unpaired.is_empty() {
            return Ok(());
        }
        let mut paired_refs: HashSet<String> = self
            .journal
            .active_conversation_messages_meta(cid)
            .map(|slots| {
                slots
                    .values()
                    .filter(|s| s.meta.role == "tool")
                    .filter_map(|s| s.meta.call_ref.clone())
                    .collect()
            })
            .unwrap_or_default();
        let mut delivered_call_changes = Vec::new();
        let mut msg_changes = Vec::new();
        let mut cursor = conv["messageCount"].as_u64().unwrap_or(0);
        let stamp = now();
        for (idx, seq) in unpaired {
            let Some(m) = self.journal.read_message_at_seq(cid, idx, seq)? else {
                continue;
            };
            if m["role"].as_str() == Some("assistant")
                && let Some(tcs) = m["toolCalls"].as_array()
            {
                for tc in tcs {
                    let Some(cref) = tc["callRef"].as_str() else {
                        continue;
                    };
                    if paired_refs.contains(cref) {
                        continue;
                    }
                    let call_obj = self
                        .journal
                        .get_record(&format!("call:{cref}"))?
                        .filter(|v| v.is_object());
                    let (rc, is_err) = match call_obj.as_ref() {
                        Some(co) if co["status"].as_str() != Some("running") => (
                            co["receiptContent"]
                                .as_str()
                                .map(str::to_owned)
                                .unwrap_or_else(|| {
                                    error_content(
                                        "interrupted-by-crash",
                                        Some("Recovered terminal call."),
                                    )
                                }),
                            co["receiptIsError"].as_bool().unwrap_or_else(|| {
                                matches!(co["status"].as_str(), Some("failed" | "not-executed"))
                            }),
                        ),
                        _ => (
                            error_content(
                                "interrupted-by-crash",
                                Some("Tool call interrupted by process crash."),
                            ),
                            true,
                        ),
                    };
                    paired_refs.insert(cref.to_owned());
                    // Crash-recovery double-delivery guard: if this paired call already had
                    // `schedule.ack`, mark `schedule.delivered = true` so resumed turns never
                    // re-deliver it as a native `tool_scheduling_results` runtime event.
                    if let Some(co) = call_obj.as_ref()
                        && co
                            .get("schedule")
                            .and_then(Value::as_object)
                            .is_some_and(|s| {
                                matches!(
                                    s.get("ack").and_then(Value::as_str),
                                    Some("running" | "queued")
                                ) && s.get("delivered").and_then(Value::as_bool) != Some(true)
                            })
                    {
                        let mut upd_call = co.clone();
                        if let Some(sched) = upd_call["schedule"].as_object_mut() {
                            sched.insert("delivered".to_owned(), json!(true));
                        }
                        delivered_call_changes.push(call_change(upd_call));
                    }
                    let mut mrec = json!({
                        "index": cursor,
                        "role": "tool",
                        "content": rc,
                        "callRef": cref,
                        "callId": tc["id"],
                        "name": tc["name"],
                        "isError": is_err,
                        "turnId": m["turnId"].as_str().unwrap_or(turn_id),
                        "requestId": m["requestId"].as_str().unwrap_or(request_id),
                        "createdAt": stamp,
                    });
                    if !is_err
                        && let Some(co) = call_obj.as_ref()
                        && let Some(rp) = co.get("receiptParts")
                    {
                        mrec["parts"] = rp.clone();
                    }
                    msg_changes.push(message_change(cid, mrec));
                    cursor += 1;
                }
            }
        }
        if !msg_changes.is_empty() {
            let mut upd = conv;
            upd["messageCount"] = json!(cursor);
            upd["updatedAt"] = json!(stamp);
            msg_changes.push(conversation_change(upd));

            const PAIR_ROW_CAP: usize = 768 * 1024;
            const CALL_CHUNK_CAP: usize = 512 * 1024;
            let call_bytes: usize = delivered_call_changes
                .iter()
                .map(|c| c.to_string().len() + 1)
                .sum();
            let msg_bytes: usize = msg_changes.iter().map(|c| c.to_string().len() + 1).sum();
            if delivered_call_changes.is_empty() || call_bytes + msg_bytes <= PAIR_ROW_CAP {
                let mut changes =
                    Vec::with_capacity(delivered_call_changes.len() + msg_changes.len());
                changes.extend(delivered_call_changes);
                changes.extend(msg_changes);
                self.commit_changes(&changes)?;
            } else {
                let mut chunk: Vec<Value> = Vec::new();
                let mut chunk_bytes = 0usize;
                for ch in delivered_call_changes {
                    let sz = ch.to_string().len() + 1;
                    if !chunk.is_empty() && chunk_bytes + sz > CALL_CHUNK_CAP {
                        self.commit_changes(&chunk)?;
                        chunk.clear();
                        chunk_bytes = 0;
                    }
                    chunk_bytes += sz;
                    chunk.push(ch);
                }
                if !chunk.is_empty() {
                    self.commit_changes(&chunk)?;
                }
                self.commit_changes(&msg_changes)?;
            }
        }
        Ok(())
    }
}

/// Core session state & lock funnel owned by Layer 4 (`runtime/`) and wrapped by Layer 5 [`crate::session::Session`].
pub(crate) struct SessionCore {
    session_id: String,
    artifacts_dir: PathBuf,
    surface: Arc<RwLock<Arc<HostSurfaceSnapshot>>>,
    binding_fallback: Arc<BindingFallbackPolicy>,
    model_error_policy: Arc<ModelErrorPolicy>,
    in_flight_tools: Arc<InFlightToolTracker>,
    resolve_credential_fn: CredentialResolverFn,
    resolve_spawn: Option<ResolveSpawnFn>,
    protocol: Option<Arc<dyn Protocol>>,
    state: Mutex<SessionState>,
    resources_closed: AtomicBool,
    state_notify: Arc<Notify>,
    event_sink: Arc<dyn WatchEventSink>,
    background_tasks: BackgroundTaskManager,
}

impl SessionCore {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        session_id: String,
        journal: Journal,
        artifacts_dir: PathBuf,
        surface: Arc<RwLock<Arc<HostSurfaceSnapshot>>>,
        binding_fallback: Arc<BindingFallbackPolicy>,
        model_error_policy: Arc<ModelErrorPolicy>,
        in_flight_tools: Arc<InFlightToolTracker>,
        resolve_credential_fn: CredentialResolverFn,
        resolve_spawn: Option<ResolveSpawnFn>,
        protocol: Option<Arc<dyn Protocol>>,
        event_sink: Arc<dyn WatchEventSink>,
        initial_pd_seq: u64,
        max_bg: usize,
        is_cold_open: bool,
    ) -> Arc<Self> {
        let cold_open_drifted = if is_cold_open {
            let initial_snap = Arc::clone(&surface.read().unwrap_or_else(|e| e.into_inner()));
            Self::compute_implementation_info(
                journal.working_set(),
                &initial_snap,
                &binding_fallback,
                &session_id,
                BindingFallbackPhase::Open,
            )["compatible"]
                .as_bool()
                != Some(true)
        } else {
            false
        };
        Arc::new(Self {
            session_id,
            artifacts_dir,
            surface: Arc::clone(&surface),
            binding_fallback,
            model_error_policy,
            in_flight_tools,
            resolve_credential_fn,
            resolve_spawn,
            protocol,
            state: Mutex::new(SessionState {
                journal,
                surface,
                event_sink: Arc::clone(&event_sink),
                closed: false,
                cold_open_drifted,
                limit_overrides: BTreeMap::new(),
                pending_directive_seq: initial_pd_seq,
                pending_spawn_ids: HashSet::new(),
                pending_spawn_counts_by_parent: HashMap::new(),
                pending_spawn_profiles: HashMap::new(),
                pending_spawn_bindings: HashMap::new(),
                pending_binding_fallback_reasons: HashMap::new(),
                closing_conversations: HashMap::new(),
                memory_overrides: OverridesLayer::default(),
                overrides_rev: 0,
            }),
            resources_closed: AtomicBool::new(false),
            state_notify: Arc::new(Notify::new()),
            event_sink,
            background_tasks: BackgroundTaskManager::new(max_bg),
        })
    }

    pub(crate) fn session_id(&self) -> &str {
        &self.session_id
    }

    pub(crate) fn binding_fallback(&self) -> &BindingFallbackPolicy {
        &self.binding_fallback
    }

    pub(crate) fn model_error_policy(&self) -> &ModelErrorPolicy {
        &self.model_error_policy
    }

    pub(crate) fn is_closing(&self) -> bool {
        self.resources_closed.load(Ordering::SeqCst)
    }

    pub(crate) fn mark_closing(&self) -> bool {
        self.resources_closed.swap(true, Ordering::SeqCst)
    }

    pub(crate) fn is_closed_or_closing(&self) -> bool {
        self.resources_closed.load(Ordering::SeqCst) || self.state.lock().unwrap().closed
    }

    pub(crate) fn is_conversation_closing(&self, cid: &str) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_conversation_closed_or_closing(cid)
    }

    pub(crate) fn artifacts_dir(&self) -> &Path {
        &self.artifacts_dir
    }

    pub(crate) fn surface_snapshot(&self) -> Arc<HostSurfaceSnapshot> {
        Arc::clone(&self.surface.read().unwrap_or_else(|e| e.into_inner()))
    }

    pub(crate) fn in_flight_tools(&self) -> &Arc<InFlightToolTracker> {
        &self.in_flight_tools
    }

    /// Acquire the raw session commit mutex (used by `AgentServer::update_surface` in strict
    /// ascending `session_id` lock order and by `Session::close`).
    pub(crate) fn lock_state_raw(&self) -> std::sync::MutexGuard<'_, SessionState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn protocol(&self) -> Option<&Arc<dyn Protocol>> {
        self.protocol.as_ref()
    }

    pub(crate) fn resolve_spawn(&self) -> Option<&ResolveSpawnFn> {
        self.resolve_spawn.as_ref()
    }

    pub(crate) fn background_tasks(&self) -> &BackgroundTaskManager {
        &self.background_tasks
    }

    pub(crate) fn state_notifier(&self) -> Arc<Notify> {
        Arc::clone(&self.state_notify)
    }

    pub(crate) fn notify_state_change(&self) {
        self.state_notify.notify_waiters();
    }

    pub(crate) fn has_watch_subscribers_for(&self, event_type: &str) -> bool {
        self.event_sink.has_subscribers_for(event_type)
    }

    pub(crate) fn emit_watch(&self, event: Value) {
        self.event_sink.emit(event);
    }

    /// Emit a watch event ONLY while the session is open (matching `commit_accounting_changes`'s
    /// closed-session guard and preserving `SessionState -> WatchHub.inner` lock order).
    pub(crate) fn emit_watch_if_open(&self, event: Value) {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if !st.closed && !self.resources_closed.load(Ordering::SeqCst) {
            st.event_sink.emit(event);
        }
    }

    pub(crate) fn get_profile(&self, profile_id: &str) -> Result<ProfileDefinition> {
        let snap = self.surface_snapshot();
        snap.profiles.get(profile_id).cloned().ok_or_else(|| {
            Error::new("profile-not-found", 404).with_details(json!({"profileId": profile_id}))
        })
    }

    pub(crate) async fn resolve_credential(&self, cred_ref: &str) -> Result<String> {
        let val = (self.resolve_credential_fn)(cred_ref.to_owned()).await?;
        if val.is_empty() {
            return Err(Error::new("invalid-credential", 503)
                .with_details(json!({"credentialRef": cred_ref})));
        }
        Ok(val)
    }

    /// Execute `f` synchronously under the single-writer commit lock, enforcing `_ensure_open()`.
    /// Installs [`CommitReentrancyGuard`] so any reentrant `update_surface` / `set_overrides`
    /// fails fast with `409 reentrant-surface-update` instead of deadlocking.
    pub(crate) fn with_state<R>(&self, f: impl FnOnce(&mut SessionState) -> Result<R>) -> Result<R> {
        let mut st = self.state.lock().unwrap();
        let _reentry = CommitReentrancyGuard::enter();
        if st.closed || self.resources_closed.load(Ordering::SeqCst) {
            return Err(Error::new("session-closed", 503));
        }
        f(&mut st)
    }

    /// Internal shutdown-only state lock used exclusively by RAII cancel guards (e.g.
    /// `SidebandCancelGuard::drop`) while `Session::close()` is draining live tasks before
    /// `st.closed` is finalized (R2-P1-3).
    pub(crate) fn with_state_for_shutdown<R>(
        &self,
        f: impl FnOnce(&mut SessionState) -> Result<R>,
    ) -> Result<R> {
        let mut st = self.state.lock().unwrap();
        let _reentry = CommitReentrancyGuard::enter();
        if st.closed {
            return Err(Error::new("session-closed", 503));
        }
        f(&mut st)
    }

    pub(crate) fn compute_implementation_info(
        records: &BTreeMap<String, Value>,
        snap: &HostSurfaceSnapshot,
        binding_fallback: &BindingFallbackPolicy,
        session_id: &str,
        phase: BindingFallbackPhase,
    ) -> Value {
        let root_pid = records
            .get(SESSION_META_KEY)
            .and_then(|m| m["rootProfileId"].as_str())
            .unwrap_or_default();
        let integrity = check_active_branch_referential_integrity(
            records,
            snap,
            binding_fallback,
            session_id,
            phase,
        );
        let (seed_profiles, active_models) =
            extract_active_branch_seeds(records, root_pid, Some(&integrity.effective_models));
        let available_hash = compute_session_implementation_hash(
            root_pid,
            &snap.profiles,
            &snap.providers,
            &snap.core_tools,
            &seed_profiles,
            &active_models,
        );
        let bound_hash = records
            .get(BINDING_KEY)
            .and_then(|b| b["boundHash"].as_str())
            .unwrap_or(&available_hash)
            .to_owned();
        let compatible = (bound_hash == available_hash) && integrity.is_ok();
        let mut info = json!({
            "boundHash": bound_hash,
            "availableHash": available_hash,
            "compatible": compatible,
        });
        if !integrity.missing_profiles.is_empty() {
            info["missingProfiles"] = json!(integrity.missing_profiles);
        }
        if !integrity.invalid_models.is_empty() {
            info["invalidModels"] = Value::Array(integrity.invalid_models);
        }
        if !integrity.invalid_efforts.is_empty() {
            info["invalidEfforts"] = Value::Array(integrity.invalid_efforts);
        }
        if !integrity.invalid_fallback_bindings.is_empty() {
            info["invalidFallbackBindings"] = Value::Array(integrity.invalid_fallback_bindings);
        }
        if !integrity.missing_instruction_presets.is_empty() {
            info["missingInstructionPresets"] = Value::Array(integrity.missing_instruction_presets);
        }
        if !integrity.missing_settle_presets.is_empty() {
            info["missingSettlePresets"] = Value::Array(integrity.missing_settle_presets);
        }
        info
    }

    pub(crate) fn implementation_info_with_phase_locked(
        &self,
        st: &SessionState,
        snap: &HostSurfaceSnapshot,
        phase: BindingFallbackPhase,
    ) -> Value {
        Self::compute_implementation_info(
            st.journal.working_set(),
            snap,
            &self.binding_fallback,
            &self.session_id,
            phase,
        )
    }

    pub(crate) fn implementation_info_for_surface_locked(
        &self,
        st: &SessionState,
        snap: &HostSurfaceSnapshot,
    ) -> Value {
        let phase = if st.cold_open_drifted {
            BindingFallbackPhase::Open
        } else {
            BindingFallbackPhase::Execution
        };
        self.implementation_info_with_phase_locked(st, snap, phase)
    }

    /// Reconcile `BINDING_KEY` atomically inside `out_changes` whenever a compatible session's
    /// active-branch `seedProfileIds` or `boundModels` change (new profile birth or ANY
    /// `activeBinding.model` switch including `M1 -> M2` and `M2 -> M1`).
    pub(crate) fn append_reconciled_binding_if_needed_locked(
        &self,
        st: &SessionState,
        out_changes: &mut Vec<Value>,
        stamp: &str,
    ) {
        let snap = self.surface_snapshot();
        if self.implementation_info_for_surface_locked(st, &snap)["compatible"].as_bool()
            != Some(true)
        {
            return;
        }
        let ws = st.journal.working_set();
        let mut candidate: BTreeMap<String, Value> = ws
            .iter()
            .filter(|(k, _)| k.as_str() == SESSION_META_KEY || k.starts_with(CONVERSATION_PREFIX))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        for ch in out_changes.iter() {
            if let Some(id) = ch["id"].as_str()
                && (id == SESSION_META_KEY || id.starts_with(CONVERSATION_PREFIX))
            {
                candidate.insert(id.to_owned(), ch["value"].clone());
            }
        }
        let root_pid = candidate
            .get(SESSION_META_KEY)
            .and_then(|m| m["rootProfileId"].as_str())
            .unwrap_or_default()
            .to_owned();
        let cand_integrity = check_active_branch_referential_integrity(
            &candidate,
            &snap,
            &self.binding_fallback,
            &self.session_id,
            BindingFallbackPhase::Execution,
        );
        let (seed_profiles, active_models) = extract_active_branch_seeds(
            &candidate,
            &root_pid,
            Some(&cand_integrity.effective_models),
        );
        let next_hash = compute_session_implementation_hash(
            &root_pid,
            &snap.profiles,
            &snap.providers,
            &snap.core_tools,
            &seed_profiles,
            &active_models,
        );
        let cur_bound = ws.get(BINDING_KEY).and_then(|b| b["boundHash"].as_str());
        if cur_bound != Some(next_hash.as_str()) {
            out_changes.retain(|c| c["id"].as_str() != Some(BINDING_KEY));
            out_changes.push(json!({
                "id": BINDING_KEY,
                "value": binding_record(&next_hash, stamp),
            }));
        }
    }

    pub(crate) fn implementation_info_locked(&self, st: &SessionState) -> Value {
        let snap = self.surface_snapshot();
        self.implementation_info_for_surface_locked(st, &snap)
    }

    pub(crate) fn ensure_compatible_locked(&self, st: &SessionState) -> Result<()> {
        let info = self.implementation_info_locked(st);
        if info["compatible"].as_bool() != Some(true) {
            return Err(Error::new("implementation-incompatible", 409).with_details(json!({
                "boundHash": info["boundHash"],
                "availableHash": info["availableHash"],
            })));
        }
        Ok(())
    }

    pub(crate) fn ensure_compatible(&self) -> Result<()> {
        self.with_state(|st| self.ensure_compatible_locked(st))
    }

    pub(crate) fn root_conversation_id_locked(st: &SessionState) -> String {
        st.journal
            .working_set()
            .get(SESSION_META_KEY)
            .map(root_conversation_id_from_meta)
            .unwrap_or("main")
            .to_owned()
    }

    pub(crate) fn foreground_id_locked(st: &SessionState) -> String {
        st.journal
            .working_set()
            .get(SESSION_META_KEY)
            .map(foreground_conversation_id_from_meta)
            .unwrap_or("main")
            .to_owned()
    }

    pub(crate) fn needs_foreground_reset_on_close_locked(
        st: &SessionState,
        closed_ids: &HashSet<String>,
    ) -> bool {
        let ws = st.journal.working_set();
        let Some(meta_val) = ws.get(SESSION_META_KEY).filter(|v| v.is_object()) else {
            return false;
        };
        let root_id = root_conversation_id_from_meta(meta_val);
        let fg = foreground_conversation_id_from_meta(meta_val);
        closed_ids.contains(fg)
            && !closed_ids.contains(root_id)
            && st
                .get_conversation(root_id)
                .is_some_and(|m| m["lifecycle"].as_str() != Some("closed"))
    }

    /// Unified foreground reset helper across explicit terminate, `conversation_terminate`, and `ephemeral`
    /// auto-close: resets `session:meta.foregroundConversationId` back to `rootConversationId` in
    /// the same atomic commit batch whenever the closed set contains the current foreground.
    pub(crate) fn maybe_reset_foreground_on_close_locked(
        st: &SessionState,
        closed_ids: &HashSet<String>,
        stamp: &str,
        changes: &mut Vec<Value>,
    ) -> bool {
        if !Self::needs_foreground_reset_on_close_locked(st, closed_ids) {
            return false;
        }
        let ws = st.journal.working_set();
        let Some(meta_val) = ws.get(SESSION_META_KEY).filter(|v| v.is_object()) else {
            return false;
        };
        let root_id = root_conversation_id_from_meta(meta_val);
        let mut next_meta = meta_val.clone();
        next_meta["foregroundConversationId"] = json!(root_id);
        next_meta["updatedAt"] = json!(stamp);
        changes.push(session_meta_change(next_meta));
        true
    }

    /// Cancel all queued `pending-directive` and queued `conv:<tid>:inbox:*` records for a
    /// permanently closed conversation using zero-payload-copy compact cancellation tombstones
    /// so no orphaned queued records remain to poison `is_point_ready()` / `rewind`.
    pub(crate) fn append_close_cleanup_locked(
        records_snap: &BTreeMap<String, Value>,
        tid: &str,
        stamp: &str,
        changes: &mut Vec<Value>,
    ) -> bool {
        let mut cleaned = false;
        for pd in load_pending_directives(records_snap, Some(tid), true) {
            let compact = compact_cancelled_pending_directive(&pd, stamp, None);
            changes.push(pending_directive_change(compact));
            cleaned = true;
        }
        for msg in load_queued_inbox(records_snap, tid) {
            let compact = compact_cancelled_inbox(&msg, stamp);
            changes.push(inbox_change(tid, compact));
            cleaned = true;
        }
        cleaned
    }
}
