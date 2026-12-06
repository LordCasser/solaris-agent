//! Read-only and indexed query methods on [`Journal`]: branch-scoped metadata resolution,
//! O(turn delegations) `CompletionGate` delegation lookup, pure physical calibration sample access,
//! zero-clone `is_point_ready_with_overlay`, `usage-statistics@0.4.0` projection, and O(1) summary.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use serde_json::Value;

use crate::errors::Result;
use crate::records::attempt::{
    UsageQuery, confirmed_session_tokens_lower_bound, project_usage_from_attempts,
};
use crate::records::binding::BINDING_KEY;
use crate::records::conversation::{
    CONVERSATION_PREFIX, SESSION_META_KEY, SUBTREE_CLOSE_PREFIX, SUBTREE_REPARENT_PREFIX,
    conversation_key, foreground_conversation_id_from_meta, parse_message_key,
    parse_pending_directive_key, parse_turn_key, root_conversation_id_from_meta,
};
use crate::records::delegation::is_delegation_unsettled;
use crate::records::summary::{
    CALL_PREFIX, CallMeta, DELEGATION_PREFIX, INTERACTION_PREFIX, MessageMeta, REQUEST_PREFIX,
    REWIND_OP_PREFIX, REWIND_PREFIX, RequestMeta, TurnMeta, max_iso_timestamp,
};
use crate::records::timeline::{BRANCH_PREFIX, CURRENT_KEY, TimelineIndex};
use crate::storage::journal_index::ManifestSummary;

use super::Journal;
use super::meta_index::{CalibrationSlot, MsgSlot};

impl Journal {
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

    /// O(turn delegations) query for all active-branch `delegation:*` records owned by
    /// `(delegator_cid, delegator_turn_id)`, sorted deterministically by `(createdAt, delegationRef)`.
    /// Zero full `working_set` scans and zero historical delegation cloning!
    pub(crate) fn load_turn_delegations(&self, cid: &str, turn_id: &str) -> Vec<Value> {
        let Some(keys) = self
            .secondary
            .active_delegations_by_turn
            .get(&(cid.to_owned(), turn_id.to_owned()))
        else {
            return Vec::new();
        };
        let mut out: Vec<Value> = keys
            .iter()
            .filter_map(|k| self.working_set.get(k).filter(|v| v.is_object()).cloned())
            .collect();
        out.sort_by(|a, b| {
            let ka = (
                a["createdAt"].as_str().unwrap_or_default(),
                a["delegationRef"].as_str().unwrap_or_default(),
            );
            let kb = (
                b["createdAt"].as_str().unwrap_or_default(),
                b["delegationRef"].as_str().unwrap_or_default(),
            );
            ka.cmp(&kb)
        });
        out
    }

    /// O(turn delegations) query for settled delegations owned by `(cid, turn_id)` not yet
    /// delivered via `delegation_settled` or observed via `conversation_observe`.
    pub(crate) fn load_unseen_settled_delegations_for_turn(
        &self,
        cid: &str,
        turn_id: &str,
    ) -> Vec<Value> {
        self.load_turn_delegations(cid, turn_id)
            .into_iter()
            .filter(|d| {
                let st = d["status"].as_str().unwrap_or_default();
                !is_delegation_unsettled(st)
                    && d["deliveredToDelegator"].as_bool() != Some(true)
                    && d["observedByDelegator"].as_bool() != Some(true)
            })
            .collect()
    }

    /// O(turn delegations) query for unsettled outbound `delegationRef`s owned by `(cid, turn_id)`.
    pub(crate) fn collect_outbound_unsettled_delegation_refs(
        &self,
        cid: &str,
        turn_id: &str,
    ) -> Vec<String> {
        let Some(keys) = self
            .secondary
            .active_delegations_by_turn
            .get(&(cid.to_owned(), turn_id.to_owned()))
        else {
            return Vec::new();
        };
        let mut out: Vec<(&str, &str, String)> = keys
            .iter()
            .filter_map(|k| self.working_set.get(k).filter(|v| v.is_object()))
            .filter(|d| is_delegation_unsettled(d["status"].as_str().unwrap_or_default()))
            .filter_map(|d| {
                let dref = d["delegationRef"].as_str()?;
                Some((
                    d["createdAt"].as_str().unwrap_or_default(),
                    dref,
                    dref.to_owned(),
                ))
            })
            .collect();
        out.sort_by(|a, b| (a.0, a.1).cmp(&(b.0, b.1)));
        out.into_iter().map(|(_, _, r)| r).collect()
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
    /// so both timeline-node requests and non-timeline accounting requests stay branch-isolated.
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

    /// Pure Layer 2 physical index getter returning the latest confirmed `purpose == "turn"`
    /// attempt calibration sample on the active branch for `cid` (O(1), zero business policy).
    pub(crate) fn latest_confirmed_turn_attempt_sample(&self, cid: &str) -> Option<&CalibrationSlot> {
        let branch_id = self
            .working_set
            .get(CURRENT_KEY)
            .and_then(|c| c["branchId"].as_str())
            .unwrap_or("");
        self.secondary
            .calibration_slots
            .get(&(branch_id.to_owned(), cid.to_owned()))
    }

    /// Pure Layer 2 physical index getter returning the effective commit `seq` of the live
    /// `conv:<cid>:compaction` record on the current active branch (`0` if none).
    pub(crate) fn active_compaction_commit_seq(&self, cid: &str) -> u64 {
        self.secondary
            .active_compaction_commit_seq
            .get(cid)
            .copied()
            .unwrap_or(0)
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

        for (&key, &val) in &overlay {
            if !val.is_object() {
                continue;
            }
            if !check_point_ready_non_msg_entry(key, val, &mut conv_ids) {
                return false;
            }
        }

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
    /// branch (`continuation` matches first, then `evidence.artifactRef`).
    pub(crate) fn find_matching_artifact_producers(&self, artifact_ref: &str) -> Vec<(&CallMeta, String)> {
        let is_p1 = artifact_ref.starts_with("p1.");
        let mut cont_matches: Vec<(&CallMeta, String)> = Vec::new();
        let mut ev_matches: Vec<(&CallMeta, String)> = Vec::new();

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
    } else if key.starts_with(SUBTREE_REPARENT_PREFIX) {
        if val["status"].as_str() == Some("reparenting") {
            return false;
        }
    } else if parse_pending_directive_key(key).is_some()
        && val["status"].as_str() == Some("queued")
    {
        return false;
    }
    true
}
