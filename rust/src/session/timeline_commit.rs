//! Quiescent safe-point gating, timeline commits, paginated listSafePoints, and CAS/idempotent rewind.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use serde_json::{Value, json};

use crate::core::context::units::trim_compaction_view_to_messages;
use crate::errors::{Error, Result};
use crate::records::conversation::{
    CONVERSATION_PREFIX, SESSION_META_KEY, SESSION_OVERRIDES_KEY, compaction_change,
    compaction_key, conversation_change, load_compaction_view, load_conversation_messages,
    load_pending_directives, parse_compaction_key, parse_message_key, parse_turn_key,
};
use crate::records::interaction::load_interactions;
use crate::records::task_board::parse_task_board_key;
use crate::records::timeline::{
    BRANCH_PREFIX, CURRENT_KEY, NODE_PREFIX, POINT_PREFIX, branch_record, chain, checked_timeline,
    current_record, freeze, new_branch, new_current, new_node, new_point, node_record,
    point_record, visible, with_head,
};
use crate::storage::Journal;
use crate::util::ids::new_ref;
use crate::util::time::now;

/// Return `true` ONLY when the entire session is quiescent with zero open work.
pub(crate) fn point_ready(records: &BTreeMap<String, Value>) -> bool {
    let mut conv_ids: Vec<String> = Vec::new();
    for (key, val) in records {
        if !val.is_object() {
            continue;
        }
        if key.starts_with(CONVERSATION_PREFIX) {
            if val["lifecycle"].as_str() == Some("active") {
                return false;
            }
            if let Some(cid) = val["conversationId"].as_str() {
                conv_ids.push(cid.to_owned());
            }
        } else if key.contains(":turn:") && parse_turn_key(key).is_some() {
            if val["status"].as_str() == Some("running") {
                return false;
            }
        } else if key.starts_with("call:") && val["status"].as_str() == Some("running") {
            return false;
        }
    }

    if !load_interactions(records, None, Some("pending")).is_empty() {
        return false;
    }
    if !load_pending_directives(records, None, true).is_empty() {
        return false;
    }

    for cid in conv_ids {
        let msgs = load_conversation_messages(records, &cid);
        let mut open_refs: HashSet<String> = HashSet::new();
        for m in msgs {
            match m["role"].as_str() {
                Some("assistant") => {
                    if let Some(tcs) = m["toolCalls"].as_array() {
                        for tc in tcs {
                            if let Some(r) = tc["callRef"].as_str().or_else(|| tc["id"].as_str()) {
                                open_refs.insert(r.to_owned());
                            }
                        }
                    }
                }
                Some("tool") => {
                    if let Some(r) = m["callRef"].as_str().or_else(|| m["callId"].as_str()) {
                        open_refs.remove(r);
                    }
                }
                _ => {}
            }
        }
        if !open_refs.is_empty() {
            return false;
        }
    }
    true
}

/// Append changes alongside timeline node, branch advance, current marker, and optional safePoint (P0-1).
pub(crate) fn commit_with_timeline(
    journal: &mut Journal,
    changes: &[Value],
    kind: &str,
    emit_safe_point: bool,
    initial_branch_id: Option<&str>,
) -> Result<u64> {
    let mut candidate = journal.records().clone();
    for ch in changes {
        if let Some(id) = ch["id"].as_str() {
            candidate.insert(id.to_owned(), ch["value"].clone());
        }
    }

    let idx = checked_timeline(journal.records())?;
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

    if emit_safe_point && point_ready(&candidate) {
        let point_id = new_ref();
        let pt = new_point(&point_id, &node_id, kind)?;
        extra.push(json!({"id": format!("{POINT_PREFIX}{point_id}"), "value": point_record(&pt)}));
    }

    let mut all = changes.to_vec();
    all.extend(extra);
    journal.append(&all)
}

pub(crate) fn list_safe_points(
    records: &BTreeMap<String, Value>,
    branch_id: Option<&str>,
    limit: Option<usize>,
    cursor: usize,
) -> Result<Value> {
    if limit == Some(0) {
        return Err(Error::new("invalid-cursor", 400));
    }
    let idx = checked_timeline(records)?;
    let vis = visible(&idx, branch_id, None)?.ok_or_else(|| Error::new("invalid-branch-id", 404))?;
    let node_set: HashSet<&str> = vis.nodes.iter().map(String::as_str).collect();

    let mut items: Vec<(u64, String, Value)> = Vec::new();
    for pt in idx.points.values() {
        if !node_set.contains(pt.node_id.as_str()) {
            continue;
        }
        let Some(node) = idx.nodes.get(&pt.node_id) else {
            continue;
        };
        items.push((
            node.seq,
            pt.point_id.clone(),
            json!({
                "pointId": pt.point_id,
                "nodeId": pt.node_id,
                "kind": pt.kind,
                "seq": node.seq,
                "depth": node.depth,
            }),
        ));
    }
    items.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
    let all_items: Vec<Value> = items.into_iter().map(|(_, _, v)| v).collect();

    let tail = if cursor < all_items.len() {
        &all_items[cursor..]
    } else {
        &[]
    };
    let (sliced, next_cursor) = match limit {
        Some(lim) if tail.len() > lim => (tail[..lim].to_vec(), Some(cursor + lim)),
        Some(lim) => (tail[..tail.len().min(lim)].to_vec(), None),
        None => (tail.to_vec(), None),
    };

    Ok(json!({
        "items": sliced,
        "branch": vis.branch_id,
        "head": vis.head,
        "untilCommit": vis.until_seq.unwrap_or(0),
        "nextCursor": next_cursor,
    }))
}

fn is_branch_scoped_key(key: &str) -> bool {
    key == SESSION_META_KEY
        || key == SESSION_OVERRIDES_KEY
        || key.starts_with(CONVERSATION_PREFIX)
        || key.starts_with("call:")
        || key.starts_with("interaction:")
        || parse_message_key(key).is_some()
        || parse_turn_key(key).is_some()
        || parse_compaction_key(key).is_some()
        || parse_task_board_key(key).is_some()
        || key.contains(":inbox:")
        || key.contains(":pending-directive:")
}

pub(crate) fn rewind_to_safe_point<F>(
    journal: &mut Journal,
    point_id: &str,
    expected_head: Option<(&str, &str)>,
    operation_id: Option<&str>,
    reconcile_binding: Option<F>,
) -> Result<Value>
where
    F: FnOnce(&str, &[String]) -> Option<Value>,
{
    // 1. Check idempotent operationId replay BEFORE CAS!
    if let Some(op_id) = operation_id {
        if op_id.is_empty() {
            return Err(Error::new("invalid-request-id", 400));
        }
        if let Some(op_rec) = journal
            .records()
            .get(&format!("rewind-op:{op_id}"))
            .filter(|v| v.is_object())
        {
            if op_rec["pointId"].as_str() != Some(point_id) {
                return Err(Error::new("request-id-conflict", 409)
                    .with_details(json!({"operationId": op_id})));
            }
            return Ok(json!({
                "branchId": op_rec["branchId"],
                "head": op_rec["head"],
                "pointId": point_id,
                "replayed": true,
            }));
        }
    }

    let idx = checked_timeline(journal.records())?;
    let current = idx.current.as_ref().ok_or_else(|| {
        Error::new("rewind-point-not-found", 404).with_details(json!({"pointId": point_id}))
    })?;

    // 2. Enforce expectedHead CAS (409 stale-branch)
    if let Some((exp_branch, exp_head)) = expected_head
        && (exp_branch != current.branch_id || exp_head != current.head)
    {
        return Err(Error::new("stale-branch", 409).with_details(json!({
            "current": {"branchId": current.branch_id, "head": current.head}
        })));
    }

    let pt = idx.points.get(point_id).ok_or_else(|| {
        Error::new("rewind-point-not-found", 404).with_details(json!({"pointId": point_id}))
    })?;
    let target_node_id = pt.node_id.clone();
    let target_node = idx.nodes.get(&target_node_id).ok_or_else(|| {
        Error::new("rewind-point-not-found", 404).with_details(json!({"pointId": point_id}))
    })?;

    // 3. Reconstruct exact visible snapshot at target_node_id!
    let path_nodes = chain(&idx, &target_node_id)?;
    let path_seqs: BTreeSet<u64> = path_nodes
        .iter()
        .filter_map(|nid| idx.nodes.get(nid).map(|n| n.seq))
        .collect();
    let snap = journal.snapshot(Some(&path_seqs), Some(target_node.seq));

    let next_seq = journal.seq() + 1;
    let new_branch_id = new_ref();
    let cur_branch = idx
        .branches
        .get(&current.branch_id)
        .ok_or_else(|| Error::new("corrupt-session", 503))?;
    let frozen_old = freeze(cur_branch);
    let nb = new_branch(&new_branch_id, &target_node_id, &target_node_id, next_seq)?;
    let new_cur = new_current(&new_branch_id, &target_node_id);

    let mut changes: Vec<Value> = vec![
        json!({"id": format!("{BRANCH_PREFIX}{}", current.branch_id), "value": branch_record(&frozen_old)}),
        json!({"id": format!("{BRANCH_PREFIX}{new_branch_id}"), "value": branch_record(&nb)}),
        json!({"id": CURRENT_KEY, "value": current_record(&new_cur)}),
    ];

    let live_records = journal.records();
    let mut handled: HashSet<String> = HashSet::new();

    // R2-P0-1: Restore session:meta (foregroundConversationId) while preserving session-global limitOverrides.
    if let Some(snap_meta) = snap.get(SESSION_META_KEY).filter(|v| v.is_object()) {
        let mut restored_meta = snap_meta.clone();
        if let Some(live_overrides) = live_records
            .get(SESSION_META_KEY)
            .and_then(|m| m.get("limitOverrides"))
            .filter(|v| v.is_object())
        {
            restored_meta["limitOverrides"] = live_overrides.clone();
        }
        if live_records.get(SESSION_META_KEY) != Some(&restored_meta) {
            changes.push(json!({"id": SESSION_META_KEY, "value": restored_meta}));
        }
        handled.insert(SESSION_META_KEY.to_owned());
    }

    // Restore conversation states and inherit/trim CompactionView cleanly to the rewound point!
    for (key, val) in &snap {
        if key.starts_with(CONVERSATION_PREFIX) && val.is_object() {
            let cid = val["conversationId"].as_str().unwrap_or_default().to_owned();
            let mut upd = val.clone();
            upd["activeBranchId"] = json!(new_branch_id);
            let msg_count = upd["messageCount"].as_u64().unwrap_or(0);
            changes.push(conversation_change(upd));
            handled.insert(key.clone());

            let ckey = compaction_key(&cid);
            let snap_comp = load_compaction_view(&snap, &cid);
            let max_idx: i64 = (msg_count as i64) - 1;
            let trimmed = trim_compaction_view_to_messages(snap_comp.as_ref(), max_idx);
            if let Some(tv) = trimmed {
                if live_records.get(&ckey) != Some(&tv) {
                    changes.push(compaction_change(&cid, tv));
                }
            } else if live_records.get(&ckey).is_some_and(|v| !v.is_null()) {
                changes.push(json!({"id": ckey.clone(), "value": Value::Null}));
            }
            handled.insert(ckey);
        }
    }

    // R2-P0-1: Restore EVERY other branch-scoped record in snap (msg, turn, call, interaction, inbox, pending-directive).
    for (key, val) in &snap {
        if handled.contains(key) || !is_branch_scoped_key(key) {
            continue;
        }
        handled.insert(key.clone());
        if live_records.get(key) != Some(val) {
            changes.push(json!({"id": key, "value": val}));
        }
    }

    // R2-P0-1: Tombstone EVERY branch-scoped record in live journal absent from snap.
    for (key, val) in live_records {
        if handled.contains(key) || !is_branch_scoped_key(key) {
            continue;
        }
        if !snap.contains_key(key) && !val.is_null() {
            handled.insert(key.clone());
            changes.push(json!({"id": key, "value": Value::Null}));
        }
    }

    // R3-P1-1: Reconcile session implementation binding atomically with post-rewind live profile set!
    if let Some(reconcile) = reconcile_binding {
        let root_pid = snap
            .get(SESSION_META_KEY)
            .filter(|v| v.is_object())
            .or_else(|| live_records.get(SESSION_META_KEY))
            .and_then(|m| m["rootProfileId"].as_str())
            .unwrap_or_default();
        let mut post_profiles: Vec<String> = snap
            .iter()
            .filter(|(k, v)| k.starts_with(CONVERSATION_PREFIX) && v.is_object())
            .filter_map(|(_, v)| v["profileKey"].as_str().map(str::to_owned))
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        post_profiles.sort();
        if let Some(b_change) = reconcile(root_pid, &post_profiles) {
            changes.push(b_change);
        }
    }

    if let Some(op_id) = operation_id {
        changes.push(json!({
            "id": format!("rewind-op:{op_id}"),
            "value": {
                "operationId": op_id,
                "pointId": point_id,
                "branchId": new_branch_id,
                "head": target_node_id,
                "createdAt": now(),
            }
        }));
    }

    journal.request_forced_publication();
    journal.append(&changes)?;
    Ok(json!({
        "branchId": new_branch_id,
        "head": target_node_id,
        "pointId": point_id,
    }))
}
