//! Timeline commits, safe-point pagination, CAS/idempotent rewind, and `Session::rebind`/`rewind`.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use serde_json::{Value, json};

use crate::errors::{Error, Result};
use crate::records::binding::{BINDING_KEY, binding_record};
use crate::records::conversation::{
    CONVERSATION_PREFIX, SESSION_META_KEY, SESSION_OVERRIDES_KEY, compaction_change,
    compaction_key, conversation_change, load_compaction_view, parse_compaction_key,
    parse_message_key, parse_turn_key,
};
use crate::records::task_board::parse_task_board_key;
use crate::records::timeline::{
    BRANCH_PREFIX, CURRENT_KEY, NODE_PREFIX, branch_record, chain, checked_timeline,
    current_record, freeze, new_branch, new_current, new_node, node_record, visible,
};
use crate::runtime::context::units::trim_compaction_view_to_messages;
use crate::session::session::Session;
use crate::storage::Journal;
use crate::surface::implementation::{
    check_active_branch_referential_integrity, compute_session_implementation_hash,
    extract_active_branch_seeds,
};
use crate::util::ids::new_ref;
use crate::util::time::now;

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
    let vis = visible(&idx, branch_id, None)?.ok_or_else(|| {
        Error::new("branch-not-found", 404).with_details(json!({"branchId": branch_id}))
    })?;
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
    F: FnOnce(&BTreeMap<String, Value>) -> Result<Option<Value>>,
{
    // 1. Check idempotent operationId replay BEFORE CAS!
    if let Some(op_id) = operation_id {
        if op_id.is_empty() {
            return Err(Error::new("invalid-request-id", 400));
        }
        if let Some(op_rec) = journal
            .get_record(&format!("rewind-op:{op_id}"))?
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

    let idx = checked_timeline(journal.working_set())?;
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
    let snap = journal.snapshot_checked(Some(&path_seqs), Some(target_node.seq))?;

    let next_seq = journal.seq() + 1;
    let new_branch_id = new_ref();
    let fork_node_id = new_ref();
    let cur_branch = idx
        .branches
        .get(&current.branch_id)
        .ok_or_else(|| Error::new("corrupt-session", 503))?;
    let frozen_old = freeze(cur_branch);
    let fork_node = new_node(&fork_node_id, Some(target_node), next_seq)?;
    let nb = new_branch(&new_branch_id, &fork_node_id, &target_node_id, next_seq)?;
    let new_cur = new_current(&new_branch_id, &fork_node_id);

    let mut changes: Vec<Value> = vec![
        json!({"id": format!("{BRANCH_PREFIX}{}", current.branch_id), "value": branch_record(&frozen_old)}),
        json!({"id": format!("{NODE_PREFIX}{fork_node_id}"), "value": node_record(&fork_node)}),
        json!({"id": format!("{BRANCH_PREFIX}{new_branch_id}"), "value": branch_record(&nb)}),
        json!({"id": CURRENT_KEY, "value": current_record(&new_cur)}),
    ];

    let live_ws = journal.working_set();
    let mut handled: HashSet<String> = HashSet::new();

    // Preserve live session-global fields (`metadata`, `updatedAt`, `limitOverrides`) while
    // restoring `foregroundConversationId` from `snap`, and ALWAYS write `session:meta` inside the
    // `forkNode` atomic batch so head `fork_session` after `rewind()` preserves post-rewind state.
    if let Some(snap_meta) = snap.get(SESSION_META_KEY).filter(|v| v.is_object()) {
        let mut restored_meta = snap_meta.clone();
        if let Some(live_meta) = live_ws
            .get(SESSION_META_KEY)
            .and_then(Value::as_object)
            && let Some(obj) = restored_meta.as_object_mut()
        {
            match live_meta.get("metadata").filter(|v| v.is_object()) {
                Some(m) => {
                    obj.insert("metadata".to_owned(), m.clone());
                }
                None => {
                    obj.remove("metadata");
                }
            }
            if let Some(u) = live_meta.get("updatedAt").and_then(Value::as_str) {
                obj.insert("updatedAt".to_owned(), json!(u));
            }
            match live_meta.get("limitOverrides").filter(|v| v.is_object()) {
                Some(lo) => {
                    obj.insert("limitOverrides".to_owned(), lo.clone());
                }
                None => {
                    obj.remove("limitOverrides");
                }
            }
            if obj.get("rootConversationId").and_then(Value::as_str).is_none_or(str::is_empty)
                && let Some(rcid) = live_meta
                    .get("rootConversationId")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
            {
                obj.insert("rootConversationId".to_owned(), json!(rcid));
            }
        }
        changes.push(json!({"id": SESSION_META_KEY, "value": restored_meta}));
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
                if live_ws.get(&ckey) != Some(&tv) || snap.get(&ckey) != Some(&tv) {
                    changes.push(compaction_change(&cid, tv));
                }
            } else if live_ws.get(&ckey).is_some_and(|v| !v.is_null()) {
                changes.push(json!({"id": ckey.clone(), "value": Value::Null}));
            }
            handled.insert(ckey);
        }
    }

    // R2-P0-1: Restore EVERY other branch-scoped record in snap (msg, turn, call, interaction, inbox, pending-directive).
    let live_seq_map = &journal.secondary().latest_live_seq;
    for (key, val) in &snap {
        if handled.contains(key) || !is_branch_scoped_key(key) {
            continue;
        }
        handled.insert(key.clone());
        if val.is_null() {
            if live_seq_map.contains_key(key) {
                changes.push(json!({"id": key, "value": Value::Null}));
            }
            continue;
        }
        // If live physical head already points to the untouched version on `path_seqs <= target_node.seq`,
        // skip emitting a redundant copy!
        let unchanged = live_seq_map
            .get(key)
            .is_some_and(|&live_seq| live_seq <= target_node.seq && path_seqs.contains(&live_seq));
        if !unchanged {
            changes.push(json!({"id": key, "value": val}));
        }
    }

    // R2-P0-1: Tombstone EVERY branch-scoped record currently live in journal absent from snap.
    for key in live_seq_map.keys() {
        if handled.contains(key) || !is_branch_scoped_key(key) {
            continue;
        }
        if !snap.get(key).is_some_and(|v| !v.is_null()) {
            handled.insert(key.clone());
            changes.push(json!({"id": key, "value": Value::Null}));
        }
    }

    // Reconcile session implementation binding atomically with post-rewind active branch (and validate target branch BEFORE committing)!
    if let Some(reconcile) = reconcile_binding
        && let Some(b_change) = reconcile(&snap)?
    {
        changes.push(b_change);
    }

    if let Some(op_id) = operation_id {
        changes.push(json!({
            "id": format!("rewind-op:{op_id}"),
            "value": {
                "operationId": op_id,
                "pointId": point_id,
                "branchId": new_branch_id,
                "head": fork_node_id,
                "createdAt": now(),
            }
        }));
    }

    journal.request_forced_publication();
    journal.append(&changes)?;
    Ok(json!({
        "branchId": new_branch_id,
        "head": fork_node_id,
        "pointId": point_id,
    }))
}

impl Session {
    pub fn safe_points(&self, branch_id: Option<&str>) -> Result<Vec<Value>> {
        let page = self.list_safe_points(branch_id, None, 0)?;
        Ok(page["items"].as_array().cloned().unwrap_or_default())
    }

    pub fn list_safe_points(
        &self,
        branch_id: Option<&str>,
        limit: Option<usize>,
        cursor: usize,
    ) -> Result<Value> {
        self.with_state(|st| list_safe_points(st.journal.working_set(), branch_id, limit, cursor))
    }


    pub async fn rebind(
        &self,
        expected_commit_seq: Option<u64>,
        expected_hash: Option<&str>,
    ) -> Result<Value> {
        self.with_state(|st| {
            if self.is_busy_locked(st) {
                return Err(Error::new("session-busy", 409));
            }
            if let Some(exp_seq) = expected_commit_seq
                && st.journal.seq() != exp_seq
            {
                return Err(Error::new("stale-branch", 409).with_details(json!({
                    "expectedCommitSeq": exp_seq,
                    "actual": st.journal.seq(),
                })));
            }
            let snap = self.surface_snapshot();
            let records = st.journal.working_set();
            let integrity = check_active_branch_referential_integrity(
                records,
                &snap.profiles,
                &snap.providers,
            );
            if let Some(err) = integrity.first_error() {
                return Err(err);
            }
            let info = self.implementation_info_for_surface_locked(st, &snap);
            let avail = info["availableHash"].as_str().unwrap_or_default().to_owned();
            if let Some(eh) = expected_hash
                && avail != eh
            {
                return Err(Error::new("implementation-mismatch", 409).with_details(json!({
                    "expectedHash": eh,
                    "availableHash": avail,
                })));
            }
            // Binding is session-global (does NOT create a timeline node or advance branch head!).
            st.journal.append(&[json!({
                "id": BINDING_KEY,
                "value": binding_record(&avail, &now()),
            })])?;
            Ok(self.implementation_info_locked(st))
        })
    }

    pub async fn rewind(
        &self,
        point_id: &str,
        expected_head: Option<(&str, &str)>,
        operation_id: Option<&str>,
    ) -> Result<Value> {
        self.ensure_compatible()?;
        let res = self.with_state(|st| {
            if let Some(op_id) = operation_id
                && st
                    .journal
                    .get_record(&format!("rewind-op:{op_id}"))?
                    .is_some_and(|v| v.is_object())
            {
                return rewind_to_safe_point(
                    &mut st.journal,
                    point_id,
                    expected_head,
                    Some(op_id),
                    None::<fn(&BTreeMap<String, Value>) -> Result<Option<Value>>>,
                );
            }
            if self.is_busy_locked(st) {
                return Err(Error::new("rewind-busy", 409));
            }
            let live_records = st.journal.working_set();
            let cur_bound = live_records
                .get(BINDING_KEY)
                .and_then(|b| b["boundHash"].as_str())
                .map(str::to_owned);
            let live_root_pid = live_records
                .get(SESSION_META_KEY)
                .and_then(|m| m["rootProfileId"].as_str())
                .unwrap_or_default()
                .to_owned();
            let (live_seeds_vec, live_models_vec) =
                extract_active_branch_seeds(live_records, &live_root_pid);
            let live_seeds: HashSet<String> = live_seeds_vec.into_iter().collect();
            let surface = self.surface_snapshot();
            let mut live_models: HashSet<String> = live_models_vec.into_iter().collect();
            for pid in &live_seeds {
                if let Some(prof) = surface.profiles.get(pid) {
                    live_models.insert(prof.models.default.clone());
                }
            }
            let reconcile = |target_snap: &BTreeMap<String, Value>| -> Result<Option<Value>> {
                // 1. Validate active-branch referential integrity on target snapshot BEFORE appending!
                // v0.18.0: unified `409 implementation-incompatible` across missing profiles, models, and presets.
                let integrity = check_active_branch_referential_integrity(
                    target_snap,
                    &surface.profiles,
                    &surface.providers,
                );
                if let Some(err) = integrity.into_incompatible_error() {
                    return Err(err);
                }
                let target_root_pid = target_snap
                    .get(SESSION_META_KEY)
                    .filter(|v| v.is_object())
                    .and_then(|m| m["rootProfileId"].as_str())
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&live_root_pid);
                let (target_seeds, target_models) =
                    extract_active_branch_seeds(target_snap, target_root_pid);
                let new_hash = compute_session_implementation_hash(
                    target_root_pid,
                    &surface.profiles,
                    &surface.providers,
                    &surface.core_tools,
                    &target_seeds,
                    &target_models,
                );

                // 2. Stateless guard against rewinding into a frozen branch whose reintroduced
                // profiles/models drifted structurally (never gated by `surface.generation == 1`,
                // so unrelated soft `update_surface` calls cannot bypass offline drift detection).
                let reintroduces_entity = target_seeds.iter().any(|p| !live_seeds.contains(p))
                    || target_models.iter().any(|m| !live_models.contains(m));
                if reintroduces_entity
                    && let Some(target_bound) = target_snap
                        .get(BINDING_KEY)
                        .and_then(|b| b["boundHash"].as_str())
                    && target_bound != new_hash
                {
                    return Err(Error::new("implementation-incompatible", 409).with_details(json!({
                        "boundHash": target_bound,
                        "availableHash": new_hash,
                    })));
                }

                let target_bound = target_snap
                    .get(BINDING_KEY)
                    .and_then(|b| b["boundHash"].as_str());
                if cur_bound.as_deref() == Some(new_hash.as_str())
                    && target_bound == Some(new_hash.as_str())
                {
                    return Ok(None);
                }
                Ok(Some(json!({
                    "id": BINDING_KEY,
                    "value": binding_record(&new_hash, &now()),
                })))
            };
            rewind_to_safe_point(
                &mut st.journal,
                point_id,
                expected_head,
                operation_id,
                Some(reconcile),
            )
        })?;
        self.notify_state_change();
        Ok(res)
    }
}
