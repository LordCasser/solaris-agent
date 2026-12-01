//! Storage-layer session fork: quiescent/point cut resolution, single-branch JSONL rewriting,
//! referenced artifact hardlinking/copying, and atomic journal materialization (Layer 2).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use crate::errors::{Error, Result};
use crate::records::binding::BINDING_KEY;
use crate::records::conversation::{
    CONVERSATION_PREFIX, SESSION_META_KEY, parse_compaction_key, parse_turn_key,
    session_meta_change,
};
use crate::records::task_board::parse_task_board_key;
use crate::records::timeline::{
    BRANCH_PREFIX, CURRENT_KEY, NODE_PREFIX, POINT_PREFIX, chain, checked_timeline,
};
use crate::util::ids::new_ref;

use super::journal_index::read_exact_at_full;
use super::layout::SessionPaths;

const MAX_JOURNAL_RECORD_BYTES: usize = 1024 * 1024;

pub(crate) struct ForkCutInfo {
    pub nodes: Vec<String>,
    pub seqs: BTreeSet<u64>,
    pub upper_seq: u64,
    pub live_limit_overrides: Option<Value>,
    pub live_binding: Option<Value>,
    pub src_is_compatible: bool,
    pub src_active_seeds: HashSet<String>,
    pub src_active_models: HashSet<String>,
}

pub(crate) struct ForkPayload {
    pub serialized: String,
    pub required_artifact_files: HashSet<String>,
    pub referenced_digests: HashSet<String>,
}

pub(crate) fn is_quiescent_working_set(
    working_set: &BTreeMap<String, Value>,
    is_point_ready: bool,
) -> bool {
    if !is_point_ready {
        return false;
    }
    for (k, v) in working_set {
        if k.starts_with(CONVERSATION_PREFIX)
            && v.is_object()
            && matches!(v["lifecycle"].as_str(), Some("active" | "paused"))
        {
            return false;
        }
    }
    true
}

/// Read exact `[0..end_offset]` prefix bytes from a pinned `File` handle (used by `fork_session`
/// inside `spawn_blocking` so concurrent appends past `end_offset` are ignored).
pub(crate) fn read_file_prefix(file: &File, end_offset: u64) -> io::Result<Vec<u8>> {
    let len = usize::try_from(end_offset)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "prefix too large"))?;
    let mut buf = vec![0u8; len];
    let read = read_exact_at_full(file, &mut buf, 0)?;
    buf.truncate(read);
    Ok(buf)
}

/// Resolve the visible node ancestry and upper commit sequence for either a historical `point_id`
/// fork or a quiescent head fork purely from the bounded `working_set` and precomputed
/// `is_point_ready` (NEVER calling `journal.records()`).
#[allow(clippy::too_many_arguments)]
pub(crate) fn resolve_fork_cut(
    source_session_id: &str,
    point_id: Option<&str>,
    working_set: &BTreeMap<String, Value>,
    is_point_ready: bool,
    latest_seq: u64,
    live_busy: bool,
    src_is_compatible: bool,
    src_active_seeds: HashSet<String>,
    src_active_models: HashSet<String>,
) -> Result<ForkCutInfo> {
    let live_limit_overrides = working_set
        .get(SESSION_META_KEY)
        .and_then(|m| m.get("limitOverrides"))
        .filter(|v| v.is_object())
        .cloned();
    let live_binding = working_set
        .get(BINDING_KEY)
        .filter(|v| v.is_object())
        .cloned();

    let idx = checked_timeline(working_set)?;
    if let Some(raw_pid) = point_id {
        let pid = raw_pid.trim();
        let pt = idx.points.get(pid).ok_or_else(|| {
            Error::new("safe-point-not-found", 404).with_details(json!({"pointId": pid}))
        })?;
        let target_node = idx
            .nodes
            .get(&pt.node_id)
            .ok_or_else(|| Error::new("corrupt-session", 503))?;
        let nodes = chain(&idx, &pt.node_id)?;
        let seqs: BTreeSet<u64> = nodes
            .iter()
            .filter_map(|nid| idx.nodes.get(nid).map(|n| n.seq))
            .collect();
        Ok(ForkCutInfo {
            nodes,
            seqs,
            upper_seq: target_node.seq,
            live_limit_overrides: None,
            live_binding,
            src_is_compatible,
            src_active_seeds,
            src_active_models,
        })
    } else {
        // Unified quiescence check for both open & closed sessions when point_id is omitted.
        if live_busy || !is_quiescent_working_set(working_set, is_point_ready) {
            return Err(Error::new("session-busy", 409)
                .with_details(json!({"sessionId": source_session_id})));
        }
        let current = idx
            .current
            .as_ref()
            .ok_or_else(|| Error::new("corrupt-session", 503))?;
        let _target_node = idx
            .nodes
            .get(&current.head)
            .ok_or_else(|| Error::new("corrupt-session", 503))?;
        let nodes = chain(&idx, &current.head)?;
        let seqs: BTreeSet<u64> = nodes
            .iter()
            .filter_map(|nid| idx.nodes.get(nid).map(|n| n.seq))
            .collect();
        Ok(ForkCutInfo {
            nodes,
            seqs,
            upper_seq: latest_seq,
            live_limit_overrides,
            live_binding,
            src_is_compatible,
            src_active_seeds,
            src_active_models,
        })
    }
}

/// Rewrite the visible single-branch prefix of `raw_bytes` into a clean forked JSONL payload,
/// remapping commit sequences, branch IDs, session IDs, optional metadata, and binding reconciliation.
pub(crate) fn rewrite_fork_journal(
    raw_bytes: &[u8],
    cut: ForkCutInfo,
    new_sid: &str,
    point_id: Option<&str>,
    metadata: Option<&Value>,
    compute_point_binding: impl FnOnce(&str, &BTreeMap<String, Value>) -> Value,
) -> Result<ForkPayload> {
    let (path_nodes, path_node_seqs, upper_seq) = (cut.nodes, cut.seqs, cut.upper_seq);

    if upper_seq == 0 || path_nodes.is_empty() || path_node_seqs.is_empty() {
        return Err(Error::new("corrupt-session", 503));
    }

    // Slice raw bytes at the last `\n` BEFORE UTF-8 decoding so any uncommitted torn tail
    // (even a split multi-byte UTF-8 character from an active peer writer) is safely ignored.
    let complete_end = raw_bytes
        .iter()
        .rposition(|&b| b == b'\n')
        .map_or(0, |idx| idx + 1);
    let raw_text = std::str::from_utf8(&raw_bytes[..complete_end])
        .map_err(|_| Error::new("corrupt-session", 503))?;
    let raw_lines: Vec<&str> = raw_text.split('\n').filter(|l| !l.is_empty()).collect();
    if (raw_lines.len() as u64) < upper_seq {
        return Err(Error::new("corrupt-session", 503));
    }

    let mut prefix_rows: Vec<(u64, Vec<Value>)> = Vec::with_capacity(upper_seq as usize);
    for (idx_0, line) in raw_lines.into_iter().take(upper_seq as usize).enumerate() {
        let parsed: Value =
            serde_json::from_str(line).map_err(|_| Error::new("corrupt-session", 503))?;
        let expected_seq = idx_0 as u64 + 1;
        if parsed["seq"].as_u64() != Some(expected_seq) {
            return Err(Error::new("corrupt-session", 503));
        }
        let changes = parsed["changes"]
            .as_array()
            .ok_or_else(|| Error::new("corrupt-session", 503))?
            .clone();
        prefix_rows.push((expected_seq, changes));
    }

    // Collect visible turns, referenced responseRefs, and per-seq branch visibility across
    // `1..=upper_seq` so post-rewind / post-rebind / consecutive sideband/probe accounting rows
    // on the visible branch are preserved while dead-branch accounting rows are excluded.
    let visible_node_set: HashSet<&str> = path_nodes.iter().map(String::as_str).collect();
    let mut visible_turns: HashSet<String> = HashSet::new();
    let mut visible_response_refs: HashSet<String> = HashSet::new();
    let mut seq_branch_visible: HashMap<u64, bool> = HashMap::with_capacity(prefix_rows.len());
    let mut last_seen_node_visible = true;
    for (seq, changes) in &prefix_rows {
        for ch in changes {
            let Some(id) = ch["id"].as_str() else {
                continue;
            };
            let val = &ch["value"];
            if id == CURRENT_KEY
                && let Some(head) = val["head"].as_str()
            {
                last_seen_node_visible = visible_node_set.contains(head);
            }
            if let Some(suffix) = id.strip_prefix(NODE_PREFIX) {
                let nid = val["nodeId"].as_str().unwrap_or(suffix);
                last_seen_node_visible = visible_node_set.contains(nid);
            }
        }
        seq_branch_visible.insert(*seq, last_seen_node_visible);

        if !path_node_seqs.contains(seq) {
            continue;
        }
        for ch in changes {
            let Some(id) = ch["id"].as_str() else {
                continue;
            };
            let val = &ch["value"];
            if parse_turn_key(id).is_some()
                && let Some(tid) = val["turnId"].as_str()
            {
                visible_turns.insert(tid.to_owned());
            }
            if let Some(rref) = val["responseRef"].as_str() {
                visible_response_refs.insert(rref.to_owned());
            }
        }
    }

    let mut included_accounting_req_refs: HashSet<String> = HashSet::new();
    let mut filtered_rows: Vec<(u64, Vec<Value>)> = Vec::new();
    for (seq, changes) in prefix_rows {
        if path_node_seqs.contains(&seq) {
            filtered_rows.push((seq, changes));
            continue;
        }
        let is_accounting = !changes.is_empty()
            && changes.iter().all(|ch| {
                ch["id"]
                    .as_str()
                    .is_some_and(|id| id.starts_with("request:") || id.starts_with("attempt:"))
            });
        if !is_accounting {
            continue;
        }
        let mut batch_req_refs: Vec<String> = Vec::new();
        let mut belongs_to_visible = true;
        for ch in &changes {
            let id = ch["id"].as_str().unwrap_or_default();
            let Some(req_ref) = id.strip_prefix("request:") else {
                continue;
            };
            let val = &ch["value"];
            let ok = if visible_response_refs.contains(req_ref) {
                true
            } else if let Some(tid) = val["turnId"]
                .as_str()
                .or_else(|| val["owner"]["turnId"].as_str())
            {
                visible_turns.contains(tid)
            } else {
                let snap_seq = val["owner"]["snapshotSeq"].as_u64();
                snap_seq.map_or_else(
                    || seq_branch_visible.get(&seq).copied().unwrap_or(false),
                    |s| s <= upper_seq && seq_branch_visible.get(&s).copied().unwrap_or(false),
                )
            };
            if ok {
                batch_req_refs.push(req_ref.to_owned());
            } else {
                belongs_to_visible = false;
            }
        }
        if belongs_to_visible {
            for ch in &changes {
                let id = ch["id"].as_str().unwrap_or_default();
                let Some(rest) = id.strip_prefix("attempt:") else {
                    continue;
                };
                let req_ref = rest.rsplit_once(':').map_or(rest, |(r, _)| r);
                let val = &ch["value"];
                let ok = if visible_response_refs.contains(req_ref)
                    || included_accounting_req_refs.contains(req_ref)
                    || batch_req_refs.iter().any(|r| r == req_ref)
                {
                    true
                } else if let Some(tid) = val["turnId"]
                    .as_str()
                    .or_else(|| val["owner"]["turnId"].as_str())
                {
                    visible_turns.contains(tid)
                } else {
                    false
                };
                if !ok {
                    belongs_to_visible = false;
                    break;
                }
            }
        }
        if belongs_to_visible {
            included_accounting_req_refs.extend(batch_req_refs);
            filtered_rows.push((seq, changes));
        }
    }

    if filtered_rows.is_empty() {
        return Err(Error::new("corrupt-session", 503));
    }

    let old_seqs: Vec<u64> = filtered_rows.iter().map(|(s, _)| *s).collect();
    let seq_map: HashMap<u64, u64> = old_seqs
        .iter()
        .enumerate()
        .map(|(i, &s)| (s, i as u64 + 1))
        .collect();
    let remap_seq = |s: u64| -> u64 {
        if s == 0 {
            return 0;
        }
        if let Some(&hit) = seq_map.get(&s) {
            return hit;
        }
        let mut mapped = 1u64;
        for (i, &old_s) in old_seqs.iter().enumerate() {
            if old_s <= s {
                mapped = i as u64 + 1;
            } else {
                break;
            }
        }
        mapped
    };

    let fork_branch_id = new_ref();
    let root_conv_key = format!("{CONVERSATION_PREFIX}main");

    let mut node_depth = 0u64;
    let mut prev_node_id: Option<String> = None;
    let mut root_node_id: Option<String> = None;
    let mut root_node_seq = 1u64;
    let mut last_node_batch_idx: Option<usize> = None;

    let mut rewritten_batches: Vec<(u64, Vec<Value>)> = Vec::with_capacity(filtered_rows.len());
    for (i, (_old_seq, changes)) in filtered_rows.into_iter().enumerate() {
        let new_seq = i as u64 + 1;
        let mut batch_node_id: Option<String> = None;
        let mut out_changes: Vec<Value> = Vec::new();
        for ch in changes {
            let Some(id) = ch["id"].as_str().map(str::to_owned) else {
                continue;
            };
            let mut val = ch["value"].clone();
            if val.is_null()
                || id.starts_with(BRANCH_PREFIX)
                || id == CURRENT_KEY
                || id.starts_with("rewind:")
                || id.starts_with("rewind-op:")
            {
                continue;
            }
            if id.starts_with(POINT_PREFIX) {
                if let Some(nid) = val["nodeId"].as_str()
                    && !visible_node_set.contains(nid)
                {
                    continue;
                }
                out_changes.push(json!({"id": id, "value": val}));
                continue;
            }
            if let Some(suffix) = id.strip_prefix(NODE_PREFIX) {
                let nid = val["nodeId"].as_str().unwrap_or(suffix).to_owned();
                node_depth += 1;
                val["seq"] = json!(new_seq);
                val["depth"] = json!(node_depth);
                val["parent"] = match &prev_node_id {
                    Some(p) => json!(p),
                    None => Value::Null,
                };
                if root_node_id.is_none() {
                    root_node_id = Some(nid.clone());
                    root_node_seq = new_seq;
                }
                prev_node_id = Some(nid.clone());
                batch_node_id = Some(nid);
                last_node_batch_idx = Some(i);
                out_changes.push(json!({"id": id, "value": val}));
                continue;
            }
            if id.starts_with("request:") && val.is_object() {
                if let Some(owner) = val.get_mut("owner").and_then(Value::as_object_mut) {
                    if let Some(ss) = owner.get("snapshotSeq").and_then(Value::as_u64) {
                        owner.insert("snapshotSeq".to_owned(), json!(remap_seq(ss)));
                    }
                    if owner.contains_key("branchId") {
                        owner.insert("branchId".to_owned(), json!(fork_branch_id));
                    }
                }
                out_changes.push(json!({"id": id, "value": val}));
                continue;
            }
            if id == SESSION_META_KEY && val.is_object() {
                val["sessionId"] = json!(new_sid);
                if let Some(m) = metadata {
                    val["metadata"] = m.clone();
                }
                out_changes.push(json!({"id": id, "value": val}));
                continue;
            }
            if id.starts_with(CONVERSATION_PREFIX) && val.is_object() {
                val["activeBranchId"] = json!(fork_branch_id);
                if id == root_conv_key
                    && let Some(m) = metadata
                {
                    val["metadata"] = m.clone();
                }
                out_changes.push(json!({"id": id, "value": val}));
                continue;
            }
            if id.starts_with("interaction:") && val.is_object() {
                if val.get("sessionId").is_some() {
                    val["sessionId"] = json!(new_sid);
                }
                out_changes.push(json!({"id": id, "value": val}));
                continue;
            }
            if parse_compaction_key(&id).is_some() && val.is_object() {
                if let Some(cs) = val.get("coveredThroughSeq").and_then(Value::as_u64) {
                    val["coveredThroughSeq"] = json!(remap_seq(cs));
                }
                if let Some(ss) = val.get("snapshotSeq").and_then(Value::as_u64) {
                    val["snapshotSeq"] = json!(remap_seq(ss));
                }
                if val.get("branchId").is_some() {
                    val["branchId"] = json!(fork_branch_id);
                }
                out_changes.push(json!({"id": id, "value": val}));
                continue;
            }
            if parse_task_board_key(&id).is_some() && val.is_object() {
                if let Some(ls) = val.get("lastUpdatedCommitSeq").and_then(Value::as_u64) {
                    val["lastUpdatedCommitSeq"] = json!(remap_seq(ls));
                }
                out_changes.push(json!({"id": id, "value": val}));
                continue;
            }
            if parse_turn_key(&id).is_some() && val.is_object() {
                if val.get("branchId").is_some() {
                    val["branchId"] = json!(fork_branch_id);
                }
                out_changes.push(json!({"id": id, "value": val}));
                continue;
            }
            if id.starts_with("directive:") && val.is_object() {
                if let Some(cs) = val.get("commitSeq").and_then(Value::as_u64) {
                    val["commitSeq"] = json!(remap_seq(cs));
                }
                out_changes.push(json!({"id": id, "value": val}));
                continue;
            }
            if id.contains(":event-req:") && val.is_object() {
                if let Some(cs) = val.pointer("/receipt/commitSeq").and_then(Value::as_u64) {
                    val["receipt"]["commitSeq"] = json!(remap_seq(cs));
                }
                out_changes.push(json!({"id": id, "value": val}));
                continue;
            }
            out_changes.push(json!({"id": id, "value": val}));
        }
        if let (Some(r_nid), Some(b_nid)) = (&root_node_id, &batch_node_id) {
            out_changes.push(json!({
                "id": format!("{BRANCH_PREFIX}{fork_branch_id}"),
                "value": {
                    "branchId": fork_branch_id,
                    "head": b_nid,
                    "baseHead": r_nid,
                    "createdSeq": root_node_seq,
                }
            }));
            out_changes.push(json!({
                "id": CURRENT_KEY,
                "value": {
                    "branchId": fork_branch_id,
                    "head": b_nid,
                }
            }));
        }
        rewritten_batches.push((new_seq, out_changes));
    }

    let Some(node_batch_idx) = last_node_batch_idx else {
        return Err(Error::new("corrupt-session", 503));
    };

    // Reconcile effective `session:meta` (`limitOverrides` across rewind) and `binding`
    // (across standalone `rebind()` or `rewind`) onto the LAST `timeline:node:*` batch
    // (NEVER contaminating trailing `request:*`/`attempt:*` accounting-only batches).
    let mut effective_meta: Option<Value> = None;
    let mut effective_convs: BTreeMap<String, Value> = BTreeMap::new();
    let mut effective_binding: Option<Value> = None;
    for (_, batch_changes) in &rewritten_batches {
        for ch in batch_changes {
            let Some(id) = ch["id"].as_str() else {
                continue;
            };
            if id == SESSION_META_KEY && ch["value"].is_object() {
                effective_meta = Some(ch["value"].clone());
            } else if id.starts_with(CONVERSATION_PREFIX) {
                if ch["value"].is_object() {
                    effective_convs.insert(id.to_owned(), ch["value"].clone());
                } else {
                    effective_convs.remove(id);
                }
            } else if id == BINDING_KEY && ch["value"].is_object() {
                effective_binding = Some(ch["value"].clone());
            }
        }
    }

    if let Some((_, node_batch_changes)) = rewritten_batches.get_mut(node_batch_idx) {
        if let Some(ref lim) = cut.live_limit_overrides
            && let Some(mut meta) = effective_meta
        {
            if meta.get("limitOverrides") != Some(lim) {
                meta["limitOverrides"] = lim.clone();
                node_batch_changes.retain(|c| c["id"].as_str() != Some(SESSION_META_KEY));
                node_batch_changes.push(session_meta_change(meta.clone()));
            }
            effective_meta = Some(meta);
        }

        let desired_binding = if point_id.is_none() {
            cut.live_binding
        } else if cut.src_is_compatible {
            let f_root_pid = effective_meta
                .as_ref()
                .and_then(|m| m["rootProfileId"].as_str())
                .unwrap_or_default();
            let mut f_seeds: HashSet<String> = effective_convs
                .values()
                .filter_map(|v| v["profileKey"].as_str())
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect();
            if !f_root_pid.is_empty() {
                f_seeds.insert(f_root_pid.to_owned());
            }
            let f_models: HashSet<String> = effective_convs
                .values()
                .filter_map(|v| v.pointer("/activeBinding/model").and_then(Value::as_str))
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect();
            let all_covered = f_seeds.iter().all(|p| cut.src_active_seeds.contains(p))
                && f_models.iter().all(|m| cut.src_active_models.contains(m));
            // Only overwrite historical `BINDING_KEY` when EVERY profile and model on the forked
            // point is already covered by the source session's compatible active branch; otherwise
            // keep the point's persisted `effective_binding` so offline structural drift on frozen
            // branches is never laundered into `compatible: true`.
            if all_covered {
                Some(compute_point_binding(f_root_pid, &effective_convs))
            } else {
                None
            }
        } else {
            None
        };

        if let Some(next_b) = desired_binding
            && effective_binding.as_ref() != Some(&next_b)
        {
            node_batch_changes.retain(|c| c["id"].as_str() != Some(BINDING_KEY));
            node_batch_changes.push(json!({"id": BINDING_KEY, "value": next_b}));
        }
    }

    let required_artifact_files = collect_required_artifact_files(&rewritten_batches);
    let mut serialized = String::new();
    for (seq, changes) in &rewritten_batches {
        if changes.is_empty() {
            return Err(Error::new("corrupt-session", 503));
        }
        let line = serde_json::to_string(&json!({
            "version": 1,
            "seq": seq,
            "changes": changes,
        }))
        .map_err(|_| Error::new("storage-failed", 503))?;
        if line.len() + 1 > MAX_JOURNAL_RECORD_BYTES {
            return Err(Error::new("record-too-large", 413));
        }
        serialized.push_str(&line);
        serialized.push('\n');
    }
    let referenced_digests = collect_referenced_hex_digests(&serialized);

    Ok(ForkPayload {
        serialized,
        required_artifact_files,
        referenced_digests,
    })
}

/// Atomically copy/link required artifacts & optional `skills.json`, invoke `on_artifacts_copied`
/// (allowing the caller to release any source lock immediately), and write + sync + rename the
/// destination journal file.
pub(crate) fn materialize_fork_files(
    sessions_root: &Path,
    source_paths: &SessionPaths,
    dest_paths: &SessionPaths,
    new_sid: &str,
    payload: &ForkPayload,
    on_artifacts_copied: impl FnOnce(),
) -> io::Result<()> {
    let dest_journal_dir = dest_paths
        .journal_path
        .parent()
        .unwrap_or(sessions_root);
    let tmp_jsonl = dest_journal_dir.join(format!(".fork-{new_sid}-{}.tmp", new_ref()));

    let res = (|| -> io::Result<()> {
        fs::create_dir_all(dest_journal_dir)?;
        copy_fork_artifacts(
            source_paths,
            dest_paths,
            &payload.required_artifact_files,
            &payload.referenced_digests,
        )?;
        if source_paths.skills_path.is_file() {
            let skill_bytes = fs::read(&source_paths.skills_path)?;
            let tmp_skills = dest_journal_dir.join(format!(".fork-skills-{}.tmp", new_ref()));
            let mut sf = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&tmp_skills)?;
            sf.write_all(&skill_bytes)?;
            sf.sync_all()?;
            drop(sf);
            if let Err(err) = fs::rename(&tmp_skills, &dest_paths.skills_path) {
                let _ = fs::remove_file(&tmp_skills);
                return Err(err);
            }
        }
        on_artifacts_copied();
        let mut f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_jsonl)?;
        f.write_all(payload.serialized.as_bytes())?;
        f.sync_all()?;
        drop(f);
        fs::rename(&tmp_jsonl, &dest_paths.journal_path)?;
        #[cfg(unix)]
        if let Ok(dir_f) = File::open(dest_journal_dir) {
            let _ = dir_f.sync_all();
        }
        Ok(())
    })();

    if res.is_err() {
        let _ = fs::remove_file(&tmp_jsonl);
    }
    res
}

fn is_hex64(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn collect_referenced_hex_digests(text: &str) -> HashSet<String> {
    let bytes = text.as_bytes();
    let mut out = HashSet::new();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i].is_ascii_hexdigit() {
            let start = i;
            let mut all_lower_hex = true;
            while i < bytes.len() && bytes[i].is_ascii_hexdigit() {
                if bytes[i].is_ascii_uppercase() {
                    all_lower_hex = false;
                }
                i += 1;
            }
            if all_lower_hex && i - start == 64 {
                if let Ok(s) = std::str::from_utf8(&bytes[start..i]) {
                    out.insert(s.to_owned());
                }
            }
        } else {
            i += 1;
        }
    }
    out
}

fn collect_image_part_artifacts(parts: Option<&Value>, required_files: &mut HashSet<String>) {
    let Some(arr) = parts.and_then(Value::as_array) else {
        return;
    };
    for part in arr {
        if part.get("type").and_then(Value::as_str) == Some("image")
            && let Some(aref) = part.get("artifactRef").and_then(Value::as_str)
            && is_hex64(aref)
        {
            required_files.insert(format!("{aref}.bin"));
        }
    }
}

/// Match ONLY an exact storage-owned 2-key JSON artifact descriptor `{"artifactRef": <64-hex>, "bytes": <u64>}`.
/// Never misclassifies opaque inline business objects (e.g. inline `prepared` or `metadata`).
fn collect_exact_json_descriptor(val: Option<&Value>, required_files: &mut HashSet<String>) {
    let Some(obj) = val.and_then(Value::as_object) else {
        return;
    };
    if obj.len() == 2
        && let Some(aref) = obj.get("artifactRef").and_then(Value::as_str)
        && is_hex64(aref)
        && obj.get("bytes").and_then(Value::as_u64).is_some()
    {
        required_files.insert(format!("{aref}.json"));
    }
}

fn collect_tool_call_argument_artifacts(
    tool_calls: Option<&Value>,
    required_files: &mut HashSet<String>,
) {
    let Some(arr) = tool_calls.and_then(Value::as_array) else {
        return;
    };
    for tc in arr {
        collect_exact_json_descriptor(tc.get("arguments"), required_files);
    }
}

/// Extract every authoritative storage-owned artifact filename referenced by forked batches.
/// Inspects ONLY storage-owned schema slots keyed by `ch.id`, never opaque business payloads
/// (`metadata`, inline `evidence.value`, inline `prepared`, `turn.output`, `post-event`, or text).
fn collect_required_artifact_files(rewritten_batches: &[(u64, Vec<Value>)]) -> HashSet<String> {
    let mut latest_call_status: HashMap<&str, &str> = HashMap::new();
    for (_, changes) in rewritten_batches {
        for ch in changes {
            if let Some(id) = ch["id"].as_str()
                && id.starts_with("call:")
                && let Some(status) = ch["value"].get("status").and_then(Value::as_str)
            {
                latest_call_status.insert(id, status);
            }
        }
    }

    let mut required = HashSet::new();
    for (_, changes) in rewritten_batches {
        for ch in changes {
            let Some(id) = ch["id"].as_str() else {
                continue;
            };
            let val = &ch["value"];
            if !val.is_object() {
                continue;
            }
            if id.starts_with("request:") {
                collect_exact_json_descriptor(val.get("resultBody"), &mut required);
                if let Some(msgs) = val.get("messages").and_then(Value::as_array) {
                    for msg in msgs {
                        collect_image_part_artifacts(msg.get("parts"), &mut required);
                        collect_tool_call_argument_artifacts(msg.get("toolCalls"), &mut required);
                    }
                }
            } else if id.starts_with("attempt:") {
                collect_tool_call_argument_artifacts(val.get("toolCalls"), &mut required);
            } else if id.starts_with("call:") {
                collect_exact_json_descriptor(val.get("evidence"), &mut required);
                collect_exact_json_descriptor(val.get("rawArguments"), &mut required);
                let is_terminal = matches!(
                    latest_call_status.get(id).copied(),
                    Some("succeeded" | "failed" | "not-executed" | "backgrounded")
                );
                if !is_terminal
                    && let Some(prep_obj) = val.get("prepared").and_then(Value::as_object)
                    && prep_obj.len() == 2
                    && let Some(aref) = prep_obj.get("artifactRef").and_then(Value::as_str)
                    && is_hex64(aref)
                    && prep_obj
                        .get("bytes")
                        .and_then(Value::as_u64)
                        .is_some_and(|b| b > 65_536)
                {
                    required.insert(format!("{aref}.json"));
                }
                if let Some(s) = val.get("argumentsRef").and_then(Value::as_str)
                    && is_hex64(s)
                {
                    required.insert(format!("{s}.json"));
                } else {
                    collect_exact_json_descriptor(val.get("argumentsRef"), &mut required);
                }
                if !is_terminal {
                    if let Some(s) = val.get("preparedRef").and_then(Value::as_str)
                        && is_hex64(s)
                    {
                        required.insert(format!("{s}.json"));
                    } else {
                        collect_exact_json_descriptor(val.get("preparedRef"), &mut required);
                    }
                }
                if let Some(digest) = val
                    .get("continuation")
                    .and_then(|c| c.get("digest"))
                    .and_then(Value::as_str)
                {
                    let raw = digest.strip_prefix("sha256:").unwrap_or(digest);
                    if is_hex64(raw) {
                        required.insert(format!("{raw}.json"));
                    }
                }
                collect_image_part_artifacts(val.get("receiptParts"), &mut required);
            } else if (id.starts_with("conv:") && id.contains(":msg:"))
                || id.starts_with("message:")
            {
                collect_image_part_artifacts(val.get("parts"), &mut required);
                collect_tool_call_argument_artifacts(val.get("toolCalls"), &mut required);
            } else if id.starts_with("directive:") || id.contains(":pending-directive:") {
                collect_image_part_artifacts(val.get("parts"), &mut required);
                collect_image_part_artifacts(val.get("messageParts"), &mut required);
                if let Some(behaviors) = val.get("behaviors").and_then(Value::as_array) {
                    for b in behaviors {
                        collect_image_part_artifacts(b.get("parts"), &mut required);
                    }
                }
            }
        }
    }
    required
}

fn link_or_atomic_copy(src_path: &Path, dst_dir: &Path, fname: &str) -> io::Result<()> {
    let dst_path = dst_dir.join(fname);
    if dst_path.exists() {
        return Ok(());
    }
    if fs::hard_link(src_path, &dst_path).is_err() {
        let data = fs::read(src_path)?;
        let tmp_path = dst_dir.join(format!(".fork-art-{}-{}", new_ref(), fname));
        let mut f = File::create(&tmp_path)?;
        f.write_all(&data)?;
        f.sync_all()?;
        drop(f);
        if let Err(err) = fs::rename(&tmp_path, &dst_path) {
            let _ = fs::remove_file(&tmp_path);
            return Err(err);
        }
    }
    Ok(())
}

/// Copy all required artifacts (failing strictly if any vanishes concurrently) plus any other
/// existing artifact files referenced by 64-hex digest in the forked payload.
fn copy_fork_artifacts(
    src_paths: &SessionPaths,
    dst_paths: &SessionPaths,
    required_files: &HashSet<String>,
    referenced_digests: &HashSet<String>,
) -> io::Result<()> {
    let mut created_dirs: HashSet<PathBuf> = HashSet::new();
    let mut ensure_dir = |dir: &Path| -> io::Result<()> {
        if !created_dirs.contains(dir) {
            fs::create_dir_all(dir)?;
            created_dirs.insert(dir.to_path_buf());
        }
        Ok(())
    };

    for fname in required_files {
        let primary_src = src_paths.artifacts_dir.join(fname);
        if primary_src.is_file() {
            ensure_dir(&dst_paths.artifacts_dir)?;
            link_or_atomic_copy(&primary_src, &dst_paths.artifacts_dir, fname)?;
            continue;
        }
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("missing required source artifact: {fname}"),
        ));
    }

    let copy_dir_matches = |src_dir: &Path,
                            dst_dir: &Path,
                            ensure: &mut dyn FnMut(&Path) -> io::Result<()>|
     -> io::Result<()> {
        if referenced_digests.is_empty() || !src_dir.is_dir() {
            return Ok(());
        }
        for entry_res in fs::read_dir(src_dir)? {
            let entry = entry_res?;
            let src_path = entry.path();
            if !src_path.is_file() {
                continue;
            }
            let Some(fname) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            if fname.starts_with('.') {
                continue;
            }
            let stem = fname.split('.').next().unwrap_or_default();
            if stem.len() != 64 || !referenced_digests.contains(stem) {
                continue;
            }
            ensure(dst_dir)?;
            link_or_atomic_copy(&src_path, dst_dir, &fname)?;
        }
        Ok(())
    };

    copy_dir_matches(
        &src_paths.artifacts_dir,
        &dst_paths.artifacts_dir,
        &mut ensure_dir,
    )?;

    #[cfg(unix)]
    for dir in created_dirs {
        if let Ok(df) = File::open(&dir) {
            let _ = df.sync_all();
        }
    }
    Ok(())
}
