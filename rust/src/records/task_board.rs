//! Durable per-conversation `TaskBoard` (`conv:<cid>:board`), validation, and summary computation.

use std::collections::{BTreeMap, HashMap, HashSet};

use serde_json::{Value, json};

use crate::errors::{Error, Result};

pub(crate) const TASK_BOARD_STATUSES: [&str; 5] =
    ["pending", "in_progress", "done", "blocked", "skipped"];

pub(crate) const MAX_TASK_ID_CHARS: usize = 64;
pub(crate) const MAX_TASK_TITLE_CHARS: usize = 240;
pub(crate) const MAX_TASK_NOTE_CHARS: usize = 1_000;
pub(crate) const MAX_HEADLINE_CHARS: usize = 240;

pub(crate) fn task_board_key(cid: &str) -> String {
    format!("conv:{cid}:board")
}

pub(crate) fn parse_task_board_key(key: &str) -> Option<&str> {
    let rest = key.strip_prefix("conv:")?;
    let cid = rest.strip_suffix(":board")?;
    if cid.is_empty() || cid.contains(':') {
        return None;
    }
    Some(cid)
}

pub(crate) fn task_board_change(record: Value) -> Value {
    let cid = record["conversationId"].as_str().unwrap_or_default();
    json!({"id": task_board_key(cid), "value": record})
}

pub(crate) fn empty_task_board_summary(rev: u64) -> Value {
    json!({
        "rev": rev,
        "total": 0,
        "pending": 0,
        "inProgress": 0,
        "done": 0,
        "blocked": 0,
        "skipped": 0,
    })
}

pub(crate) fn compute_task_board_summary(rev: u64, items: &[Value]) -> (Value, Option<String>) {
    let mut pending = 0usize;
    let mut in_progress = 0usize;
    let mut done = 0usize;
    let mut blocked = 0usize;
    let mut skipped = 0usize;
    let mut active_titles: Vec<&str> = Vec::new();

    for item in items {
        match item["status"].as_str() {
            Some("pending") => pending += 1,
            Some("in_progress") => {
                in_progress += 1;
                if let Some(t) = item["title"].as_str() {
                    active_titles.push(t);
                }
            }
            Some("done") => done += 1,
            Some("blocked") => blocked += 1,
            Some("skipped") => skipped += 1,
            _ => {}
        }
    }

    let active_headline = if active_titles.is_empty() {
        None
    } else {
        let joined = active_titles.join(" · ");
        if joined.chars().count() <= MAX_HEADLINE_CHARS {
            Some(joined)
        } else {
            let prefix: String = joined.chars().take(MAX_HEADLINE_CHARS - 1).collect();
            Some(format!("{prefix}…"))
        }
    };

    let summary = json!({
        "rev": rev,
        "total": items.len(),
        "pending": pending,
        "inProgress": in_progress,
        "done": done,
        "blocked": blocked,
        "skipped": skipped,
    });
    (summary, active_headline)
}

struct CleanTaskItem {
    id: String,
    title: String,
    status: String,
    note: Option<String>,
}

fn validate_task_item_common(
    raw: &Value,
    index: usize,
    require_explicit_id_and_status: bool,
    error_code: &str,
) -> Result<CleanTaskItem> {
    let obj = raw.as_object().ok_or_else(|| {
        Error::new(error_code, 400).with_details(json!({"field": format!("items[{index}]")}))
    })?;
    for k in obj.keys() {
        if !matches!(k.as_str(), "id" | "title" | "status" | "note") {
            return Err(Error::new(error_code, 400)
                .with_details(json!({"field": format!("items[{index}].{k}")})));
        }
    }

    let id = match obj.get("id").filter(|v| !v.is_null()) {
        None => {
            if require_explicit_id_and_status || obj.contains_key("id") {
                return Err(Error::new(error_code, 400)
                    .with_details(json!({"field": format!("items[{index}].id")})));
            }
            format!("t{}", index + 1)
        }
        Some(v) => {
            let s = v.as_str().map(str::trim).ok_or_else(|| {
                Error::new(error_code, 400)
                    .with_details(json!({"field": format!("items[{index}].id")}))
            })?;
            let chars = s.chars().count();
            if chars == 0 || chars > MAX_TASK_ID_CHARS {
                return Err(Error::new(error_code, 400)
                    .with_details(json!({"field": format!("items[{index}].id")})));
            }
            s.to_owned()
        }
    };

    let title = obj
        .get("title")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| {
            let c = s.chars().count();
            (1..=MAX_TASK_TITLE_CHARS).contains(&c)
        })
        .ok_or_else(|| {
            Error::new(error_code, 400)
                .with_details(json!({"field": format!("items[{index}].title")}))
        })?
        .to_owned();

    let status = match obj.get("status").filter(|v| !v.is_null()) {
        None => {
            if require_explicit_id_and_status || obj.contains_key("status") {
                return Err(Error::new(error_code, 400)
                    .with_details(json!({"field": format!("items[{index}].status")})));
            }
            "pending".to_owned()
        }
        Some(v) => {
            let s = v
                .as_str()
                .filter(|s| TASK_BOARD_STATUSES.contains(s))
                .ok_or_else(|| {
                    Error::new(error_code, 400)
                        .with_details(json!({"field": format!("items[{index}].status")}))
                })?;
            s.to_owned()
        }
    };

    let note = match obj.get("note") {
        None => None,
        Some(v) => {
            let s = v.as_str().ok_or_else(|| {
                Error::new(error_code, 400)
                    .with_details(json!({"field": format!("items[{index}].note")}))
            })?;
            let trimmed = s.trim();
            if trimmed.chars().count() > MAX_TASK_NOTE_CHARS {
                return Err(Error::new(error_code, 400)
                    .with_details(json!({"field": format!("items[{index}].note")})));
            }
            (!trimmed.is_empty()).then(|| trimmed.to_owned())
        }
    };

    Ok(CleanTaskItem {
        id,
        title,
        status,
        note,
    })
}

/// Validate host-supplied `initial_tasks` on session/conversation creation and build `rev = 1` `TaskBoardRecord`.
pub(crate) fn build_initial_task_board(
    conversation_id: &str,
    initial_tasks: Option<&[Value]>,
    max_items: usize,
    commit_seq: u64,
    created_at: &str,
) -> Result<Option<Value>> {
    let Some(tasks) = initial_tasks else {
        return Ok(None);
    };
    if tasks.is_empty() {
        return Ok(None);
    }
    if tasks.len() > max_items {
        return Err(Error::new("invalid-input", 400)
            .with_details(json!({"field": "initialTasks", "maxItems": max_items})));
    }

    let mut seen_ids = HashSet::new();
    let mut items = Vec::with_capacity(tasks.len());
    for (i, raw) in tasks.iter().enumerate() {
        let clean = validate_task_item_common(raw, i, false, "invalid-input")?;
        if !seen_ids.insert(clean.id.clone()) {
            return Err(Error::new("invalid-input", 400).with_details(json!({
                "field": format!("initialTasks[{i}].id"),
                "duplicateId": clean.id,
            })));
        }
        let mut item = json!({
            "id": clean.id,
            "title": clean.title,
            "status": clean.status,
            "updatedAt": created_at,
        });
        if let Some(n) = clean.note {
            item["note"] = json!(n);
        }
        items.push(item);
    }

    let (summary, active_headline) = compute_task_board_summary(1, &items);
    Ok(Some(json!({
        "conversationId": conversation_id,
        "rev": 1,
        "updatedAt": created_at,
        "lastUpdatedStep": 0,
        "lastUpdatedCommitSeq": commit_seq,
        "lastUpdatedMsgIndex": -1,
        "activeHeadline": active_headline,
        "summary": summary,
        "items": items,
    })))
}

/// Validate model-supplied `task_board({ action: "update", items })` and produce next `TaskBoardRecord`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn apply_task_board_update(
    conversation_id: &str,
    existing: Option<&Value>,
    raw_items: &[Value],
    max_items: usize,
    step: u64,
    commit_seq: u64,
    msg_index: i64,
    updated_at: &str,
) -> Result<Value> {
    if raw_items.len() > max_items {
        return Err(Error::new("invalid-arguments", 400)
            .with_details(json!({"field": "items", "maxItems": max_items})));
    }
    let mut prev_by_id: HashMap<&str, &Value> = HashMap::new();
    if let Some(prev_arr) = existing.and_then(|b| b["items"].as_array()) {
        for prev in prev_arr {
            if let Some(pid) = prev["id"].as_str() {
                prev_by_id.insert(pid, prev);
            }
        }
    }

    let mut seen_ids = HashSet::new();
    let mut items = Vec::with_capacity(raw_items.len());
    for (i, raw) in raw_items.iter().enumerate() {
        let clean = validate_task_item_common(raw, i, true, "invalid-arguments")?;
        if !seen_ids.insert(clean.id.clone()) {
            return Err(Error::new("invalid-arguments", 400).with_details(json!({
                "field": format!("items[{i}].id"),
                "duplicateId": clean.id,
            })));
        }
        let unchanged = prev_by_id.get(clean.id.as_str()).is_some_and(|prev| {
            prev["title"].as_str() == Some(clean.title.as_str())
                && prev["status"].as_str() == Some(clean.status.as_str())
                && prev.get("note").and_then(Value::as_str) == clean.note.as_deref()
        });
        let item_stamp = if unchanged {
            prev_by_id
                .get(clean.id.as_str())
                .and_then(|p| p["updatedAt"].as_str())
                .unwrap_or(updated_at)
        } else {
            updated_at
        };
        let mut item = json!({
            "id": clean.id,
            "title": clean.title,
            "status": clean.status,
            "updatedAt": item_stamp,
        });
        if let Some(n) = clean.note {
            item["note"] = json!(n);
        }
        items.push(item);
    }

    let next_rev = existing.and_then(|b| b["rev"].as_u64()).unwrap_or(0) + 1;
    let (summary, active_headline) = compute_task_board_summary(next_rev, &items);
    Ok(json!({
        "conversationId": conversation_id,
        "rev": next_rev,
        "updatedAt": updated_at,
        "lastUpdatedStep": step,
        "lastUpdatedCommitSeq": commit_seq,
        "lastUpdatedMsgIndex": msg_index,
        "activeHeadline": active_headline,
        "summary": summary,
        "items": items,
    }))
}

pub(crate) fn load_task_board(records: &BTreeMap<String, Value>, cid: &str) -> Option<Value> {
    records
        .get(&task_board_key(cid))
        .filter(|v| v.is_object() && v["conversationId"].as_str() == Some(cid))
        .cloned()
}

