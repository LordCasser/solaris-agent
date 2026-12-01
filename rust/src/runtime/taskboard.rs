//! Layer 5 TaskBoard runtime: Lane 1 `task_board` argument parsing, topology visibility
//! authorization, and KV-cache-safe Layer 7 XML notice projection.

use std::collections::BTreeMap;

use serde_json::{Value, json};

use crate::definitions::{ProfileDefinition, TaskBoardVisibility};
use crate::errors::{Error, Result};
use crate::storage::MsgSlot;

// ==================== Tool Argument Parsing & Visibility ====================

pub(crate) enum TaskBoardToolArgs {
    Update {
        items: Vec<Value>,
        conversation_id: Option<String>,
    },
    Read {
        conversation_id: Option<String>,
    },
}

pub(crate) fn parse_task_board_arguments(raw: &Value) -> Result<TaskBoardToolArgs> {
    let obj = raw
        .as_object()
        .ok_or_else(|| Error::new("invalid-arguments", 400))?;
    for k in obj.keys() {
        if !matches!(k.as_str(), "action" | "items" | "conversationId") {
            return Err(Error::new("invalid-arguments", 400).with_details(json!({"field": k})));
        }
    }
    let cid_opt = match obj.get("conversationId").filter(|v| !v.is_null()) {
        None => {
            if obj.contains_key("conversationId") {
                return Err(Error::new("invalid-arguments", 400)
                    .with_details(json!({"field": "conversationId"})));
            }
            None
        }
        Some(v) => {
            let s = v
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    Error::new("invalid-arguments", 400)
                        .with_details(json!({"field": "conversationId"}))
                })?;
            Some(s.to_owned())
        }
    };

    match obj.get("action").and_then(Value::as_str) {
        Some("update") => {
            let items = obj
                .get("items")
                .and_then(Value::as_array)
                .ok_or_else(|| {
                    Error::new("invalid-arguments", 400).with_details(json!({"field": "items"}))
                })?
                .clone();
            Ok(TaskBoardToolArgs::Update {
                items,
                conversation_id: cid_opt,
            })
        }
        Some("read") => {
            if obj.contains_key("items") {
                return Err(Error::new("invalid-arguments", 400)
                    .with_details(json!({"reason": "items-not-allowed-on-read"})));
            }
            Ok(TaskBoardToolArgs::Read {
                conversation_id: cid_opt,
            })
        }
        _ => Err(Error::new("invalid-arguments", 400).with_details(json!({"field": "action"}))),
    }
}

/// Pure topological cross-conversation read authorization for `TaskBoard`.
pub(crate) fn can_read_conversation_task_board(
    caller_id: &str,
    target_id: &str,
    caller_profile: Option<&ProfileDefinition>,
    target_profile: Option<&ProfileDefinition>,
    is_descendant: impl Fn(&str, &str) -> bool,
) -> bool {
    if caller_id == target_id {
        return true;
    }
    let visibility = target_profile
        .and_then(|p| p.task_board.as_ref())
        .map(|tb| tb.visibility)
        .unwrap_or(TaskBoardVisibility::Tree);
    match visibility {
        TaskBoardVisibility::SelfOnly => false,
        TaskBoardVisibility::Ancestors => is_descendant(caller_id, target_id),
        TaskBoardVisibility::Tree => {
            if caller_profile
                .and_then(|p| p.delegation.as_ref())
                .and_then(|d| d.allow_communication)
                == Some(false)
                && !is_descendant(caller_id, target_id)
            {
                return false;
            }
            true
        }
    }
}

// ==================== Layer 7 XML Notice Projection ====================

#[derive(Clone, Debug)]
pub(crate) struct TaskBoardNoticeProjection {
    pub call_id: String,
    pub reason: &'static str,
    pub rev: u64,
    pub content: String,
}

fn escape_xml(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            other => out.push(other),
        }
    }
    out
}

pub(crate) fn format_task_board_xml(board: &Value) -> String {
    let rev = board["rev"].as_u64().unwrap_or(0);
    let items = board["items"].as_array().map_or(&[][..], Vec::as_slice);
    if items.is_empty() {
        return format!("<task_board rev=\"{rev}\"/>");
    }
    let active_attr = match board["activeHeadline"].as_str() {
        Some(h) => format!(" active=\"{}\"", escape_xml(h)),
        None => String::new(),
    };
    let rows: Vec<String> = items
        .iter()
        .map(|item| {
            let id = escape_xml(item["id"].as_str().unwrap_or_default());
            let status = item["status"].as_str().unwrap_or("pending");
            let title = escape_xml(item["title"].as_str().unwrap_or_default());
            let note_attr = match item.get("note").and_then(Value::as_str) {
                Some(n) => format!(" note=\"{}\"", escape_xml(n)),
                None => String::new(),
            };
            format!("  <item id=\"{id}\" status=\"{status}\"{note_attr}>{title}</item>")
        })
        .collect();
    format!(
        "<task_board rev=\"{rev}\"{active_attr}>\n{}\n</task_board>",
        rows.join("\n")
    )
}

pub(crate) fn format_task_board_stale_notice_xml(
    board: &Value,
    steps_since_update: usize,
) -> String {
    let rev = board["rev"].as_u64().unwrap_or(0);
    let active_attr = match board["activeHeadline"].as_str() {
        Some(h) => format!(" active=\"{}\"", escape_xml(h)),
        None => String::new(),
    };
    format!(
        "<task_board_notice reason=\"stale\" rev=\"{rev}\" steps=\"{steps_since_update}\"{active_attr}>Update task_board when task status changes or before finishing in-progress work.</task_board_notice>"
    )
}

/// Zero-pread deterministic Layer 7 notice evaluation over `SecondaryMetaIndex` `MsgSlot`s.
pub(crate) fn compute_task_board_notice_from_meta(
    board: Option<&Value>,
    slots: Option<&BTreeMap<u64, MsgSlot>>,
    active_compaction_view: Option<&Value>,
    stale_steps_reminder: usize,
) -> Option<TaskBoardNoticeProjection> {
    let board = board?;
    let items = board["items"].as_array()?;
    if items.is_empty() {
        return None;
    }

    let rev = board["rev"].as_u64().unwrap_or(0);
    let in_progress = board["summary"]["inProgress"].as_u64().unwrap_or(0);
    let last_updated_msg_index = board["lastUpdatedMsgIndex"].as_i64().unwrap_or(-1);
    let last_updated_commit_seq = board["lastUpdatedCommitSeq"].as_u64().unwrap_or(0);

    let mut stale_notice: Option<String> = None;
    let mut steps_since_update = 0usize;
    if stale_steps_reminder > 0
        && in_progress > 0
        && let Some(slots) = slots
    {
        let just_reminded = slots.iter().next_back().is_some_and(|(_, tail)| {
            tail.meta.role == "tool"
                && matches!(
                    tail.meta.name.as_deref(),
                    Some("completion_gate_reminder" | "completion_output_required")
                )
        });
        if !just_reminded {
            let start_idx = if last_updated_msg_index < 0 {
                0u64
            } else {
                (last_updated_msg_index as u64).saturating_add(1)
            };
            for (_, slot) in slots.range(start_idx..) {
                if slot.meta.role == "assistant"
                    && !slot.meta.synthetic
                    && slot.meta.has_tool_calls
                {
                    steps_since_update += 1;
                }
            }
            if steps_since_update >= stale_steps_reminder {
                stale_notice = Some(format_task_board_stale_notice_xml(
                    board,
                    steps_since_update,
                ));
            }
        }
    }

    if last_updated_msg_index < 0 {
        let base = format_task_board_xml(board);
        let (call_id, content) = match stale_notice {
            None => (format!("syn_board_init_r{rev}"), base),
            Some(stale) => (
                format!("syn_board_init_r{rev}_s{steps_since_update}"),
                format!("{base}\n{stale}"),
            ),
        };
        return Some(TaskBoardNoticeProjection {
            call_id,
            reason: "initial",
            rev,
            content,
        });
    }

    if let Some(cv) = active_compaction_view {
        let covered_msg = cv["coveredThroughMsgIndex"].as_i64().unwrap_or(-1);
        let covered_seq = cv["coveredThroughSeq"].as_u64().unwrap_or(0);
        if covered_msg >= last_updated_msg_index || covered_seq >= last_updated_commit_seq {
            let base = format_task_board_xml(board);
            let vid = cv["viewId"].as_str().unwrap_or("cv");
            let vid_prefix: String = vid.chars().take(8).collect();
            let (call_id, content) = match stale_notice {
                None => (format!("syn_board_cmp_r{rev}_{vid_prefix}"), base),
                Some(stale) => (
                    format!("syn_board_cmp_r{rev}_{vid_prefix}_s{steps_since_update}"),
                    format!("{base}\n{stale}"),
                ),
            };
            return Some(TaskBoardNoticeProjection {
                call_id,
                reason: "compacted",
                rev,
                content,
            });
        }
    }

    if let Some(stale) = stale_notice {
        return Some(TaskBoardNoticeProjection {
            call_id: format!("syn_board_stale_r{rev}_s{steps_since_update}"),
            reason: "stale",
            rev,
            content: stale,
        });
    }

    None
}
