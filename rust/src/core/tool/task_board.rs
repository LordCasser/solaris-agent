//! Built-in Lane 1 (`Control`) `task_board` tool (`update | read`) and topology visibility guard.

use std::sync::Arc;

use serde_json::{Value, json};

use crate::definitions::{ProfileDefinition, TaskBoardVisibility, ToolDefinition};
use crate::errors::{Error, Result};
use crate::records::task_board::TASK_BOARD_STATUSES;

pub(crate) const TASK_BOARD_TOOL_NAME: &str = "task_board";

pub(crate) fn build_task_board_tool() -> ToolDefinition {
    ToolDefinition {
        name: TASK_BOARD_TOOL_NAME.to_owned(),
        description: concat!(
            "Update this conversation's structured task board (`action: \"update\"`, supplying the full `items` list) ",
            "or read your own / another authorized conversation's task board (`action: \"read\"`, optional `conversationId`). ",
            "Runs in the zero-slot ImmediateControl lane and can be called in the same batch as domain tools."
        )
        .to_owned(),
        parameters: json!({
            "type": "object",
            "properties": {
                "action": {"type": "string", "enum": ["update", "read"]},
                "items": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "id": {"type": "string"},
                            "title": {"type": "string"},
                            "status": {"type": "string", "enum": TASK_BOARD_STATUSES},
                            "note": {"type": "string"},
                        },
                        "required": ["id", "title", "status"],
                        "additionalProperties": false,
                    }
                },
                "conversationId": {"type": "string"},
            },
            "required": ["action"],
            "additionalProperties": false,
        }),
        execute: Arc::new(|_, _| Box::pin(async { Err(Error::new("internal-error", 500)) })),
        system: Some("task-board".to_owned()),
        kind: None,
        group: None,
        delivery: None,
        usage_prompt: None,
        parse: None,
        to_model: None,
        to_model_parts: None,
        idempotent: false,
        replay: "unsafe".to_owned(),
        background: None,
        approval_policy: None,
    }
}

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
