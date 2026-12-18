//! Built-in system tool schema constructors for Layer 2–5 runtime capabilities.

use std::sync::Arc;

use serde_json::{Value, json};

use crate::definitions::ToolDefinition;
use crate::records::task_board::TASK_BOARD_STATUSES;

pub(crate) const ASK_USER_TOOL_NAME: &str = "ask_user";
pub(crate) const BACKGROUND_TASK_TOOL_NAME: &str = "background_task";
pub(crate) const TASK_BOARD_TOOL_NAME: &str = "task_board";

fn builtin_stub(
    name: &str,
    description: &str,
    parameters: Value,
    system: &str,
    idempotent: bool,
) -> ToolDefinition {
    ToolDefinition {
        name: name.to_owned(),
        description: description.to_owned(),
        parameters,
        execute: Arc::new(|_, _| Box::pin(async { Ok(Value::Null) })),
        system: Some(system.to_owned()),
        kind: None,
        group: None,
        delivery: None,
        usage_prompt: None,
        parse: None,
        to_model: None,
        to_model_parts: None,
        idempotent,
        replay: if idempotent { "safe" } else { "unsafe" }.to_owned(),
        background: None,
        approval_policy: None,
    }
}

pub(crate) fn build_read_artifact_tool() -> ToolDefinition {
    builtin_stub(
        "read_artifact",
        "Read a UTF-8 byte slice from a previously persisted tool or skill output artifact. Default and maximum page size scales dynamically with the active model's context window (clamping oversized limit requests safely).",
        json!({
            "type": "object",
            "required": ["artifactRef"],
            "additionalProperties": false,
            "properties": {
                "artifactRef": {"type": "string", "minLength": 1},
                "offset": {"type": "integer", "minimum": 0},
                "limit": {
                    "type": "integer",
                    "minimum": 1,
                    "description": "Maximum UTF-8 bytes to read; defaults to and clamps at the active model's dynamic tool output limit."
                },
            }
        }),
        "read-artifact",
        true,
    )
}

pub(crate) fn build_recall_context_tool() -> ToolDefinition {
    builtin_stub(
        "recall_context",
        "Inspect compacted conversation history deterministically in three mutually exclusive modes: \
         (1) Search compacted units with { query, cursor?, limit? }; \
         (2) Read closed unit range with { startUnitId, endUnitId?, detail?, limit? }; \
         (3) Read exact UTF-8 byte slice of a message or tool-call arguments with { messageIndex, callId?, offset?, limit? }.",
        json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "query": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Search keywords, code identifiers, or '*' to list compacted units (Search mode). Mutually exclusive with startUnitId and messageIndex."
                },
                "cursor": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Opaque pagination cursor returned by a previous Search mode response (valid with query only)."
                },
                "startUnitId": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Starting unit ID (u_<N> or c_<N>) to read (Range mode). Mutually exclusive with query and messageIndex."
                },
                "endUnitId": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Optional ending unit ID (u_<N> or c_<N>); defaults to startUnitId (valid with startUnitId only)."
                },
                "detail": {
                    "type": "string",
                    "enum": ["compact", "full"],
                    "description": "Payload detail level in Range mode: 'compact' (default, folds large tool outputs/messages with resumeOffset) or 'full'."
                },
                "messageIndex": {
                    "type": "integer",
                    "minimum": 0,
                    "description": "0-based physical message index on the active branch to slice losslessly (MessageSlice mode). Mutually exclusive with query and startUnitId."
                },
                "callId": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Optional tool call ID on an assistant message to slice its authoritative rawArguments (valid with messageIndex only)."
                },
                "offset": {
                    "type": "integer",
                    "minimum": 0,
                    "description": "0-based UTF-8 byte offset to start reading from (valid with messageIndex only; defaults to 0)."
                },
                "limit": {
                    "type": "integer",
                    "minimum": 1,
                    "description": "Maximum hits (Search: default 8, max 20), units (Range: default 8, max 20), or UTF-8 bytes (MessageSlice: clamped to effective page budget)."
                }
            }
        }),
        "recall",
        true,
    )
}

pub(crate) fn build_search_tools_tool() -> ToolDefinition {
    builtin_stub(
        "search_tools",
        "Discover deferred domain tools with {query, group?, limit?}, or admit tools by exact canonical name with {names}. A case-sensitive full name or an unambiguous exact short name also admits one tool. Admitted tools expose their schemas and usage prompts in the next model request; call active tools directly.",
        json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "query": {"type": "string", "minLength": 1, "description": "Keywords, exact tool name, or * to list. Omit when using names."},
                "group": {"type": "string", "minLength": 1, "description": "Exact group ID filter (valid with query only)."},
                "limit": {"type": "integer", "minimum": 1, "maximum": 20, "description": "Maximum discovery results to return (1-20, default 10; valid with query only)."},
                "names": {"type": "array", "items": {"type": "string", "minLength": 1},
                          "minItems": 1, "maxItems": 20, "description": "Exact canonical deferred tool names to admit in order. Do not combine with query, group, or limit."},
            }
        }),
        "search-tools",
        true,
    )
}

pub(crate) fn build_search_skills_tool() -> ToolDefinition {
    builtin_stub(
        "search_skills",
        "Search on-demand skills available to this conversation by query and optional prefix.",
        json!({
            "type": "object",
            "required": ["query"],
            "additionalProperties": false,
            "properties": {
                "query": {"type": "string", "minLength": 1},
                "prefix": {"type": "string"},
                "limit": {"type": "integer", "minimum": 1, "maximum": 50},
            }
        }),
        "skill-search",
        true,
    )
}

pub(crate) fn build_load_skill_tool() -> ToolDefinition {
    builtin_stub(
        "load_skill",
        "Load a skill's full Markdown instructions by ID and return them directly in the tool receipt.",
        json!({
            "type": "object",
            "required": ["id"],
            "additionalProperties": false,
            "properties": {"id": {"type": "string", "minLength": 1}}
        }),
        "skill-load",
        true,
    )
}

pub(crate) fn build_conversation_spawn_tool() -> ToolDefinition {
    builtin_stub(
        "conversation_spawn",
        "Spawn a supervised child conversation under an allowed profile. Provide optional `prompt` to start a tracked delegated turn immediately (returns `turnId` and `delegationRef`); omit `prompt` to create an `idle` child ready for later `conversation_delegate` or `conversation_send`. Check `retention`: \"persistent\" stays idle until retired with `conversation_terminate`; \"ephemeral\" permanently auto-closes when its turn finishes.",
        json!({
            "type": "object",
            "required": ["profileId"],
            "additionalProperties": false,
            "properties": {
                "profileId": {"type": "string", "minLength": 1},
                "conversationId": {"type": "string", "minLength": 1},
                "retention": {"type": "string", "enum": ["persistent", "ephemeral"]},
                "prompt": {"type": "string", "minLength": 1},
                "remainingDepth": {"type": "integer", "minimum": 0},
                "allowAskUser": {"type": "boolean"},
                "tools": {"type": "array", "items": {"type": "string"}},
                "skills": {
                    "type": "array",
                    "maxItems": 64,
                    "items": {"type": "string", "minLength": 1},
                },
                "model": {"type": "string", "minLength": 1},
                "effort": {"type": ["string", "null"]},
            }
        }),
        "conversation",
        false,
    )
}

pub(crate) fn build_conversation_configure_tool() -> ToolDefinition {
    builtin_stub(
        "conversation_configure",
        "Update a strict descendant conversation's model and/or reasoning effort. Idle and paused targets update in place (never waking paused targets); active targets queue safely for the next boundary.",
        json!({
            "type": "object",
            "required": ["targetId"],
            "additionalProperties": false,
            "properties": {
                "targetId": {"type": "string", "minLength": 1},
                "model": {"type": "string", "minLength": 1},
                "effort": {"type": ["string", "null"]},
            }
        }),
        "conversation",
        false,
    )
}

pub(crate) fn build_conversation_observe_tool() -> ToolDefinition {
    builtin_stub(
        "conversation_observe",
        "Inspect target conversations immediately (wait=false, returning lifecycle, retention, acceptsSend, optional lastTurnId, and optional closedAt) or suspend zero-slot waiting for settlement/delegation/messages (wait=true).",
        json!({
            "type": "object",
            "properties": {
                "conversationIds": {"type": "array", "items": {"type": "string"}},
                "wait": {"type": "boolean"},
                "timeoutMs": {"type": "integer", "minimum": 1},
            }
        }),
        "conversation",
        true,
    )
}

pub(crate) fn build_conversation_ask_tool() -> ToolDefinition {
    builtin_stub(
        "conversation_ask",
        "Ask a read-only question against another conversation's closed context via sideband without interrupting it (also works on permanently closed conversations).",
        json!({
            "type": "object",
            "required": ["targetId", "question"],
            "properties": {
                "targetId": {"type": "string", "minLength": 1},
                "question": {"type": "string", "minLength": 1},
                "model": {"type": "string"},
                "effort": {"type": "string"},
            }
        }),
        "conversation",
        true,
    )
}

pub(crate) fn build_conversation_delegate_tool() -> ToolDefinition {
    builtin_stub(
        "conversation_delegate",
        "Formally delegate a tracked sub-task to an existing non-closed, non-paused conversation (`1 delegation = 1 dedicated Turn`). Starts immediately if the target is idle with no queued inputs or pending ask_user; otherwise queues in FIFO order. Your current turn will track this delegation and receive its bounded `delegation_settled` result automatically unless observed first.",
        json!({
            "type": "object",
            "required": ["targetId", "prompt"],
            "additionalProperties": false,
            "properties": {
                "targetId": {"type": "string", "minLength": 1},
                "prompt": {"type": "string", "minLength": 1},
                "artifactRefs": {"type": "array", "items": {"type": "string", "minLength": 1}},
            }
        }),
        "conversation",
        false,
    )
}

pub(crate) fn build_conversation_send_tool() -> ToolDefinition {
    builtin_stub(
        "conversation_send",
        "Deliver a durable non-blocking message to a non-closed conversation's inbox and optionally auto-wake idle persistent targets (paused targets queue durably without auto-waking; closed targets reject with target-closed—use conversation_ask for read-only questions). Does not block your current turn's completion gate.",
        json!({
            "type": "object",
            "required": ["targetId", "content"],
            "additionalProperties": false,
            "properties": {
                "targetId": {"type": "string", "minLength": 1},
                "content": {"type": "string", "minLength": 1},
                "autoWake": {"type": "boolean"},
                "artifactRefs": {"type": "array", "items": {"type": "string"}},
            }
        }),
        "conversation",
        false,
    )
}

pub(crate) fn build_conversation_cancel_tool() -> ToolDefinition {
    builtin_stub(
        "conversation_cancel",
        "Cancel a strict descendant conversation's active turn and subtree without closing persistent targets (use conversation_terminate to permanently retire persistent children and free open child slots).",
        json!({
            "type": "object",
            "required": ["targetId"],
            "properties": {"targetId": {"type": "string", "minLength": 1}}
        }),
        "conversation",
        false,
    )
}

pub(crate) fn build_conversation_terminate_tool() -> ToolDefinition {
    builtin_stub(
        "conversation_terminate",
        "Permanently terminate a strict descendant conversation and its non-closed descendant subtree (aborting any live turn/compaction and releasing its slot in maxOpenChildren).",
        json!({
            "type": "object",
            "required": ["targetId"],
            "additionalProperties": false,
            "properties": {"targetId": {"type": "string", "minLength": 1}}
        }),
        "conversation",
        false,
    )
}

pub(crate) fn build_ask_user_tool() -> ToolDefinition {
    builtin_stub(
        ASK_USER_TOOL_NAME,
        "Ask the human user a clarifying question or request a decision, optionally providing structured options.",
        json!({
            "type": "object",
            "required": ["question"],
            "properties": {
                "question": {"type": "string", "minLength": 1},
                "options": {"type": "array", "items": {"type": "string"}},
                "multiSelect": {"type": "boolean"},
                "timeoutMs": {"type": "integer", "minimum": 1},
                "responseSchema": {"type": "object"},
            }
        }),
        "ask-user",
        false,
    )
}

pub(crate) fn build_background_task_tool() -> ToolDefinition {
    builtin_stub(
        BACKGROUND_TASK_TOOL_NAME,
        "Inspect, wait for, detach, or cancel background/service tasks.",
        json!({
            "type": "object",
            "required": ["action"],
            "properties": {
                "action": {"type": "string", "enum": ["status", "list", "wait", "cancel", "detach"]},
                "taskId": {"type": "string"},
                "taskIds": {"type": "array", "items": {"type": "string"}},
                "timeoutMs": {"type": "integer", "minimum": 1},
            }
        }),
        "background-task",
        false,
    )
}

pub(crate) fn build_task_board_tool() -> ToolDefinition {
    builtin_stub(
        TASK_BOARD_TOOL_NAME,
        concat!(
            "Update this conversation's structured task board (`action: \"update\"`, supplying the full `items` list) ",
            "or read your own / another authorized conversation's task board (`action: \"read\"`, optional `conversationId`). ",
            "Runs in the zero-slot ImmediateControl lane and can be called in the same batch as domain tools."
        ),
        json!({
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
        "task-board",
        false,
    )
}

