//! Public domain tool declaration with optional usagePrompt, background, and HITL approvalPolicy.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use serde_json::{Value, json};

use crate::errors::{Error, Result};

pub type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

/// Typed multimodal content part usable in `Directive` messages and `ToolOptions::to_model_parts`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ContentPart {
    Text {
        text: String,
    },
    Image {
        media_type: String,
        data: String,
    },
}

impl ContentPart {
    pub fn text(text: impl Into<String>) -> Self {
        Self::Text { text: text.into() }
    }

    pub fn image(media_type: impl Into<String>, data: impl Into<String>) -> Self {
        Self::Image {
            media_type: media_type.into(),
            data: data.into(),
        }
    }

    pub fn to_json(&self) -> Value {
        match self {
            Self::Text { text } => json!({"type": "text", "text": text}),
            Self::Image { media_type, data } => {
                json!({"type": "image", "mediaType": media_type, "data": data})
            }
        }
    }
}

pub const RESERVED_TOOL_NAMES: &[&str] = &[
    "submit_turn_output",
    "read_artifact",
    "recall_context",
    "search_tools",
    "search_skills",
    "load_skill",
    "conversation_spawn",
    "conversation_observe",
    "conversation_ask",
    "conversation_send",
    "conversation_cancel",
    "background_task",
    "ask_user",
    "task_board",
    "conversation_consulted",
    "conversation_inbox_delivery",
    "compacted_context_anchor",
    "completion_output_required",
    "completion_gate_reminder",
    "completion_settle_feedback",
    "task_board_notice",
    "tool_scheduling_results",
];

pub const DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS: u64 = 15_000;
pub const DEFAULT_TOOL_MAX_LIFETIME_MS: u64 = 1_800_000;

pub(crate) fn valid_tool_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.len() > 64 {
        return false;
    }
    bytes[0].is_ascii_alphanumeric()
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || *b == b'_' || *b == b'-')
}

/// Read-only call & topology context passed to domain tool `execute()`.
#[derive(Clone)]
pub struct ToolContext {
    pub session_id: String,
    pub conversation_id: String,
    pub parent_conversation_id: Option<String>,
    pub depth: u32,
    pub profile_key: String,
    pub conversation_metadata: Option<Value>,
    pub turn_id: String,
    pub call_id: String,
    pub call_ref: String,
    pub name: String,
    pub cancel: tokio::sync::watch::Receiver<bool>,
    pub heartbeat: Option<Arc<dyn Fn() + Send + Sync>>,
    pub expires_at: Option<String>,
    pub report_progress: Option<Arc<dyn Fn(String) + Send + Sync>>,
    pub ready: Option<Arc<dyn Fn(Value) + Send + Sync>>,
}

/// Context passed to dynamic `ApprovalPolicy::Dynamic` predicates prior to dispatch.
#[derive(Clone, Debug)]
pub struct ApprovalEvaluationContext {
    pub session_id: String,
    pub conversation_id: String,
    pub parent_conversation_id: Option<String>,
    pub depth: u32,
    pub profile_key: String,
    pub conversation_metadata: Option<Value>,
    pub turn_id: String,
    pub call_id: String,
    pub call_ref: String,
    pub name: String,
}

#[derive(Clone, Debug)]
pub enum ApprovalDecision {
    Allow,
    Deny {
        reason: Option<String>,
    },
    RequireApproval {
        summary: Option<String>,
        metadata: Option<Value>,
    },
}

pub type DynamicApprovalFn =
    Arc<dyn Fn(Value, ApprovalEvaluationContext) -> BoxFuture<ApprovalDecision> + Send + Sync>;

#[derive(Clone)]
pub enum ApprovalPolicy {
    Never,
    Always,
    Dynamic(DynamicApprovalFn),
}

#[derive(Clone, Debug)]
pub struct ToolBackground {
    pub foreground_timeout_ms: Option<u64>,
    pub max_lifetime_ms: Option<u64>,
    pub allow_detach: Option<bool>,
    pub kind: Option<String>,
}

pub type ToolExecuteFn = Arc<dyn Fn(Value, ToolContext) -> BoxFuture<Result<Value>> + Send + Sync>;
pub type ToolParseFn = Arc<dyn Fn(Value) -> Result<Value> + Send + Sync>;
pub type ToolToModelFn = Arc<dyn Fn(&Value) -> String + Send + Sync>;
pub type ToolToModelPartsFn = Arc<dyn Fn(&Value) -> Vec<ContentPart> + Send + Sync>;

#[derive(Clone)]
pub struct ToolDefinition {
    pub name: String,
    pub description: String,
    pub parameters: Value,
    pub execute: ToolExecuteFn,
    pub system: Option<String>,
    pub usage_prompt: Option<String>,
    pub parse: Option<ToolParseFn>,
    pub to_model: Option<ToolToModelFn>,
    pub to_model_parts: Option<ToolToModelPartsFn>,
    pub idempotent: bool,
    pub replay: String,
    pub background: Option<ToolBackground>,
    pub approval_policy: Option<ApprovalPolicy>,
}

pub struct ToolOptions {
    pub name: String,
    pub description: String,
    pub parameters: Value,
    pub execute: ToolExecuteFn,
    pub usage_prompt: Option<String>,
    pub parse: Option<ToolParseFn>,
    pub to_model: Option<ToolToModelFn>,
    pub to_model_parts: Option<ToolToModelPartsFn>,
    pub idempotent: Option<bool>,
    pub replay: Option<String>,
    pub background: Option<ToolBackground>,
    pub approval_policy: Option<ApprovalPolicy>,
}

impl ToolOptions {
    pub fn new(
        name: impl Into<String>,
        description: impl Into<String>,
        parameters: Value,
        execute: ToolExecuteFn,
    ) -> Self {
        Self {
            name: name.into(),
            description: description.into(),
            parameters,
            execute,
            usage_prompt: None,
            parse: None,
            to_model: None,
            to_model_parts: None,
            idempotent: None,
            replay: None,
            background: None,
            approval_policy: None,
        }
    }
}

pub fn define_tool(opts: ToolOptions) -> Result<ToolDefinition> {
    if !valid_tool_name(&opts.name) {
        return Err(Error::new("invalid-tool", 400));
    }
    if RESERVED_TOOL_NAMES.contains(&opts.name.as_str()) {
        return Err(Error::new("reserved-tool-name", 400));
    }
    if opts.description.is_empty() {
        return Err(Error::new("invalid-tool", 400));
    }
    if !opts.parameters.is_object() || opts.parameters["type"] != "object" {
        return Err(Error::new("invalid-tool", 400));
    }
    if let Some(ref up) = opts.usage_prompt
        && up.trim().is_empty()
    {
        return Err(Error::new("invalid-tool", 400));
    }
    if let Some(ref r) = opts.replay
        && r != "safe"
        && r != "unsafe"
    {
        return Err(Error::new("invalid-tool", 400));
    }
    if let Some(ref bg) = opts.background {
        let fg = bg
            .foreground_timeout_ms
            .unwrap_or(DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS);
        let life = bg.max_lifetime_ms.unwrap_or(DEFAULT_TOOL_MAX_LIFETIME_MS);
        if !(100..=60_000).contains(&fg) || !(1_000..=7_200_000).contains(&life) || fg >= life {
            return Err(Error::new("invalid-tool", 400));
        }
        if let Some(ref k) = bg.kind
            && k != "service"
        {
            return Err(Error::new("invalid-tool", 400));
        }
    }
    let idempotent = opts.idempotent == Some(true) || opts.replay.as_deref() == Some("safe");
    let replay = if idempotent { "safe" } else { "unsafe" }.to_owned();
    Ok(ToolDefinition {
        name: opts.name,
        description: opts.description,
        parameters: opts.parameters,
        execute: opts.execute,
        system: None,
        usage_prompt: opts.usage_prompt.map(|s| s.trim().to_owned()),
        parse: opts.parse,
        to_model: opts.to_model,
        to_model_parts: opts.to_model_parts,
        idempotent,
        replay,
        background: opts.background,
        approval_policy: opts.approval_policy,
    })
}
