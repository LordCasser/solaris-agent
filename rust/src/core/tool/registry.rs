//! Built-in runtime tool definitions and capability-gated per-conversation tool assembly.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use serde_json::{Value, json};

use crate::definitions::{CompletionPolicy, ProfileDefinition, ToolDefinition};

use super::ask_user::build_ask_user_tool;
use super::background::build_background_task_tool;
use super::scheduling_schema::project_scheduling_schema;
use super::submit_turn_output::build_submit_turn_output_tool;
use super::task_board::build_task_board_tool;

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
        "Read a character slice from a previously persisted tool call output artifact.",
        json!({
            "type": "object",
            "required": ["callRef"],
            "properties": {
                "callRef": {"type": "string", "minLength": 1},
                "offset": {"type": "integer", "minimum": 0},
                "limit": {"type": "integer", "minimum": 1, "maximum": 32000},
            }
        }),
        "read-artifact",
        true,
    )
}

pub(crate) fn build_recall_context_tool() -> ToolDefinition {
    builtin_stub(
        "recall_context",
        "Recover verbatim or synthesized details from previously compacted context units.",
        json!({
            "type": "object",
            "required": ["startUnitId", "endUnitId"],
            "properties": {
                "startUnitId": {"type": "string", "minLength": 1},
                "endUnitId": {"type": "string", "minLength": 1},
                "question": {"type": "string"},
            }
        }),
        "recall",
        true,
    )
}

pub(crate) fn build_search_tools_tool() -> ToolDefinition {
    builtin_stub(
        "search_tools",
        "Search deferred domain tools available on this conversation and activate matching ones.",
        json!({
            "type": "object",
            "required": ["query"],
            "properties": {
                "query": {"type": "string"},
                "limit": {"type": "integer", "minimum": 1, "maximum": 20},
            }
        }),
        "search-tools",
        true,
    )
}

pub(crate) fn build_search_skills_tool() -> ToolDefinition {
    builtin_stub(
        "search_skills",
        "Search the discoverable skills catalog for relevant operational guidance.",
        json!({
            "type": "object",
            "required": ["query"],
            "properties": {
                "query": {"type": "string"},
                "limit": {"type": "integer", "minimum": 1, "maximum": 20},
            }
        }),
        "skill-search",
        true,
    )
}

pub(crate) fn build_load_skill_tool() -> ToolDefinition {
    builtin_stub(
        "load_skill",
        "Load a declared skill's full Markdown instructions into this conversation's active context.",
        json!({
            "type": "object",
            "required": ["skillId"],
            "properties": {"skillId": {"type": "string", "minLength": 1}}
        }),
        "skill-load",
        true,
    )
}

pub(crate) fn build_conversation_spawn_tool() -> ToolDefinition {
    builtin_stub(
        "conversation_spawn",
        "Spawn a supervised child conversation under an allowed profile.",
        json!({
            "type": "object",
            "required": ["profileId"],
            "additionalProperties": false,
            "properties": {
                "profileId": {"type": "string", "minLength": 1},
                "conversationId": {"type": "string", "minLength": 1},
                "retention": {"type": "string", "enum": ["persistent", "ephemeral"]},
                "initialMessage": {"type": "string"},
                "prompt": {"type": "string", "minLength": 1},
                "remainingDepth": {"type": "integer", "minimum": 0},
                "allowAskUser": {"type": "boolean"},
                "tools": {"type": "array", "items": {"type": "string"}},
                "model": {"type": "string"},
                "instructions": {"type": "string"},
            }
        }),
        "conversation",
        false,
    )
}

pub(crate) fn build_conversation_observe_tool() -> ToolDefinition {
    builtin_stub(
        "conversation_observe",
        "Inspect target conversations immediately (wait=false) or suspend zero-slot waiting for settlement/messages (wait=true).",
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
        "Ask a read-only question against another conversation's closed context via sideband without interrupting it.",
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

pub(crate) fn build_conversation_send_tool() -> ToolDefinition {
    builtin_stub(
        "conversation_send",
        "Deliver a durable message to another conversation's inbox and optionally auto-wake idle persistent targets.",
        json!({
            "type": "object",
            "required": ["targetId", "content"],
            "properties": {
                "targetId": {"type": "string", "minLength": 1},
                "content": {"type": "string", "minLength": 1},
                "autoWake": {"type": "boolean"},
                "wakeMode": {"type": "string", "enum": ["followUp", "steer"]},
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
        "Cancel a strict descendant conversation and its subtree.",
        json!({
            "type": "object",
            "required": ["targetId"],
            "properties": {"targetId": {"type": "string", "minLength": 1}}
        }),
        "conversation",
        false,
    )
}

pub(crate) struct AssembledTools {
    pub tools: Vec<ToolDefinition>,
    pub by_name: BTreeMap<String, ToolDefinition>,
    pub wire_tools: Vec<Value>,
    pub has_submit_output: bool,
    pub can_spawn: bool,
    pub can_comm: bool,
    pub has_ask_user: bool,
    pub scheduling_limit: Option<u64>,
}

pub(crate) fn assemble_conversation_tools(
    profile: &ProfileDefinition,
    conv_record: &Value,
    registered_tools: &BTreeMap<String, ToolDefinition>,
    has_compaction_view: bool,
) -> AssembledTools {
    let active_binding = &conv_record["activeBinding"];
    let birth_set: HashSet<&str> = conv_record["birthTools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    let deferred_set: HashSet<&str> = profile.deferred_tools.iter().map(String::as_str).collect();
    let discovered_set: HashSet<&str> = conv_record["discoveredTools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();

    let requested: Vec<String> = active_binding["tools"]
        .as_array()
        .or_else(|| conv_record["birthTools"].as_array())
        .into_iter()
        .flatten()
        .filter_map(|v| v.as_str().map(str::to_owned))
        .collect();

    let mut domain_defs = Vec::new();
    let mut hidden_deferred = Vec::new();
    let mut eligible_deferred_count = 0usize;
    for name in requested {
        if !birth_set.contains(name.as_str()) {
            continue;
        }
        let Some(tdef) = registered_tools.get(&name) else {
            continue;
        };
        if deferred_set.contains(name.as_str()) {
            eligible_deferred_count += 1;
            if !discovered_set.contains(name.as_str()) {
                hidden_deferred.push(name);
                continue;
            }
        }
        domain_defs.push(tdef.clone());
    }

    let mut builtin_defs = Vec::new();

    // 1. submit_turn_output
    let has_submit_output = match &profile.completion {
        CompletionPolicy::Strict { output_schema, .. }
        | CompletionPolicy::Collaborative { output_schema, .. } => {
            builtin_defs.push(build_submit_turn_output_tool(output_schema.clone()));
            true
        }
        CompletionPolicy::Open => false,
    };

    // Delegation / collaboration flags (computed early for read_artifact gating)
    let rem_depth = conv_record["remainingDepth"].as_u64().unwrap_or(0);
    let (can_spawn, can_comm) = match &profile.delegation {
        Some(deleg) => {
            let spawn = rem_depth > 0
                && deleg.max_active_children > 0
                && !deleg.allowed_profiles.is_empty();
            let comm = deleg.allow_communication == Some(true) || spawn;
            (spawn, comm)
        }
        None => (false, false),
    };

    // 2. read_artifact (mounted when domain tools, deferred tools, or cross-conversation comm exist)
    if !domain_defs.is_empty() || !hidden_deferred.is_empty() || can_comm {
        builtin_defs.push(build_read_artifact_tool());
    }

    // 3. recall_context (strictly mounted ONLY after at least one compacted span exists!)
    if has_compaction_view {
        builtin_defs.push(build_recall_context_tool());
    }

    // 4. search_tools (strictly gated on birthTools ∩ deferredTools being non-empty!)
    if eligible_deferred_count > 0 {
        builtin_defs.push(build_search_tools_tool());
    }

    // 5. skills
    if let Some(ref k) = profile.knowledge {
        if k.discoverable_skills.is_some() {
            builtin_defs.push(build_search_skills_tool());
        }
        if !k.on_demand_skills.is_empty() || k.discoverable_skills.is_some() {
            builtin_defs.push(build_load_skill_tool());
        }
    }

    // 6. Delegation / collaboration
    if can_spawn {
        builtin_defs.push(build_conversation_spawn_tool());
        builtin_defs.push(build_conversation_cancel_tool());
    }
    if can_comm {
        builtin_defs.push(build_conversation_observe_tool());
        builtin_defs.push(build_conversation_ask_tool());
        builtin_defs.push(build_conversation_send_tool());
    }

    // 7. background_task (ONLY mounted when profile.background is set or a service tool is active!)
    let has_bg_tool = profile.background.is_some()
        || domain_defs.iter().any(|t| {
            t.background
                .as_ref()
                .and_then(|b| b.kind.as_deref())
                == Some("service")
        });
    if has_bg_tool {
        builtin_defs.push(build_background_task_tool());
    }

    // 8. ask_user
    let has_ask_user = active_binding["allowAskUser"].as_bool() == Some(true);
    if has_ask_user {
        builtin_defs.push(build_ask_user_tool());
    }

    // 9. task_board (strictly mounted ONLY when profile.task_board is enabled!)
    if profile.task_board.is_some() {
        builtin_defs.push(build_task_board_tool());
    }

    let mut all_defs = domain_defs;
    all_defs.extend(builtin_defs);
    let by_name: BTreeMap<String, ToolDefinition> = all_defs
        .iter()
        .map(|t| (t.name.clone(), t.clone()))
        .collect();
    let wire_tools: Vec<Value> = all_defs
        .iter()
        .map(|t| {
            json!({
                "name": t.name,
                "description": t.description,
                "parameters": project_scheduling_schema(&t.parameters),
            })
        })
        .collect();

    let scheduling_limit = profile
        .tool_scheduling
        .as_ref()
        .map(|s| s.max_concurrent_tools.unwrap_or(8));

    AssembledTools {
        tools: all_defs,
        by_name,
        wire_tools,
        has_submit_output,
        can_spawn,
        can_comm,
        has_ask_user,
        scheduling_limit,
    }
}
