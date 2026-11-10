use std::sync::Arc;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    core::execution::WorkflowContext,
    definitions::{
        identifier, invalid, keys, nonnegative, object, positive, providers::model_parts,
        safe_integer, tools::system_tool_name,
    },
    error::{Error, Result},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    Generation,
    Workflow,
    Interactive,
    Loop,
}

impl Kind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Generation => "generation",
            Self::Workflow => "workflow",
            Self::Interactive => "interactive",
            Self::Loop => "loop",
        }
    }
}

#[async_trait]
pub trait Handler: Send + Sync {
    fn parse_input(&self, value: Value) -> Result<Value> {
        if value.as_str().is_some_and(|s| !s.is_empty()) {
            Ok(value)
        } else {
            Err(Error::new("invalid-input", 400))
        }
    }
    fn render_input(&self, value: Value) -> Result<String> {
        value
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| Error::new("invalid-input", 400))
    }
    fn read_output(&self, text: &str, _input: Value) -> Result<Value> {
        Ok(Value::String(text.to_owned()))
    }
    fn initial(&self, _input: Value) -> Result<Value> {
        Ok(Value::Null)
    }
    fn progress(&self, _checkpoint: Value) -> Result<Value> {
        Ok(Value::Null)
    }
    async fn advance(&self, _checkpoint: Value, _ctx: WorkflowContext) -> Result<()> {
        Err(Error::new("unsupported-workflow", 400))
    }
}

#[derive(Clone)]
pub struct Channel {
    pub kind: Kind,
    pub config: Value,
    pub handler: Arc<dyn Handler>,
}

fn validate_limit_values(limits: &Value, allowed: &[&str]) -> Result<()> {
    keys(limits, allowed, "unsupported-configuration")?;
    for (key, value) in object(limits, "unsupported-configuration")? {
        let n = safe_integer(value).ok_or_else(|| invalid("invalid-limit"))?;
        if key == "headroomTokens" {
            if !nonnegative(value) {
                return Err(invalid("invalid-limit"));
            }
        } else {
            positive(n)?;
        }
    }
    Ok(())
}

fn normalized_base(mut config: Value) -> Result<Value> {
    let map = config
        .as_object_mut()
        .ok_or_else(|| invalid("invalid-channel"))?;
    let name = map
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid("invalid-channel"))?;
    identifier(name, false)?;
    if !map
        .get("version")
        .and_then(Value::as_str)
        .is_some_and(|v| !v.is_empty())
    {
        return Err(invalid("invalid-channel"));
    }
    if let Some(instructions) = map.get("instructions") {
        if !instructions.is_string() {
            return Err(invalid("invalid-instructions"));
        }
    }
    map.entry("instructions").or_insert(json!(""));
    map.entry("knowledge").or_insert(json!([]));
    map.entry("tools").or_insert(json!([]));
    map.entry("limits").or_insert(json!({}));
    if !map["knowledge"].is_array() {
        return Err(invalid("invalid-knowledge"));
    }
    for item in map["knowledge"].as_array().unwrap() {
        keys(item, &["source", "text"], "invalid-knowledge")?;
        if !item
            .get("source")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.is_empty())
            || !item.get("text").is_some_and(Value::is_string)
        {
            return Err(invalid("invalid-knowledge"));
        }
    }
    let tools = map["tools"]
        .as_array()
        .ok_or_else(|| invalid("invalid-tools"))?;
    let mut seen = std::collections::BTreeSet::new();
    for tool in tools {
        let tool = tool.as_str().ok_or_else(|| invalid("invalid-tools"))?;
        identifier(tool, false)?;
        if tool == "end" || system_tool_name(tool) {
            return Err(invalid("reserved-tool-name"));
        }
        if !seen.insert(tool) {
            return Err(invalid("invalid-tools"));
        }
    }
    if !map["limits"].is_object() {
        return Err(invalid("unsupported-configuration"));
    }
    Ok(config)
}

fn validate_role(role: &Value, _channel_tools: &[Value], generation: bool) -> Result<()> {
    keys(
        role,
        &[
            "model",
            "instructions",
            "sampling",
            "context",
            "tools",
            "end",
        ],
        "unsupported-configuration",
    )?;
    if let Some(schema) = role.get("end") {
        if schema["type"] != "object" || jsonschema::validator_for(schema).is_err() {
            return Err(invalid("invalid-end-schema"));
        }
    }
    let model = role.get("model").ok_or_else(|| invalid("invalid-model"))?;
    model_parts(model)?;
    if !role.get("instructions").and_then(Value::as_str).is_some() {
        return Err(invalid("invalid-model"));
    }
    let sampling = role
        .get("sampling")
        .ok_or_else(|| invalid("invalid-model"))?;
    keys(sampling, &["maxOutputTokens"], "unsupported-configuration")?;
    positive(
        safe_integer(
            sampling
                .get("maxOutputTokens")
                .ok_or_else(|| invalid("invalid-limit"))?,
        )
        .ok_or_else(|| invalid("invalid-limit"))?,
    )?;
    if let Some(context) = role.get("context") {
        keys(
            context,
            &["headroomTokens", "keepRecentTokens"],
            "unsupported-configuration",
        )?;
        for (key, value) in object(context, "unsupported-configuration")? {
            if key == "headroomTokens" {
                if !nonnegative(value) {
                    return Err(invalid("invalid-limit"));
                }
            } else {
                let n = safe_integer(value).ok_or_else(|| invalid("invalid-limit"))?;
                positive(n)?;
            }
        }
    }
    let selected = role
        .get("tools")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_else(|| vec![]);
    if role.get("tools").is_some_and(|v| !v.is_array()) {
        return Err(invalid("invalid-tools"));
    }
    let validate_names = |names: &[Value]| -> Result<()> {
        let mut seen = std::collections::BTreeSet::new();
        for name in names {
            let name = name.as_str().ok_or_else(|| invalid("invalid-tools"))?;
            identifier(name, false)?;
            if !seen.insert(name) {
                return Err(invalid("invalid-tools"));
            }
        }
        Ok(())
    };
    validate_names(&selected)?;
    if generation && !selected.is_empty() {
        return Err(invalid("tool-outside-channel"));
    }
    Ok(())
}

fn build_channel(kind: Kind, input: Value, handler: Arc<dyn Handler>) -> Result<Channel> {
    if kind == Kind::Generation && input.get("tools").is_some() {
        return Err(invalid("unsupported-configuration"));
    }
    let mut config = normalized_base(input)?;
    let allowed_limits: &[&str] = match kind {
        Kind::Generation => &[
            "timeoutMs",
            "requestTimeoutMs",
            "maxAttempts",
            "headroomTokens",
        ],
        Kind::Interactive => &[
            "timeoutMs",
            "requestTimeoutMs",
            "maxAttempts",
            "headroomTokens",
            "maxModelCalls",
            "maxToolCalls",
            "maxToolAttempts",
            "toolTimeoutMs",
            "maxQueuedInputs",
        ],
        Kind::Workflow => &[
            "timeoutMs",
            "requestTimeoutMs",
            "maxAttempts",
            "headroomTokens",
            "maxModelCalls",
            "maxToolCalls",
            "maxToolAttempts",
            "toolTimeoutMs",
            "maxTransitions",
        ],
        Kind::Loop => &[
            "timeoutMs",
            "requestTimeoutMs",
            "maxAttempts",
            "headroomTokens",
            "maxModelCalls",
            "maxToolCalls",
            "maxToolAttempts",
            "toolTimeoutMs",
            "maxTransitions",
        ],
    };
    validate_limit_values(&config["limits"], allowed_limits)?;
    let channel_tools = config["tools"].as_array().unwrap().clone();
    match kind {
        Kind::Generation => {
            keys(
                &config,
                &[
                    "name",
                    "version",
                    "instructions",
                    "knowledge",
                    "tools",
                    "limits",
                    "generate",
                    "configuration",
                ],
                "unsupported-configuration",
            )?;
            if !channel_tools.is_empty() {
                return Err(invalid("invalid-channel"));
            }
            let generate = config
                .get("generate")
                .ok_or_else(|| invalid("invalid-channel"))?;
            keys(
                generate,
                &["model", "instructions", "sampling", "context"],
                "unsupported-configuration",
            )?;
            validate_role(generate, &[], true)?;
        }
        Kind::Interactive => {
            keys(
                &config,
                &[
                    "name",
                    "version",
                    "instructions",
                    "knowledge",
                    "tools",
                    "limits",
                    "conversation",
                    "configurations",
                    "delegation",
                    "configuration",
                ],
                "unsupported-configuration",
            )?;
            if config.get("configurations").is_some() {
                return Err(invalid("invalid-channel"));
            }
            let role = config
                .get("conversation")
                .cloned()
                .ok_or_else(|| invalid("invalid-channel"))?;
            validate_role(&role, &channel_tools, false)?;
            config.as_object_mut().unwrap().remove("conversation");
            config
                .as_object_mut()
                .unwrap()
                .insert("configurations".into(), json!({"main":role}));
        }
        Kind::Workflow | Kind::Loop => {
            let is_loop = kind == Kind::Loop;
            let mut allowed = vec![
                "name",
                "version",
                "instructions",
                "knowledge",
                "tools",
                "limits",
                "configurations",
                "execute",
                "delegation",
                "configuration",
            ];
            if is_loop {
                allowed.push("intervalMs");
            }
            keys(&config, &allowed, "unsupported-configuration")?;
            if is_loop {
                let interval = config
                    .get("intervalMs")
                    .and_then(safe_integer)
                    .ok_or_else(|| invalid("invalid-limit"))?;
                positive(interval)?;
            }
            let nested_configurations = if let Some(execute) = config.get("execute") {
                keys(execute, &["configurations"], "unsupported-configuration")?;
                execute.get("configurations").cloned()
            } else {
                None
            };
            if config.get("configurations").is_some() && nested_configurations.is_some() {
                return Err(invalid("invalid-channel"));
            }
            if config.get("execute").is_some() {
                config.as_object_mut().unwrap().remove("execute");
            }
            let configurations = nested_configurations
                .or_else(|| config.get("configurations").cloned())
                .unwrap_or_else(|| json!({}));
            let configurations = object(&configurations, "invalid-workflow")?;
            for (name, role) in configurations {
                identifier(name, false)?;
                validate_role(role, &channel_tools, false)?;
            }
            config.as_object_mut().unwrap().insert(
                "configurations".into(),
                Value::Object(configurations.clone()),
            );
        }
    }
    if let Some(delegation) = config.get("delegation") {
        keys(
            delegation,
            &["targets", "maxGeneration", "maxChildren"],
            "invalid-delegation",
        )?;
        safe_integer(&delegation["maxGeneration"]).ok_or_else(|| invalid("invalid-limit"))?;
        positive(
            safe_integer(&delegation["maxChildren"]).ok_or_else(|| invalid("invalid-limit"))?,
        )?;
        let targets = object(&delegation["targets"], "invalid-delegation")?;
        for (name, role) in targets {
            identifier(name, false)?;
            validate_role(role, &channel_tools, false)?;
            if role.get("end").is_none() {
                return Err(invalid("missing-end-schema"));
            }
        }
    }
    if let Some(delegation) = config.get_mut("delegation") {
        for field in ["maxGeneration", "maxChildren"] {
            delegation[field] = json!(safe_integer(&delegation[field]).unwrap());
        }
    }
    crate::core::records::options::validate_declaration(
        config.get("configuration").unwrap_or(&Value::Null),
        &config,
        kind.as_str(),
    )?;
    Ok(Channel {
        kind,
        config,
        handler,
    })
}

pub fn define_generation_channel(config: Value, handler: Arc<dyn Handler>) -> Result<Channel> {
    build_channel(Kind::Generation, config, handler)
}
pub fn define_workflow_channel(config: Value, handler: Arc<dyn Handler>) -> Result<Channel> {
    build_channel(Kind::Workflow, config, handler)
}
pub fn define_interactive_channel(config: Value, handler: Arc<dyn Handler>) -> Result<Channel> {
    build_channel(Kind::Interactive, config, handler)
}
pub fn define_loop_channel(config: Value, handler: Arc<dyn Handler>) -> Result<Channel> {
    build_channel(Kind::Loop, config, handler)
}
