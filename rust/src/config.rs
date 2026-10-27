use std::sync::Arc;

use async_trait::async_trait;
use jsonschema::Validator;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::{
    core::WorkflowContext,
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

fn invalid(code: &str) -> Error {
    Error::new(code, 400)
}
fn object<'a>(value: &'a Value, code: &str) -> Result<&'a Map<String, Value>> {
    value.as_object().ok_or_else(|| invalid(code))
}
fn string<'a>(value: &'a Value, key: &str, code: &str) -> Result<&'a str> {
    value
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| invalid(code))
}

fn keys(value: &Value, allowed: &[&str], code: &str) -> Result<()> {
    if object(value, code)?
        .keys()
        .any(|key| !allowed.contains(&key.as_str()))
    {
        return Err(invalid("unsupported-configuration"));
    }
    Ok(())
}

pub fn identifier(value: &str, request: bool) -> Result<()> {
    let valid = if request {
        !value.is_empty()
            && value.len() <= 128
            && value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
            && value != "."
            && value != ".."
    } else {
        !value.is_empty()
            && value.len() <= 64
            && value.as_bytes()[0].is_ascii_alphanumeric()
            && value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
    };
    if valid {
        Ok(())
    } else {
        Err(invalid(if request {
            "invalid-request-id"
        } else {
            "invalid-channel-id"
        }))
    }
}

pub fn session_id(value: &str) -> Result<()> {
    let valid = value.len() == 36
        && value.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => b.is_ascii_digit() || (b'a'..=b'f').contains(&b),
        });
    if valid {
        Ok(())
    } else {
        Err(invalid("invalid-session-id"))
    }
}

pub fn positive(value: u64) -> Result<()> {
    if value == 0 || value > 9_007_199_254_740_991 {
        Err(invalid("invalid-limit"))
    } else {
        Ok(())
    }
}

fn nonnegative(value: &Value) -> bool {
    safe_integer(value).is_some()
}

pub(crate) fn safe_integer(value: &Value) -> Option<u64> {
    value
        .as_u64()
        .filter(|n| *n <= 9_007_199_254_740_991)
        .or_else(|| {
            value
                .as_f64()
                .filter(|n| {
                    n.is_finite() && *n >= 0.0 && n.fract() == 0.0 && *n <= 9_007_199_254_740_991.0
                })
                .map(|n| n as u64)
        })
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

fn validate_role(role: &Value, channel_tools: &[Value], generation: bool) -> Result<()> {
    keys(
        role,
        &[
            "model",
            "instructions",
            "sampling",
            "context",
            "tools",
            "modelTools",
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
    let visible = role
        .get("modelTools")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_else(|| selected.clone());
    if role.get("tools").is_some_and(|v| !v.is_array())
        || role.get("modelTools").is_some_and(|v| !v.is_array())
    {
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
    validate_names(&visible)?;
    if (generation && (!selected.is_empty() || !visible.is_empty()))
        || visible.iter().any(|v| !selected.contains(v))
        || selected.iter().any(|v| !channel_tools.contains(v))
    {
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
                    "roles",
                    "delegation",
                    "configuration",
                ],
                "unsupported-configuration",
            )?;
            if config.get("roles").is_some() {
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
                .insert("roles".into(), json!({"main":role}));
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
                "roles",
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
            let nested_roles = if let Some(execute) = config.get("execute") {
                keys(execute, &["roles"], "unsupported-configuration")?;
                execute.get("roles").cloned()
            } else {
                None
            };
            if config.get("roles").is_some() && nested_roles.is_some() {
                return Err(invalid("invalid-channel"));
            }
            if config.get("execute").is_some() {
                config.as_object_mut().unwrap().remove("execute");
            }
            let roles = nested_roles
                .or_else(|| config.get("roles").cloned())
                .unwrap_or_else(|| json!({}));
            let roles = object(&roles, "invalid-workflow")?;
            for (name, role) in roles {
                identifier(name, false)?;
                validate_role(role, &channel_tools, false)?;
            }
            config
                .as_object_mut()
                .unwrap()
                .insert("roles".into(), Value::Object(roles.clone()));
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
    crate::session_configuration::validate_declaration(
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

pub(crate) fn model_parts(model: &Value) -> Result<(&str, &str)> {
    model
        .as_str()
        .and_then(|key| key.split_once('/'))
        .filter(|(provider, model)| !provider.is_empty() && !model.is_empty())
        .ok_or_else(|| invalid("invalid-model"))
}

pub fn validate_provider(provider: &Value) -> Result<Value> {
    keys(
        provider,
        &[
            "id",
            "type",
            "baseUrl",
            "auth",
            "models",
            "outputLimitField",
        ],
        "unsupported-configuration",
    )?;
    let id = string(provider, "id", "invalid-provider")?;
    if id.is_empty() || id.contains('/') {
        return Err(invalid("invalid-provider"));
    }
    if provider.get("type").and_then(Value::as_str) != Some("chat-completions") {
        return Err(invalid("unsupported-provider"));
    }
    let base = string(provider, "baseUrl", "invalid-provider-url")?;
    let url = reqwest::Url::parse(base).map_err(|_| invalid("invalid-provider-url"))?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(invalid("invalid-provider-url"));
    }
    let auth = provider
        .get("auth")
        .ok_or_else(|| invalid("invalid-auth"))?;
    keys(auth, &["scheme", "credentialRef"], "invalid-auth")?;
    if !matches!(
        auth.get("scheme").and_then(Value::as_str),
        Some("bearer" | "x-api-key")
    ) || !auth
        .get("credentialRef")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.is_empty())
    {
        return Err(invalid("invalid-auth"));
    }
    if provider
        .get("outputLimitField")
        .is_some_and(|v| !matches!(v.as_str(), Some("max_tokens" | "max_completion_tokens")))
    {
        return Err(invalid("invalid-output-limit-field"));
    }
    let models = provider
        .get("models")
        .and_then(Value::as_array)
        .filter(|m| !m.is_empty())
        .ok_or_else(|| invalid("invalid-models"))?;
    let mut ids = std::collections::BTreeSet::new();
    for model in models {
        keys(
            model,
            &["id", "wireModelId", "contextTokens", "maxOutputTokens"],
            "unsupported-configuration",
        )?;
        let id = model
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| invalid("invalid-model"))?;
        if !ids.insert(id) {
            return Err(invalid("invalid-models"));
        }
        if model
            .get("wireModelId")
            .is_some_and(|v| v.as_str().is_none_or(str::is_empty))
        {
            return Err(invalid("invalid-model"));
        }
        for key in ["contextTokens", "maxOutputTokens"] {
            positive(
                model
                    .get(key)
                    .and_then(safe_integer)
                    .ok_or_else(|| invalid("invalid-limit"))?,
            )?;
        }
    }
    Ok(provider.clone())
}

#[async_trait]
pub trait ToolHandler: Send + Sync {
    fn parse_arguments(&self, value: Value) -> Result<Value> {
        Ok(value)
    }
    async fn execute(&self, args: Value, ctx: ToolContext) -> Result<Value>;
    async fn bind(&self, _ctx: ToolContext) -> Result<Option<Box<dyn BoundTool>>> {
        Ok(None)
    }
    fn to_model(&self, value: Value) -> Result<String> {
        match value {
            Value::String(text) => Ok(text),
            value => serde_json::to_string(&value).map_err(|_| invalid("invalid-json")),
        }
    }
}

#[async_trait]
pub trait BoundTool: Send {
    async fn execute(&mut self, args: Value) -> Result<Value>;
    async fn close(&mut self) -> Result<()>;
}

#[derive(Clone)]
pub struct ToolContext {
    pub principal: Value,
    pub channel: String,
    pub session_id: String,
    pub conversation_id: String,
    pub turn_id: String,
    pub call_ref: String,
    pub deadline_at: u64,
    pub signal: tokio::sync::watch::Receiver<bool>,
}

#[derive(Clone)]
pub struct Tool {
    pub spec: Value,
    pub handler: Arc<dyn ToolHandler>,
    validator: Arc<Validator>,
}

impl Tool {
    pub fn new(mut spec: Value, handler: Arc<dyn ToolHandler>) -> Result<Self> {
        keys(
            &spec,
            &[
                "name",
                "description",
                "parameters",
                "parallel",
                "replay",
                "sources",
                "maxModelOutputBytes",
                "mcp",
            ],
            "unsupported-configuration",
        )?;
        let map = spec
            .as_object_mut()
            .ok_or_else(|| invalid("invalid-tool"))?;
        let name = map
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("invalid-tool"))?;
        identifier(name, false)?;
        if matches!(name, "read_artifact" | "end") || system_tool_name(name) {
            return Err(invalid("reserved-tool-name"));
        }
        if !map.get("description").is_some_and(Value::is_string) {
            return Err(invalid("invalid-tool"));
        }
        if map.get("parallel").is_some_and(|v| v != false) {
            return Err(invalid("unsupported-tool-parallelism"));
        }
        let replay = map.entry("replay").or_insert(json!("never"));
        if !matches!(replay.as_str(), Some("safe" | "never")) {
            return Err(invalid("invalid-tool-replay"));
        }
        let sources = map.entry("sources").or_insert(json!([]));
        let sources = sources
            .as_array()
            .ok_or_else(|| invalid("invalid-tool-sources"))?;
        let mut unique = std::collections::BTreeSet::new();
        for source in sources {
            let source = source
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| invalid("invalid-tool-sources"))?;
            if !unique.insert(source) {
                return Err(invalid("invalid-tool-sources"));
            }
        }
        if let Some(max) = map.get("maxModelOutputBytes") {
            positive(safe_integer(max).ok_or_else(|| invalid("invalid-limit"))?)?;
        }
        let parameters = map
            .get("parameters")
            .ok_or_else(|| invalid("invalid-tool-schema"))?;
        if parameters.get("type").and_then(Value::as_str) != Some("object") {
            return Err(invalid("invalid-tool-schema"));
        }
        let mut schema = parameters.clone();
        if let Some(schema) = schema.as_object_mut() {
            schema
                .entry("$schema")
                .or_insert(json!("https://json-schema.org/draft/2020-12/schema"));
        }
        let validator =
            jsonschema::validator_for(&schema).map_err(|_| invalid("invalid-tool-schema"))?;
        Ok(Self {
            spec,
            handler,
            validator: Arc::new(validator),
        })
    }

    pub fn parse_arguments(&self, value: Value) -> Result<Value> {
        if self.validator.validate(&value).is_err() {
            return Err(invalid("invalid-tool-arguments"));
        }
        let parsed = self
            .handler
            .parse_arguments(value)
            .map_err(|_| invalid("invalid-tool-arguments"))?;
        if self.validator.validate(&parsed).is_err() {
            return Err(invalid("invalid-tool-arguments"));
        }
        Ok(parsed)
    }
}

// Intrinsic runtime controls cannot be rebound to host or MCP handlers.
pub(crate) fn system_tool_name(name: &str) -> bool {
    matches!(
        name,
        "conversation_create"
            | "conversation_observe"
            | "conversation_cancel"
            | "conversation_message"
    )
}
