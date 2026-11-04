//! Tool declarations: host or MCP handlers bound per session, with compiled
//! JSON Schema validation for model-facing arguments.

use std::sync::Arc;

use async_trait::async_trait;
use jsonschema::Validator;
use serde_json::{Value, json};

use crate::definitions::{identifier, invalid, keys, positive, safe_integer};
use crate::error::Result;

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
    pub configuration_key: String,
    pub generation: u64,
    pub parent_conversation_id: Option<String>,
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
