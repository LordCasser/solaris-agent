//! Shared mock protocol and provider helpers for Rust Layers 1–5 integration tests.

#![allow(dead_code)]

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{Error, ModelStream, Protocol, Result};

pub fn default_provider() -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [
            {
                "id": "fast",
                "contextTokens": 32768,
                "maxOutputTokens": 4096,
                "reasoningEfforts": ["low", "medium", "high"],
            },
            {
                "id": "smart",
                "contextTokens": 128000,
                "maxOutputTokens": 8192,
                "reasoningEfforts": ["low", "medium", "high"],
            },
            {
                "id": "compact",
                "contextTokens": 65536,
                "maxOutputTokens": 2048,
            }
        ],
    })
}

pub type ScriptFn = Arc<dyn Fn(Value) -> Result<Value> + Send + Sync>;

pub struct MockProtocol {
    queue: Mutex<VecDeque<Result<Value>>>,
    handler: Option<ScriptFn>,
    pub requests: Mutex<Vec<Value>>,
}

impl MockProtocol {
    pub fn from_responses(responses: Vec<Value>) -> Arc<Self> {
        Arc::new(Self {
            queue: Mutex::new(responses.into_iter().map(Ok).collect()),
            handler: None,
            requests: Mutex::new(Vec::new()),
        })
    }

    pub fn from_fn(f: impl Fn(Value) -> Result<Value> + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            queue: Mutex::new(VecDeque::new()),
            handler: Some(Arc::new(f)),
            requests: Mutex::new(Vec::new()),
        })
    }

    pub fn call_count(&self) -> usize {
        self.requests.lock().unwrap().len()
    }
}

#[async_trait]
impl Protocol for MockProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream> {
        self.requests.lock().unwrap().push(request.clone());
        let item = if let Some(ref h) = self.handler {
            h(request)
        } else {
            self.queue
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| Ok(json!({"text": "default-ok", "stop": "stop"})))
        }?;

        let mut ev = item;
        if ev.get("type").is_none() {
            ev["type"] = json!("result");
        }
        if ev.get("usage").is_none() {
            ev["usage"] = json!({"input": 10, "output": 5});
            if ev.get("finalFields").is_none() {
                ev["finalFields"] = json!(["input", "output"]);
            }
        }
        let text_delta = ev["text"].as_str().unwrap_or("").to_owned();
        let mut events = Vec::new();
        if !text_delta.is_empty() {
            events.push(Ok(json!({"type": "delta", "kind": "text", "text": text_delta})));
        }
        events.push(Ok(ev));
        Ok(Box::pin(futures_util::stream::iter(events)))
    }
}

pub fn text_reply(text: &str) -> Value {
    json!({"text": text, "stop": "stop", "usage": {"input": 10, "output": 5}, "finalFields": ["input", "output"]})
}

pub fn tool_reply(calls: Vec<Value>) -> Value {
    json!({"text": "", "stop": "tools", "toolCalls": calls, "usage": {"input": 10, "output": 5}, "finalFields": ["input", "output"]})
}

pub fn err_code(err: Error) -> String {
    err.code
}
