//! Single model streaming attempt with streamIdleTimeoutMs watchdog and strict finish validation.

use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use serde_json::{Map, Value, json};

use crate::errors::{Error, Result};
use crate::llm::{self, Protocol};

const VALID_USAGE_FIELDS: [&str; 5] = ["input", "output", "cacheRead", "cacheWrite", "reasoning"];

fn merge_final_fields(dest: &mut Vec<String>, raw: Option<&Value>) {
    let Some(arr) = raw.and_then(Value::as_array) else {
        return;
    };
    for v in arr {
        if let Some(s) = v.as_str()
            && VALID_USAGE_FIELDS.contains(&s)
            && !dest.iter().any(|x| x == s)
        {
            dest.push(s.to_owned());
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct AttemptOutcome {
    pub text: String,
    pub blocks: Value,
    pub stop: String,
    pub tool_calls: Vec<Value>,
    pub usage: Value,
    pub final_fields: Vec<String>,
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_model_attempt(
    protocol: Option<&Arc<dyn Protocol>>,
    provider: &Value,
    model_entry: &Value,
    payload: &Value,
    secret: &str,
    stream_idle_timeout_ms: Option<u64>,
    on_event: Option<&(dyn Fn(&Value) + Send + Sync)>,
) -> Result<AttemptOutcome> {
    let req = json!({
        "provider": provider,
        "payload": payload,
        "secret": secret,
    });
    // P2-7: Bound connect/header stream open by stream_idle_timeout_ms too!
    let open_fut = async {
        match protocol {
            Some(p) => p.stream(req).await,
            None => llm::stream_selected(req, model_entry).await,
        }
    };
    let mut stream = if let Some(ms) = stream_idle_timeout_ms {
        match tokio::time::timeout(Duration::from_millis(ms), open_fut).await {
            Ok(res) => res?,
            Err(_) => return Err(Error::model("stream-idle-timeout", true)),
        }
    } else {
        open_fut.await?
    };

    let mut result_event: Option<Value> = None;
    let mut last_usage = Map::new();
    let mut final_fields: Vec<String> = Vec::new();

    loop {
        let next_item = if let Some(ms) = stream_idle_timeout_ms {
            match tokio::time::timeout(Duration::from_millis(ms), stream.next()).await {
                Ok(item) => item,
                Err(_) => return Err(Error::model("stream-idle-timeout", true)),
            }
        } else {
            stream.next().await
        };
        let Some(item) = next_item else {
            break;
        };
        let event = item?;
        if !event.is_object() {
            return Err(Error::model("invalid-stream", false));
        }
        if event["type"] == "usage" {
            if let Some(u) = event["usage"].as_object() {
                for (k, v) in u {
                    last_usage.insert(k.clone(), v.clone());
                }
            }
            merge_final_fields(&mut final_fields, event.get("finalFields"));
        }
        if let Some(cb) = on_event {
            cb(&event);
        }
        if event["type"] == "result" {
            result_event = Some(event);
        }
    }

    let res = result_event.ok_or_else(|| Error::model("incomplete-stream", true))?;
    let stop = res["stop"]
        .as_str()
        .filter(|s| matches!(*s, "stop" | "tools" | "length"))
        .ok_or_else(|| Error::model("invalid-stream", false))?
        .to_owned();
    let tool_calls = res
        .get("toolCalls")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    // P0-4: stop == "tools" MUST carry at least one declared tool call!
    if stop == "tools" && tool_calls.is_empty() {
        return Err(Error::model("invalid-stream", false));
    }
    let text = res
        .get("text")
        .and_then(Value::as_str)
        .ok_or_else(|| Error::model("invalid-stream", false))?
        .to_owned();
    let blocks = match res.get("blocks") {
        Some(b) if b.is_array() => b.clone(),
        _ => {
            if text.is_empty() {
                json!([])
            } else {
                json!([{"type": "text", "text": text}])
            }
        }
    };
    if let Some(u) = res.get("usage").and_then(Value::as_object) {
        for (k, v) in u {
            last_usage.insert(k.clone(), v.clone());
        }
    }
    merge_final_fields(&mut final_fields, res.get("finalFields"));

    Ok(AttemptOutcome {
        text,
        blocks,
        stop,
        tool_calls,
        usage: Value::Object(last_usage),
        final_fields,
    })
}
