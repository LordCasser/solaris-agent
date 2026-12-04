//! Single model streaming attempt with `streamIdleTimeoutMs` watchdog, strict finish
//! validation, partial usage accumulator, and pure retry backoff/event helpers (Layer 2).

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use serde_json::{Map, Value, json};

use crate::definitions::ResolvedModelRetry;
use crate::definitions::provider::{resolve_effective_provider, strip_model_transport_overrides};
use crate::errors::{Error, Result};
use crate::llm::transport_diagnostics::{
    DAY_MS, clamp_elapsed_ms, invalid_stream_error, is_retryable_model_code, public_diagnostics,
};
use crate::llm::{self, Protocol};

const VALID_USAGE_FIELDS: [&str; 5] = ["input", "output", "cacheRead", "cacheWrite", "reasoning"];

fn merge_valid_usage_fields(dest: &mut Map<String, Value>, raw: Option<&Value>) {
    let Some(u) = raw.and_then(Value::as_object) else {
        return;
    };
    for &field in &VALID_USAGE_FIELDS {
        if let Some(v) = u.get(field)
            && let Some(n) = crate::records::summary::parse_safe_nonneg_u64(v)
        {
            dest.insert(field.to_owned(), json!(n));
        }
    }
}

fn merge_final_fields(
    dest: &mut Vec<String>,
    raw: Option<&Value>,
    observed_usage: &Map<String, Value>,
) {
    let Some(arr) = raw.and_then(Value::as_array) else {
        return;
    };
    for v in arr {
        if let Some(s) = v.as_str()
            && VALID_USAGE_FIELDS.contains(&s)
            && observed_usage.contains_key(s)
            && !dest.iter().any(|x| x == s)
        {
            dest.push(s.to_owned());
        }
    }
}

/// Per-attempt streaming partial `usage` and `finalFields` tracker preserved across
/// mid-stream failures, timeouts, aborts, and future drops.
#[derive(Clone, Debug, Default)]
pub(crate) struct PartialUsage {
    pub usage: Map<String, Value>,
    pub final_fields: Vec<String>,
}

impl PartialUsage {
    pub(crate) fn record_event(&mut self, event: &Value) {
        if event["type"].as_str() != Some("usage") {
            return;
        }
        merge_valid_usage_fields(&mut self.usage, event.get("usage"));
        merge_final_fields(&mut self.final_fields, event.get("finalFields"), &self.usage);
    }

    pub(crate) fn snapshot(&self) -> (Option<Value>, Vec<String>) {
        let usage = if self.usage.is_empty() {
            None
        } else {
            Some(Value::Object(self.usage.clone()))
        };
        (usage, self.final_fields.clone())
    }
}

/// Closed retry eligibility predicate for a model attempt error.
pub(crate) fn is_retryable_model_error(err: &Error) -> bool {
    err.is_model_error && err.retryable && is_retryable_model_code(&err.code)
}

fn next_jitter_unit() -> f64 {
    static COUNTER: AtomicU64 = AtomicU64::new(1);
    let c = COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut h = RandomState::new().build_hasher();
    h.write_u64(c);
    let mut z = h.finish().wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^= z >> 31;
    ((z >> 11) as f64) * (1.0 / ((1u64 << 53) as f64))
}

/// Compute bounded backoff delay after `failed_attempt` (`k >= 1`) with `[0.5, 1.0]` equal jitter
/// and `Retry-After` respect (`min(maxDelayMs, max(jittered, retryAfterMs))`).
pub(crate) fn compute_retry_delay_ms(
    policy: &ResolvedModelRetry,
    failed_attempt: u64,
    retry_after_ms: u64,
) -> u64 {
    let shift = u32::try_from(failed_attempt.saturating_sub(1)).unwrap_or(u32::MAX);
    let mult = 1u64.checked_shl(shift).unwrap_or(u64::MAX);
    let exp_base = policy
        .max_delay_ms
        .min(policy.initial_delay_ms.saturating_mul(mult));
    let jittered = if exp_base == 0 {
        0
    } else {
        ((exp_base as f64) * (0.5 + 0.5 * next_jitter_unit())).floor() as u64
    };
    policy.max_delay_ms.min(jittered.max(retry_after_ms))
}

/// Construct the 17th WatchStream transient event `attempt_retry`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_attempt_retry_event(
    commit_seq: u64,
    conversation_id: &str,
    turn_id: Option<&str>,
    request_ref: &str,
    purpose: &str,
    model: &str,
    failed_attempt: u64,
    max_attempts: u32,
    delay_ms: u64,
    code: &str,
    had_delta: bool,
    raw_details: Option<&Value>,
) -> Value {
    let mut ev = json!({
        "type": "attempt_retry",
        "commitSeq": commit_seq,
        "conversationId": conversation_id,
        "requestRef": request_ref,
        "purpose": purpose,
        "model": model,
        "failedAttempt": failed_attempt,
        "nextAttempt": failed_attempt + 1,
        "maxAttempts": max_attempts,
        "delayMs": delay_ms,
        "code": code,
        "hadDelta": purpose == "turn" && had_delta,
    });
    if purpose == "turn"
        && let Some(tid) = turn_id.filter(|s| !s.is_empty())
    {
        ev["turnId"] = json!(tid);
    }
    if let Some(sanitized) = public_diagnostics(code, raw_details) {
        ev["details"] = sanitized;
    }
    ev
}

fn stream_idle_timeout_error(limit_ms: u64, started: Instant) -> Error {
    Error::model("stream-idle-timeout", true).with_details(json!({
        "limit": limit_ms.clamp(1, DAY_MS),
        "elapsedMs": clamp_elapsed_ms(started),
    }))
}

#[cfg(test)]
pub(crate) fn test_stream_idle_timeout_error(limit_ms: u64, started: Instant) -> Error {
    stream_idle_timeout_error(limit_ms, started)
}

fn validate_result_block(block: &Value) -> Result<()> {
    let Some(obj) = block.as_object() else {
        return Err(invalid_stream_error("invalid-content-block"));
    };
    if !obj.get("text").is_some_and(Value::is_string) {
        return Err(invalid_stream_error("invalid-content-block"));
    }
    match obj.get("type").and_then(Value::as_str) {
        Some("text") => {
            if obj.keys().any(|k| !matches!(k.as_str(), "type" | "text")) {
                return Err(invalid_stream_error("invalid-content-block"));
            }
            Ok(())
        }
        Some("reasoning") => {
            for (k, v) in obj {
                match k.as_str() {
                    "type" | "text" => {}
                    "signature"
                    | "redactedData"
                    | "encryptedContent"
                    | "reasoningId"
                    | "reasoningSummary" => {
                        if !v.as_str().is_some_and(|s| !s.is_empty()) {
                            return Err(invalid_stream_error("invalid-content-block"));
                        }
                    }
                    "reasoningFormat" => {
                        if !matches!(v.as_str(), Some("content" | "summary")) {
                            return Err(invalid_stream_error("invalid-content-block"));
                        }
                    }
                    _ => return Err(invalid_stream_error("invalid-content-block")),
                }
            }
            Ok(())
        }
        _ => Err(invalid_stream_error("invalid-content-block")),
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
    let attempt_started = Instant::now();
    let effective_provider = resolve_effective_provider(provider, model_entry);
    let stripped_entry = strip_model_transport_overrides(model_entry);
    let req = json!({
        "provider": effective_provider,
        "payload": payload,
        "secret": secret,
    });
    // P2-7: Bound connect/header stream open by stream_idle_timeout_ms too!
    let open_fut = async {
        match protocol {
            Some(p) => p.stream_with_entry(req, &stripped_entry).await,
            None => llm::stream_selected(req, &stripped_entry).await,
        }
    };
    let mut stream = if let Some(ms) = stream_idle_timeout_ms {
        match tokio::time::timeout(Duration::from_millis(ms), open_fut).await {
            Ok(res) => res?,
            Err(_) => return Err(stream_idle_timeout_error(ms, attempt_started)),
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
                Err(_) => return Err(stream_idle_timeout_error(ms, attempt_started)),
            }
        } else {
            stream.next().await
        };
        let Some(item) = next_item else {
            break;
        };
        let event = item?;
        if !event.is_object() {
            return Err(invalid_stream_error("invalid-result-shape"));
        }
        if event["type"] == "delta" {
            if let Some(t) = event.get("text").filter(|v| !v.is_null())
                && !t.is_string()
            {
                return Err(invalid_stream_error("invalid-result-shape"));
            }
            if let Some(k) = event.get("kind").filter(|v| !v.is_null())
                && !matches!(k.as_str(), Some("text" | "reasoning"))
            {
                return Err(invalid_stream_error("invalid-result-shape"));
            }
        }
        if event["type"] == "usage" {
            merge_valid_usage_fields(&mut last_usage, event.get("usage"));
            merge_final_fields(&mut final_fields, event.get("finalFields"), &last_usage);
        }
        if let Some(cb) = on_event {
            cb(&event);
        }
        if event["type"] == "result" {
            result_event = Some(event);
        }
    }

    let res = result_event.ok_or_else(|| {
        Error::model("incomplete-stream", true).with_details(json!({
            "elapsedMs": clamp_elapsed_ms(attempt_started),
        }))
    })?;
    let stop = res["stop"]
        .as_str()
        .filter(|s| matches!(*s, "stop" | "tools" | "length"))
        .ok_or_else(|| invalid_stream_error("invalid-result-shape"))?
        .to_owned();
    let tool_calls = match res.get("toolCalls") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(arr)) => arr.clone(),
        Some(_) => return Err(invalid_stream_error("invalid-result-shape")),
    };
    // P0-4: stop == "tools" MUST carry at least one declared tool call!
    if stop == "tools" && tool_calls.is_empty() {
        return Err(invalid_stream_error("empty-tool-stop"));
    }
    let text = res
        .get("text")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid_stream_error("invalid-result-shape"))?
        .to_owned();
    let blocks = match res.get("blocks") {
        None | Some(Value::Null) => {
            if text.is_empty() {
                json!([])
            } else {
                json!([{"type": "text", "text": text}])
            }
        }
        Some(Value::Array(arr)) => {
            for block in arr {
                validate_result_block(block)?;
            }
            Value::Array(arr.clone())
        }
        Some(_) => return Err(invalid_stream_error("invalid-content-block")),
    };
    merge_valid_usage_fields(&mut last_usage, res.get("usage"));
    merge_final_fields(&mut final_fields, res.get("finalFields"), &last_usage);

    Ok(AttemptOutcome {
        text,
        blocks,
        stop,
        tool_calls,
        usage: Value::Object(last_usage),
        final_fields,
    })
}
