//! Shared L2 wire transport helpers: HTTP SSE opener, unified error envelope classification,
//! strict JSON object frame parsing, idempotent tool identity merging, semantic/stream limits,
//! and generic [`run_sse_stream`] driver.
//!
//! Zero `unsafe`. Zero protocol-specific decoding logic; decouples `openai_responses` and
//! `anthropic_messages` completely from `chat_completions`.

use std::time::Instant;

use async_stream::try_stream;
use reqwest::{
    Url,
    header::{ACCEPT, CONTENT_TYPE, HeaderMap, HeaderName, RETRY_AFTER},
};
use serde_json::{Map, Value, json};

use super::proxy::{TransportClient, resolve_env_proxy_for_url};
use super::sse::{FRAME_LIMIT, SseError, SseEvent, SseParser};
use super::transport_diagnostics::{
    MAX_RAW_BODY_BYTES, TransportExtra, bound_raw_header_value, bound_upstream_message,
    clamp_bytes, clamp_elapsed_ms, emit_transport_diagnostic, format_error_cause,
    invalid_stream_error, parse_retry_after_ms, truncate_utf8_bytes,
};
use super::usage::safe_non_negative_int;
use crate::{
    errors::{Error, Result, UpstreamRawError},
    llm::ModelStream,
};

const MIB: u64 = 1024 * 1024;
const SEMANTIC_FLOOR: u64 = MIB;
const SEMANTIC_CAP: u64 = 8 * MIB;
const TRANSPORT_FLOOR: u64 = 4 * MIB;
const TRANSPORT_CAP: u64 = 64 * MIB;

/// Transport byte accounting feeds at most 8 KiB sub-chunks so earlier frames (e.g. `usage`)
/// are decoded before trailing bytes cross `stream_limit`.
pub(crate) const STREAM_CHUNK: usize = 8192;

/// Maximum number of tool calls permitted in a single model reply across all 3 protocols.
pub(crate) const MAX_TOOL_CALLS: usize = 64;

/// 2xx non-SSE diagnostic cap (64 KiB; 1 extra byte is read solely to detect truncation).
pub(crate) const NON_SSE_LIMIT: usize = MAX_RAW_BODY_BYTES;

/// Precedence order for upstream request tracing headers attached to [`UpstreamRawError::request_id`].
const REQUEST_ID_HEADERS: [&str; 5] = [
    "x-request-id",
    "request-id",
    "openai-request-id",
    "anthropic-request-id",
    "cf-ray",
];

fn extract_header_value(headers: &HeaderMap, name: HeaderName) -> Option<String> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .and_then(bound_raw_header_value)
}

fn extract_request_id(headers: &HeaderMap) -> Option<String> {
    for &name in &REQUEST_ID_HEADERS {
        if let Some(val) = headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .and_then(bound_raw_header_value)
        {
            return Some(val);
        }
    }
    None
}

fn extract_raw_body_from_bytes(buf: &[u8], already_truncated: bool) -> (Option<String>, bool) {
    let truncated = already_truncated || buf.len() > MAX_RAW_BODY_BYTES;
    let sample = &buf[..buf.len().min(MAX_RAW_BODY_BYTES)];
    if sample.is_empty() {
        return (None, truncated);
    }
    let body = match std::str::from_utf8(sample) {
        Ok(text) => text.to_owned(),
        Err(err)
            if truncated
                && err.error_len().is_none()
                && err.valid_up_to() + 3 >= sample.len() =>
        {
            std::str::from_utf8(&sample[..err.valid_up_to()])
                .unwrap_or("")
                .to_owned()
        }
        Err(_) => {
            let lossy = String::from_utf8_lossy(sample);
            truncate_utf8_bytes(&lossy, MAX_RAW_BODY_BYTES).to_owned()
        }
    };
    if body.is_empty() {
        (None, truncated)
    } else {
        (Some(body), truncated)
    }
}

fn extract_raw_body_from_str(text: &str) -> (Option<String>, bool) {
    if text.is_empty() {
        return (None, false);
    }
    let truncated = text.len() > MAX_RAW_BODY_BYTES;
    let bounded = truncate_utf8_bytes(text, MAX_RAW_BODY_BYTES);
    if bounded.is_empty() {
        (None, truncated)
    } else {
        (Some(bounded.to_owned()), truncated)
    }
}

fn parse_full_json_bytes(buf: &[u8]) -> Option<Value> {
    let stripped = buf.strip_prefix(b"\xef\xbb\xbf").unwrap_or(buf);
    serde_json::from_slice::<Value>(stripped).ok()
}

const CONTEXT_OVERFLOW_CODES: [&str; 3] = [
    "context_length_exceeded",
    "context_overflow",
    "model_context_window_exceeded",
];

const GENERIC_OVERFLOW_ERROR_TYPES: [&str; 5] = [
    "invalid_request_error",
    "invalid_request",
    "request_too_large",
    "bad_request",
    "api_error",
];

const HIGH_CONFIDENCE_OVERFLOW_PHRASES: [&str; 8] = [
    "context length exceeded",
    "maximum context length",
    "prompt is too long",
    "exceeds the context window",
    "exceeds context limit",
    "exceed context limit",
    "context window exceeded",
    "input is too long",
];

const GUARDED_OVERFLOW_PHRASES: [&str; 3] = [
    "too many tokens",
    "token limit exceeded",
    "request too large",
];

const SIZE_GUARDED_OVERFLOW_PHRASES: [&str; 2] = [
    "request exceeds the maximum size",
    "request size exceeds",
];

const CONTEXT_EVIDENCE_WORDS: [&str; 3] = ["token", "context", "prompt"];

const OVERFLOW_EXCLUSION_GUARDS: [&str; 8] = [
    "per minute",
    "tpm",
    "rpm",
    "daily",
    "quota",
    "max_tokens",
    "max_output_tokens",
    "max_completion_tokens",
];

/// ASCII case-insensitive classifier for common upstream context-overflow error messages.
///
/// Classification uses the parsed in-memory message; bounded unredacted upstream diagnostics
/// (`<= 4096` UTF-8 bytes) are attached separately via [`extract_upstream_object`].
pub(crate) fn is_context_overflow_message(msg: &str) -> bool {
    if msg.is_empty() {
        return false;
    }
    let lower = msg.to_ascii_lowercase();
    // 1. Global upfront exclusion guard prevents rate-limit, quota, and max-output-token errors
    //    from being misclassified as `context-overflow` even if they share generic phrasing.
    if OVERFLOW_EXCLUSION_GUARDS
        .iter()
        .any(|guard| lower.contains(guard))
    {
        return false;
    }
    // 2. High-confidence context-window overflow phrases & explicit token comparison patterns.
    if HIGH_CONFIDENCE_OVERFLOW_PHRASES
        .iter()
        .any(|phrase| lower.contains(phrase))
    {
        return true;
    }
    if lower.contains(" tokens >") && (lower.contains("maximum") || lower.contains("limit")) {
        return true;
    }
    // 3. Guarded generic overflow phrases and byte/size phrases requiring explicit token/context/prompt evidence.
    if GUARDED_OVERFLOW_PHRASES
        .iter()
        .any(|phrase| lower.contains(phrase))
    {
        return true;
    }
    if SIZE_GUARDED_OVERFLOW_PHRASES
        .iter()
        .any(|phrase| lower.contains(phrase))
        && CONTEXT_EVIDENCE_WORDS
            .iter()
            .any(|word| lower.contains(word))
    {
        return true;
    }
    false
}

fn is_overflow_eligible_error_object(
    error: &Map<String, Value>,
    is_flat_envelope: bool,
) -> bool {
    if let Some(Value::Number(num)) = error.get("code") {
        let int_code = num.as_u64().or_else(|| {
            num.as_f64()
                .filter(|f| {
                    f.is_finite()
                        && f.fract() == 0.0
                        && *f >= 0.0
                        && *f <= 9_007_199_254_740_991.0
                })
                .map(|f| f as u64)
        });
        if !matches!(int_code, Some(400 | 413)) {
            return false;
        }
    }
    let candidates = [
        error.get("code").and_then(Value::as_str),
        error.get("error_type").and_then(Value::as_str),
        error
            .get("type")
            .and_then(Value::as_str)
            .filter(|t| !(is_flat_envelope && *t == "error")),
    ];
    for cand in candidates.into_iter().flatten() {
        if cand.is_empty() || matches!(cand, "400" | "413") {
            continue;
        }
        let lower = cand.to_ascii_lowercase();
        if !GENERIC_OVERFLOW_ERROR_TYPES.contains(&lower.as_str()) {
            return false;
        }
    }
    error
        .get("message")
        .and_then(Value::as_str)
        .is_some_and(is_context_overflow_message)
}

/// Wire error token classification table, ordered consistently with [`response_error`]:
/// context-overflow first, then auth (401/403), rate-limit/concurrency (429), retryable
/// transport (>=500), and finally ambiguous non-retryable `api_error` -> `model-error`.
///
/// Explicitly excludes Gemini / Google gRPC status tokens.
pub(crate) const TOKEN_CLASSES: [(&[&str], &str, bool); 5] = [
    (&CONTEXT_OVERFLOW_CODES, "context-overflow", false),
    (
        &[
            "authentication_error",
            "permission_error",
            "invalid_api_key",
            "invalid_authentication",
            "permission_denied",
            "access_denied",
        ],
        "model-auth",
        false,
    ),
    (
        &[
            "rate_limit_exceeded",
            "rate_limit_error",
            "rate_limit",
            "too_many_requests",
            "insufficient_quota",
            "concurrency_limit",
            "concurrency_limit_exceeded",
            "concurrency_exceeded",
            "too_many_concurrent_requests",
            "concurrent_requests",
            "request_concurrency_exceeded",
        ],
        "rate-limit",
        true,
    ),
    (
        &[
            "server_error",
            "internal_error",
            "internal_server_error",
            "bad_gateway",
            "service_unavailable",
            "gateway_timeout",
            "upstream_error",
            "overloaded",
            "overloaded_error",
            "engine_overloaded",
        ],
        "transport",
        true,
    ),
    (&["api_error"], "model-error", false),
];

pub(crate) fn model_error(code: &str, retryable: bool) -> Error {
    Error::model(code, retryable)
}

/// Build a retryable `transport` error with bounded prose-free `details.transport`.
pub(crate) fn transport_error(
    source: &str,
    started: Instant,
    bytes: Option<u64>,
    status: Option<u16>,
) -> Error {
    let mut err = model_error("transport", true);
    if let Some(details) = emit_transport_diagnostic(
        source,
        started,
        TransportExtra {
            bytes: bytes.and_then(|value| i64::try_from(value).ok()),
            status: status.map(i64::from),
        },
    ) {
        err = err.with_details(details);
    }
    err
}

/// Build a retryable `incomplete-stream` error with bounded `{elapsedMs, bytes?}`.
pub(crate) fn incomplete_stream_error(started: Instant, bytes: Option<u64>) -> Error {
    let mut details = Map::new();
    details.insert("elapsedMs".into(), json!(clamp_elapsed_ms(started)));
    if let Some(b) = bytes {
        details.insert("bytes".into(), json!(clamp_bytes(b)));
    }
    model_error("incomplete-stream", true).with_details(Value::Object(details))
}

/// Parse a non-negative safe integer (`0..=2^53 - 1`), accepting whole floats like `0.0`
/// and rejecting booleans, negatives, fractionals, non-finite numbers, and values `> 2^53 - 1`.
pub(crate) fn safe_non_negative_u64(value: &Value) -> Option<u64> {
    safe_non_negative_int(value)
}

fn declared_int(value: &Value) -> Option<u64> {
    safe_non_negative_int(value).filter(|number| *number >= 1)
}

/// Match a unique catalog model entry by `wireModelId` (falling back to `id`).
///
/// Ambiguous duplicate matches return `400 invalid-model`.
pub(crate) fn unique_wire_model<'a>(
    provider: &'a Value,
    payload: &'a Value,
) -> Result<Option<&'a Value>> {
    let Some(wire) = payload.get("model").and_then(Value::as_str) else {
        return Ok(None);
    };
    let Some(models) = provider.get("models").and_then(Value::as_array) else {
        return Ok(None);
    };
    let mut found = None;
    for model in models {
        let name = model
            .get("wireModelId")
            .and_then(Value::as_str)
            .filter(|name| !name.is_empty())
            .or_else(|| model.get("id").and_then(Value::as_str));
        if name == Some(wire) {
            if found.is_some() {
                return Err(Error::new("invalid-model", 400));
            }
            found = Some(model);
        }
    }
    Ok(found)
}

/// Compute `(semantic_limit, transport_limit)` from the selected model entry and payload.
pub(crate) fn stream_limits(entry: Option<&Value>, payload: &Value) -> (u64, u64) {
    let model = entry.unwrap_or(&Value::Null);
    let max_output = model
        .get("maxOutputTokens")
        .and_then(declared_int)
        .or_else(|| payload.get("maxOutputTokens").and_then(declared_int));
    let context = model.get("contextTokens").and_then(declared_int);
    let tokens = match (max_output, context) {
        (Some(max_output), Some(context)) => max_output.min(context),
        (Some(max_output), None) => max_output,
        (None, Some(context)) => context,
        (None, None) => 0,
    };
    let semantic = SEMANTIC_CAP.min(SEMANTIC_FLOOR.max(tokens.saturating_mul(4)));
    let transport = model
        .get("streamByteLimit")
        .and_then(declared_int)
        .unwrap_or_else(|| TRANSPORT_CAP.min(TRANSPORT_FLOOR.max(semantic.saturating_mul(8))));
    (semantic, transport)
}

pub(crate) fn add_semantic(total: u64, value: &str, limit: u64) -> Result<u64> {
    let total = total.saturating_add(value.len() as u64);
    if total > limit {
        return Err(model_error("model-output-too-large", false));
    }
    Ok(total)
}

/// Parse an SSE event's `data` payload strictly as a finite RFC 8259 JSON object.
pub(crate) fn parse_json_object_frame(data: &str) -> Result<Map<String, Value>> {
    match serde_json::from_str::<Value>(data) {
        Ok(Value::Object(map)) => Ok(map),
        Ok(other) => {
            let (body, truncated) = extract_raw_body_from_str(data);
            Err(
                invalid_stream_error("non-object-frame").with_raw(UpstreamRawError {
                    http_status: Some(200),
                    body,
                    truncated,
                    json: if truncated { None } else { Some(other) },
                    ..Default::default()
                }),
            )
        }
        Err(_) => {
            let (body, truncated) = extract_raw_body_from_str(data);
            Err(
                invalid_stream_error("malformed-json").with_raw(UpstreamRawError {
                    http_status: Some(200),
                    body,
                    truncated,
                    ..Default::default()
                }),
            )
        }
    }
}

/// Idempotently merge a tool call identity field (`id`, `itemId`, `callId`, or `name`).
///
/// Empty/`None` incoming values are no-ops; matching repeated values are idempotent no-ops;
/// conflicting non-empty values fail with `invalid-stream` (`conflicting-tool-identity`).
pub(crate) fn merge_tool_identity(existing: &mut String, incoming: Option<&str>) -> Result<()> {
    let Some(val) = incoming.filter(|s| !s.is_empty()) else {
        return Ok(());
    };
    if existing.is_empty() {
        existing.push_str(val);
        Ok(())
    } else if existing == val {
        Ok(())
    } else {
        Err(invalid_stream_error("conflicting-tool-identity"))
    }
}

// ==================== Unified Error Envelope Extraction & Classification ====================

#[derive(Debug, Clone, Copy)]
pub(crate) struct ExtractedError<'a> {
    pub obj: &'a Map<String, Value>,
    pub is_flat_envelope: bool,
}

/// Extract an error object from a JSON object body (never accepts top-level JSON arrays).
///
/// Precedence:
/// 1. `body.error` is an object -> `is_flat_envelope = false`
/// 2. `body.error` is a non-empty array whose first item is an object -> `is_flat_envelope = false`
/// 3. `body.errors` is a non-empty array whose first item is an object (Cloudflare/relay) -> `is_flat_envelope = false`
/// 4. `body.type == "error"` -> `is_flat_envelope = true`
/// 5. Only when `allow_flat_fallback == true` (non-2xx HTTP): `body` itself -> `is_flat_envelope = false`
pub(crate) fn extract_error_object<'a>(
    body: &'a Value,
    allow_flat_fallback: bool,
) -> Option<ExtractedError<'a>> {
    let map = body.as_object()?;
    if let Some(obj) = map.get("error").and_then(Value::as_object) {
        return Some(ExtractedError {
            obj,
            is_flat_envelope: false,
        });
    }
    if let Some(obj) = map
        .get("error")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(Value::as_object)
    {
        return Some(ExtractedError {
            obj,
            is_flat_envelope: false,
        });
    }
    if let Some(obj) = map
        .get("errors")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(Value::as_object)
    {
        return Some(ExtractedError {
            obj,
            is_flat_envelope: false,
        });
    }
    if map.get("type").and_then(Value::as_str) == Some("error") {
        return Some(ExtractedError {
            obj: map,
            is_flat_envelope: true,
        });
    }
    if allow_flat_fallback {
        return Some(ExtractedError {
            obj: map,
            is_flat_envelope: false,
        });
    }
    None
}

pub(crate) fn truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(value) => *value,
        Value::Number(value) => value.as_f64().is_some_and(|n| n != 0.0),
        Value::String(value) => !value.is_empty(),
        Value::Array(_) | Value::Object(_) => true,
    }
}

/// Detect whether an SSE JSON object frame is a wire error frame.
///
/// Matches any structured error envelope (`extract_error_object(raw, false)`) OR any truthy
/// non-null `raw.error` (preserving non-object truthy `raw.error` -> `model-error` zero details,
/// while ignoring `error: null | false | 0 | ""` and `errors: null | []`).
pub(crate) fn detect_sse_error_frame(raw: &Value) -> bool {
    extract_error_object(raw, false).is_some()
        || raw.get("error").is_some_and(truthy)
}

pub(crate) fn response_error(status: u16, code: Option<&str>) -> Error {
    if status == 407 {
        return model_error("invalid-request", false);
    }
    if code.is_some_and(|c| CONTEXT_OVERFLOW_CODES.contains(&c)) {
        model_error("context-overflow", false)
    } else if status == 401 || status == 403 {
        model_error("model-auth", false)
    } else if status == 429 {
        model_error("rate-limit", true)
    } else if status >= 500 {
        model_error("transport", true)
    } else {
        model_error("invalid-request", false)
    }
}

fn status_number(value: Option<&Value>) -> Option<u16> {
    let number = match value? {
        Value::Number(number) => number.as_u64()?,
        Value::String(text) if !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()) => {
            text.parse().ok()?
        }
        _ => return None,
    };
    u16::try_from(number)
        .ok()
        .filter(|n| (100..=599).contains(n))
}

/// Bucket classification order: `[code, error_type, type]`, skipping literal `type == "error"`
/// when `is_flat_envelope` is true.
fn token_class(error: &Map<String, Value>, is_flat_envelope: bool) -> Option<(&'static str, bool)> {
    let candidates = [
        error.get("code").and_then(Value::as_str),
        error.get("error_type").and_then(Value::as_str),
        error
            .get("type")
            .and_then(Value::as_str)
            .filter(|t| !(is_flat_envelope && *t == "error")),
    ];
    for &(tokens, code, retryable) in &TOKEN_CLASSES {
        if candidates
            .iter()
            .flatten()
            .any(|value| tokens.contains(value))
        {
            return Some((code, retryable));
        }
    }
    None
}

/// Strict controlled token shape for `details.upstream.type` and 2xx non-SSE `details.code`:
/// `^[A-Za-z0-9_.:-]{1,64}$` (NO `/`).
fn token_shaped(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 64
        && text
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b':' | b'-'))
}

fn is_all_ascii_digits(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit())
}

/// Extract bounded `{ type?, code?, message? }` from a parsed JSON error object.
///
/// - `type`: `!is_flat_envelope` reads `type` -> `error_type`; `is_flat_envelope` reads
///   `error_type` -> non-all-digits `code` (skipping envelope `"type": "error"`).
/// - `code`: non-all-digits string `code` matching `token_shaped` when distinct from `type`.
/// - `message`: trimmed non-empty string `message` else `detail`, truncated safely at a
///   UTF-8 codepoint boundary to `<= 4096` bytes with zero SDK-side redaction.
fn extract_upstream_object(error: &Map<String, Value>, is_flat_envelope: bool) -> Option<Value> {
    let ty = if is_flat_envelope {
        error
            .get("error_type")
            .and_then(Value::as_str)
            .filter(|t| token_shaped(t))
            .or_else(|| {
                error
                    .get("code")
                    .and_then(Value::as_str)
                    .filter(|t| !is_all_ascii_digits(t) && token_shaped(t))
            })
    } else {
        error
            .get("type")
            .and_then(Value::as_str)
            .filter(|t| token_shaped(t))
            .or_else(|| {
                error
                    .get("error_type")
                    .and_then(Value::as_str)
                    .filter(|t| token_shaped(t))
            })
    };
    let code = error
        .get("code")
        .and_then(Value::as_str)
        .filter(|t| !is_all_ascii_digits(t) && token_shaped(t) && Some(*t) != ty);
    let message = error
        .get("message")
        .and_then(Value::as_str)
        .and_then(bound_upstream_message)
        .or_else(|| {
            error
                .get("detail")
                .and_then(Value::as_str)
                .and_then(bound_upstream_message)
        });
    let mut out = Map::new();
    if let Some(t) = ty {
        out.insert("type".to_owned(), json!(t));
    }
    if let Some(c) = code {
        out.insert("code".to_owned(), json!(c));
    }
    if let Some(m) = message {
        out.insert("message".to_owned(), json!(m));
    }
    if out.is_empty() {
        None
    } else {
        Some(Value::Object(out))
    }
}

fn attach_upstream(err: &mut Error, upstream: Value) {
    match err.details.as_mut().and_then(Value::as_object_mut) {
        Some(map) => {
            map.insert("upstream".to_owned(), upstream);
        }
        None => {
            err.details = Some(json!({ "upstream": upstream }));
        }
    }
}

fn with_optional_upstream(mut err: Error, upstream: Option<Value>) -> Error {
    if let Some(u) = upstream {
        attach_upstream(&mut err, u);
    }
    err
}

fn with_status_and_upstream(mut err: Error, status: u16, upstream: Option<Value>) -> Error {
    let mut details = Map::new();
    details.insert("status".to_owned(), json!(status));
    if let Some(u) = upstream {
        details.insert("upstream".to_owned(), u);
    }
    err.details = Some(Value::Object(details));
    err
}

fn classify_non_sse_error_object(
    status: u16,
    error: &Map<String, Value>,
    is_flat_envelope: bool,
    started: Instant,
    bytes: u64,
) -> Error {
    let upstream = extract_upstream_object(error, is_flat_envelope);
    let exact = token_class(error, is_flat_envelope);
    if let Some((code, retryable)) = exact
        && code != "model-error"
    {
        if code == "transport" {
            return with_optional_upstream(
                transport_error("non-sse-error-token", started, Some(bytes), None),
                upstream,
            );
        }
        return with_optional_upstream(model_error(code, retryable), upstream);
    }
    if is_overflow_eligible_error_object(error, is_flat_envelope) {
        return with_optional_upstream(model_error("context-overflow", false), upstream);
    }
    if let Some((code, retryable)) = exact {
        return with_optional_upstream(model_error(code, retryable), upstream);
    }
    if let Some(embedded) = status_number(error.get("code"))
        .filter(|status| matches!(status, 401 | 403 | 429) || *status >= 500)
    {
        let failure = response_error(embedded, None);
        if failure.code == "transport" {
            return with_optional_upstream(
                transport_error(
                    "non-sse-embedded-status",
                    started,
                    Some(bytes),
                    Some(embedded),
                ),
                upstream,
            );
        }
        return with_status_and_upstream(failure, embedded, upstream);
    }
    with_optional_upstream(response_error(status, None), upstream)
}

#[cfg(test)]
pub(crate) fn error_object(
    status: u16,
    error: &Map<String, Value>,
    started: Instant,
    bytes: u64,
) -> Error {
    classify_non_sse_error_object(status, error, false, started, bytes)
}

fn classify_stream_error_object(
    error: &Map<String, Value>,
    is_flat_envelope: bool,
    started: Instant,
    bytes: u64,
) -> Error {
    let upstream = extract_upstream_object(error, is_flat_envelope);
    let exact = token_class(error, is_flat_envelope);
    if let Some((code, retryable)) = exact
        && code != "model-error"
    {
        if code == "transport" {
            return with_optional_upstream(
                transport_error("sse-error-token", started, Some(bytes), None),
                upstream,
            );
        }
        return with_optional_upstream(model_error(code, retryable), upstream);
    }
    if is_overflow_eligible_error_object(error, is_flat_envelope) {
        return with_optional_upstream(model_error("context-overflow", false), upstream);
    }
    if exact.is_none()
        && let Some(embedded) = status_number(error.get("code"))
            .filter(|status| matches!(status, 401 | 403 | 429) || *status >= 500)
    {
        let failure = response_error(embedded, None);
        if failure.code == "transport" {
            return with_optional_upstream(
                transport_error(
                    "sse-embedded-status",
                    started,
                    Some(bytes),
                    Some(embedded),
                ),
                upstream,
            );
        }
        return with_status_and_upstream(failure, embedded, upstream);
    }
    if let Some((code, retryable)) = exact {
        return with_optional_upstream(model_error(code, retryable), upstream);
    }
    // Layer 1a (`model-catalog@1.2.0`): strictly right before the unknown `model-error` fallback
    // (AFTER `token_class` including explicit `api_error`, AFTER overflow, AFTER `embeddedStatus`),
    // match exact structured `provider_protocol_error` in `[code, error_type, type_candidate]`.
    let candidates = [
        error.get("code").and_then(Value::as_str),
        error.get("error_type").and_then(Value::as_str),
        error
            .get("type")
            .and_then(Value::as_str)
            .filter(|t| !(is_flat_envelope && *t == "error")),
    ];
    if candidates
        .into_iter()
        .flatten()
        .any(|value| value == "provider_protocol_error")
    {
        return with_optional_upstream(
            transport_error("sse-error-token", started, Some(bytes), None),
            upstream,
        );
    }
    with_optional_upstream(model_error("model-error", false), upstream)
}

/// Classify an already-extracted inner error value (object or non-object) from an SSE error frame.
#[cfg(test)]
pub(crate) fn stream_error(value: &Value, started: Instant, bytes: u64) -> Error {
    let Some(error) = value.as_object() else {
        return model_error("model-error", false);
    };
    classify_stream_error_object(error, false, started, bytes)
}

/// Classify a full SSE JSON error frame using unified envelope extraction.
pub(crate) fn classify_sse_error_frame(raw: &Value, started: Instant, bytes: u64) -> Error {
    let err = if let Some(extracted) = extract_error_object(raw, false) {
        classify_stream_error_object(
            extracted.obj,
            extracted.is_flat_envelope,
            started,
            bytes,
        )
    } else if raw.get("error").is_some_and(truthy) {
        model_error("model-error", false)
    } else if let Some(obj) = raw.as_object() {
        classify_stream_error_object(obj, true, started, bytes)
    } else {
        model_error("model-error", false)
    };
    let serialized = raw.to_string();
    let (body, truncated) = extract_raw_body_from_str(&serialized);
    err.with_raw(UpstreamRawError {
        http_status: Some(200),
        body,
        truncated,
        json: if truncated { None } else { Some(raw.clone()) },
        ..Default::default()
    })
}

fn short_token(value: Option<&Value>) -> Option<&str> {
    let text = value?.as_str()?;
    token_shaped(text).then_some(text)
}

fn diagnostic_code(parsed: Option<&Value>) -> Option<&str> {
    let fields = parsed?.as_object()?;
    short_token(fields.get("error")).or_else(|| short_token(fields.get("code")))
}

fn invalid_stream_seen(status: u16, parsed: Option<&Value>) -> Error {
    let mut details = Map::new();
    details.insert("status".into(), json!(status));
    if let Some(code) = diagnostic_code(parsed) {
        details.insert("code".into(), json!(code));
    }
    model_error("invalid-stream", false).with_details(Value::Object(details))
}

fn bounded_text(sample: &[u8], truncated: bool) -> Option<&str> {
    let data = &sample[..sample.len().min(NON_SSE_LIMIT)];
    match std::str::from_utf8(data) {
        Ok(text) => Some(text),
        Err(error) if truncated && error.valid_up_to() + 3 >= data.len() => {
            std::str::from_utf8(&data[..error.valid_up_to()]).ok()
        }
        Err(_) => None,
    }
}

/// Strictly requires byte 0 to be `{` (no leading whitespace stripping, no Gemini `[` array).
fn first_json_object(text: &str) -> Option<Value> {
    if !text.starts_with('{') {
        return None;
    }
    serde_json::Deserializer::from_str(text)
        .into_iter::<Value>()
        .next()?
        .ok()
}

/// Classify a 2xx non-SSE response body (bounded to 64 KiB, strict byte-0 `{`, zero fallback).
pub(crate) fn non_sse_error(
    status: u16,
    sample: &[u8],
    truncated: bool,
    started: Instant,
    bytes: u64,
) -> Error {
    let parsed = bounded_text(sample, truncated).and_then(first_json_object);
    let err = if let Some(ref value) = parsed
        && let Some(extracted) = extract_error_object(value, false)
    {
        classify_non_sse_error_object(
            status,
            extracted.obj,
            extracted.is_flat_envelope,
            started,
            bytes,
        )
    } else {
        invalid_stream_seen(status, parsed.as_ref())
    };
    let (body, is_truncated) = extract_raw_body_from_bytes(sample, truncated);
    let json_val = if !is_truncated {
        parse_full_json_bytes(sample)
    } else {
        None
    };
    err.with_raw(UpstreamRawError {
        http_status: Some(status),
        body,
        truncated: is_truncated,
        json: json_val,
        ..Default::default()
    })
}

// ==================== HTTP SSE Transport Opener ====================

fn is_sse_content_type(raw: &str) -> bool {
    raw.split(';')
        .next()
        .is_some_and(|essence| essence.trim().eq_ignore_ascii_case("text/event-stream"))
}

pub(crate) fn request_url_with_suffix(provider: &Value, default_suffix: &str) -> Result<Url> {
    let endpoint = &provider["endpoint"];
    let mut url = if let Some(exact) = endpoint.get("url").and_then(Value::as_str) {
        Url::parse(exact)
    } else {
        let base = provider
            .get("baseUrl")
            .and_then(Value::as_str)
            .ok_or_else(|| Error::new("invalid-request", 400))?;
        let mut base = base.to_owned();
        if !base.ends_with('/') {
            base.push('/');
        }
        Url::parse(&base).and_then(|url| url.join(default_suffix))
    }
    .map_err(|_| model_error("invalid-request", false))?;
    if let Some(query) = endpoint
        .get("query")
        .and_then(Value::as_object)
        .filter(|query| !query.is_empty())
    {
        url.query_pairs_mut().extend_pairs(
            query
                .iter()
                .filter_map(|(name, value)| value.as_str().map(|value| (name, value))),
        );
    }
    Ok(url)
}

struct Non2xxBodyInfo {
    context_code: Option<String>,
    upstream: Option<Value>,
}

fn is_raw_html(trimmed: &str) -> bool {
    let b = trimmed.as_bytes();
    (b.len() >= 9 && b[..9].eq_ignore_ascii_case(b"<!doctype"))
        || (b.len() >= 5 && b[..5].eq_ignore_ascii_case(b"<html"))
}

fn valid_utf8_prefix(bytes: &[u8]) -> &str {
    match std::str::from_utf8(bytes) {
        Ok(text) => text,
        Err(err) => std::str::from_utf8(&bytes[..err.valid_up_to()]).unwrap_or(""),
    }
}

fn is_json_content_type(raw: &str) -> bool {
    raw.split(';').next().is_some_and(|essence| {
        let e = essence.trim();
        e.eq_ignore_ascii_case("application/json")
            || e.split_once('/').is_some_and(|(kind, subtype)| {
                !kind.is_empty()
                    && subtype.len() > 5
                    && subtype[subtype.len() - 5..].eq_ignore_ascii_case("+json")
            })
    })
}

fn parse_non_2xx_body(
    status: u16,
    content_type: Option<&str>,
    body_buf: &[u8],
) -> Non2xxBodyInfo {
    let truncated = body_buf.len() > NON_SSE_LIMIT;
    let sample = &body_buf[..body_buf.len().min(NON_SSE_LIMIT)];
    let trimmed = valid_utf8_prefix(sample)
        .trim_start_matches('\u{feff}')
        .trim();
    let is_json_like = content_type.is_some_and(is_json_content_type)
        || trimmed.starts_with('{')
        || trimmed.starts_with('[');

    if !truncated
        && let Ok(parsed) = serde_json::from_slice::<Value>(body_buf)
    {
        let Some(extracted) = extract_error_object(&parsed, true) else {
            return Non2xxBodyInfo {
                context_code: None,
                upstream: None,
            };
        };
        let upstream = extract_upstream_object(extracted.obj, extracted.is_flat_envelope);
        let candidates = [
            extracted.obj.get("code").and_then(Value::as_str),
            extracted.obj.get("error_type").and_then(Value::as_str),
            extracted
                .obj
                .get("type")
                .and_then(Value::as_str)
                .filter(|t| !(extracted.is_flat_envelope && *t == "error")),
        ];
        for cand in candidates.into_iter().flatten() {
            if CONTEXT_OVERFLOW_CODES.contains(&cand) {
                return Non2xxBodyInfo {
                    context_code: Some(cand.to_owned()),
                    upstream,
                };
            }
        }
        if matches!(status, 400 | 413) {
            let exact = token_class(extracted.obj, extracted.is_flat_envelope);
            let is_specific_non_overflow =
                exact.is_some_and(|(code, _)| code != "model-error");
            if !is_specific_non_overflow
                && is_overflow_eligible_error_object(extracted.obj, extracted.is_flat_envelope)
            {
                return Non2xxBodyInfo {
                    context_code: Some("context_overflow".to_owned()),
                    upstream,
                };
            }
        }
        return Non2xxBodyInfo {
            context_code: None,
            upstream,
        };
    }

    // NEVER treat truncated (> 64 KiB) or malformed JSON-like responses as plain text.
    if truncated || is_json_like {
        return Non2xxBodyInfo {
            context_code: None,
            upstream: None,
        };
    }

    // Genuine non-JSON, non-HTML plain-text fallback (<= 64 KiB).
    let is_html = is_raw_html(trimmed);
    let context_code = if matches!(status, 400 | 413)
        && !is_html
        && bounded_text(sample, false).is_some_and(is_context_overflow_message)
    {
        Some("context_overflow".to_owned())
    } else {
        None
    };
    let upstream = if !trimmed.is_empty() && !is_html {
        bound_upstream_message(trimmed).map(|msg| json!({ "message": msg }))
    } else {
        None
    };
    Non2xxBodyInfo {
        context_code,
        upstream,
    }
}

/// Shared SSE POST transport opener used by `chat_completions`, `openai_responses`,
/// and `anthropic_messages`.
pub(crate) async fn open_sse_response(
    provider: &Value,
    default_suffix: &str,
    default_headers: &[(&str, &str)],
    secret: &str,
    body: Value,
    transport: &TransportClient,
) -> Result<(reqwest::Response, Instant)> {
    let url = request_url_with_suffix(provider, default_suffix)?;
    let started = Instant::now();
    // In `ProxyConfig::Env` mode, pre-validate any selected env proxy BEFORE sending so malformed
    // or unsupported-scheme (e.g. `socks5://`) values fail closed with `transport`/`send-exception`.
    if transport.is_env_mode() {
        resolve_env_proxy_for_url(&url).map_err(|_| {
            transport_error("send-exception", started, None, None).with_raw(UpstreamRawError {
                cause: Some("invalid environment proxy configuration".to_owned()),
                ..Default::default()
            })
        })?;
    }
    let client = transport.client().map_err(|_| {
        transport_error("send-exception", started, None, None).with_raw(UpstreamRawError {
            cause: Some("failed to initialize HTTP transport client".to_owned()),
            ..Default::default()
        })
    })?;
    let mut builder = client
        .post(url)
        .header(CONTENT_TYPE, "application/json")
        .header(ACCEPT, "text/event-stream")
        .json(&body);
    let custom_headers = provider
        .pointer("/endpoint/headers")
        .and_then(Value::as_object);
    for &(def_name, def_val) in default_headers {
        let overridden = custom_headers.is_some_and(|map| {
            map.keys()
                .any(|k| k.eq_ignore_ascii_case(def_name))
        });
        if !overridden {
            builder = builder.header(def_name, def_val);
        }
    }
    if let Some(headers) = custom_headers {
        for (name, value) in headers {
            if let Some(value) = value.as_str() {
                builder = builder.header(name.as_str(), value);
            }
        }
    }
    let auth = &provider["auth"];
    let scheme = auth
        .get("scheme")
        .and_then(Value::as_str)
        .unwrap_or("bearer");
    builder = if scheme == "bearer" {
        builder.bearer_auth(secret)
    } else {
        let name = auth
            .get("header")
            .and_then(Value::as_str)
            .unwrap_or("x-api-key");
        builder.header(name, secret)
    };
    let response = builder.send().await.map_err(|err| {
        transport_error("send-exception", started, None, None).with_raw(UpstreamRawError {
            cause: Some(format_error_cause(&err)),
            ..Default::default()
        })
    })?;
    let status = response.status().as_u16();
    if !response.status().is_success() {
        // Direct HTTP forward proxy 407 fast-return: non-retryable `invalid-request`, zero details,
        // zero body read, and `raw` carrying ONLY `http_status: Some(407)`.
        if status == 407 {
            return Err(model_error("invalid-request", false).with_raw(UpstreamRawError {
                http_status: Some(407),
                ..Default::default()
            }));
        }
        // Parse Retry-After BEFORE consuming response body (real HTTP 429 / 503 / 529).
        let retry_after_ms = if matches!(status, 429 | 503 | 529) {
            response
                .headers()
                .get(RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .and_then(|raw| parse_retry_after_ms(raw, crate::util::time::now_ms()))
        } else {
            None
        };
        let content_type = response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let raw_content_type = extract_header_value(response.headers(), CONTENT_TYPE);
        let raw_retry_after = extract_header_value(response.headers(), RETRY_AFTER);
        let raw_request_id = extract_request_id(response.headers());
        let mut error_body = response.bytes_stream();
        let mut body_buf = Vec::new();
        while body_buf.len() <= NON_SSE_LIMIT {
            let Some(chunk) = futures_util::StreamExt::next(&mut error_body).await else {
                break;
            };
            let Ok(chunk) = chunk else { break };
            let room = NON_SSE_LIMIT + 1 - body_buf.len();
            body_buf.extend_from_slice(&chunk[..chunk.len().min(room)]);
        }
        let body_info = parse_non_2xx_body(status, content_type.as_deref(), &body_buf);
        let mut failure = response_error(status, body_info.context_code.as_deref());
        // Only real HTTP 5xx (NOT overridden to context-overflow) gets `http-response-5xx` & 503/529 Retry-After.
        if failure.code == "transport" {
            failure = transport_error("http-response-5xx", started, None, Some(status));
            if let Some(u) = body_info.upstream {
                attach_upstream(&mut failure, u);
            }
            if matches!(status, 503 | 529)
                && let Some(ms) = retry_after_ms
            {
                failure.retry_after_ms = ms;
            }
        } else if failure.code == "rate-limit" {
            let mut details = Map::new();
            details.insert("status".into(), json!(429));
            if let Some(ms) = retry_after_ms {
                failure.retry_after_ms = ms;
                details.insert("retryAfterMs".into(), json!(ms));
            }
            if let Some(u) = body_info.upstream {
                details.insert("upstream".into(), u);
            }
            failure = failure.with_details(Value::Object(details));
        } else {
            failure = with_status_and_upstream(failure, status, body_info.upstream);
        }
        let (raw_body, raw_truncated) = extract_raw_body_from_bytes(&body_buf, false);
        let raw_json = if !raw_truncated {
            parse_full_json_bytes(&body_buf)
        } else {
            None
        };
        failure = failure.with_raw(UpstreamRawError {
            http_status: Some(status),
            content_type: raw_content_type,
            retry_after: raw_retry_after,
            request_id: raw_request_id,
            body: raw_body,
            truncated: raw_truncated,
            json: raw_json,
            cause: None,
        });
        return Err(failure);
    }
    if !response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(is_sse_content_type)
    {
        let raw_content_type = extract_header_value(response.headers(), CONTENT_TYPE);
        let raw_retry_after = extract_header_value(response.headers(), RETRY_AFTER);
        let raw_request_id = extract_request_id(response.headers());
        let mut body_stream = response.bytes_stream();
        let mut sample = Vec::with_capacity(NON_SSE_LIMIT + 1);
        while sample.len() <= NON_SSE_LIMIT {
            let Some(chunk) = futures_util::StreamExt::next(&mut body_stream).await else {
                break;
            };
            let chunk = match chunk {
                Ok(c) => c,
                Err(err) => {
                    return Err(transport_error(
                        "stream-read-exception",
                        started,
                        Some(sample.len() as u64),
                        None,
                    )
                    .with_raw(UpstreamRawError {
                        http_status: Some(status),
                        content_type: raw_content_type,
                        retry_after: raw_retry_after,
                        request_id: raw_request_id,
                        cause: Some(format_error_cause(&err)),
                        ..Default::default()
                    }));
                }
            };
            let room = NON_SSE_LIMIT + 1 - sample.len();
            sample.extend_from_slice(&chunk[..chunk.len().min(room)]);
        }
        let truncated = sample.len() > NON_SSE_LIMIT;
        let mut failure = non_sse_error(
            status,
            &sample,
            truncated,
            started,
            sample.len() as u64,
        );
        if let Some(ref mut raw) = failure.raw {
            raw.content_type = raw_content_type;
            raw.retry_after = raw_retry_after;
            raw.request_id = raw_request_id;
        }
        return Err(failure);
    }
    Ok((response, started))
}

// ==================== Pure Decoder Contract & Generic SSE Stream Driver ====================

/// Typed error returned by pure synchronous protocol decoders (zero clocks/sinks).
#[derive(Debug)]
pub(crate) enum DecoderError {
    Invalid(Error),
    IncompleteStream,
    StreamError(Value),
}

impl From<Error> for DecoderError {
    fn from(err: Error) -> Self {
        Self::Invalid(err)
    }
}

/// Pure synchronous protocol stream decoder trait implemented by Chat, Responses, and Anthropic.
///
/// Decoders MUST push only `delta` and `usage` events during [`push`](Self::push) and defer the
/// single terminal `result` event until [`finish`](Self::finish) at EOF.
pub(crate) trait SseStreamDecoder: Send + 'static {
    fn push(
        &mut self,
        event: &SseEvent,
        out: &mut Vec<Value>,
    ) -> std::result::Result<(), DecoderError>;

    fn finish(&mut self, out: &mut Vec<Value>) -> std::result::Result<(), DecoderError>;
}

#[derive(Clone, Debug)]
struct SseResponseMeta {
    http_status: u16,
    content_type: Option<String>,
    request_id: Option<String>,
}

impl SseResponseMeta {
    fn from_response(response: &reqwest::Response) -> Self {
        Self {
            http_status: response.status().as_u16(),
            content_type: extract_header_value(response.headers(), CONTENT_TYPE),
            request_id: extract_request_id(response.headers()),
        }
    }

    fn base_raw(&self) -> UpstreamRawError {
        UpstreamRawError {
            http_status: Some(self.http_status),
            content_type: self.content_type.clone(),
            request_id: self.request_id.clone(),
            ..Default::default()
        }
    }
}

fn translate_decoder_error(
    err: DecoderError,
    started: Instant,
    total_bytes: u64,
    meta: &SseResponseMeta,
    frame_data: Option<&str>,
) -> Error {
    match err {
        DecoderError::Invalid(mut e) => {
            if let Some(data) = frame_data {
                let (body, truncated) = extract_raw_body_from_str(data);
                let json_val = if truncated {
                    None
                } else {
                    e.raw
                        .as_mut()
                        .and_then(|r| r.json.take())
                        .or_else(|| serde_json::from_str::<Value>(data).ok())
                };
                e.raw = Some(UpstreamRawError {
                    http_status: Some(meta.http_status),
                    content_type: meta.content_type.clone(),
                    retry_after: None,
                    request_id: meta.request_id.clone(),
                    body,
                    truncated,
                    json: json_val,
                    cause: None,
                });
            } else if e.raw.is_none() {
                e.raw = Some(meta.base_raw());
            }
            e
        }
        DecoderError::IncompleteStream => {
            incomplete_stream_error(started, Some(total_bytes)).with_raw(meta.base_raw())
        }
        DecoderError::StreamError(raw_val) => {
            let mut err = classify_sse_error_frame(&raw_val, started, total_bytes);
            let (body, truncated, json_val) = match frame_data {
                Some(data) => {
                    let (b, t) = extract_raw_body_from_str(data);
                    let j = if t {
                        None
                    } else {
                        serde_json::from_str::<Value>(data).ok().or(Some(raw_val))
                    };
                    (b, t, j)
                }
                None => {
                    let serialized = raw_val.to_string();
                    let (b, t) = extract_raw_body_from_str(&serialized);
                    let j = if t { None } else { Some(raw_val) };
                    (b, t, j)
                }
            };
            err.raw = Some(UpstreamRawError {
                http_status: Some(meta.http_status),
                content_type: meta.content_type.clone(),
                retry_after: None,
                request_id: meta.request_id.clone(),
                body,
                truncated,
                json: json_val,
                cause: None,
            });
            err
        }
    }
}

/// Drive an HTTP SSE response stream through bounded 8 KiB sub-chunks -> [`SseParser`] ->
/// pure [`SseStreamDecoder`], translating framing/decoding errors with `{elapsedMs, bytes}`
/// and transport diagnostics while guaranteeing `result` is emitted only after clean EOF.
pub(crate) fn run_sse_stream<D: SseStreamDecoder>(
    response: reqwest::Response,
    started: Instant,
    stream_limit: u64,
    mut decoder: D,
) -> ModelStream {
    let meta = SseResponseMeta::from_response(&response);
    let mut bytes = response.bytes_stream();
    let stream = try_stream! {
        let mut parser = SseParser::new(stream_limit, FRAME_LIMIT);
        let mut out = Vec::<Value>::new();

        while let Some(chunk) = futures_util::StreamExt::next(&mut bytes).await {
            let chunk = match chunk {
                Ok(c) => c,
                Err(err) => {
                    let mut raw = meta.base_raw();
                    raw.cause = Some(format_error_cause(&err));
                    Err(transport_error(
                        "stream-read-exception",
                        started,
                        Some(parser.total_bytes()),
                        None,
                    )
                    .with_raw(raw))?
                }
            };
            let mut offset = 0;
            while offset < chunk.len() {
                let end = (offset + STREAM_CHUNK).min(chunk.len());
                let slice = &chunk[offset..end];
                offset = end;

                let sse_events = match parser.push(slice) {
                    Ok(evs) => evs,
                    Err(SseError::InvalidUtf8) => {
                        let mut raw = meta.base_raw();
                        raw.cause = Some("invalid UTF-8 sequence in SSE stream".to_owned());
                        Err(transport_error(
                            "stream-read-exception",
                            started,
                            Some(parser.total_bytes()),
                            None,
                        )
                        .with_raw(raw))?
                    }
                    Err(SseError::StreamTooLarge | SseError::FrameTooLarge) => {
                        Err(model_error("model-stream-too-large", false).with_raw(meta.base_raw()))?
                    }
                };

                for sse_ev in sse_events {
                    out.clear();
                    let res = decoder.push(&sse_ev, &mut out);
                    for emitted in out.drain(..) {
                        yield emitted;
                    }
                    if let Err(err) = res {
                        Err(translate_decoder_error(
                            err,
                            started,
                            parser.total_bytes(),
                            &meta,
                            Some(&sse_ev.data),
                        ))?;
                    }
                }
            }
        }

        let finished = match parser.finish() {
            Ok(fin) => fin,
            Err(SseError::InvalidUtf8) => {
                let mut raw = meta.base_raw();
                raw.cause = Some("invalid UTF-8 sequence in SSE stream".to_owned());
                Err(transport_error(
                    "stream-read-exception",
                    started,
                    Some(parser.total_bytes()),
                    None,
                )
                .with_raw(raw))?
            }
            Err(SseError::StreamTooLarge | SseError::FrameTooLarge) => {
                Err(model_error("model-stream-too-large", false).with_raw(meta.base_raw()))?
            }
        };

        if finished.truncated_tail {
            Err(incomplete_stream_error(started, Some(parser.total_bytes())).with_raw(meta.base_raw()))?;
        }
        if let Some(trailing_ev) = finished.trailing_event {
            out.clear();
            let res = decoder.push(&trailing_ev, &mut out);
            for emitted in out.drain(..) {
                yield emitted;
            }
            if let Err(err) = res {
                Err(translate_decoder_error(
                    err,
                    started,
                    parser.total_bytes(),
                    &meta,
                    Some(&trailing_ev.data),
                ))?;
            }
        }

        out.clear();
        let res = decoder.finish(&mut out);
        for emitted in out.drain(..) {
            yield emitted;
        }
        if let Err(err) = res {
            Err(translate_decoder_error(
                err,
                started,
                parser.total_bytes(),
                &meta,
                None,
            ))?;
        }
    };
    Box::pin(stream)
}

// ==================== Test Wrappers (for `observation/indexed.rs` parity) ====================

#[cfg(test)]
pub(crate) fn test_token_classes() -> &'static [(&'static [&'static str], &'static str, bool)] {
    &TOKEN_CLASSES
}

#[cfg(test)]
pub(crate) fn test_response_error(status: u16, code: Option<&str>) -> Error {
    response_error(status, code)
}

#[cfg(test)]
pub(crate) fn test_error_object(
    status: u16,
    error: &Map<String, Value>,
    started: Instant,
    bytes: u64,
) -> Error {
    error_object(status, error, started, bytes)
}

#[cfg(test)]
pub(crate) fn test_stream_error(value: &Value, started: Instant, bytes: u64) -> Error {
    stream_error(value, started, bytes)
}

#[cfg(test)]
pub(crate) fn test_non_sse_error(
    status: u16,
    sample: &[u8],
    truncated: bool,
    started: Instant,
    bytes: u64,
) -> Error {
    non_sse_error(status, sample, truncated, started, bytes)
}

#[cfg(test)]
pub(crate) fn test_transport_error(
    source: &str,
    started: Instant,
    bytes: Option<u64>,
    status: Option<u16>,
) -> Error {
    transport_error(source, started, bytes, status)
}

#[cfg(test)]
pub(crate) fn test_incomplete_stream_error(started: Instant, bytes: Option<u64>) -> Error {
    incomplete_stream_error(started, bytes)
}

#[cfg(test)]
pub(crate) fn test_add_semantic(total: u64, value: &str, limit: u64) -> Result<u64> {
    add_semantic(total, value, limit)
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use serde_json::json;

    use super::{
        classify_sse_error_frame, detect_sse_error_frame, extract_error_object,
        merge_tool_identity, non_sse_error, parse_json_object_frame, response_error,
        safe_non_negative_u64,
    };

    #[test]
    fn extract_error_object_and_envelopes_exclude_gemini_array_and_grpc_tokens() {
        let now = Instant::now();

        // Cloudflare `{"errors": [{...}]}` on 2xx non-SSE -> rate-limit with bounded unredacted upstream.
        let cf = json!({"errors": [{"code": "rate_limit_exceeded", "message": "sk-RAW-MSG"}]})
            .to_string();
        let err = non_sse_error(200, cf.as_bytes(), false, now, cf.len() as u64);
        assert_eq!(err.code, "rate-limit");
        assert!(err.retryable);
        assert_eq!(
            err.details,
            Some(json!({"upstream": {"code": "rate_limit_exceeded", "message": "sk-RAW-MSG"}}))
        );

        // `{"error": [{...}]}` on 2xx non-SSE -> transport / non-sse-error-token.
        let arr_err = json!({"error": [{"type": "overloaded_error"}]}).to_string();
        let err = non_sse_error(200, arr_err.as_bytes(), false, now, arr_err.len() as u64);
        assert_eq!(err.code, "transport");
        assert!(err.retryable);
        assert_eq!(
            err.details.as_ref().unwrap()["transport"]["source"],
            "non-sse-error-token"
        );

        // Flat `{"type": "error", "code": "model_context_window_exceeded"}` -> context-overflow.
        let flat = json!({"type": "error", "code": "model_context_window_exceeded"}).to_string();
        let err = non_sse_error(200, flat.as_bytes(), false, now, flat.len() as u64);
        assert_eq!(err.code, "context-overflow");
        assert!(!err.retryable);

        // Gemini top-level array `[{"error": ...}]` MUST NOT be parsed as an error envelope!
        let gemini = json!([{"error": {"code": "rate_limit_exceeded"}}]).to_string();
        assert!(extract_error_object(&json!([{"error": {"code": "rate_limit_exceeded"}}]), true).is_none());
        let err = non_sse_error(200, gemini.as_bytes(), false, now, gemini.len() as u64);
        assert_eq!(err.code, "invalid-stream");
        assert_eq!(err.details, Some(json!({"status": 200})));

        // Non-streaming JSON `{"choices": [...]}` stays invalid-stream (NO fallback!).
        let non_stream = json!({"choices": [{"message": {"content": "hi"}}]}).to_string();
        let err = non_sse_error(200, non_stream.as_bytes(), false, now, non_stream.len() as u64);
        assert_eq!(err.code, "invalid-stream");
        assert_eq!(err.details, Some(json!({"status": 200})));

        // Empty `errors: []` / `error: []` stay invalid-stream.
        for empty_env in [json!({"errors": []}), json!({"error": []})] {
            let s = empty_env.to_string();
            let err = non_sse_error(200, s.as_bytes(), false, now, s.len() as u64);
            assert_eq!(err.code, "invalid-stream");
            assert_eq!(err.details, Some(json!({"status": 200})));
        }

        // Google gRPC status tokens MUST NOT map to retryable transport/rate-limit/auth!
        for grpc in [
            "RESOURCE_EXHAUSTED",
            "UNAVAILABLE",
            "DEADLINE_EXCEEDED",
            "UNAUTHENTICATED",
            "PERMISSION_DENIED",
        ] {
            let sse_err = classify_sse_error_frame(&json!({"error": {"type": grpc}}), now, 10);
            assert_eq!(sse_err.code, "model-error", "grpc={grpc}");
            assert!(!sse_err.retryable, "grpc={grpc}");
        }

        // HTTP 407 fast-return & `model_context_window_exceeded` in response_error.
        let r407 = response_error(407, Some("context_length_exceeded"));
        assert_eq!(r407.code, "invalid-request");
        assert!(!r407.retryable);
        assert_eq!(r407.details, None);
        let ctx = response_error(400, Some("model_context_window_exceeded"));
        assert_eq!(ctx.code, "context-overflow");
    }

    #[test]
    fn sse_error_frame_separates_token_class_and_upstream_type_orders() {
        let now = Instant::now();

        // Falsy error / empty errors are NOT error frames.
        for benign in [
            json!({"error": null, "choices": []}),
            json!({"error": false}),
            json!({"error": 0}),
            json!({"error": ""}),
            json!({"errors": null}),
            json!({"errors": []}),
        ] {
            assert!(!detect_sse_error_frame(&benign), "benign={benign}");
        }

        // Non-object truthy `raw.error` -> model-error with zero details.
        for raw in [
            json!({"error": "text"}),
            json!({"error": []}),
            json!({"error": 42}),
            json!({"error": true}),
        ] {
            assert!(detect_sse_error_frame(&raw), "raw={raw}");
            let err = classify_sse_error_frame(&raw, now, 10);
            assert_eq!(err.code, "model-error", "raw={raw}");
            assert!(!err.retryable);
            assert_eq!(err.details, None, "raw={raw}");
        }

        // Non-flat envelope: `upstream.type` checks `type` -> `error_type`; distinct non-numeric `code` populates `upstream.code`.
        let e1 = classify_sse_error_frame(
            &json!({"error": {"type": "api_error", "code": "other"}}),
            now,
            10,
        );
        assert_eq!(e1.code, "model-error");
        assert_eq!(
            e1.details,
            Some(json!({"upstream": {"type": "api_error", "code": "other"}}))
        );

        let e2 = classify_sse_error_frame(&json!({"error": {"code": 400}}), now, 10);
        assert_eq!(e2.code, "model-error");
        assert_eq!(e2.details, None);

        let e3 = classify_sse_error_frame(&json!({"error": {"error_type": "vendor_x"}}), now, 10);
        assert_eq!(e3.code, "model-error");
        assert_eq!(e3.details, Some(json!({"upstream": {"type": "vendor_x"}})));

        // Flat envelope `{"type": "error", ...}`: skips literal `"error"`, checks `error_type` -> non-numeric `code`.
        let f1 = classify_sse_error_frame(
            &json!({"type": "error", "error_type": "overloaded_error"}),
            now,
            10,
        );
        assert_eq!(f1.code, "transport");
        assert!(f1.retryable);

        let f2 = classify_sse_error_frame(
            &json!({"type": "error", "code": "custom_flat_err"}),
            now,
            10,
        );
        assert_eq!(f2.code, "model-error");
        assert_eq!(
            f2.details,
            Some(json!({"upstream": {"type": "custom_flat_err"}}))
        );

        let f3 = classify_sse_error_frame(&json!({"type": "error", "code": "400"}), now, 10);
        assert_eq!(f3.code, "model-error");
        assert_eq!(f3.details, None);

        let f4 = classify_sse_error_frame(&json!({"type": "error", "message": "boom"}), now, 10);
        assert_eq!(f4.code, "model-error");
        assert_eq!(
            f4.details,
            Some(json!({"upstream": {"message": "boom"}}))
        );
    }

    #[test]
    fn parse_json_object_merge_tool_identity_and_safe_u64() {
        assert_eq!(
            parse_json_object_frame("not json").unwrap_err().details,
            Some(json!({"reason": "malformed-json"}))
        );
        for non_obj in ["null", "[]", "42", "\"hi\"", "true"] {
            assert_eq!(
                parse_json_object_frame(non_obj).unwrap_err().details,
                Some(json!({"reason": "non-object-frame"})),
                "non_obj={non_obj}"
            );
        }

        let mut id = String::new();
        merge_tool_identity(&mut id, None).unwrap();
        merge_tool_identity(&mut id, Some("")).unwrap();
        assert_eq!(id, "");
        merge_tool_identity(&mut id, Some("call_1")).unwrap();
        merge_tool_identity(&mut id, Some("call_1")).unwrap(); // idempotent!
        merge_tool_identity(&mut id, Some("")).unwrap();
        assert_eq!(id, "call_1");
        let conflict = merge_tool_identity(&mut id, Some("call_2")).unwrap_err();
        assert_eq!(conflict.code, "invalid-stream");
        assert_eq!(
            conflict.details,
            Some(json!({"reason": "conflicting-tool-identity"}))
        );

        assert_eq!(safe_non_negative_u64(&json!(0.0)), Some(0));
        assert_eq!(safe_non_negative_u64(&json!(7.0)), Some(7));
        assert_eq!(safe_non_negative_u64(&json!(true)), None);
        assert_eq!(safe_non_negative_u64(&json!(-1)), None);
        assert_eq!(safe_non_negative_u64(&json!(1.5)), None);
    }

    #[test]
    fn layer_1a_provider_protocol_error_and_layer_1b_raw_attachments() {
        let now = Instant::now();

        // 1. Structured `provider_protocol_error` in `type`, `error_type`, `code`, and flat envelope -> retryable `transport` (`sse-error-token`).
        for (label, frame, expected_upstream) in [
            (
                "nested type",
                json!({"error": {"type": "provider_protocol_error", "message": "upstream protocol error"}}),
                json!({"type": "provider_protocol_error", "message": "upstream protocol error"}),
            ),
            (
                "nested error_type",
                json!({"error": {"error_type": "provider_protocol_error", "message": "proto err"}}),
                json!({"type": "provider_protocol_error", "message": "proto err"}),
            ),
            (
                "nested code",
                json!({"error": {"code": "provider_protocol_error", "message": "code err"}}),
                json!({"code": "provider_protocol_error", "message": "code err"}),
            ),
            (
                "flat envelope error_type",
                json!({"type": "error", "error_type": "provider_protocol_error", "message": "flat err"}),
                json!({"type": "provider_protocol_error", "message": "flat err"}),
            ),
            (
                "flat envelope code",
                json!({"type": "error", "code": "provider_protocol_error", "message": "flat code"}),
                json!({"type": "provider_protocol_error", "message": "flat code"}),
            ),
        ] {
            let err = classify_sse_error_frame(&frame, now, 64);
            assert_eq!(err.code, "transport", "{label}");
            assert!(err.retryable, "{label}");
            let details = err.details.as_ref().expect("details");
            assert_eq!(details["transport"]["source"], "sse-error-token", "{label}");
            assert_eq!(details["transport"]["bytes"], 64, "{label}");
            assert_eq!(details["upstream"], expected_upstream, "{label}");
            let raw = err.raw.as_ref().expect("raw");
            assert_eq!(raw.http_status, Some(200), "{label}");
            assert_eq!(raw.json.as_ref(), Some(&frame), "{label}");
            assert!(!raw.truncated, "{label}");
            assert!(raw.body.is_some(), "{label}");
        }

        // 2. Exclusions: message-only prose stays `model-error`; explicit `api_error` stays `model-error`;
        //    embedded status 401 stays `model-auth`; non-SSE `provider_protocol_error` does NOT become `transport`.
        let msg_only = classify_sse_error_frame(
            &json!({"error": {"message": "provider_protocol_error occurred"}}),
            now,
            32,
        );
        assert_eq!(msg_only.code, "model-error");
        assert!(!msg_only.retryable);

        let api_priority = classify_sse_error_frame(
            &json!({"error": {"type": "api_error", "code": "provider_protocol_error"}}),
            now,
            32,
        );
        assert_eq!(api_priority.code, "model-error");
        assert!(!api_priority.retryable);

        let embedded_401 = classify_sse_error_frame(
            &json!({"error": {"code": 401, "type": "provider_protocol_error"}}),
            now,
            32,
        );
        assert_eq!(embedded_401.code, "model-auth");
        assert!(!embedded_401.retryable);

        let non_sse_payload =
            json!({"error": {"type": "provider_protocol_error", "message": "non-sse"}}).to_string();
        let non_sse_err = non_sse_error(
            200,
            non_sse_payload.as_bytes(),
            false,
            now,
            non_sse_payload.len() as u64,
        );
        assert_eq!(non_sse_err.code, "invalid-request");
        assert!(!non_sse_err.retryable);
        let non_sse_raw = non_sse_err.raw.as_ref().expect("non-sse raw");
        assert_eq!(non_sse_raw.http_status, Some(200));
        assert_eq!(non_sse_raw.body.as_deref(), Some(non_sse_payload.as_str()));
        assert_eq!(
            non_sse_raw.json,
            Some(json!({"error": {"type": "provider_protocol_error", "message": "non-sse"}}))
        );

        // 3. Layer 1b: malformed-json and non-object-frame preserve raw body & parsed JSON.
        let html_err = parse_json_object_frame("<html>502 Bad Gateway</html>").unwrap_err();
        assert_eq!(html_err.code, "invalid-stream");
        assert_eq!(html_err.details, Some(json!({"reason": "malformed-json"})));
        let html_raw = html_err.raw.as_ref().expect("html raw");
        assert_eq!(html_raw.http_status, Some(200));
        assert_eq!(html_raw.body.as_deref(), Some("<html>502 Bad Gateway</html>"));
        assert!(html_raw.json.is_none());
        assert!(!html_raw.truncated);

        let arr_err = parse_json_object_frame("[1, 2, 3]").unwrap_err();
        assert_eq!(arr_err.details, Some(json!({"reason": "non-object-frame"})));
        let arr_raw = arr_err.raw.as_ref().expect("arr raw");
        assert_eq!(arr_raw.body.as_deref(), Some("[1, 2, 3]"));
        assert_eq!(arr_raw.json, Some(json!([1, 2, 3])));
    }

    #[test]
    fn oversized_sse_frames_drop_raw_json_across_all_raw_paths() {
        use super::{
            DecoderError, MAX_RAW_BODY_BYTES, SseResponseMeta, invalid_stream_error,
            translate_decoder_error,
        };

        let now = Instant::now();
        let meta = SseResponseMeta {
            http_status: 200,
            content_type: Some("text/event-stream".to_owned()),
            request_id: Some("req_huge_sse".to_owned()),
        };

        // 1. 70 KiB JSON array frame in `parse_json_object_frame` (`non-object-frame`):
        //    `raw.truncated == true`, `raw.body.len() <= 65_536`, `raw.json == None`.
        let huge_arr_str = format!(r#"["{}"]"#, "B".repeat(70 * 1024));
        assert!(huge_arr_str.len() > MAX_RAW_BODY_BYTES);
        let arr_err = parse_json_object_frame(&huge_arr_str).unwrap_err();
        assert_eq!(arr_err.code, "invalid-stream");
        assert_eq!(arr_err.details, Some(json!({"reason": "non-object-frame"})));
        let arr_raw = arr_err.raw.as_ref().expect("oversized non-object raw");
        assert!(arr_raw.truncated);
        assert!(arr_raw.body.as_deref().unwrap().len() <= MAX_RAW_BODY_BYTES);
        assert!(arr_raw.json.is_none());

        // 2. 70 KiB valid JSON SSE error frame in `classify_sse_error_frame`:
        //    `raw.truncated == true`, `raw.body.len() <= 65_536`, `raw.json == None`.
        let huge_err_val = json!({
            "error": {
                "type": "upstream_huge_error",
                "message": "E".repeat(70 * 1024)
            }
        });
        let sse_err = classify_sse_error_frame(&huge_err_val, now, 72_000);
        assert_eq!(sse_err.code, "model-error");
        let sse_raw = sse_err.raw.as_ref().expect("oversized sse error raw");
        assert!(sse_raw.truncated);
        assert!(sse_raw.body.as_deref().unwrap().len() <= MAX_RAW_BODY_BYTES);
        assert!(sse_raw.json.is_none());

        // 3. `translate_decoder_error` `DecoderError::Invalid` with 70 KiB JSON object & array frames:
        let huge_obj_str = format!(r#"{{"choices":"bad","pad":"{}"}}"#, "C".repeat(70 * 1024));
        let inv_obj = translate_decoder_error(
            DecoderError::Invalid(invalid_stream_error("invalid-choices")),
            now,
            72_000,
            &meta,
            Some(&huge_obj_str),
        );
        let inv_obj_raw = inv_obj.raw.as_ref().expect("translated invalid obj raw");
        assert!(inv_obj_raw.truncated);
        assert!(inv_obj_raw.body.as_deref().unwrap().len() <= MAX_RAW_BODY_BYTES);
        assert!(inv_obj_raw.json.is_none());

        let inv_arr = translate_decoder_error(
            DecoderError::Invalid(parse_json_object_frame(&huge_arr_str).unwrap_err()),
            now,
            72_000,
            &meta,
            Some(&huge_arr_str),
        );
        let inv_arr_raw = inv_arr.raw.as_ref().expect("translated invalid arr raw");
        assert!(inv_arr_raw.truncated);
        assert!(inv_arr_raw.body.as_deref().unwrap().len() <= MAX_RAW_BODY_BYTES);
        assert!(inv_arr_raw.json.is_none());

        // 4. `translate_decoder_error` `DecoderError::StreamError` with `Some(frame_data)` AND `None`:
        let huge_err_str = huge_err_val.to_string();
        let se_with_data = translate_decoder_error(
            DecoderError::StreamError(huge_err_val.clone()),
            now,
            72_000,
            &meta,
            Some(&huge_err_str),
        );
        let se_with_data_raw = se_with_data.raw.as_ref().expect("stream error with data raw");
        assert!(se_with_data_raw.truncated);
        assert!(se_with_data_raw.body.as_deref().unwrap().len() <= MAX_RAW_BODY_BYTES);
        assert!(se_with_data_raw.json.is_none());

        let se_without_data = translate_decoder_error(
            DecoderError::StreamError(huge_err_val),
            now,
            72_000,
            &meta,
            None,
        );
        let se_without_data_raw = se_without_data
            .raw
            .as_ref()
            .expect("stream error without data raw");
        assert!(se_without_data_raw.truncated);
        assert!(se_without_data_raw.body.as_deref().unwrap().len() <= MAX_RAW_BODY_BYTES);
        assert!(se_without_data_raw.json.is_none());
    }

    #[test]
    fn pre_sliced_truncated_non_sse_multibyte_utf8_produces_clean_prefix_without_fffd() {
        use super::MAX_RAW_BODY_BYTES;

        let now = Instant::now();

        // Pre-sliced exact 65,536-byte buffer ending mid-3-byte CJK character ('汉' = E6 B1 89).
        let cjk = "汉".as_bytes();
        assert_eq!(cjk.len(), 3);
        let prefix_len = MAX_RAW_BODY_BYTES - 2;
        let mut pre_sliced_cjk = vec![b'a'; prefix_len];
        pre_sliced_cjk.extend_from_slice(&cjk[..2]);
        assert_eq!(pre_sliced_cjk.len(), MAX_RAW_BODY_BYTES);

        let err_cjk = non_sse_error(200, &pre_sliced_cjk, true, now, 70_000);
        let raw_cjk = err_cjk.raw.as_ref().expect("raw on pre-sliced CJK");
        assert!(raw_cjk.truncated);
        assert!(raw_cjk.json.is_none());
        let body_cjk = raw_cjk.body.as_deref().expect("body present");
        assert!(!body_cjk.contains('\u{FFFD}'), "must not insert U+FFFD");
        assert_eq!(body_cjk.len(), prefix_len);
        assert_eq!(body_cjk.as_bytes(), &pre_sliced_cjk[..prefix_len]);

        // Pre-sliced exact 65,536-byte buffer ending mid-4-byte emoji ('🔥' = F0 9F 94 A5).
        let emoji = "🔥".as_bytes();
        assert_eq!(emoji.len(), 4);
        let emoji_prefix_len = MAX_RAW_BODY_BYTES - 3;
        let mut pre_sliced_emoji = vec![b'z'; emoji_prefix_len];
        pre_sliced_emoji.extend_from_slice(&emoji[..3]);
        assert_eq!(pre_sliced_emoji.len(), MAX_RAW_BODY_BYTES);

        let err_emoji = non_sse_error(200, &pre_sliced_emoji, true, now, 70_000);
        let raw_emoji = err_emoji.raw.as_ref().expect("raw on pre-sliced emoji");
        assert!(raw_emoji.truncated);
        assert!(raw_emoji.json.is_none());
        let body_emoji = raw_emoji.body.as_deref().expect("body present");
        assert!(!body_emoji.contains('\u{FFFD}'), "must not insert U+FFFD");
        assert_eq!(body_emoji.len(), emoji_prefix_len);
        assert_eq!(body_emoji.as_bytes(), &pre_sliced_emoji[..emoji_prefix_len]);

        // Pre-sliced JSON error prefix + trailing split multi-byte UTF-8 still classifies error
        // AND emits a clean UTF-8 raw.body without U+FFFD.
        let json_prefix = br#"{"error":{"code":"rate_limit_exceeded"}}"#;
        let mut mixed = Vec::with_capacity(MAX_RAW_BODY_BYTES);
        mixed.extend_from_slice(json_prefix);
        mixed.resize(MAX_RAW_BODY_BYTES - 1, b' ');
        mixed.push(cjk[0]); // 1 lead byte of 3-byte '汉'
        assert_eq!(mixed.len(), MAX_RAW_BODY_BYTES);

        let err_mixed = non_sse_error(200, &mixed, true, now, 70_000);
        assert_eq!(err_mixed.code, "rate-limit");
        let raw_mixed = err_mixed.raw.as_ref().expect("raw on mixed pre-sliced");
        assert!(raw_mixed.truncated);
        assert!(raw_mixed.json.is_none());
        let body_mixed = raw_mixed.body.as_deref().expect("body present");
        assert!(!body_mixed.contains('\u{FFFD}'));
        assert_eq!(body_mixed.len(), MAX_RAW_BODY_BYTES - 1);
        assert!(body_mixed.starts_with(r#"{"error":{"code":"rate_limit_exceeded"}}"#));
    }
}
