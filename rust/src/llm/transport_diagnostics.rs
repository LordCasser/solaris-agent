//! Structured bounded model error diagnostics, closed retryable code set,
//! strict HTTP `Retry-After` parsing, and optional test-only diagnostic sink (Layer 2).
//!
//! Zero `unsafe` code. Default diagnostic sink is a pure no-op — NEVER writes raw
//! bytes to `stderr` or POSIX `fd 2`. Structured bounded diagnostics (including optional
//! unredacted `upstream.{type, code, message}` truncated at `<= 4096` UTF-8 bytes) are
//! attached directly onto [`crate::errors::Error::details`] and sanitized through
//! [`public_diagnostics`].

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Instant;

use serde_json::{Map, Value, json};

use crate::errors::Error;

/// Closed 16-value prose-free `invalid-stream` diagnostic reason allowlist (Layer 2).
pub const INVALID_STREAM_REASONS: &[&str] = &[
    "malformed-json",
    "non-object-frame",
    "invalid-choices",
    "invalid-delta",
    "invalid-tool-call",
    "conflicting-tool-identity",
    "incomplete-tool-call",
    "duplicate-tool-id",
    "tool-call-limit",
    "disallowed-tool-call",
    "legacy-function-call",
    "invalid-content-block",
    "unexpected-post-terminal-output",
    "empty-tool-stop",
    "invalid-result-shape",
    "missing-response-body",
];

/// Build a non-retryable `invalid-stream` model error carrying a closed prose-free `reason`.
///
/// Strictly preserves `err.code == "invalid-stream"` (and `err.to_string() == "invalid-stream"`).
pub(crate) fn invalid_stream_error(reason: &str) -> Error {
    debug_assert!(
        INVALID_STREAM_REASONS.contains(&reason),
        "unknown invalid-stream reason: {reason}"
    );
    let err = Error::model("invalid-stream", false);
    if INVALID_STREAM_REASONS.contains(&reason) {
        err.with_details(json!({ "reason": reason }))
    } else {
        err
    }
}

/// Closed 7-value transport failure attribution enum.
pub(crate) const TRANSPORT_SOURCES: [&str; 7] = [
    "send-exception",
    "http-response-5xx",
    "sse-error-token",
    "sse-embedded-status",
    "non-sse-error-token",
    "non-sse-embedded-status",
    "stream-read-exception",
];

/// Only real HTTP 5xx and embedded 5xx numeric codes may carry `status`.
const STATUS_SOURCES: [&str; 3] = [
    "http-response-5xx",
    "sse-embedded-status",
    "non-sse-embedded-status",
];

/// Closed 4-code retryable model failure set (shared with runtime retry eligibility & observation).
pub(crate) const RETRYABLE_MODEL_CODES: [&str; 4] = [
    "transport",
    "rate-limit",
    "incomplete-stream",
    "stream-idle-timeout",
];

pub(crate) const DAY_MS: u64 = 86_400_000;
pub(crate) const MAX_COUNTED_BYTES: u64 = 64 * 1024 * 1024;
pub(crate) const MAX_RETRY_AFTER_MS: u64 = 300_000;
pub(crate) const MAX_UPSTREAM_MESSAGE_BYTES: usize = 4096;
pub(crate) const MAX_RAW_HEADER_BYTES: usize = 256;
pub(crate) const MAX_RAW_BODY_BYTES: usize = 64 * 1024;
pub(crate) const MAX_RAW_CAUSE_BYTES: usize = 4096;
const MAX_LINE_BYTES: usize = 256;

/// Returns `true` iff `code` belongs to the closed retryable model failure set.
pub(crate) fn is_retryable_model_code(code: &str) -> bool {
    RETRYABLE_MODEL_CODES.contains(&code)
}

/// Bounded transport diagnostic record (`source`, `elapsedMs`, optional `bytes`, optional `status`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TransportDiagnostic {
    pub source: &'static str,
    pub elapsed_ms: u64,
    pub bytes: Option<u64>,
    pub status: Option<u16>,
}

impl TransportDiagnostic {
    pub(crate) fn to_json(&self) -> Value {
        let mut obj = Map::new();
        obj.insert("source".to_owned(), json!(self.source));
        obj.insert("elapsedMs".to_owned(), json!(self.elapsed_ms));
        if let Some(bytes) = self.bytes {
            obj.insert("bytes".to_owned(), json!(bytes));
        }
        if let Some(status) = self.status {
            obj.insert("status".to_owned(), json!(status));
        }
        Value::Object(obj)
    }
}

/// Numeric-only extra inputs for transport attribution (never accepts strings/prose/URLs).
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct TransportExtra {
    pub bytes: Option<i64>,
    pub status: Option<i64>,
}

pub(crate) type TransportDiagnosticSink = Arc<dyn Fn(&TransportDiagnostic) + Send + Sync>;

static BUILT: AtomicU64 = AtomicU64::new(0);
static GLOBAL: LazyLock<Mutex<Option<TransportDiagnosticSink>>> =
    LazyLock::new(|| Mutex::new(None));

thread_local! {
    static LOCAL: std::cell::RefCell<Option<TransportDiagnosticSink>> =
        const { std::cell::RefCell::new(None) };
}

/// Install a process-wide test sink, or pass `None` to restore the default no-op sink.
#[cfg(test)]
pub(crate) fn install_transport_diagnostics(next: Option<TransportDiagnosticSink>) {
    let mut guard = GLOBAL.lock().unwrap_or_else(|poison| poison.into_inner());
    *guard = next;
}

/// Number of bounded transport diagnostics constructed in this process (rejected sources excluded).
#[cfg(test)]
pub(crate) fn transport_diagnostics_built() -> u64 {
    BUILT.load(Ordering::Relaxed)
}

fn thread_override() -> Option<TransportDiagnosticSink> {
    #[cfg(test)]
    {
        LOCAL.with(|slot| slot.borrow().clone())
    }
    #[cfg(not(test))]
    {
        None
    }
}

pub(crate) fn capped_elapsed(delta_ms: u128) -> u64 {
    u64::try_from(delta_ms).unwrap_or(u64::MAX).min(DAY_MS)
}

pub(crate) fn clamp_elapsed_ms(started: Instant) -> u64 {
    capped_elapsed(
        Instant::now()
            .saturating_duration_since(started)
            .as_millis(),
    )
}

pub(crate) fn clamp_bytes(value: u64) -> u64 {
    value.min(MAX_COUNTED_BYTES)
}

fn counted_bytes(value: Option<i64>) -> Option<u64> {
    let value = value?;
    if value < 0 {
        return None;
    }
    Some(
        u64::try_from(value)
            .unwrap_or(u64::MAX)
            .min(MAX_COUNTED_BYTES),
    )
}

fn counted_status(source: &str, value: Option<i64>) -> Option<u16> {
    if !STATUS_SOURCES.contains(&source) {
        return None;
    }
    let value = value?;
    u16::try_from(value)
        .ok()
        .filter(|status| (500..=599).contains(status))
}

/// Build a bounded `TransportDiagnostic` from closed `source` and numeric `extra`.
pub(crate) fn bound(
    source: &str,
    started: Instant,
    extra: TransportExtra,
) -> Option<TransportDiagnostic> {
    let source = TRANSPORT_SOURCES.into_iter().find(|label| *label == source)?;
    Some(TransportDiagnostic {
        source,
        elapsed_ms: clamp_elapsed_ms(started),
        bytes: counted_bytes(extra.bytes),
        status: counted_status(source, extra.status),
    })
}

fn encode(event: &TransportDiagnostic) -> Option<String> {
    let mut line = format!(
        "{{\"source\":\"{}\",\"elapsedMs\":{}",
        event.source, event.elapsed_ms
    );
    if let Some(bytes) = event.bytes {
        line.push_str(&format!(",\"bytes\":{bytes}"));
    }
    if let Some(status) = event.status {
        line.push_str(&format!(",\"status\":{status}"));
    }
    line.push('}');
    if line.len() > MAX_LINE_BYTES || line.bytes().any(|byte| byte == b'\n' || byte == b'\r') {
        return None;
    }
    Some(line)
}

fn invoke(sink: TransportDiagnosticSink, event: &TransportDiagnostic) {
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| sink(event)));
}

fn deliver(event: &TransportDiagnostic) {
    if let Some(sink) = thread_override() {
        invoke(sink, event);
        return;
    }
    let global = GLOBAL
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .clone();
    if let Some(sink) = global {
        invoke(sink, event);
    }
    // Default sink is a pure no-op: NEVER writes raw bytes to stderr / fd 2.
}

/// Build, notify any explicitly installed test sink (no-op by default), and return
/// `Some({"transport": ...})` for attachment onto `Error::details`.
pub(crate) fn emit_transport_diagnostic(
    source: &str,
    started: Instant,
    extra: TransportExtra,
) -> Option<Value> {
    let event = bound(source, started, extra)?;
    let _line = encode(&event)?;
    BUILT.fetch_add(1, Ordering::Relaxed);
    deliver(&event);
    Some(json!({"transport": event.to_json()}))
}

// ==================== Strict HTTP Retry-After Parser (Zero-Dep) ====================

fn parse_two_digits(b: &[u8]) -> Option<u32> {
    if b.len() != 2 || !b[0].is_ascii_digit() || !b[1].is_ascii_digit() {
        return None;
    }
    Some(u32::from(b[0] - b'0') * 10 + u32::from(b[1] - b'0'))
}

fn parse_four_digits(b: &[u8]) -> Option<i64> {
    if b.len() != 4 || !b.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let mut val = 0i64;
    for &ch in b {
        val = val * 10 + i64::from(ch - b'0');
    }
    Some(val)
}

fn is_leap_year(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0)
}

fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

/// Howard Hinnant's exact civil-date to Unix days since 1970-01-01.
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let m = i64::from(month);
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Parse strict RFC 7231 IMF-fixdate (`Day, DD Mon YYYY HH:MM:SS GMT`) into UTC epoch ms.
fn parse_imf_fixdate_epoch_ms(s: &str) -> Option<i64> {
    let b = s.as_bytes();
    if b.len() != 29 {
        return None;
    }
    let day_name = std::str::from_utf8(&b[0..3]).ok()?;
    if !matches!(day_name, "Mon" | "Tue" | "Wed" | "Thu" | "Fri" | "Sat" | "Sun") {
        return None;
    }
    if &b[3..5] != b", " || b[7] != b' ' || b[11] != b' ' || b[16] != b' ' {
        return None;
    }
    if b[19] != b':' || b[22] != b':' || &b[25..29] != b" GMT" {
        return None;
    }
    let day = parse_two_digits(&b[5..7])?;
    let month_name = std::str::from_utf8(&b[8..11]).ok()?;
    let month: u32 = match month_name {
        "Jan" => 1,
        "Feb" => 2,
        "Mar" => 3,
        "Apr" => 4,
        "May" => 5,
        "Jun" => 6,
        "Jul" => 7,
        "Aug" => 8,
        "Sep" => 9,
        "Oct" => 10,
        "Nov" => 11,
        "Dec" => 12,
        _ => return None,
    };
    let year = parse_four_digits(&b[12..16])?;
    let hour = parse_two_digits(&b[17..19])?;
    let minute = parse_two_digits(&b[20..22])?;
    let second = parse_two_digits(&b[23..25])?;
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let max_day = days_in_month(year, month);
    if day < 1 || day > max_day {
        return None;
    }
    let days = days_from_civil(year, month, day);
    let secs = days
        .checked_mul(86_400)?
        .checked_add(i64::from(hour) * 3600 + i64::from(minute) * 60 + i64::from(second))?;
    secs.checked_mul(1000)
}

/// Parse an HTTP `Retry-After` header value into bounded milliseconds `0..=300_000`.
///
/// Supports:
/// - Non-negative ASCII delta-seconds (`^\d+$`), saturating huge integers to `300_000 ms`.
/// - Strict RFC 7231 IMF-fixdate (`Day, DD Mon YYYY HH:MM:SS GMT`, strict leap-year calendar,
///   GMT-only; valid past timestamps return `Some(0)`).
/// Returns `None` when empty or invalid.
pub(crate) fn parse_retry_after_ms(raw: &str, now_ms: i64) -> Option<u64> {
    let trimmed = raw.trim_matches(|c| c == ' ' || c == '\t');
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.bytes().all(|b| b.is_ascii_digit()) {
        let mut secs: u64 = 0;
        for b in trimmed.bytes() {
            secs = secs.saturating_mul(10).saturating_add(u64::from(b - b'0'));
            if secs >= MAX_RETRY_AFTER_MS / 1000 {
                return Some(MAX_RETRY_AFTER_MS);
            }
        }
        return Some(secs.saturating_mul(1000).min(MAX_RETRY_AFTER_MS));
    }
    let target_ms = parse_imf_fixdate_epoch_ms(trimmed)?;
    let diff = target_ms.saturating_sub(now_ms);
    if diff <= 0 {
        Some(0)
    } else {
        Some((diff as u64).min(MAX_RETRY_AFTER_MS))
    }
}

// ==================== Code-Keyed Bounded Sanitizer ====================

/// Safe ASCII token shape: `^[A-Za-z0-9._:/-]{1,64}$`.
fn is_safe_ascii_token(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 64
        && text
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'/' | b'-'))
}

/// Truncate `text` at a valid UTF-8 codepoint boundary to at most `max_bytes` UTF-8 bytes.
///
/// Zero SDK-side redaction: never rewrites tokens, credentials, URLs, or message substrings.
pub(crate) fn truncate_utf8_bytes(text: &str, max_bytes: usize) -> &str {
    if text.len() <= max_bytes {
        return text;
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

/// Trim leading/trailing whitespace, drop empty strings, and truncate safely at a UTF-8
/// codepoint boundary to `<= MAX_UPSTREAM_MESSAGE_BYTES` bytes. Zero SDK-side redaction.
pub(crate) fn bound_upstream_message(text: &str) -> Option<&str> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return None;
    }
    let bounded = truncate_utf8_bytes(trimmed, MAX_UPSTREAM_MESSAGE_BYTES);
    if bounded.is_empty() {
        None
    } else {
        Some(bounded)
    }
}

/// Trim leading/trailing whitespace, drop empty strings, and bound a raw HTTP header value
/// safely at a UTF-8 codepoint boundary to `<= MAX_RAW_HEADER_BYTES` (256 bytes).
pub(crate) fn bound_raw_header_value(text: &str) -> Option<String> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return None;
    }
    let bounded = truncate_utf8_bytes(trimmed, MAX_RAW_HEADER_BYTES);
    if bounded.is_empty() {
        None
    } else {
        Some(bounded.to_owned())
    }
}

/// Scrub any URL userinfo credentials (`://userinfo@`) in a transport error cause string as
/// `://***@` so proxy Basic auth credentials never leak into `Error.raw.cause`.
pub(crate) fn scrub_cause_credentials(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut rest = raw;
    while let Some(pos) = rest.find("://") {
        out.push_str(&rest[..pos + 3]);
        let after_scheme = &rest[pos + 3..];
        let mut auth_end = after_scheme
            .find(|c: char| {
                matches!(
                    c,
                    '/' | '?' | '#' | '"' | '\'' | ',' | ';' | ')' | '<' | '>'
                ) || c.is_whitespace()
            })
            .unwrap_or(after_scheme.len());
        if let Some(next_scheme) = after_scheme.find("://") {
            auth_end = auth_end.min(next_scheme);
        }
        let authority = &after_scheme[..auth_end];
        if let Some(at_pos) = authority.rfind('@')
            && at_pos > 0
        {
            out.push_str("***@");
            out.push_str(&authority[at_pos + 1..]);
        } else {
            out.push_str(authority);
        }
        rest = &after_scheme[auth_end..];
    }
    out.push_str(rest);
    out
}

/// Format an underlying network/TLS/DNS/stream-read error chain into a bounded (`<= 4096 B`)
/// UTF-8 string with all `://userinfo@` credentials scrubbed.
pub(crate) fn format_error_cause(err: &(dyn std::error::Error + 'static)) -> String {
    let mut parts = vec![err.to_string()];
    let mut cur = err.source();
    while let Some(src) = cur {
        let s = src.to_string();
        if !s.is_empty() && parts.last().is_none_or(|prev| !prev.contains(&s)) {
            parts.push(s);
        }
        cur = src.source();
    }
    let joined = parts.join(": ");
    let scrubbed = scrub_cause_credentials(&joined);
    truncate_utf8_bytes(&scrubbed, MAX_RAW_CAUSE_BYTES).to_owned()
}

fn bounded_u64(val: Option<&Value>, min: u64, max: u64) -> Option<u64> {
    val.and_then(Value::as_u64)
        .filter(|n| *n >= min && *n <= max)
}

/// Sanitize an optional `upstream` JSON object into bounded `{ type?, code?, message? }`.
///
/// Validates `type` and `code` against `is_safe_ascii_token`, trims and bounds `message`
/// to `<= MAX_UPSTREAM_MESSAGE_BYTES` UTF-8 bytes without SDK-side redaction, and returns
/// `None` when no valid fields remain.
fn sanitize_upstream(val: Option<&Value>) -> Option<Value> {
    let u = val?.as_object()?;
    let mut out = Map::new();
    if let Some(ty) = u
        .get("type")
        .and_then(Value::as_str)
        .filter(|s| is_safe_ascii_token(s))
    {
        out.insert("type".to_owned(), json!(ty));
    }
    if let Some(code) = u
        .get("code")
        .and_then(Value::as_str)
        .filter(|s| is_safe_ascii_token(s))
    {
        out.insert("code".to_owned(), json!(code));
    }
    if let Some(msg) = u
        .get("message")
        .and_then(Value::as_str)
        .and_then(bound_upstream_message)
    {
        out.insert("message".to_owned(), json!(msg));
    }
    if out.is_empty() {
        None
    } else {
        Some(Value::Object(out))
    }
}

/// Strict per-`code` allowlisted sanitizer for persisted/watch model error diagnostics.
///
/// Strips unknown keys, mismatched-code keys, and out-of-range numbers while preserving
/// bounded `upstream.{type?, code?, message?}` (unredacted, `message <= 4096` UTF-8 bytes).
pub(crate) fn public_diagnostics(code: &str, details: Option<&Value>) -> Option<Value> {
    let obj = details?.as_object()?;
    match code {
        "transport" => {
            let t = obj.get("transport")?.as_object()?;
            let source = t
                .get("source")
                .and_then(Value::as_str)
                .filter(|s| TRANSPORT_SOURCES.contains(s))?;
            let elapsed_ms = bounded_u64(t.get("elapsedMs"), 0, DAY_MS)?;
            let mut transport_out = Map::new();
            transport_out.insert("source".to_owned(), json!(source));
            transport_out.insert("elapsedMs".to_owned(), json!(elapsed_ms));
            if let Some(bytes) = bounded_u64(t.get("bytes"), 0, MAX_COUNTED_BYTES) {
                transport_out.insert("bytes".to_owned(), json!(bytes));
            }
            if STATUS_SOURCES.contains(&source)
                && let Some(status) = bounded_u64(t.get("status"), 500, 599)
            {
                transport_out.insert("status".to_owned(), json!(status));
            }
            let mut out = Map::new();
            out.insert("transport".to_owned(), Value::Object(transport_out));
            if let Some(upstream) = sanitize_upstream(obj.get("upstream")) {
                out.insert("upstream".to_owned(), upstream);
            }
            Some(Value::Object(out))
        }
        "incomplete-stream" => {
            let elapsed_ms = bounded_u64(obj.get("elapsedMs"), 0, DAY_MS)?;
            let mut out = Map::new();
            out.insert("elapsedMs".to_owned(), json!(elapsed_ms));
            if let Some(bytes) = bounded_u64(obj.get("bytes"), 0, MAX_COUNTED_BYTES) {
                out.insert("bytes".to_owned(), json!(bytes));
            }
            Some(Value::Object(out))
        }
        "stream-idle-timeout" => {
            let limit = bounded_u64(obj.get("limit"), 1, DAY_MS)?;
            let elapsed_ms = bounded_u64(obj.get("elapsedMs"), 0, DAY_MS)?;
            Some(json!({"limit": limit, "elapsedMs": elapsed_ms}))
        }
        "rate-limit" => {
            let mut out = Map::new();
            if obj.get("status").and_then(Value::as_u64) == Some(429) {
                out.insert("status".to_owned(), json!(429));
            }
            if let Some(ra) = bounded_u64(obj.get("retryAfterMs"), 0, MAX_RETRY_AFTER_MS) {
                out.insert("retryAfterMs".to_owned(), json!(ra));
            }
            if let Some(upstream) = sanitize_upstream(obj.get("upstream")) {
                out.insert("upstream".to_owned(), upstream);
            }
            if out.is_empty() {
                None
            } else {
                Some(Value::Object(out))
            }
        }
        "model-error" => {
            let mut out = Map::new();
            if let Some(status) = bounded_u64(obj.get("status"), 200, 599) {
                out.insert("status".to_owned(), json!(status));
            }
            if let Some(upstream) = sanitize_upstream(obj.get("upstream")) {
                out.insert("upstream".to_owned(), upstream);
            }
            if out.is_empty() {
                None
            } else {
                Some(Value::Object(out))
            }
        }
        "invalid-request" => {
            let mut out = Map::new();
            if let Some(status) = bounded_u64(obj.get("status"), 400, 499) {
                out.insert("status".to_owned(), json!(status));
            }
            if let Some(upstream) = sanitize_upstream(obj.get("upstream")) {
                out.insert("upstream".to_owned(), upstream);
            }
            if out.is_empty() {
                None
            } else {
                Some(Value::Object(out))
            }
        }
        "model-auth" => {
            let mut out = Map::new();
            if let Some(status) = obj
                .get("status")
                .and_then(Value::as_u64)
                .filter(|s| matches!(*s, 401 | 403))
            {
                out.insert("status".to_owned(), json!(status));
            }
            if let Some(upstream) = sanitize_upstream(obj.get("upstream")) {
                out.insert("upstream".to_owned(), upstream);
            }
            if out.is_empty() {
                None
            } else {
                Some(Value::Object(out))
            }
        }
        "context-overflow" => {
            let mut out = Map::new();
            if let Some(status) = obj
                .get("status")
                .and_then(Value::as_u64)
                .filter(|s| matches!(*s, 400 | 413))
            {
                out.insert("status".to_owned(), json!(status));
            }
            if let Some(upstream) = sanitize_upstream(obj.get("upstream")) {
                out.insert("upstream".to_owned(), upstream);
            }
            if out.is_empty() {
                None
            } else {
                Some(Value::Object(out))
            }
        }
        "invalid-stream" => {
            if let Some(status) = bounded_u64(obj.get("status"), 200, 299) {
                let mut out = Map::new();
                out.insert("status".to_owned(), json!(status));
                if let Some(c) = obj
                    .get("code")
                    .and_then(Value::as_str)
                    .filter(|s| is_safe_ascii_token(s))
                {
                    out.insert("code".to_owned(), json!(c));
                }
                if let Some(upstream) = sanitize_upstream(obj.get("upstream")) {
                    out.insert("upstream".to_owned(), upstream);
                }
                Some(Value::Object(out))
            } else if let Some(reason) = obj
                .get("reason")
                .and_then(Value::as_str)
                .filter(|s| INVALID_STREAM_REASONS.contains(s))
            {
                Some(json!({"reason": reason}))
            } else {
                None
            }
        }
        _ => None,
    }
}

#[cfg(test)]
pub(crate) struct CapturedDiagnostics {
    events: Arc<Mutex<Vec<TransportDiagnostic>>>,
}

#[cfg(test)]
impl CapturedDiagnostics {
    pub(crate) fn install() -> Self {
        let events = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&events);
        LOCAL.with(|slot| {
            *slot.borrow_mut() = Some(Arc::new(move |event| {
                captured
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner())
                    .push(event.clone());
            }));
        });
        Self { events }
    }

    pub(crate) fn events(&self) -> Vec<TransportDiagnostic> {
        self.events
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone()
    }
}

#[cfg(test)]
impl Drop for CapturedDiagnostics {
    fn drop(&mut self) {
        LOCAL.with(|slot| *slot.borrow_mut() = None);
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::{Shutdown, TcpListener};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use futures_util::StreamExt;
    use serde_json::{Value, json};

    use super::{
        CapturedDiagnostics, DAY_MS, INVALID_STREAM_REASONS, LOCAL, MAX_COUNTED_BYTES,
        MAX_LINE_BYTES, MAX_RETRY_AFTER_MS, MAX_UPSTREAM_MESSAGE_BYTES, TRANSPORT_SOURCES,
        TransportExtra, bound_upstream_message, capped_elapsed, emit_transport_diagnostic, encode,
        install_transport_diagnostics, invalid_stream_error, parse_retry_after_ms,
        public_diagnostics, transport_diagnostics_built, truncate_utf8_bytes,
    };
    use crate::errors::Error;
    use crate::llm::{ChatCompletions, Protocol};

    const LEAK: &str = "provider-key-fragment-not-real";
    const BODY: &str = "LEAK-upstream-body";

    #[test]
    fn elapsed_bytes_and_status_stay_inside_the_closed_record() {
        assert_eq!(capped_elapsed(0), 0);
        assert_eq!(capped_elapsed(u128::from(DAY_MS) + 5), DAY_MS);
        assert_eq!(capped_elapsed(u128::MAX), DAY_MS);

        let capture = CapturedDiagnostics::install();
        let before = transport_diagnostics_built();
        assert_eq!(
            emit_transport_diagnostic(
                &format!("read-exception:{LEAK}"),
                Instant::now(),
                TransportExtra {
                    bytes: Some(3),
                    status: Some(503),
                },
            ),
            None
        );
        assert_eq!(
            emit_transport_diagnostic(
                "not-a-source",
                Instant::now(),
                TransportExtra {
                    bytes: Some(3),
                    status: Some(503),
                },
            ),
            None
        );
        assert!(
            emit_transport_diagnostic(
                "send-exception",
                Instant::now(),
                TransportExtra {
                    bytes: Some(-4),
                    status: Some(503),
                },
            )
            .is_some()
        );
        assert!(
            emit_transport_diagnostic(
                "non-sse-embedded-status",
                Instant::now(),
                TransportExtra {
                    bytes: Some(i64::MAX),
                    status: Some(599),
                },
            )
            .is_some()
        );
        assert!(
            emit_transport_diagnostic(
                "http-response-5xx",
                Instant::now(),
                TransportExtra {
                    bytes: Some(8),
                    status: Some(499),
                },
            )
            .is_some()
        );
        assert!(
            emit_transport_diagnostic(
                "http-response-5xx",
                Instant::now(),
                TransportExtra {
                    bytes: Some(8),
                    status: Some(600),
                },
            )
            .is_some()
        );
        let events = capture.events();
        assert!(transport_diagnostics_built() >= before + 4);
        assert_eq!(events.len(), 4, "{events:?}");
        assert_eq!(events[0].source, "send-exception");
        assert_eq!(events[0].bytes, None);
        assert_eq!(events[0].status, None);
        assert_eq!(events[1].source, "non-sse-embedded-status");
        assert_eq!(events[1].bytes, Some(MAX_COUNTED_BYTES));
        assert_eq!(events[1].status, Some(599));
        assert_eq!(events[2].status, None);
        assert_eq!(events[3].status, None);
        for event in &events {
            let line = encode(event).expect("bounded line");
            assert!(line.len() <= MAX_LINE_BYTES, "{line}");
            assert!(!line.contains(LEAK), "{line}");
            assert!(!line.contains('\n'));
            assert!(TRANSPORT_SOURCES.contains(&event.source));
        }
    }

    #[test]
    fn install_captures_events_and_none_restores_noop_default() {
        let nonce_captured = 42_424_242_i64;
        let nonce_noop = 52_525_252_i64;
        let seen = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&seen);
        install_transport_diagnostics(Some(Arc::new(move |event| {
            recorded
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .push(event.clone());
        })));
        let d1 = emit_transport_diagnostic(
            "send-exception",
            Instant::now(),
            TransportExtra {
                bytes: Some(nonce_captured),
                status: None,
            },
        );
        assert!(d1.is_some());
        install_transport_diagnostics(None);

        let count_after_install = {
            let recorded = seen.lock().unwrap_or_else(|poison| poison.into_inner());
            assert!(
                recorded.iter().any(|event| event.bytes == Some(nonce_captured as u64)
                    && event.source == "send-exception"
                    && event.status.is_none()),
                "{recorded:?}"
            );
            recorded.len()
        };

        // With `None` restored, emitting still returns structured `details` while the sink is a pure no-op.
        let d2 = emit_transport_diagnostic(
            "http-response-5xx",
            Instant::now(),
            TransportExtra {
                bytes: Some(nonce_noop),
                status: Some(503),
            },
        )
        .expect("structured details returned");
        assert_eq!(d2["transport"]["source"], "http-response-5xx");
        assert_eq!(d2["transport"]["status"], 503);
        assert_eq!(d2["transport"]["bytes"], nonce_noop);
        let recorded = seen.lock().unwrap_or_else(|poison| poison.into_inner());
        assert_eq!(recorded.len(), count_after_install);
    }

    #[test]
    fn retry_after_parses_delta_seconds_and_strict_imf_fixdate() {
        let base_now_ms = 1_700_000_000_000_i64; // Tue, 14 Nov 2023 22:13:20 GMT

        // Delta-seconds + ASCII OWS + saturation
        assert_eq!(parse_retry_after_ms("0", base_now_ms), Some(0));
        assert_eq!(parse_retry_after_ms("  \t2\t ", base_now_ms), Some(2_000));
        assert_eq!(parse_retry_after_ms("300", base_now_ms), Some(MAX_RETRY_AFTER_MS));
        assert_eq!(parse_retry_after_ms("301", base_now_ms), Some(MAX_RETRY_AFTER_MS));
        assert_eq!(
            parse_retry_after_ms("999999999999999999999999999999", base_now_ms),
            Some(MAX_RETRY_AFTER_MS)
        );
        assert_eq!(parse_retry_after_ms("", base_now_ms), None);
        assert_eq!(parse_retry_after_ms("   ", base_now_ms), None);
        assert_eq!(parse_retry_after_ms("-5", base_now_ms), None);
        assert_eq!(parse_retry_after_ms("1.5", base_now_ms), None);
        assert_eq!(parse_retry_after_ms("5s", base_now_ms), None);

        // Strict IMF-fixdate: +10s future, past -> Some(0), far future -> clamped 300_000
        assert_eq!(
            parse_retry_after_ms("Tue, 14 Nov 2023 22:13:30 GMT", base_now_ms),
            Some(10_000)
        );
        assert_eq!(
            parse_retry_after_ms(" \tTue, 14 Nov 2023 22:13:10 GMT\t ", base_now_ms),
            Some(0)
        );
        assert_eq!(
            parse_retry_after_ms("Tue, 14 Nov 2023 22:30:00 GMT", base_now_ms),
            Some(MAX_RETRY_AFTER_MS)
        );

        // Leap year validation: 2024-02-29 valid, 2025-02-29 invalid, Feb 31 invalid
        let leap_now_ms = 1_709_164_790_000_i64; // Thu, 28 Feb 2024 23:59:50 GMT
        assert_eq!(
            parse_retry_after_ms("Thu, 29 Feb 2024 00:00:00 GMT", leap_now_ms),
            Some(10_000)
        );
        assert_eq!(
            parse_retry_after_ms("Sat, 29 Feb 2025 00:00:00 GMT", base_now_ms),
            None
        );
        assert_eq!(
            parse_retry_after_ms("Mon, 31 Feb 2024 00:00:00 GMT", base_now_ms),
            None
        );

        // Strict grammar rejections: non-GMT, RFC 850, asctime, invalid time, wrong case
        for bad in [
            "Tue, 14 Nov 2023 22:13:30 UTC",
            "Tue, 14 Nov 2023 22:13:30 +0000",
            "tue, 14 Nov 2023 22:13:30 GMT",
            "Tue, 14 nov 2023 22:13:30 GMT",
            "Tuesday, 14-Nov-23 22:13:30 GMT",
            "Tue Nov 14 22:13:30 2023",
            "Tue, 14 Nov 2023 24:00:00 GMT",
            "Tue, 14 Nov 2023 22:60:00 GMT",
            "Tue, 14 Nov 2023 22:13:60 GMT",
            "Tue, 00 Nov 2023 22:13:30 GMT",
        ] {
            assert_eq!(parse_retry_after_ms(bad, base_now_ms), None, "bad={bad}");
        }
    }

    #[test]
    fn public_diagnostics_enforces_strict_per_code_allowlist() {
        // transport: strips extra keys and disallows status on non-status source
        assert_eq!(
            public_diagnostics(
                "transport",
                Some(&json!({
                    "transport": {
                        "source": "send-exception",
                        "elapsedMs": 42,
                        "bytes": 100,
                        "status": 503,
                        "secret": LEAK,
                    },
                    "extra": BODY
                }))
            ),
            Some(json!({"transport": {"source": "send-exception", "elapsedMs": 42, "bytes": 100}}))
        );
        assert_eq!(
            public_diagnostics(
                "transport",
                Some(&json!({
                    "transport": {"source": "http-response-5xx", "elapsedMs": 5, "status": 503}
                }))
            ),
            Some(json!({"transport": {"source": "http-response-5xx", "elapsedMs": 5, "status": 503}}))
        );
        assert_eq!(
            public_diagnostics("transport", Some(&json!({"limit": 100, "elapsedMs": 5}))),
            None
        );

        // incomplete-stream
        assert_eq!(
            public_diagnostics("incomplete-stream", Some(&json!({"elapsedMs": 12, "bytes": 9, "raw": LEAK}))),
            Some(json!({"elapsedMs": 12, "bytes": 9}))
        );
        assert_eq!(
            public_diagnostics("incomplete-stream", Some(&json!({"elapsedMs": 12}))),
            Some(json!({"elapsedMs": 12}))
        );

        // stream-idle-timeout
        assert_eq!(
            public_diagnostics("stream-idle-timeout", Some(&json!({"limit": 500, "elapsedMs": 505, "x": 1}))),
            Some(json!({"limit": 500, "elapsedMs": 505}))
        );
        assert_eq!(
            public_diagnostics("stream-idle-timeout", Some(&json!({"limit": 0, "elapsedMs": 5}))),
            None
        );

        // rate-limit: allows status=429, retryAfterMs, and bounded upstream
        assert_eq!(
            public_diagnostics(
                "rate-limit",
                Some(&json!({
                    "status": 429,
                    "retryAfterMs": 0,
                    "upstream": {"type": "rate_limit_error", "message": format!("  {BODY} {LEAK}  ")},
                    "msg": BODY
                }))
            ),
            Some(json!({
                "status": 429,
                "retryAfterMs": 0,
                "upstream": {"type": "rate_limit_error", "message": format!("{BODY} {LEAK}")}
            }))
        );
        assert_eq!(
            public_diagnostics("rate-limit", Some(&json!({"status": 500}))),
            None
        );

        // model-error: preserves status (200..=599) + bounded unredacted upstream.{type, code, message}
        let mid_msg = "M".repeat(1500);
        assert_eq!(
            public_diagnostics(
                "model-error",
                Some(&json!({
                    "status": 500,
                    "upstream": {
                        "type": "vendor/api_error",
                        "code": "bad_payload",
                        "message": format!("  Bearer sk-raw-123 https://x.invalid {mid_msg}  "),
                        "ignored": true
                    },
                    "extra": 1
                }))
            ),
            Some(json!({
                "status": 500,
                "upstream": {
                    "type": "vendor/api_error",
                    "code": "bad_payload",
                    "message": format!("Bearer sk-raw-123 https://x.invalid {mid_msg}")
                }
            }))
        );
        assert_eq!(
            public_diagnostics("model-error", Some(&json!({"upstream": {"type": "has space"}}))),
            None
        );
        assert_eq!(
            public_diagnostics("model-error", Some(&json!({"status": 199}))),
            None
        );
        assert_eq!(
            public_diagnostics("model-error", Some(&json!({"status": 600}))),
            None
        );

        // UTF-8 codepoint-boundary truncation at MAX_UPSTREAM_MESSAGE_BYTES (4096)
        assert_eq!(MAX_UPSTREAM_MESSAGE_BYTES, 4096);
        assert_eq!(bound_upstream_message("   \t\n  "), None);
        let over_cjk = "汉".repeat(2000); // 6000 bytes
        let trunc = truncate_utf8_bytes(&over_cjk, MAX_UPSTREAM_MESSAGE_BYTES);
        assert!(trunc.len() <= MAX_UPSTREAM_MESSAGE_BYTES);
        assert_eq!(trunc.len(), (MAX_UPSTREAM_MESSAGE_BYTES / 3) * 3);
        let over_emoji = "a".to_owned() + &"😀".repeat(1200); // 4801 bytes
        let diag_emoji = public_diagnostics(
            "model-error",
            Some(&json!({"upstream": {"message": over_emoji}})),
        )
        .expect("bounded emoji message");
        let saved_msg = diag_emoji["upstream"]["message"].as_str().unwrap();
        assert!(saved_msg.len() <= MAX_UPSTREAM_MESSAGE_BYTES);
        assert_eq!(saved_msg.len(), 1 + ((MAX_UPSTREAM_MESSAGE_BYTES - 1) / 4) * 4);

        // transport: optionally attaches bounded upstream ONLY when valid transport object exists
        assert_eq!(
            public_diagnostics(
                "transport",
                Some(&json!({
                    "transport": {"source": "http-response-5xx", "elapsedMs": 5, "status": 502},
                    "upstream": {"type": "bad_gateway", "message": "upstream overloaded"}
                }))
            ),
            Some(json!({
                "transport": {"source": "http-response-5xx", "elapsedMs": 5, "status": 502},
                "upstream": {"type": "bad_gateway", "message": "upstream overloaded"}
            }))
        );
        assert_eq!(
            public_diagnostics(
                "transport",
                Some(&json!({"upstream": {"type": "bad_gateway", "message": "no transport"}}))
            ),
            None
        );

        // invalid-request: status in 400..=499 + optional upstream
        assert_eq!(
            public_diagnostics(
                "invalid-request",
                Some(&json!({
                    "status": 400,
                    "upstream": {"type": "invalid_request_error", "code": "invalid_schema", "message": "bad schema"},
                    "extra": 1
                }))
            ),
            Some(json!({
                "status": 400,
                "upstream": {"type": "invalid_request_error", "code": "invalid_schema", "message": "bad schema"}
            }))
        );
        assert_eq!(
            public_diagnostics("invalid-request", Some(&json!({"status": 500}))),
            None
        );
        assert_eq!(
            public_diagnostics("invalid-request", Some(&json!({"status": 302}))),
            None
        );

        // model-auth: status in {401, 403} + optional upstream
        assert_eq!(
            public_diagnostics(
                "model-auth",
                Some(&json!({"status": 401, "upstream": {"type": "authentication_error", "message": "bad key"}}))
            ),
            Some(json!({"status": 401, "upstream": {"type": "authentication_error", "message": "bad key"}}))
        );
        assert_eq!(
            public_diagnostics("model-auth", Some(&json!({"status": 403}))),
            Some(json!({"status": 403}))
        );
        assert_eq!(
            public_diagnostics("model-auth", Some(&json!({"status": 400}))),
            None
        );

        // context-overflow: status in {400, 413} + optional upstream
        assert_eq!(
            public_diagnostics(
                "context-overflow",
                Some(&json!({"status": 413, "upstream": {"message": "Request too large"}, "retryAfterMs": 1000}))
            ),
            Some(json!({"status": 413, "upstream": {"message": "Request too large"}}))
        );
        assert_eq!(
            public_diagnostics(
                "context-overflow",
                Some(&json!({"status": 503, "upstream": {"type": "context_length_exceeded"}}))
            ),
            Some(json!({"upstream": {"type": "context_length_exceeded"}}))
        );

        // invalid-stream: disjoint {status, code?, upstream?} vs {reason} branches
        assert_eq!(
            public_diagnostics(
                "invalid-stream",
                Some(&json!({
                    "status": 200,
                    "code": "bad_json",
                    "upstream": {"type": "err_t", "message": "plain"},
                    "body": BODY
                }))
            ),
            Some(json!({
                "status": 200,
                "code": "bad_json",
                "upstream": {"type": "err_t", "message": "plain"}
            }))
        );
        assert_eq!(
            public_diagnostics(
                "invalid-stream",
                Some(&json!({"status": 200, "reason": "invalid-delta", "body": BODY}))
            ),
            Some(json!({"status": 200}))
        );
        assert_eq!(
            public_diagnostics(
                "invalid-stream",
                Some(&json!({"status": 200, "code": "bad_json", "reason": "invalid-delta"}))
            ),
            Some(json!({"status": 200, "code": "bad_json"}))
        );
        assert_eq!(INVALID_STREAM_REASONS.len(), 16);
        for &reason in INVALID_STREAM_REASONS {
            assert_eq!(
                public_diagnostics(
                    "invalid-stream",
                    Some(&json!({
                        "reason": reason,
                        "code": "bad_json",
                        "upstream": {"message": "must-strip"},
                        "body": BODY
                    }))
                ),
                Some(json!({"reason": reason})),
                "reason={reason}"
            );
            let err = invalid_stream_error(reason);
            assert_eq!(err.code, "invalid-stream");
            assert_eq!(err.to_string(), "invalid-stream");
            assert!(!err.retryable);
            assert!(err.is_model_error);
            assert_eq!(err.details, Some(json!({"reason": reason})));
        }
        assert_eq!(
            public_diagnostics(
                "invalid-stream",
                Some(&json!({"reason": format!("free prose {LEAK}")}))
            ),
            None
        );
        assert_eq!(
            public_diagnostics("invalid-stream", Some(&json!({"status": 500}))),
            None
        );

        // non-allowlisted model code
        assert_eq!(
            public_diagnostics("invalid-usage", Some(&json!({"status": 200, "upstream": {"message": "x"}}))),
            None
        );
    }

    fn assert_clean(event: &super::TransportDiagnostic, extra: &[&str]) {
        let line = encode(event).expect("line");
        assert!(line.len() <= MAX_LINE_BYTES, "{line}");
        assert!(!line.contains('\n') && !line.contains('\r'));
        assert!(event.elapsed_ms < 60_000, "{line}");
        let forbidden = [
            LEAK,
            BODY,
            "authorization",
            "x-api-key",
            "127.0.0.1",
            "chat/completions",
            "http://",
            "https://",
            "Bearer",
            "server_error",
            "overloaded_error",
            "reqwest",
            "hyper",
        ];
        for item in forbidden.iter().copied().chain(extra.iter().copied()) {
            assert!(!line.contains(item), "{item} in {line}");
        }
    }

    struct Reply {
        status: u16,
        content_type: &'static str,
        extra_headers: Vec<(&'static str, &'static str)>,
        body: Vec<u8>,
        reset_after: bool,
    }

    fn serve(reply: Reply) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        listener.set_nonblocking(true).unwrap();
        std::thread::spawn(move || {
            let started = Instant::now();
            let mut socket = loop {
                match listener.accept() {
                    Ok((socket, _)) => break socket,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        if started.elapsed() > Duration::from_secs(30) {
                            return;
                        }
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => return,
                }
            };
            let _ = socket.set_nonblocking(false);
            let _ = socket.set_read_timeout(Some(Duration::from_secs(10)));
            let _ = socket.set_write_timeout(Some(Duration::from_secs(10)));
            let mut bytes = Vec::new();
            loop {
                let mut buffer = [0_u8; 4096];
                match socket.read(&mut buffer) {
                    Ok(0) | Err(_) => break,
                    Ok(count) => bytes.extend_from_slice(&buffer[..count]),
                }
                if bytes.windows(4).any(|window| window == b"\r\n\r\n") {
                    break;
                }
            }
            let length = if reply.reset_after {
                reply.body.len() + 64_000
            } else {
                reply.body.len()
            };
            let mut header = format!(
                "HTTP/1.1 {status} X\r\nContent-Type: {content_type}\r\nContent-Length: {length}\r\n",
                status = reply.status,
                content_type = reply.content_type,
            );
            for (k, v) in &reply.extra_headers {
                header.push_str(&format!("{k}: {v}\r\n"));
            }
            header.push_str("Connection: close\r\n\r\n");
            if socket.write_all(header.as_bytes()).is_err()
                || socket.write_all(&reply.body).is_err()
            {
                return;
            }
            let _ = socket.flush();
            if reply.reset_after {
                std::thread::sleep(Duration::from_millis(50));
                let _ = socket.shutdown(Shutdown::Both);
            }
        });
        base
    }

    fn hang() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        listener.set_nonblocking(true).unwrap();
        std::thread::spawn(move || {
            let started = Instant::now();
            let mut socket = loop {
                match listener.accept() {
                    Ok((socket, _)) => break socket,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        if started.elapsed() > Duration::from_secs(30) {
                            return;
                        }
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => return,
                }
            };
            let _ = socket.set_read_timeout(Some(Duration::from_secs(2)));
            let mut buffer = [0_u8; 4096];
            let _ = socket.read(&mut buffer);
            std::thread::sleep(Duration::from_secs(2));
        });
        base
    }

    fn request(base: &str) -> Value {
        json!({
            "provider": {"baseUrl": base, "auth": {"scheme": "bearer"}},
            "secret": LEAK,
            "payload": {
                "model": "text",
                "messages": [{"role": "user", "content": "hello"}],
                "maxOutputTokens": 32
            }
        })
    }

    async fn pull(request: Value) -> Result<Error, String> {
        let mut stream = match ChatCompletions.stream(request).await {
            Err(error) => return Ok(error),
            Ok(stream) => stream,
        };
        while let Some(event) = stream.next().await {
            if let Err(error) = event {
                return Ok(error);
            }
        }
        Err("the protocol completed without a failure".into())
    }

    async fn exchange(reply: Reply) -> (Error, Vec<super::TransportDiagnostic>) {
        let base = serve(reply);
        let capture = CapturedDiagnostics::install();
        let error = pull(request(&base)).await.expect("protocol failure");
        (error, capture.events())
    }

    fn closed_port() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        format!("http://{address}/v1")
    }

    #[tokio::test(flavor = "current_thread")]
    async fn send_exception_attaches_bounded_details_and_keeps_no_secret() {
        let capture = CapturedDiagnostics::install();
        let error = pull(request(&closed_port())).await.expect("refused");
        assert_eq!(error.code, "transport");
        assert!(error.retryable);
        let td = error.details.as_ref().expect("transport details")["transport"]
            .as_object()
            .expect("transport object");
        assert_eq!(td.get("source").and_then(Value::as_str), Some("send-exception"));
        assert!(td.get("elapsedMs").and_then(Value::as_u64).is_some());
        assert!(!td.contains_key("bytes"));
        assert!(!td.contains_key("status"));
        assert!(!format!("{error:?}").contains(LEAK));
        let events = capture.events();
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].source, "send-exception");
        assert_eq!(events[0].bytes, None);
        assert_eq!(events[0].status, None);
        assert_clean(&events[0], &[]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn http_503_attaches_transport_details_and_parses_retry_after() {
        let body = json!({"error": {"code": "server_error", "message": BODY}})
            .to_string()
            .into_bytes();
        let (error, events) = exchange(Reply {
            status: 503,
            content_type: "application/json",
            extra_headers: vec![("Retry-After", "3")],
            body,
            reset_after: false,
        })
        .await;
        assert_eq!(error.code, "transport");
        assert!(error.retryable);
        assert_eq!(error.retry_after_ms, 3_000);
        let details = error.details.as_ref().expect("transport details");
        let td = details["transport"].as_object().expect("transport object");
        assert_eq!(td.get("source").and_then(Value::as_str), Some("http-response-5xx"));
        assert_eq!(td.get("status").and_then(Value::as_u64), Some(503));
        assert!(!td.contains_key("bytes"));
        assert_eq!(
            details["upstream"],
            json!({"code": "server_error", "message": BODY})
        );
        assert!(!format!("{error:?}").contains(LEAK));
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].source, "http-response-5xx");
        assert_eq!(events[0].status, Some(503));
        assert_eq!(events[0].bytes, None);
        assert_clean(&events[0], &[]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn context_overflow_on_a_5xx_is_not_transport_and_drops_retry_after() {
        let body = json!({"error": {"type": "context_length_exceeded", "message": BODY}})
            .to_string()
            .into_bytes();
        let (error, events) = exchange(Reply {
            status: 503,
            content_type: "application/json",
            extra_headers: vec![("Retry-After", "5")],
            body,
            reset_after: false,
        })
        .await;
        assert_eq!(error.code, "context-overflow");
        assert!(!error.retryable);
        assert_eq!(error.retry_after_ms, 0);
        assert_eq!(
            error.details,
            Some(json!({
                "status": 503,
                "upstream": {"type": "context_length_exceeded", "message": BODY}
            }))
        );
        assert!(events.is_empty(), "{events:?}");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn sse_token_and_embedded_status_are_different_sources() {
        let frame = format!(
            "data: {}\n\n",
            json!({"error": {"type": "overloaded_error", "message": format!("{BODY} {LEAK}")}})
        );
        let (error, events) = exchange(Reply {
            status: 200,
            content_type: "text/event-stream",
            extra_headers: vec![],
            body: frame.clone().into_bytes(),
            reset_after: false,
        })
        .await;
        assert_eq!(error.code, "transport");
        assert!(error.retryable);
        let td = &error.details.as_ref().unwrap()["transport"];
        assert_eq!(td["source"], "sse-error-token");
        assert_eq!(td["bytes"], frame.len() as u64);
        assert!(td.get("status").is_none());
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].source, "sse-error-token");
        assert_eq!(events[0].status, None);
        assert_eq!(events[0].bytes, Some(frame.len() as u64));
        assert_clean(&events[0], &[]);

        let frame = format!(
            "data: {}\n\n",
            json!({"error": {"code": 503, "message": format!("{BODY} {LEAK}")}})
        );
        let (error, events) = exchange(Reply {
            status: 200,
            content_type: "text/event-stream",
            extra_headers: vec![],
            body: frame.clone().into_bytes(),
            reset_after: false,
        })
        .await;
        let td = &error.details.as_ref().unwrap()["transport"];
        assert_eq!(td["source"], "sse-embedded-status");
        assert_eq!(td["status"], 503);
        assert_eq!(td["bytes"], frame.len() as u64);
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].source, "sse-embedded-status");
        assert_eq!(events[0].status, Some(503));
        assert_eq!(events[0].bytes, Some(frame.len() as u64));
        assert_clean(&events[0], &[]);

        let frame = format!(
            "data: {}\n\n",
            json!({"error": {"code": "server_error", "type": 503}})
        );
        let (error, events) = exchange(Reply {
            status: 200,
            content_type: "text/event-stream",
            extra_headers: vec![],
            body: frame.into_bytes(),
            reset_after: false,
        })
        .await;
        assert_eq!(error.code, "transport");
        assert_eq!(error.details.as_ref().unwrap()["transport"]["source"], "sse-error-token");
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].source, "sse-error-token");
        assert_eq!(events[0].status, None);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn non_sse_token_and_embedded_status_are_not_the_http_status() {
        let body = json!({"error": {"type": "server_error", "message": format!("{BODY} {LEAK}")}})
            .to_string();
        let (error, events) = exchange(Reply {
            status: 200,
            content_type: "application/json",
            extra_headers: vec![],
            body: body.clone().into_bytes(),
            reset_after: false,
        })
        .await;
        assert_eq!(error.code, "transport");
        assert!(error.retryable);
        let td = &error.details.as_ref().unwrap()["transport"];
        assert_eq!(td["source"], "non-sse-error-token");
        assert_eq!(td["bytes"], body.len() as u64);
        assert!(td.get("status").is_none());
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].source, "non-sse-error-token");
        assert_eq!(events[0].status, None);
        assert_eq!(events[0].bytes, Some(body.len() as u64));
        assert_clean(&events[0], &[]);

        let body = json!({"error": {"code": 503, "message": format!("{BODY} {LEAK}")}}).to_string();
        let (error, events) = exchange(Reply {
            status: 200,
            content_type: "application/json",
            extra_headers: vec![],
            body: body.clone().into_bytes(),
            reset_after: false,
        })
        .await;
        let td = &error.details.as_ref().unwrap()["transport"];
        assert_eq!(td["source"], "non-sse-embedded-status");
        assert_eq!(td["status"], 503);
        assert_eq!(td["bytes"], body.len() as u64);
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].source, "non-sse-embedded-status");
        assert_eq!(events[0].status, Some(503));
        assert_eq!(events[0].bytes, Some(body.len() as u64));
        assert_clean(&events[0], &[]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn read_failures_are_stream_read_exception_without_the_cause_text() {
        let mut frame = b"data: ".to_vec();
        frame.extend_from_slice(LEAK.as_bytes());
        frame.extend_from_slice(&[0xff, b'\n', b'\n']);
        let (error, events) = exchange(Reply {
            status: 200,
            content_type: "text/event-stream",
            extra_headers: vec![],
            body: frame.clone(),
            reset_after: false,
        })
        .await;
        assert_eq!(error.code, "transport");
        assert!(error.retryable);
        assert_eq!(
            error.details.as_ref().unwrap()["transport"]["source"],
            "stream-read-exception"
        );
        assert_eq!(
            error.details.as_ref().unwrap()["transport"]["bytes"],
            frame.len() as u64
        );
        assert!(!format!("{error:?}").contains(LEAK));
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].source, "stream-read-exception");
        assert_eq!(events[0].status, None);
        assert_eq!(events[0].bytes, Some(frame.len() as u64));
        assert_clean(&events[0], &[]);

        let tail = vec![b'x', 0xff];
        let (error, events) = exchange(Reply {
            status: 200,
            content_type: "text/event-stream",
            extra_headers: vec![],
            body: tail.clone(),
            reset_after: false,
        })
        .await;
        assert_eq!(error.code, "transport");
        assert_eq!(
            error.details.as_ref().unwrap()["transport"]["source"],
            "stream-read-exception"
        );
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].source, "stream-read-exception");
        assert_eq!(events[0].bytes, Some(tail.len() as u64));

        let mut partial = b"data: {\"secret\":\"".to_vec();
        partial.extend_from_slice(LEAK.as_bytes());
        let (error, events) = exchange(Reply {
            status: 200,
            content_type: "text/event-stream",
            extra_headers: vec![],
            body: partial,
            reset_after: true,
        })
        .await;
        assert_eq!(error.code, "transport");
        assert_eq!(
            error.details.as_ref().unwrap()["transport"]["source"],
            "stream-read-exception"
        );
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].source, "stream-read-exception");
        assert_eq!(events[0].status, None);
        assert_clean(&events[0], &[]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn non_transport_frames_and_a_dropped_send_emit_nothing() {
        let rate = format!(
            "data: {}\n\n",
            json!({"error": {"type": "rate_limit", "message": BODY}})
        );
        let (error, events) = exchange(Reply {
            status: 200,
            content_type: "text/event-stream",
            extra_headers: vec![],
            body: rate.into_bytes(),
            reset_after: false,
        })
        .await;
        assert_eq!(error.code, "rate-limit");
        assert!(error.retryable);
        assert_eq!(
            error.details,
            Some(json!({"upstream": {"type": "rate_limit", "message": BODY}}))
        );
        assert!(events.is_empty(), "{events:?}");

        let missed = format!(
            "data: {}\n\n",
            json!({"error": {"type": "weird_error", "message": BODY}})
        );
        let (error, events) = exchange(Reply {
            status: 200,
            content_type: "text/event-stream",
            extra_headers: vec![],
            body: missed.into_bytes(),
            reset_after: false,
        })
        .await;
        assert_eq!(error.code, "model-error");
        assert!(!error.retryable);
        assert_eq!(
            error.details,
            Some(json!({"upstream": {"type": "weird_error", "message": BODY}}))
        );
        assert!(events.is_empty(), "{events:?}");

        let api = json!({"error": {"type": "api_error", "message": format!("{BODY} {LEAK}")}})
            .to_string();
        let (error, events) = exchange(Reply {
            status: 200,
            content_type: "application/json",
            extra_headers: vec![],
            body: api.into_bytes(),
            reset_after: false,
        })
        .await;
        assert_eq!(error.code, "model-error");
        assert!(events.is_empty(), "{events:?}");

        let base = hang();
        let capture = CapturedDiagnostics::install();
        let hung = tokio::time::timeout(
            Duration::from_millis(200),
            ChatCompletions.stream(request(&base)),
        )
        .await;
        assert!(hung.is_err(), "dropping an in-flight send must not finish");
        assert!(capture.events().is_empty(), "{:?}", capture.events());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_panicking_sink_does_not_replace_the_model_failure() {
        LOCAL.with(|slot| {
            *slot.borrow_mut() = Some(Arc::new(|_| panic!("sink {LEAK} http://127.0.0.1")));
        });
        struct Clear;
        impl Drop for Clear {
            fn drop(&mut self) {
                LOCAL.with(|slot| *slot.borrow_mut() = None);
            }
        }
        let _clear = Clear;
        let error = pull(request(&closed_port())).await.expect("refused");
        assert_eq!(error.code, "transport");
        assert!(error.retryable);
        assert_eq!(
            error.details.as_ref().unwrap()["transport"]["source"],
            "send-exception"
        );
        assert_eq!(error.to_string(), "transport");
        assert!(!format!("{error:?}").contains(LEAK));
    }

    #[test]
    fn raw_cause_scrubs_proxy_credentials_and_bounds_headers_and_cause() {
        use super::{
            MAX_RAW_CAUSE_BYTES, MAX_RAW_HEADER_BYTES, bound_raw_header_value,
            scrub_cause_credentials,
        };

        // Proxy credentials scrubbed while preserving host, path, and multiple URLs.
        assert_eq!(
            scrub_cause_credentials("proxy connect failed via http://alice:s3cr3t!@proxy.internal:8080/v1"),
            "proxy connect failed via http://***@proxy.internal:8080/v1"
        );
        // Password containing `@` must scrub up to the LAST `@` in the authority.
        assert_eq!(
            scrub_cause_credentials("https://user:p@ss@word@proxy.example.com:3128/path"),
            "https://***@proxy.example.com:3128/path"
        );
        // `@` in the path after `/` is NOT userinfo and must remain untouched.
        assert_eq!(
            scrub_cause_credentials("GET https://api.example.com/users/alice@example.com failed"),
            "GET https://api.example.com/users/alice@example.com failed"
        );
        // Multiple proxy URLs in one cause string are all scrubbed.
        assert_eq!(
            scrub_cause_credentials("from http://u1:p1@a:1 to https://u2:p2@b:2"),
            "from http://***@a:1 to https://***@b:2"
        );
        // Comma-separated target + proxy URLs: first authority MUST stop before `,` and `://`
        // so the target host is preserved and the proxy credentials are scrubbed.
        assert_eq!(
            scrub_cause_credentials(
                "target=https://api.openai.com,proxy=http://alice:s3cr3t@proxy:8080/v1"
            ),
            "target=https://api.openai.com,proxy=http://***@proxy:8080/v1"
        );
        // Comma-separated multiple credentialed URLs are both scrubbed without cross-URL clobbering.
        assert_eq!(
            scrub_cause_credentials("http://u1:p1@a:1,http://u2:p2@b:2"),
            "http://***@a:1,http://***@b:2"
        );
        // Query string containing `@` after `?` is NOT userinfo and remains unchanged.
        assert_eq!(
            scrub_cause_credentials("https://api.example.com?user=a@b.com"),
            "https://api.example.com?user=a@b.com"
        );
        // IPv6 host literal preserves `]` and `:` while scrubbing userinfo.
        assert_eq!(
            scrub_cause_credentials("http://u:p@[::1]:8080/v1"),
            "http://***@[::1]:8080/v1"
        );
        // Delimiter-free adjacent `://` still bounds the preceding authority cleanly.
        assert_eq!(
            scrub_cause_credentials("https://api.openai.com|http://alice:s3cr3t@proxy:8080/v1"),
            "https://api.openai.com|http://***@proxy:8080/v1"
        );
        // Parenthesized / quoted / angle-bracketed URLs stop at closing punctuation.
        assert_eq!(
            scrub_cause_credentials("connect (http://alice:pw@proxy:8080) failed"),
            "connect (http://***@proxy:8080) failed"
        );
        // Header value trimming & 256-byte UTF-8 boundary truncation.
        assert_eq!(bound_raw_header_value("   "), None);
        assert_eq!(bound_raw_header_value("  req_123  ").as_deref(), Some("req_123"));
        let long_hdr = "é".repeat(200); // 400 UTF-8 bytes
        let bounded = bound_raw_header_value(&long_hdr).expect("bounded");
        assert!(bounded.len() <= MAX_RAW_HEADER_BYTES);
        assert!(std::str::from_utf8(bounded.as_bytes()).is_ok());

        // Cause truncation stays <= 4096 UTF-8 bytes.
        let huge = format!("http://user:pw@host:8080 {}", "x".repeat(MAX_RAW_CAUSE_BYTES + 100));
        let scrubbed = scrub_cause_credentials(&huge);
        assert!(!scrubbed.contains("user:pw"));
        assert!(scrubbed.contains("http://***@host:8080"));
    }
}
