//! Neutral L1 record key constants, cross-language Unicode scalar `preview`/`contentBytes`
//! extraction, working-set classification, and secondary metadata types shared by L2–L5.

use std::collections::{HashMap, HashSet};

use serde_json::{Map, Value, json};

use super::binding::BINDING_KEY;
use super::conversation::{
    CONVERSATION_PREFIX, DIRECTIVE_PREFIX, SUBTREE_CLOSE_PREFIX, SUBTREE_REPARENT_PREFIX,
    parse_compaction_key, parse_inbox_key, parse_message_key, parse_pending_directive_key,
    parse_turn_key,
};
use super::task_board::parse_task_board_key;
use super::timeline::{BRANCH_PREFIX, CURRENT_KEY, NODE_PREFIX, POINT_PREFIX};

pub(crate) const SESSION_PREFIX: &str = "session:";
pub(crate) const CALL_PREFIX: &str = "call:";
pub(crate) const DELEGATION_PREFIX: &str = "delegation:";
pub(crate) const REQUEST_PREFIX: &str = "request:";
pub(crate) const ATTEMPT_PREFIX: &str = "attempt:";
pub(crate) const INTERACTION_PREFIX: &str = "interaction:";
pub(crate) const REWIND_PREFIX: &str = "rewind:";
pub(crate) const REWIND_OP_PREFIX: &str = "rewind-op:";
pub(crate) const SIDEBAND_PREFIX: &str = "sideband:";

pub(crate) const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;

pub(crate) const DEFAULT_PREVIEW_CHARS: usize = 160;
pub(crate) const MAX_PREVIEW_CHARS: usize = 512;

/// Truncate `text` to at most `max_chars` Unicode scalar values (never splitting UTF-8 or
/// UTF-16 surrogate pairs). Returns empty string when `max_chars == 0`.
pub(crate) fn truncate_unicode_scalars(text: &str, max_chars: usize) -> String {
    if max_chars == 0 || text.is_empty() {
        return String::new();
    }
    text.chars().take(max_chars).collect()
}

/// Extract deterministic `(content_bytes, preview)` from a post-hydration logical message.
///
/// Cross-language rules (`design.md` §3.3):
/// - Real text: non-empty `content`, else `"\n"`-joined non-empty `type == "text"` parts, else `""`.
/// - `content_bytes`: UTF-8 byte length of real text (`0` for image-only messages).
/// - `preview_source`: real text if non-empty, else `"[image]"` if any `type == "image"` part
///   exists, else `""`.
/// - `preview`: first `max_preview_chars` Unicode scalar code points of `preview_source`.
pub(crate) fn extract_message_text_stats(msg: &Value, max_preview_chars: usize) -> (u64, String) {
    let content = msg
        .get("content")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    let parts = msg.get("parts").and_then(Value::as_array);

    let real_text = if let Some(c) = content {
        c.to_owned()
    } else if let Some(arr) = parts {
        let mut texts: Vec<&str> = Vec::new();
        for p in arr {
            if p.get("type").and_then(Value::as_str) == Some("text")
                && let Some(t) = p.get("text").and_then(Value::as_str)
                && !t.is_empty()
            {
                texts.push(t);
            }
        }
        texts.join("\n")
    } else {
        String::new()
    };

    let content_bytes = real_text.len() as u64;
    let preview_source: &str = if !real_text.is_empty() {
        &real_text
    } else if parts.is_some_and(|arr| {
        arr.iter()
            .any(|p| p.get("type").and_then(Value::as_str) == Some("image"))
    }) {
        "[image]"
    } else {
        ""
    };

    (
        content_bytes,
        truncate_unicode_scalars(preview_source, max_preview_chars),
    )
}

/// Argument offload threshold (`64 KiB`): legitimate offloaded `rawArguments` and `prepared`
/// stubs carry exact 2 keys `{"artifactRef": <64-lower-hex>, "bytes": <u64>}` with
/// `bytes > INLINE_ARGUMENT_BYTES`.
pub(crate) const INLINE_ARGUMENT_BYTES: usize = 64 * 1024;

fn is_lower_hex_64(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Strictly classify an offloaded `rawArguments` / `prepared` CAS stub:
/// exact 2 keys (`artifactRef`, `bytes`), lowercase 64-hex `artifactRef`, and
/// `bytes > INLINE_ARGUMENT_BYTES`. Prevents misclassifying inline business objects
/// such as `{"artifactRef": "<64-hex>", "bytes": 42}` as offloaded stubs.
pub(crate) fn parse_offload_stub(val: &Value) -> Option<(&str, u64)> {
    let obj = val.as_object()?;
    if obj.len() != 2 {
        return None;
    }
    let aref = obj.get("artifactRef").and_then(Value::as_str)?;
    let bytes = obj.get("bytes").and_then(Value::as_u64)?;
    if bytes > INLINE_ARGUMENT_BYTES as u64 && is_lower_hex_64(aref) {
        Some((aref, bytes))
    } else {
        None
    }
}

/// Extract deduplicated externalized image `artifactRef` strings from a `parts` / `receiptParts`
/// array (strictly `type == "image"` with explicit 64-hex `artifactRef`, NEVER inline `sha256`).
pub(crate) fn extract_image_artifact_refs(parts: Option<&Value>) -> Vec<String> {
    let Some(arr) = parts.and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for p in arr {
        if p.get("type").and_then(Value::as_str) != Some("image") {
            continue;
        }
        if let Some(s) = p.get("artifactRef").and_then(Value::as_str)
            && is_lower_hex_64(s)
            && seen.insert(s.to_owned())
        {
            out.push(s.to_owned());
        }
    }
    out
}

/// Extract pre-hydration `request:<ref> -> resultBody.artifactRef` mappings from physical JSONL
/// changes BEFORE `response::decode_with_dir` strips `resultBody`.
pub(crate) fn extract_physical_request_result_body_refs(
    changes: &[Value],
) -> HashMap<String, String> {
    let mut out = HashMap::new();
    for ch in changes {
        let Some(id) = ch["id"].as_str() else {
            continue;
        };
        if !id.starts_with(REQUEST_PREFIX) {
            continue;
        }
        if let Some(aref) = ch
            .pointer("/value/resultBody/artifactRef")
            .and_then(Value::as_str)
            && is_lower_hex_64(aref)
        {
            out.insert(id.to_owned(), aref.to_owned());
        }
    }
    out
}

/// Extract admitted deferred tool names from a `search_tools` `CallRecord` (single source of truth
/// shared by L2 derived index metadata and L3 `surface::tool_pool`).
pub(crate) fn extract_search_tools_admitted(call_val: &Value) -> Vec<String> {
    if let Some(arr) = call_val
        .pointer("/evidence/value/admitted")
        .and_then(Value::as_array)
    {
        return arr
            .iter()
            .filter_map(|v| v.as_str().map(str::to_owned))
            .collect();
    }
    if let Some(rc) = call_val.get("receiptContent").and_then(Value::as_str)
        && let Ok(parsed) = serde_json::from_str::<Value>(rc)
    {
        if let Some(arr) = parsed.get("admitted").and_then(Value::as_array) {
            return arr
                .iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect();
        }
    }
    Vec::new()
}

pub(crate) fn is_event_req_key(key: &str) -> bool {
    key.starts_with("conv:") && key.contains(":event-req:")
}

/// Return `true` for keys that MUST ALWAYS reside in the bounded in-memory working set whenever
/// their latest value is non-null.
pub(crate) fn is_always_working_set_key(key: &str) -> bool {
    key.starts_with(SESSION_PREFIX)
        || key == BINDING_KEY
        || key == CURRENT_KEY
        || key.starts_with(BRANCH_PREFIX)
        || key.starts_with(NODE_PREFIX)
        || key.starts_with(POINT_PREFIX)
        || key.starts_with(REWIND_PREFIX)
        || key.starts_with(REWIND_OP_PREFIX)
        || key.starts_with(CONVERSATION_PREFIX)
        || key.starts_with(DELEGATION_PREFIX)
        || parse_task_board_key(key).is_some()
        || parse_compaction_key(key).is_some()
}

/// Return `true` when `(key, value)` belongs in the bounded in-memory working set.
/// Historical `conv:*:msg:*`, `request:*`, `directive:*`, `conv:*:event-req:*`, and terminal
/// `turn`/`call`/`attempt`/`interaction`/`inbox`/`pending-directive`/`sideband` stay on disk.
pub(crate) fn should_keep_in_working_set(key: &str, value: &Value) -> bool {
    if value.is_null() {
        return false;
    }
    if parse_message_key(key).is_some()
        || key.starts_with(REQUEST_PREFIX)
        || key.starts_with(DIRECTIVE_PREFIX)
        || is_event_req_key(key)
    {
        return false;
    }
    if parse_turn_key(key).is_some() {
        return value["status"].as_str() == Some("running");
    }
    if key.starts_with(CALL_PREFIX) {
        if value["status"].as_str() == Some("running") {
            return true;
        }
        let undelivered_sched = value.get("schedule").and_then(Value::as_object).is_some_and(|s| {
            matches!(s.get("ack").and_then(Value::as_str), Some("running" | "queued"))
                && s.get("delivered").and_then(Value::as_bool) != Some(true)
        });
        return undelivered_sched;
    }
    if key.starts_with(ATTEMPT_PREFIX) {
        return value["status"].as_str() == Some("pending");
    }
    if key.starts_with(INTERACTION_PREFIX) {
        return value["status"].as_str() == Some("pending");
    }
    if parse_inbox_key(key).is_some() {
        let st = value["status"].as_str();
        if st == Some("queued") {
            return true;
        }
        // Retain delivered inbox records that carry artifactRefs for O(working_set) read_artifact auth.
        return st == Some("delivered")
            && value["artifactRefs"]
                .as_array()
                .is_some_and(|arr| !arr.is_empty());
    }
    if parse_pending_directive_key(key).is_some() {
        return value["status"].as_str() == Some("queued");
    }
    if key.starts_with(SIDEBAND_PREFIX) {
        return value["status"].as_str() == Some("running");
    }
    if key.starts_with(SUBTREE_CLOSE_PREFIX) {
        return value["status"].as_str() == Some("closing");
    }
    if key.starts_with(SUBTREE_REPARENT_PREFIX) {
        return value["status"].as_str() == Some("reparenting");
    }
    true
}

/// Update `best` with `candidate` when `candidate` is a lexicographically larger non-empty ISO-8601 UTC string.
pub(crate) fn max_iso_timestamp(best: &mut String, candidate: Option<&str>) {
    if let Some(ts) = candidate
        && !ts.is_empty()
        && ts > best.as_str()
    {
        *best = ts.to_owned();
    }
}

// ==================== Lightweight Secondary Metadata Records ====================

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct MessageMeta {
    pub cid: String,
    pub index: u64,
    pub role: String,
    pub event: Option<String>,
    pub turn_id: Option<String>,
    /// Public `createdAt` (`None` when `role == "tool"` per root spec).
    pub created_at: Option<String>,
    /// Stored raw `createdAt` timestamp for deterministic `updatedAt` derivation on tool messages.
    pub raw_created_at: Option<String>,
    pub has_tool_calls: bool,
    pub tool_call_count: u64,
    pub content_bytes: u64,
    /// Up to `MAX_PREVIEW_CHARS` (512) Unicode scalar code points.
    pub preview: String,
    pub image_artifact_refs: Vec<String>,
    pub call_ref: Option<String>,
    pub call_id: Option<String>,
    pub name: Option<String>,
    pub is_error: Option<bool>,
    pub assistant_tool_call_refs: Vec<String>,
    pub response_ref: Option<String>,
}

impl MessageMeta {
    pub(crate) fn from_logical(cid: &str, index: u64, msg: &Value) -> Option<Self> {
        if !msg.is_object() {
            return None;
        }
        let role = msg["role"].as_str().unwrap_or_default().to_owned();
        let event = if role == "event" {
            msg["event"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        } else {
            None
        };
        let turn_id = msg["turnId"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let stored_created_at = msg["createdAt"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let created_at = if role == "tool" {
            None
        } else {
            stored_created_at.clone()
        };
        let tool_calls = msg.get("toolCalls").and_then(Value::as_array);
        let tool_call_count = tool_calls.map_or(0, |a| a.len() as u64);
        let has_tool_calls = tool_call_count > 0;
        let (content_bytes, preview) = extract_message_text_stats(msg, MAX_PREVIEW_CHARS);
        let image_artifact_refs = extract_image_artifact_refs(msg.get("parts"));
        let (call_ref, call_id, name, is_error) = if role == "tool" {
            (
                msg["callRef"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned),
                msg["callId"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned),
                msg["name"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned),
                msg["isError"].as_bool(),
            )
        } else {
            (None, None, None, None)
        };
        let assistant_tool_call_refs = if role == "assistant" {
            tool_calls
                .into_iter()
                .flatten()
                .filter_map(|tc| {
                    tc["callRef"]
                        .as_str()
                        .or_else(|| tc["id"].as_str())
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned)
                })
                .collect()
        } else {
            Vec::new()
        };
        let response_ref = if role == "assistant" {
            msg["responseRef"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        } else {
            None
        };
        Some(Self {
            cid: cid.to_owned(),
            index,
            role,
            event,
            turn_id,
            created_at,
            raw_created_at: stored_created_at,
            has_tool_calls,
            tool_call_count,
            content_bytes,
            preview,
            image_artifact_refs,
            call_ref,
            call_id,
            name,
            is_error,
            assistant_tool_call_refs,
            response_ref,
        })
    }

    pub(crate) fn to_json(&self) -> Value {
        let mut obj = Map::new();
        obj.insert("cid".into(), json!(self.cid));
        obj.insert("index".into(), json!(self.index));
        obj.insert("role".into(), json!(self.role));
        if let Some(ref ev) = self.event {
            obj.insert("event".into(), json!(ev));
        }
        obj.insert("turnId".into(), json!(self.turn_id));
        obj.insert("createdAt".into(), json!(self.created_at));
        if self.role == "tool"
            && let Some(ref raw_ts) = self.raw_created_at
        {
            obj.insert("rawCreatedAt".into(), json!(raw_ts));
        }
        obj.insert("hasToolCalls".into(), json!(self.has_tool_calls));
        obj.insert("toolCallCount".into(), json!(self.tool_call_count));
        obj.insert("contentBytes".into(), json!(self.content_bytes));
        obj.insert("preview".into(), json!(self.preview));
        if !self.image_artifact_refs.is_empty() {
            obj.insert("imageArtifactRefs".into(), json!(self.image_artifact_refs));
        }
        if let Some(ref cr) = self.call_ref {
            obj.insert("callRef".into(), json!(cr));
        }
        if let Some(ref cid) = self.call_id {
            obj.insert("callId".into(), json!(cid));
        }
        if let Some(ref n) = self.name {
            obj.insert("name".into(), json!(n));
        }
        if let Some(ie) = self.is_error {
            obj.insert("isError".into(), json!(ie));
        }
        if !self.assistant_tool_call_refs.is_empty() {
            obj.insert(
                "assistantToolCallRefs".into(),
                json!(self.assistant_tool_call_refs),
            );
        }
        if let Some(ref rref) = self.response_ref {
            obj.insert("responseRef".into(), json!(rref));
        }
        Value::Object(obj)
    }

    pub(crate) fn from_json(val: &Value) -> Option<Self> {
        let obj = val.as_object()?;
        let cid = obj.get("cid")?.as_str()?.to_owned();
        let index = obj.get("index")?.as_u64()?;
        let role = obj.get("role")?.as_str()?.to_owned();
        let event = opt_str_field(obj, "event")?;
        let turn_id = opt_str_field(obj, "turnId")?;
        let created_at = opt_str_field(obj, "createdAt")?;
        let raw_created_at = if role == "tool" {
            opt_str_field(obj, "rawCreatedAt")?
        } else {
            created_at.clone()
        };
        let has_tool_calls = obj.get("hasToolCalls")?.as_bool()?;
        let tool_call_count = obj.get("toolCallCount")?.as_u64()?;
        let content_bytes = obj.get("contentBytes")?.as_u64()?;
        let preview = obj.get("preview")?.as_str()?.to_owned();
        let image_artifact_refs = opt_str_vec_field(obj, "imageArtifactRefs")?;
        let call_ref = opt_str_field(obj, "callRef")?;
        let call_id = opt_str_field(obj, "callId")?;
        let name = opt_str_field(obj, "name")?;
        let is_error = match obj.get("isError") {
            None | Some(Value::Null) => None,
            Some(v) => Some(v.as_bool()?),
        };
        let assistant_tool_call_refs = opt_str_vec_field(obj, "assistantToolCallRefs")?;
        let response_ref = opt_str_field(obj, "responseRef")?;
        let is_tool = role == "tool";
        let event = if role == "event" { event } else { None };
        Some(Self {
            cid,
            index,
            role,
            event,
            turn_id,
            created_at: if is_tool { None } else { created_at },
            raw_created_at,
            has_tool_calls,
            tool_call_count,
            content_bytes,
            preview,
            image_artifact_refs,
            call_ref,
            call_id,
            name,
            is_error,
            assistant_tool_call_refs,
            response_ref,
        })
    }
}

pub(crate) fn parse_safe_nonneg_u64(val: &Value) -> Option<u64> {
    if let Some(u) = val.as_u64() {
        return (u <= MAX_SAFE_INTEGER).then_some(u);
    }
    if let Some(i) = val.as_i64() {
        if i >= 0 {
            let u = i as u64;
            return (u <= MAX_SAFE_INTEGER).then_some(u);
        }
        return None;
    }
    if let Some(f) = val.as_f64()
        && f.is_finite()
        && f >= 0.0
        && f.fract() == 0.0
        && f <= MAX_SAFE_INTEGER as f64
    {
        return Some(f as u64);
    }
    None
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct AttemptUsageMeta {
    pub input: Option<u64>,
    pub output: Option<u64>,
    pub cache_read: Option<u64>,
    pub cache_write: Option<u64>,
    pub reasoning: Option<u64>,
}

impl AttemptUsageMeta {
    pub(crate) fn get(&self, field: &str) -> Option<u64> {
        match field {
            "input" => self.input,
            "output" => self.output,
            "cacheRead" => self.cache_read,
            "cacheWrite" => self.cache_write,
            "reasoning" => self.reasoning,
            _ => None,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.input.is_none()
            && self.output.is_none()
            && self.cache_read.is_none()
            && self.cache_write.is_none()
            && self.reasoning.is_none()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AttemptMeta {
    pub key: String,
    pub request_ref: String,
    pub number: u64,
    pub conversation_id: Option<String>,
    pub turn_id: Option<String>,
    pub model: Option<String>,
    pub purpose: Option<String>,
    pub status: String,
    pub has_usage: bool,
    pub usage: AttemptUsageMeta,
    pub final_fields: Vec<String>,
    pub malformed: bool,
    pub digest: String,
}

pub(crate) fn parse_attempt_key_parts(key: &str) -> Option<(&str, Option<u64>)> {
    let rest = key.strip_prefix(ATTEMPT_PREFIX)?;
    if rest.is_empty() {
        return None;
    }
    if let Some((head, tail)) = rest.rsplit_once(':') {
        if head.is_empty()
            || tail.is_empty()
            || tail.starts_with('0')
            || !tail.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        let num = tail.parse::<u64>().ok()?;
        if num == 0 || num > MAX_SAFE_INTEGER {
            return None;
        }
        return Some((head, Some(num)));
    }
    Some((rest, None))
}

impl AttemptMeta {
    pub(crate) fn from_logical(key: &str, val: &Value, digest: &str) -> Option<Self> {
        if !val.is_object() {
            return None;
        }
        if !key.starts_with(ATTEMPT_PREFIX) {
            return None;
        }
        let mut malformed = false;
        let (key_req, key_num) = match parse_attempt_key_parts(key) {
            Some((r, n)) => (r, n),
            None => {
                malformed = true;
                (key.strip_prefix(ATTEMPT_PREFIX).unwrap_or_default(), None)
            }
        };

        let request_ref = match val.get("requestRef") {
            None | Some(Value::Null) => key_req.to_owned(),
            Some(v) => match v.as_str().filter(|s| !s.is_empty()) {
                Some(s) => {
                    if !malformed && !key_req.is_empty() && s != key_req {
                        malformed = true;
                    }
                    s.to_owned()
                }
                None => {
                    malformed = true;
                    key_req.to_owned()
                }
            },
        };

        let number = match val.get("number") {
            None | Some(Value::Null) => {
                malformed = true;
                key_num.unwrap_or(0)
            }
            Some(v) => match parse_safe_nonneg_u64(v).filter(|&n| n >= 1) {
                Some(n) => {
                    if let Some(kn) = key_num
                        && kn != n
                    {
                        malformed = true;
                    }
                    n
                }
                None => {
                    malformed = true;
                    key_num.unwrap_or(0)
                }
            },
        };

        let status = match val.get("status").and_then(Value::as_str) {
            Some(s) if matches!(s, "pending" | "succeeded" | "failed" | "cancelled") => {
                s.to_owned()
            }
            Some(s) => {
                malformed = true;
                s.to_owned()
            }
            None => {
                malformed = true;
                String::new()
            }
        };

        let mut usage = AttemptUsageMeta::default();
        match val.get("usage") {
            None | Some(Value::Null) => {}
            Some(Value::Object(map)) => {
                for field in ["input", "output", "cacheRead", "cacheWrite", "reasoning"] {
                    let Some(raw) = map.get(field) else {
                        continue;
                    };
                    let Some(parsed) = parse_safe_nonneg_u64(raw) else {
                        malformed = true;
                        continue;
                    };
                    match field {
                        "input" => usage.input = Some(parsed),
                        "output" => usage.output = Some(parsed),
                        "cacheRead" => usage.cache_read = Some(parsed),
                        "cacheWrite" => usage.cache_write = Some(parsed),
                        "reasoning" => usage.reasoning = Some(parsed),
                        _ => {}
                    }
                }
            }
            Some(_) => {
                malformed = true;
            }
        }
        let has_usage = !usage.is_empty();

        let mut final_fields: Vec<String> = Vec::new();
        match val.get("finalFields") {
            None | Some(Value::Null) => {}
            Some(Value::Array(arr)) => {
                for item in arr {
                    let Some(s) = item.as_str() else {
                        malformed = true;
                        continue;
                    };
                    if !matches!(s, "input" | "output" | "cacheRead" | "cacheWrite" | "reasoning")
                        || usage.get(s).is_none()
                    {
                        malformed = true;
                        continue;
                    }
                    if !final_fields.iter().any(|x| x == s) {
                        final_fields.push(s.to_owned());
                    }
                }
            }
            Some(_) => {
                malformed = true;
            }
        }

        Some(Self {
            key: key.to_owned(),
            request_ref,
            number,
            conversation_id: val["conversationId"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            turn_id: val["turnId"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            model: val["model"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            purpose: val["purpose"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            status,
            has_usage,
            usage,
            final_fields,
            malformed,
            digest: digest.to_owned(),
        })
    }

    pub(crate) fn to_json(&self) -> Value {
        let mut obj = Map::new();
        obj.insert("ref".into(), json!(self.key));
        obj.insert("requestRef".into(), json!(self.request_ref));
        obj.insert("number".into(), json!(self.number));
        obj.insert("conversationId".into(), json!(self.conversation_id));
        obj.insert("turnId".into(), json!(self.turn_id));
        obj.insert("model".into(), json!(self.model));
        obj.insert("purpose".into(), json!(self.purpose));
        obj.insert("status".into(), json!(self.status));
        if self.has_usage {
            let mut u = Map::new();
            if let Some(v) = self.usage.input {
                u.insert("input".into(), json!(v));
            }
            if let Some(v) = self.usage.output {
                u.insert("output".into(), json!(v));
            }
            if let Some(v) = self.usage.cache_read {
                u.insert("cacheRead".into(), json!(v));
            }
            if let Some(v) = self.usage.cache_write {
                u.insert("cacheWrite".into(), json!(v));
            }
            if let Some(v) = self.usage.reasoning {
                u.insert("reasoning".into(), json!(v));
            }
            obj.insert("usage".into(), Value::Object(u));
        }
        if !self.final_fields.is_empty() {
            obj.insert("finalFields".into(), json!(self.final_fields));
        }
        if self.malformed {
            obj.insert("malformed".into(), json!(true));
        }
        if !self.digest.is_empty() {
            obj.insert("digest".into(), json!(self.digest));
        }
        Value::Object(obj)
    }

    pub(crate) fn from_json(val: &Value) -> Option<Self> {
        let obj = val.as_object()?;
        let key = obj.get("ref")?.as_str()?.to_owned();
        let request_ref = obj.get("requestRef")?.as_str()?.to_owned();
        let number = obj.get("number")?.as_u64()?;
        let conversation_id = opt_str_field(obj, "conversationId")?;
        let turn_id = opt_str_field(obj, "turnId")?;
        let model = opt_str_field(obj, "model")?;
        let purpose = opt_str_field(obj, "purpose")?;
        let status = obj.get("status")?.as_str()?.to_owned();
        let (has_usage, usage) = match obj.get("usage") {
            None | Some(Value::Null) => (false, AttemptUsageMeta::default()),
            Some(u) => {
                let uobj = u.as_object()?;
                let meta = AttemptUsageMeta {
                    input: match uobj.get("input") {
                        None | Some(Value::Null) => None,
                        Some(v) => Some(v.as_u64()?),
                    },
                    output: match uobj.get("output") {
                        None | Some(Value::Null) => None,
                        Some(v) => Some(v.as_u64()?),
                    },
                    cache_read: match uobj.get("cacheRead") {
                        None | Some(Value::Null) => None,
                        Some(v) => Some(v.as_u64()?),
                    },
                    cache_write: match uobj.get("cacheWrite") {
                        None | Some(Value::Null) => None,
                        Some(v) => Some(v.as_u64()?),
                    },
                    reasoning: match uobj.get("reasoning") {
                        None | Some(Value::Null) => None,
                        Some(v) => Some(v.as_u64()?),
                    },
                };
                (!meta.is_empty(), meta)
            }
        };
        let final_fields = opt_str_vec_field(obj, "finalFields")?;
        let malformed = obj
            .get("malformed")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let digest = opt_str_field(obj, "digest")?.unwrap_or_default();
        Some(Self {
            key,
            request_ref,
            number,
            conversation_id,
            turn_id,
            model,
            purpose,
            status,
            has_usage,
            usage,
            final_fields,
            malformed,
            digest,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CallMeta {
    pub call_ref: String,
    pub conversation_id: String,
    pub turn_id: Option<String>,
    pub name: String,
    pub status: String,
    pub dispatch_started: bool,
    pub change_index: usize,
    pub is_admitted_search_tools: bool,
    pub admitted_tool_names: Vec<String>,
    pub p1: Option<String>,
    pub continuation_digest: Option<String>,
    pub continuation_bytes: Option<u64>,
    pub evidence_artifact_ref: Option<String>,
    pub args_artifact_ref: Option<String>,
    pub arguments_bytes: Option<u64>,
    pub arguments_oversized: bool,
    pub prepared_artifact_ref: Option<String>,
    pub receipt_image_refs: Vec<String>,
    pub is_own_artifact: bool,
    pub has_undelivered_schedule: bool,
    pub schedule_terminal_order: Option<u64>,
}

impl CallMeta {
    pub(crate) fn from_logical(key: &str, val: &Value, change_index: usize) -> Option<Self> {
        if !val.is_object() {
            return None;
        }
        let suffix = key.strip_prefix(CALL_PREFIX)?;
        let call_ref = val["callRef"]
            .as_str()
            .filter(|s| !s.is_empty())
            .unwrap_or(suffix)
            .to_owned();
        let conversation_id = val["conversationId"].as_str().unwrap_or_default().to_owned();
        let turn_id = val["turnId"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let name = val["name"].as_str().unwrap_or_default().to_owned();
        let status = val["status"].as_str().unwrap_or_default().to_owned();
        let dispatch_started = val["dispatchStarted"].as_bool().unwrap_or(false);
        let admitted_tool_names = if name == "search_tools" && status == "succeeded" {
            extract_search_tools_admitted(val)
        } else {
            Vec::new()
        };
        let is_admitted_search_tools = !admitted_tool_names.is_empty();
        let p1 = val
            .pointer("/continuation/p1")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let continuation_digest = val
            .pointer("/continuation/digest")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let continuation_bytes = val.pointer("/continuation/bytes").and_then(Value::as_u64);
        let evidence_artifact_ref = val
            .pointer("/evidence/artifactRef")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let arguments_oversized =
            val.get("argumentsOversized").and_then(Value::as_bool) == Some(true);
        let (args_artifact_ref, arguments_bytes) = if arguments_oversized {
            (None, val.get("argumentsBytes").and_then(Value::as_u64))
        } else if let Some(s) = val.get("rawArguments").and_then(Value::as_str) {
            (None, Some(s.len() as u64))
        } else if let Some((aref, bytes)) = val.get("rawArguments").and_then(parse_offload_stub) {
            (Some(aref.to_owned()), Some(bytes))
        } else {
            let legacy_ref = val
                .get("argumentsRef")
                .and_then(Value::as_str)
                .filter(|s| is_lower_hex_64(s))
                .map(str::to_owned)
                .or_else(|| {
                    val.get("argumentsRef")
                        .and_then(parse_offload_stub)
                        .map(|(aref, _)| aref.to_owned())
                });
            let legacy_bytes = val
                .get("argumentsBytes")
                .and_then(Value::as_u64)
                .or_else(|| {
                    val.get("argumentsRef")
                        .and_then(parse_offload_stub)
                        .map(|(_, b)| b)
                });
            (legacy_ref, legacy_bytes)
        };
        let prepared_artifact_ref = val
            .get("prepared")
            .and_then(parse_offload_stub)
            .map(|(aref, _)| aref.to_owned());
        let receipt_image_refs = extract_image_artifact_refs(val.get("receiptParts"));
        let is_own_artifact = matches!(status.as_str(), "succeeded" | "backgrounded")
            && (continuation_digest.is_some() || evidence_artifact_ref.is_some());
        let sched = val.get("schedule").and_then(Value::as_object);
        let has_undelivered_schedule = sched.is_some_and(|s| {
            matches!(s.get("ack").and_then(Value::as_str), Some("running" | "queued"))
                && s.get("delivered").and_then(Value::as_bool) != Some(true)
        });
        let schedule_terminal_order = sched
            .and_then(|s| s.get("terminalOrder"))
            .and_then(Value::as_u64);

        Some(Self {
            call_ref,
            conversation_id,
            turn_id,
            name,
            status,
            dispatch_started,
            change_index,
            is_admitted_search_tools,
            admitted_tool_names,
            p1,
            continuation_digest,
            continuation_bytes,
            evidence_artifact_ref,
            args_artifact_ref,
            arguments_bytes,
            arguments_oversized,
            prepared_artifact_ref,
            receipt_image_refs,
            is_own_artifact,
            has_undelivered_schedule,
            schedule_terminal_order,
        })
    }

    pub(crate) fn to_json(&self) -> Value {
        let mut obj = Map::new();
        obj.insert("callRef".into(), json!(self.call_ref));
        obj.insert("conversationId".into(), json!(self.conversation_id));
        obj.insert("turnId".into(), json!(self.turn_id));
        obj.insert("name".into(), json!(self.name));
        obj.insert("status".into(), json!(self.status));
        obj.insert("dispatchStarted".into(), json!(self.dispatch_started));
        obj.insert("changeIndex".into(), json!(self.change_index));
        if self.is_admitted_search_tools {
            obj.insert("isAdmittedSearchTools".into(), json!(true));
            obj.insert("admittedToolNames".into(), json!(self.admitted_tool_names));
        }
        if let Some(ref p1) = self.p1 {
            obj.insert("p1".into(), json!(p1));
        }
        if let Some(ref cd) = self.continuation_digest {
            obj.insert("continuationDigest".into(), json!(cd));
        }
        if let Some(cb) = self.continuation_bytes {
            obj.insert("continuationBytes".into(), json!(cb));
        }
        if let Some(ref er) = self.evidence_artifact_ref {
            obj.insert("evidenceArtifactRef".into(), json!(er));
        }
        if let Some(ref ar) = self.args_artifact_ref {
            obj.insert("argsArtifactRef".into(), json!(ar));
        }
        if let Some(ab) = self.arguments_bytes {
            obj.insert("argumentsBytes".into(), json!(ab));
        }
        if self.arguments_oversized {
            obj.insert("argumentsOversized".into(), json!(true));
        }
        if let Some(ref pr) = self.prepared_artifact_ref {
            obj.insert("preparedArtifactRef".into(), json!(pr));
        }
        if !self.receipt_image_refs.is_empty() {
            obj.insert("receiptImageRefs".into(), json!(self.receipt_image_refs));
        }
        if self.is_own_artifact {
            obj.insert("isOwnArtifact".into(), json!(true));
        }
        if self.has_undelivered_schedule {
            obj.insert("hasUndeliveredSchedule".into(), json!(true));
        }
        if let Some(ord) = self.schedule_terminal_order {
            obj.insert("scheduleTerminalOrder".into(), json!(ord));
        }
        Value::Object(obj)
    }

    pub(crate) fn from_json(val: &Value) -> Option<Self> {
        let obj = val.as_object()?;
        let call_ref = obj.get("callRef")?.as_str()?.to_owned();
        let conversation_id = obj.get("conversationId")?.as_str()?.to_owned();
        let turn_id = opt_str_field(obj, "turnId")?;
        let name = obj.get("name")?.as_str()?.to_owned();
        let status = obj.get("status")?.as_str()?.to_owned();
        let dispatch_started = obj.get("dispatchStarted")?.as_bool()?;
        let change_index = obj.get("changeIndex")?.as_u64()? as usize;
        let is_admitted_search_tools = obj
            .get("isAdmittedSearchTools")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let admitted_tool_names = opt_str_vec_field(obj, "admittedToolNames")?;
        let p1 = opt_str_field(obj, "p1")?;
        let continuation_digest = opt_str_field(obj, "continuationDigest")?;
        let continuation_bytes = match obj.get("continuationBytes") {
            None | Some(Value::Null) => None,
            Some(v) => Some(v.as_u64()?),
        };
        let evidence_artifact_ref = opt_str_field(obj, "evidenceArtifactRef")?;
        let args_artifact_ref = opt_str_field(obj, "argsArtifactRef")?;
        let arguments_bytes = match obj.get("argumentsBytes") {
            None | Some(Value::Null) => None,
            Some(v) => Some(v.as_u64()?),
        };
        let arguments_oversized = obj
            .get("argumentsOversized")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let prepared_artifact_ref = opt_str_field(obj, "preparedArtifactRef")?;
        let receipt_image_refs = opt_str_vec_field(obj, "receiptImageRefs")?;
        let is_own_artifact = obj
            .get("isOwnArtifact")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let has_undelivered_schedule = obj
            .get("hasUndeliveredSchedule")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let schedule_terminal_order = match obj.get("scheduleTerminalOrder") {
            None | Some(Value::Null) => None,
            Some(v) => Some(v.as_u64()?),
        };
        Some(Self {
            call_ref,
            conversation_id,
            turn_id,
            name,
            status,
            dispatch_started,
            change_index,
            is_admitted_search_tools,
            admitted_tool_names,
            p1,
            continuation_digest,
            continuation_bytes,
            evidence_artifact_ref,
            args_artifact_ref,
            arguments_bytes,
            arguments_oversized,
            prepared_artifact_ref,
            receipt_image_refs,
            is_own_artifact,
            has_undelivered_schedule,
            schedule_terminal_order,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RequestMeta {
    pub request_ref: String,
    pub conversation_id: Option<String>,
    pub turn_id: Option<String>,
    pub model: Option<String>,
    pub purpose: Option<String>,
    pub has_result: bool,
    pub has_announced_tool_pool: bool,
    pub result_body_artifact_ref: Option<String>,
    pub estimated_input_tokens: Option<u64>,
    pub model_binding_hash: Option<String>,
}

impl RequestMeta {
    pub(crate) fn from_logical(
        key: &str,
        val: &Value,
        pre_hydration_result_body_ref: Option<&str>,
    ) -> Option<Self> {
        if !val.is_object() {
            return None;
        }
        let suffix = key.strip_prefix(REQUEST_PREFIX)?;
        let request_ref = val["requestRef"]
            .as_str()
            .filter(|s| !s.is_empty())
            .unwrap_or(suffix)
            .to_owned();
        let conversation_id = val
            .pointer("/owner/conversationId")
            .and_then(Value::as_str)
            .or_else(|| val.get("conversationId").and_then(Value::as_str))
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let turn_id = val
            .pointer("/owner/turnId")
            .and_then(Value::as_str)
            .or_else(|| val.get("turnId").and_then(Value::as_str))
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let model = val["model"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let purpose = val["purpose"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let has_result = val
            .pointer("/result/stop")
            .and_then(Value::as_str)
            .is_some_and(|s| matches!(s, "stop" | "tools" | "length"));
        let has_announced_tool_pool = val
            .get("announcedToolPool")
            .is_some_and(Value::is_object);
        let result_body_artifact_ref = pre_hydration_result_body_ref
            .filter(|s| is_lower_hex_64(s))
            .map(str::to_owned);
        let estimated_input_tokens = val
            .get("estimatedInputTokens")
            .and_then(Value::as_u64)
            .or_else(|| {
                val.pointer("/budget/estimatedInputTokens")
                    .and_then(Value::as_u64)
            });
        let model_binding_hash = val
            .get("modelBindingHash")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        Some(Self {
            request_ref,
            conversation_id,
            turn_id,
            model,
            purpose,
            has_result,
            has_announced_tool_pool,
            result_body_artifact_ref,
            estimated_input_tokens,
            model_binding_hash,
        })
    }

    pub(crate) fn to_json(&self) -> Value {
        let mut obj = Map::new();
        obj.insert("requestRef".into(), json!(self.request_ref));
        obj.insert("conversationId".into(), json!(self.conversation_id));
        if let Some(ref tid) = self.turn_id {
            obj.insert("turnId".into(), json!(tid));
        }
        obj.insert("model".into(), json!(self.model));
        obj.insert("purpose".into(), json!(self.purpose));
        obj.insert("hasResult".into(), json!(self.has_result));
        if self.has_announced_tool_pool {
            obj.insert("hasAnnouncedToolPool".into(), json!(true));
        }
        if let Some(ref rb) = self.result_body_artifact_ref {
            obj.insert("resultBodyArtifactRef".into(), json!(rb));
        }
        if let Some(est) = self.estimated_input_tokens {
            obj.insert("estimatedInputTokens".into(), json!(est));
        }
        if let Some(ref bh) = self.model_binding_hash {
            obj.insert("modelBindingHash".into(), json!(bh));
        }
        Value::Object(obj)
    }

    pub(crate) fn from_json(val: &Value) -> Option<Self> {
        let obj = val.as_object()?;
        let request_ref = obj.get("requestRef")?.as_str()?.to_owned();
        let conversation_id = opt_str_field(obj, "conversationId")?;
        let turn_id = opt_str_field(obj, "turnId")?;
        let model = opt_str_field(obj, "model")?;
        let purpose = opt_str_field(obj, "purpose")?;
        let has_result = obj.get("hasResult")?.as_bool()?;
        let has_announced_tool_pool = obj
            .get("hasAnnouncedToolPool")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let result_body_artifact_ref = opt_str_field(obj, "resultBodyArtifactRef")?;
        let estimated_input_tokens = match obj.get("estimatedInputTokens") {
            None | Some(Value::Null) => None,
            Some(v) => Some(v.as_u64()?),
        };
        let model_binding_hash = opt_str_field(obj, "modelBindingHash")?;
        Some(Self {
            request_ref,
            conversation_id,
            turn_id,
            model,
            purpose,
            has_result,
            has_announced_tool_pool,
            result_body_artifact_ref,
            estimated_input_tokens,
            model_binding_hash,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TurnMeta {
    pub cid: String,
    pub turn_id: String,
    pub status: String,
    pub created_at: Option<String>,
    pub completed_at: Option<String>,
    pub finished_at: Option<String>,
}

impl TurnMeta {
    pub(crate) fn from_logical(cid: &str, turn_id: &str, val: &Value) -> Option<Self> {
        if !val.is_object() {
            return None;
        }
        Some(Self {
            cid: cid.to_owned(),
            turn_id: turn_id.to_owned(),
            status: val["status"].as_str().unwrap_or_default().to_owned(),
            created_at: val["createdAt"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            completed_at: val["completedAt"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            finished_at: val["finishedAt"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
        })
    }

    pub(crate) fn to_json(&self) -> Value {
        let mut obj = Map::new();
        obj.insert("cid".into(), json!(self.cid));
        obj.insert("turnId".into(), json!(self.turn_id));
        obj.insert("status".into(), json!(self.status));
        if let Some(ref c) = self.created_at {
            obj.insert("createdAt".into(), json!(c));
        }
        if let Some(ref c) = self.completed_at {
            obj.insert("completedAt".into(), json!(c));
        }
        if let Some(ref f) = self.finished_at {
            obj.insert("finishedAt".into(), json!(f));
        }
        Value::Object(obj)
    }

    pub(crate) fn from_json(val: &Value) -> Option<Self> {
        let obj = val.as_object()?;
        Some(Self {
            cid: obj.get("cid")?.as_str()?.to_owned(),
            turn_id: obj.get("turnId")?.as_str()?.to_owned(),
            status: obj.get("status")?.as_str()?.to_owned(),
            created_at: opt_str_field(obj, "createdAt")?,
            completed_at: opt_str_field(obj, "completedAt")?,
            finished_at: opt_str_field(obj, "finishedAt")?,
        })
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct RowMeta {
    pub messages: Vec<MessageMeta>,
    pub attempts: Vec<AttemptMeta>,
    pub calls: Vec<CallMeta>,
    pub requests: Vec<RequestMeta>,
    pub turns: Vec<TurnMeta>,
}

impl RowMeta {
    /// Extract all lightweight metadata entries from a POST-HYDRATION logical batch,
    /// injecting pre-hydration `request:<ref> -> resultBody.artifactRef` links captured before
    /// `response::decode_with_dir` stripped `resultBody`.
    pub(crate) fn from_logical_batch(
        batch: &[(String, Value)],
        ids: &[(String, String)],
        request_result_body_refs: &HashMap<String, String>,
    ) -> Self {
        let mut meta = Self::default();
        for (change_index, (id, val)) in batch.iter().enumerate() {
            if !val.is_object() {
                continue;
            }
            if let Some((cid, idx)) = parse_message_key(id) {
                if let Some(m) = MessageMeta::from_logical(cid, idx, val) {
                    meta.messages.push(m);
                }
            } else if id.starts_with(ATTEMPT_PREFIX) {
                let digest = ids
                    .get(change_index)
                    .map(|(_, d)| d.as_str())
                    .unwrap_or_default();
                if let Some(a) = AttemptMeta::from_logical(id, val, digest) {
                    meta.attempts.push(a);
                }
            } else if id.starts_with(CALL_PREFIX) {
                if let Some(c) = CallMeta::from_logical(id, val, change_index) {
                    meta.calls.push(c);
                }
            } else if id.starts_with(REQUEST_PREFIX) {
                let rb = request_result_body_refs.get(id).map(String::as_str);
                if let Some(r) = RequestMeta::from_logical(id, val, rb) {
                    meta.requests.push(r);
                }
            } else if let Some((cid, tid)) = parse_turn_key(id)
                && let Some(t) = TurnMeta::from_logical(cid, tid, val)
            {
                meta.turns.push(t);
            }
        }
        meta
    }

    pub(crate) fn to_json(&self) -> Value {
        let mut obj = Map::new();
        obj.insert(
            "messages".into(),
            Value::Array(self.messages.iter().map(MessageMeta::to_json).collect()),
        );
        obj.insert(
            "attempts".into(),
            Value::Array(self.attempts.iter().map(AttemptMeta::to_json).collect()),
        );
        obj.insert(
            "calls".into(),
            Value::Array(self.calls.iter().map(CallMeta::to_json).collect()),
        );
        obj.insert(
            "requests".into(),
            Value::Array(self.requests.iter().map(RequestMeta::to_json).collect()),
        );
        if !self.turns.is_empty() {
            obj.insert(
                "turns".into(),
                Value::Array(self.turns.iter().map(TurnMeta::to_json).collect()),
            );
        }
        Value::Object(obj)
    }

    pub(crate) fn from_json(val: &Value) -> Option<Self> {
        let obj = val.as_object()?;
        let parse_vec = |field: &str| -> Option<&[Value]> {
            obj.get(field)?.as_array().map(Vec::as_slice)
        };
        let mut messages = Vec::new();
        for item in parse_vec("messages")? {
            messages.push(MessageMeta::from_json(item)?);
        }
        let mut attempts = Vec::new();
        for item in parse_vec("attempts")? {
            attempts.push(AttemptMeta::from_json(item)?);
        }
        let mut calls = Vec::new();
        for item in parse_vec("calls")? {
            calls.push(CallMeta::from_json(item)?);
        }
        let mut requests = Vec::new();
        for item in parse_vec("requests")? {
            requests.push(RequestMeta::from_json(item)?);
        }
        let mut turns = Vec::new();
        if let Some(turn_arr) = obj.get("turns").and_then(Value::as_array) {
            for item in turn_arr {
                turns.push(TurnMeta::from_json(item)?);
            }
        }
        Some(Self {
            messages,
            attempts,
            calls,
            requests,
            turns,
        })
    }
}

fn opt_str_field(obj: &Map<String, Value>, key: &str) -> Option<Option<String>> {
    match obj.get(key) {
        None | Some(Value::Null) => Some(None),
        Some(v) => v.as_str().map(|s| Some(s.to_owned())),
    }
}

fn opt_str_vec_field(obj: &Map<String, Value>, key: &str) -> Option<Vec<String>> {
    match obj.get(key) {
        None | Some(Value::Null) => Some(Vec::new()),
        Some(v) => {
            let arr = v.as_array()?;
            let mut out = Vec::with_capacity(arr.len());
            for item in arr {
                out.push(item.as_str()?.to_owned());
            }
            Some(out)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preview_and_content_bytes_handle_multibyte_emoji_and_image_only() {
        // 4-byte emoji + 3-byte CJK
        let msg = json!({
            "index": 0,
            "role": "user",
            "content": "😀中文测试🚀ABC",
        });
        let (bytes, preview) = extract_message_text_stats(&msg, 4);
        assert_eq!(bytes, "😀中文测试🚀ABC".len() as u64);
        assert_eq!(preview, "😀中文测");
        assert_eq!(preview.chars().count(), 4);

        let (_, empty_preview) = extract_message_text_stats(&msg, 0);
        assert_eq!(empty_preview, "");

        // Image-only parts -> contentBytes = 0, preview = "[image]"
        let img_msg = json!({
            "index": 1,
            "role": "user",
            "content": "",
            "parts": [{"type": "image", "artifactRef": "aa".repeat(32)}],
        });
        let (img_bytes, img_preview) = extract_message_text_stats(&img_msg, 160);
        assert_eq!(img_bytes, 0);
        assert_eq!(img_preview, "[image]");

        let (img_bytes_trunc, img_preview_trunc) = extract_message_text_stats(&img_msg, 3);
        assert_eq!(img_bytes_trunc, 0);
        assert_eq!(img_preview_trunc, "[im");

        // Tool message createdAt is always None in MessageMeta
        let tool_msg = json!({
            "index": 2,
            "role": "tool",
            "content": "ok",
            "callRef": "c1",
            "callId": "cid1",
            "name": "echo",
            "isError": false,
            "createdAt": "2026-12-01T00:00:00.000Z",
        });
        let meta = MessageMeta::from_logical("main", 2, &tool_msg).unwrap();
        assert_eq!(meta.created_at, None);
        assert_eq!(
            meta.raw_created_at.as_deref(),
            Some("2026-12-01T00:00:00.000Z")
        );
        assert_eq!(meta.call_ref.as_deref(), Some("c1"));
    }
}
