//! Native runtime event (`role: "event"`) canonical 12-kind catalog, validation,
//! materialization, and builders (Schema v8, Layer 1).
//!
//! All model-visible information MUST be encoded in `content` (and optional `parts`);
//! `meta` is strictly for indexing/audit and is never serialized onto the LLM wire.
//! `role: "event"` records MUST NEVER carry `synthetic`, `toolCalls`, `callId`, `callRef`,
//! `name`, or `isError`.

use std::collections::{BTreeMap, HashMap};

use serde_json::{Map, Value, json};

use crate::errors::{Error, Result};
use crate::records::conversation::message_change;
use crate::util::time::now;

/// Event kinds permitted for durable persistence (both runtime-generated and `SidebandCommit::record_event`).
pub const PERSISTENT_RUNTIME_EVENT_KINDS: [&str; 9] = [
    "conversation_consulted",
    "conversation_inbox_delivery",
    "delegation_assigned",
    "delegation_settled",
    "route_handoff",
    "tool_scheduling_results",
    "strict_mode_nudge",
    "task_board_settle_reminder",
    "completion_settle_feedback",
];

/// Event kinds restricted strictly to transient outbound `ModelPayload` projection.
pub const TRANSIENT_RUNTIME_EVENT_KINDS: [&str; 3] = [
    "compacted_context_anchor",
    "task_board_notice",
    "tool_changes_notice",
];

/// Closed 12-kind canonical runtime event table (9 durable + 3 transient-only).
pub const RUNTIME_EVENT_KINDS: [&str; 12] = [
    "conversation_consulted",
    "conversation_inbox_delivery",
    "delegation_assigned",
    "delegation_settled",
    "route_handoff",
    "tool_scheduling_results",
    "strict_mode_nudge",
    "task_board_settle_reminder",
    "completion_settle_feedback",
    "compacted_context_anchor",
    "task_board_notice",
    "tool_changes_notice",
];

pub const EVENT_CONVERSATION_CONSULTED: &str = "conversation_consulted";
pub const EVENT_CONVERSATION_INBOX_DELIVERY: &str = "conversation_inbox_delivery";
pub const EVENT_DELEGATION_ASSIGNED: &str = "delegation_assigned";
pub const EVENT_DELEGATION_SETTLED: &str = "delegation_settled";
pub const EVENT_ROUTE_HANDOFF: &str = "route_handoff";
pub const EVENT_TOOL_SCHEDULING_RESULTS: &str = "tool_scheduling_results";
pub const EVENT_STRICT_MODE_NUDGE: &str = "strict_mode_nudge";
pub const EVENT_TASK_BOARD_SETTLE_REMINDER: &str = "task_board_settle_reminder";
pub const EVENT_COMPLETION_SETTLE_FEEDBACK: &str = "completion_settle_feedback";
pub const EVENT_COMPACTED_CONTEXT_ANCHOR: &str = "compacted_context_anchor";
pub const EVENT_TASK_BOARD_NOTICE: &str = "task_board_notice";
pub const EVENT_TOOL_CHANGES_NOTICE: &str = "tool_changes_notice";

/// Neutral English guidance persisted once on a cross-model/cross-binding switch during an active
/// tool-calling phase so the target model continues cleanly without prior reasoning traces.
pub(crate) const ROUTE_HANDOFF_MESSAGE: &str = "Model route changed during an active tool-calling step. Previous reasoning traces are omitted; review the tool calls and results above and continue the task directly.";

pub(crate) fn is_durable_runtime_event(kind: &str) -> bool {
    PERSISTENT_RUNTIME_EVENT_KINDS.contains(&kind)
}

#[cfg(test)]
pub(crate) fn is_runtime_event_kind(kind: &str) -> bool {
    RUNTIME_EVENT_KINDS.contains(&kind)
}

/// Validated specification accepted by `SidebandCommit::record_event(spec)`.
#[derive(Clone, Debug, PartialEq)]
pub struct RuntimeEventSpec {
    pub event: String,
    pub content: String,
    pub meta: Option<Value>,
    pub parts: Option<Vec<Value>>,
}

impl RuntimeEventSpec {
    pub fn new(event: impl Into<String>, content: impl Into<String>) -> Self {
        Self {
            event: event.into(),
            content: content.into(),
            meta: None,
            parts: None,
        }
    }

    pub fn with_meta(mut self, meta: Value) -> Self {
        self.meta = Some(meta);
        self
    }

    pub fn with_parts(mut self, parts: Vec<Value>) -> Self {
        self.parts = Some(parts);
        self
    }

    pub fn to_json(&self) -> Value {
        let mut obj = Map::new();
        obj.insert("event".into(), Value::String(self.event.clone()));
        obj.insert("content".into(), Value::String(self.content.clone()));
        if let Some(ref m) = self.meta
            && m.as_object().is_some_and(|o| !o.is_empty())
        {
            obj.insert("meta".into(), m.clone());
        }
        if let Some(ref p) = self.parts
            && !p.is_empty()
        {
            obj.insert("parts".into(), Value::Array(p.clone()));
        }
        Value::Object(obj)
    }
}

impl From<RuntimeEventSpec> for Value {
    fn from(spec: RuntimeEventSpec) -> Self {
        spec.to_json()
    }
}

/// Strictly validate a durable runtime event spec against the 9-kind durable whitelist.
pub(crate) fn validate_durable_runtime_event_spec(spec: &Value) -> Result<Value> {
    let Some(obj) = spec.as_object() else {
        return Err(Error::new("invalid-input", 400).with_details(json!({"field": "event"})));
    };
    let Some(ev) = obj.get("event").and_then(Value::as_str) else {
        return Err(Error::new("invalid-input", 400).with_details(json!({"field": "event"})));
    };
    if !is_durable_runtime_event(ev) {
        return Err(Error::new("invalid-input", 400).with_details(json!({
            "field": "event",
            "event": ev,
        })));
    }
    let Some(content) = obj.get("content").and_then(Value::as_str) else {
        return Err(Error::new("invalid-input", 400).with_details(json!({"field": "content"})));
    };
    let meta = match obj.get("meta") {
        None | Some(Value::Null) => None,
        Some(v) if v.is_object() => {
            if v.as_object().is_some_and(|m| !m.is_empty()) {
                Some(v.clone())
            } else {
                None
            }
        }
        Some(_) => {
            return Err(Error::new("invalid-input", 400).with_details(json!({"field": "meta"})));
        }
    };
    let parts = match obj.get("parts") {
        None | Some(Value::Null) => None,
        Some(Value::Array(arr)) => {
            if arr.is_empty() {
                None
            } else {
                Some(Value::Array(arr.clone()))
            }
        }
        Some(_) => {
            return Err(Error::new("invalid-input", 400).with_details(json!({"field": "parts"})));
        }
    };

    let mut clean = Map::new();
    clean.insert("event".into(), Value::String(ev.to_owned()));
    clean.insert("content".into(), Value::String(content.to_owned()));
    if let Some(m) = meta {
        clean.insert("meta".into(), m);
    }
    if let Some(p) = parts {
        clean.insert("parts".into(), p);
    }
    Ok(Value::Object(clean))
}

/// Construct a canonical `role: "event"` message record (either durable when `index` is `Some`
/// or transient when `index` is `None`).
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_runtime_event_message(
    index: Option<u64>,
    event: &str,
    content: impl Into<String>,
    meta: Option<Value>,
    parts: Option<Vec<Value>>,
    turn_id: Option<&str>,
    request_id: Option<&str>,
    created_at: Option<&str>,
) -> Value {
    let mut obj = Map::new();
    if let Some(idx) = index {
        obj.insert("index".into(), json!(idx));
    }
    obj.insert("role".into(), json!("event"));
    obj.insert("event".into(), json!(event));
    obj.insert("content".into(), json!(content.into()));
    if let Some(m) = meta
        && m.as_object().is_some_and(|o| !o.is_empty())
    {
        obj.insert("meta".into(), m);
    }
    if let Some(p) = parts
        && !p.is_empty()
    {
        obj.insert("parts".into(), Value::Array(p));
    }
    if let Some(tid) = turn_id.filter(|s| !s.is_empty()) {
        obj.insert("turnId".into(), json!(tid));
    }
    if let Some(rid) = request_id.filter(|s| !s.is_empty()) {
        obj.insert("requestId".into(), json!(rid));
    }
    if let Some(ts) = created_at.filter(|s| !s.is_empty()) {
        obj.insert("createdAt".into(), json!(ts));
    }
    Value::Object(obj)
}

/// Materialize one staged event entry into a durable `role: "event"` message record at `index`.
pub(crate) fn materialize_staged_event(
    staged: &Value,
    index: u64,
    turn_id: Option<&str>,
    request_id: Option<&str>,
    created_at: &str,
) -> Value {
    let ev = staged["event"]
        .as_str()
        .filter(|s| !s.is_empty())
        .unwrap_or("runtime_event");
    let content = staged["content"].as_str().unwrap_or_default().to_owned();
    let meta = staged.get("meta").filter(|v| v.is_object()).cloned();
    let parts = staged
        .get("parts")
        .and_then(Value::as_array)
        .filter(|a| !a.is_empty())
        .cloned();
    build_runtime_event_message(
        Some(index),
        ev,
        content,
        meta,
        parts,
        turn_id,
        request_id,
        Some(created_at),
    )
}

/// Project one staged event entry into a transient outbound `role: "event"` message (used by `units.rs`).
pub(crate) fn staged_event_to_transient_message(staged: &Value) -> Value {
    let ev = staged["event"]
        .as_str()
        .filter(|s| !s.is_empty())
        .unwrap_or("runtime_event");
    let content = staged["content"].as_str().unwrap_or_default().to_owned();
    let meta = staged.get("meta").filter(|v| v.is_object()).cloned();
    let parts = staged
        .get("parts")
        .and_then(Value::as_array)
        .filter(|a| !a.is_empty())
        .cloned();
    build_runtime_event_message(None, ev, content, meta, parts, None, None, None)
}

/// Drain all `conv["stagedEvents"]` into durable `conv:<cid>:msg:<cursor>` changes in-place,
/// advancing `conv["messageCount"]` and clearing `conv["stagedEvents"] = []`.
/// Enforces the global Schema v7 invariant `lifecycle == "idle" => stagedEvents.is_empty()`.
pub(crate) fn materialize_staged_events_into_changes(
    cid: &str,
    conv: &mut Value,
    turn_id: Option<&str>,
    request_id: Option<&str>,
    stamp: &str,
    changes: &mut Vec<Value>,
) -> usize {
    let staged: Vec<Value> = conv
        .get("stagedEvents")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if staged.is_empty() {
        if conv.get("stagedEvents").is_none() {
            conv["stagedEvents"] = json!([]);
        }
        return 0;
    }
    let mut cursor = conv["messageCount"].as_u64().unwrap_or(0);
    let mut count = 0usize;
    for ev in &staged {
        if !ev.is_object() {
            continue;
        }
        let msg = materialize_staged_event(ev, cursor, turn_id, request_id, stamp);
        changes.push(message_change(cid, msg));
        cursor += 1;
        count += 1;
    }
    conv["messageCount"] = json!(cursor);
    conv["stagedEvents"] = json!([]);
    count
}

/// Escape dynamic XML text nodes (`&`, `<`, `>`).
pub(crate) fn xml_escape_text(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            c => out.push(c),
        }
    }
    out
}

/// Escape dynamic XML attribute values (`&`, `<`, `>`, `"`).
pub(crate) fn xml_escape_attr(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            c => out.push(c),
        }
    }
    out
}

/// Collapse runs of ASCII whitespace (`' '`, `'\t'`, `'\n'`, `'\x0B'`, `'\x0C'`, `'\r'`)
/// to a single `' '` and trim leading/trailing ASCII whitespace.
pub(crate) fn collapse_ascii_ws(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut in_ws = true;
    for ch in input.chars() {
        if matches!(ch, ' ' | '\t' | '\n' | '\x0B' | '\x0C' | '\r') {
            if !in_ws {
                out.push(' ');
                in_ws = true;
            }
        } else {
            out.push(ch);
            in_ws = false;
        }
    }
    if out.ends_with(' ') {
        out.pop();
    }
    out
}

/// UTF-8 safe prefix truncation: if `s.len() <= max_bytes` returns `s` verbatim;
/// otherwise truncates to the largest UTF-8 char boundary `<= max_bytes - 3` and appends `"..."`.
pub(crate) fn truncate_utf8_with_ellipsis(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_owned();
    }
    if max_bytes <= 3 {
        let mut end = max_bytes.min(s.len());
        while end > 0 && !s.is_char_boundary(end) {
            end -= 1;
        }
        return s[..end].to_owned();
    }
    let limit = max_bytes - 3;
    let mut end = limit.min(s.len());
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", &s[..end])
}

fn extract_spine_msg_text(msg: &Value) -> String {
    if let Some(c) = msg
        .get("content")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        return c.to_owned();
    }
    if let Some(parts) = msg.get("parts").and_then(Value::as_array) {
        let mut texts = Vec::new();
        let mut has_image = false;
        for p in parts {
            match p.get("type").and_then(Value::as_str) {
                Some("text") => {
                    if let Some(t) = p.get("text").and_then(Value::as_str)
                        && !t.is_empty()
                    {
                        texts.push(t);
                    }
                }
                Some("image") => {
                    has_image = true;
                }
                _ => {}
            }
        }
        if !texts.is_empty() {
            return texts.join(" ");
        }
        if has_image {
            return "[image]".to_owned();
        }
    }
    String::new()
}

fn format_leaf_spine_line(unit_id: &str, u_msgs: &[&Value]) -> Option<String> {
    let first = *u_msgs.first()?;
    let role = first["role"].as_str().unwrap_or_default();
    if u_msgs.len() == 1 && role == "user" {
        let collapsed = collapse_ascii_ws(&extract_spine_msg_text(first));
        let trunc = truncate_utf8_with_ellipsis(&collapsed, 96);
        return Some(format!(
            "{} [user] \"{}\"",
            xml_escape_text(unit_id),
            xml_escape_text(&trunc)
        ));
    }
    if u_msgs.len() == 1 && role == "event" {
        let ev = first["event"]
            .as_str()
            .filter(|s| !s.is_empty())
            .unwrap_or("runtime_event");
        let collapsed = collapse_ascii_ws(&extract_spine_msg_text(first));
        if collapsed.is_empty() {
            return Some(format!(
                "{} [event:{}]",
                xml_escape_text(unit_id),
                xml_escape_text(ev)
            ));
        }
        let trunc = truncate_utf8_with_ellipsis(&collapsed, 72);
        return Some(format!(
            "{} [event:{}] \"{}\"",
            xml_escape_text(unit_id),
            xml_escape_text(ev),
            xml_escape_text(&trunc)
        ));
    }
    if role == "assistant"
        && let Some(tcs) = first["toolCalls"].as_array()
        && !tcs.is_empty()
    {
        let mut receipt_err_by_key: HashMap<&str, bool> = HashMap::new();
        for m in &u_msgs[1..] {
            if m["role"].as_str() == Some("tool") {
                let is_err = m["isError"].as_bool() == Some(true);
                if let Some(cr) = m["callRef"].as_str().filter(|s| !s.is_empty()) {
                    receipt_err_by_key.insert(cr, is_err);
                }
                if let Some(cid) = m["callId"].as_str().filter(|s| !s.is_empty()) {
                    receipt_err_by_key.insert(cid, is_err);
                }
            }
        }
        let mut raw_sigs: Vec<String> = Vec::with_capacity(tcs.len());
        for tc in tcs {
            let name = tc["name"].as_str().unwrap_or("tool");
            let is_err = tc["callRef"]
                .as_str()
                .and_then(|k| receipt_err_by_key.get(k).copied())
                .or_else(|| {
                    tc["id"]
                        .as_str()
                        .and_then(|k| receipt_err_by_key.get(k).copied())
                })
                .unwrap_or(false);
            if is_err {
                raw_sigs.push(format!("{name}(err)"));
            } else {
                raw_sigs.push(name.to_owned());
            }
        }
        let mut collapsed_sigs: Vec<String> = Vec::with_capacity(raw_sigs.len());
        let mut idx = 0usize;
        while idx < raw_sigs.len() {
            let sig = &raw_sigs[idx];
            let mut count = 1usize;
            while idx + count < raw_sigs.len() && &raw_sigs[idx + count] == sig {
                count += 1;
            }
            if count > 1 {
                collapsed_sigs.push(format!("{sig}x{count}"));
            } else {
                collapsed_sigs.push(sig.clone());
            }
            idx += count;
        }
        let tools_str = truncate_utf8_with_ellipsis(&collapsed_sigs.join(", "), 80);
        let lead_collapsed = collapse_ascii_ws(&extract_spine_msg_text(first));
        if !lead_collapsed.is_empty() {
            let lead = truncate_utf8_with_ellipsis(&lead_collapsed, 48);
            return Some(format!(
                "{} [tools: {}] \"{}\"",
                xml_escape_text(unit_id),
                xml_escape_text(&tools_str),
                xml_escape_text(&lead)
            ));
        }
        return Some(format!(
            "{} [tools: {}]",
            xml_escape_text(unit_id),
            xml_escape_text(&tools_str)
        ));
    }
    if role == "assistant" {
        let collapsed = collapse_ascii_ws(&extract_spine_msg_text(first));
        let trunc = truncate_utf8_with_ellipsis(&collapsed, 96);
        return Some(format!(
            "{} [assistant] \"{}\"",
            xml_escape_text(unit_id),
            xml_escape_text(&trunc)
        ));
    }
    let collapsed = collapse_ascii_ws(&extract_spine_msg_text(first));
    let trunc = truncate_utf8_with_ellipsis(&collapsed, 96);
    Some(format!(
        "{} [{}] \"{}\"",
        xml_escape_text(unit_id),
        xml_escape_text(role),
        xml_escape_text(&trunc)
    ))
}

/// Build the single transient `role: "event"` (`event: "compacted_context_anchor"`) message
/// with XML-escaped `<compacted_context>` and proportionally capped projection-time `<unit_spine>`.
pub(crate) fn build_compacted_context_anchor_event(
    entry: &Value,
    msg_by_idx: &BTreeMap<u64, &Value>,
    spine_max_bytes: usize,
) -> Value {
    let summary_id = entry["summaryId"].as_str().unwrap_or_default();
    let start_unit_id = entry["startUnitId"].as_str().unwrap_or_default();
    let end_unit_id = entry["endUnitId"].as_str().unwrap_or_default();
    let start_msg_index = entry["startMsgIndex"].as_u64().unwrap_or(0);
    let end_msg_index = entry["endMsgIndex"].as_u64().unwrap_or(start_msg_index);
    let summary = entry["summary"].as_str().unwrap_or_default();
    let preserved_refs: Vec<String> = entry["preservedRefs"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|v| v.as_str().map(str::to_owned))
        .collect();

    let header = format!(
        "<compacted_context unit=\"{}\" units=\"{}..{}\" messages=\"{}..{}\" scope=\"replaced_history_only\">\n<summary>\n{}\n</summary>\n",
        xml_escape_attr(summary_id),
        xml_escape_attr(start_unit_id),
        xml_escape_attr(end_unit_id),
        start_msg_index,
        end_msg_index,
        xml_escape_text(summary),
    );
    let refs_part = if preserved_refs.is_empty() {
        String::new()
    } else {
        format!(
            "<preserved_refs>{}</preserved_refs>\n",
            xml_escape_text(&preserved_refs.join(", "))
        )
    };
    let footer = "Use recall_context({ query }) to search compacted history, or recall_context({ startUnitId, endUnitId? }) to inspect specific units.\n</compacted_context>";
    let base_anchor = format!("{header}{refs_part}{footer}");

    let mut leaf_count = 0usize;
    let mut spine_lines: Vec<String> = Vec::new();
    if let Some(arr) = entry["unitRanges"].as_array() {
        leaf_count = arr.len();
        if spine_max_bytes > 0 {
            for r in arr {
                let Some(uid) = r["unitId"].as_str().filter(|s| !s.is_empty()) else {
                    continue;
                };
                let (Some(rs), Some(re)) = (r["startMsgIndex"].as_u64(), r["endMsgIndex"].as_u64())
                else {
                    continue;
                };
                let u_msgs: Vec<&Value> = (rs..=re)
                    .filter_map(|idx| msg_by_idx.get(&idx).copied())
                    .collect();
                if let Some(line) = format_leaf_spine_line(uid, &u_msgs) {
                    spine_lines.push(line);
                }
            }
        }
    }

    let content = if spine_max_bytes == 0 || spine_lines.is_empty() {
        base_anchor
    } else {
        let raw_slice: Vec<&Value> = (start_msg_index..=end_msg_index)
            .filter_map(|idx| msg_by_idx.get(&idx).copied())
            .collect();
        let replaced_raw_bytes = serde_json::to_vec(&raw_slice).map_or(0, |b| b.len());
        let base_anchor_bytes = base_anchor.len();
        let effective_spine_bytes =
            spine_max_bytes.min(replaced_raw_bytes.saturating_sub(base_anchor_bytes) * 30 / 100);
        if effective_spine_bytes < 160 {
            base_anchor
        } else {
            let n = spine_lines.len();
            let open_tag = format!("<unit_spine count=\"{n}\">\n");
            let close_tag = "\n</unit_spine>\n";
            let full_spine = format!("{open_tag}{}{close_tag}", spine_lines.join("\n"));
            if full_spine.len() <= effective_spine_bytes {
                format!("{header}{refs_part}{full_spine}{footer}")
            } else {
                let build_sampled = |hc: usize, tc: usize| -> String {
                    let omitted = n - hc - tc;
                    let mut body: Vec<&str> = Vec::with_capacity(hc + tc + 1);
                    for l in &spine_lines[..hc] {
                        body.push(l.as_str());
                    }
                    let omit_line = if omitted > 0 {
                        Some(format!(
                            "... ({omitted} units omitted; use recall_context({{ query }}) to search) ..."
                        ))
                    } else {
                        None
                    };
                    if let Some(ref ol) = omit_line {
                        body.push(ol.as_str());
                    }
                    for l in &spine_lines[n - tc..] {
                        body.push(l.as_str());
                    }
                    format!("{open_tag}{}{close_tag}", body.join("\n"))
                };
                let mut head_count = 0usize;
                let mut tail_count = 0usize;
                while head_count + tail_count < n {
                    let prefer_tail = tail_count * 2 <= head_count * 3;
                    let (first_hc, first_tc, second_hc, second_tc) = if prefer_tail {
                        (head_count, tail_count + 1, head_count + 1, tail_count)
                    } else {
                        (head_count + 1, tail_count, head_count, tail_count + 1)
                    };
                    if build_sampled(first_hc, first_tc).len() <= effective_spine_bytes {
                        head_count = first_hc;
                        tail_count = first_tc;
                    } else if build_sampled(second_hc, second_tc).len() <= effective_spine_bytes {
                        head_count = second_hc;
                        tail_count = second_tc;
                    } else {
                        break;
                    }
                }
                if head_count == 0 && tail_count == 0 {
                    base_anchor
                } else {
                    let sampled = build_sampled(head_count, tail_count);
                    format!("{header}{refs_part}{sampled}{footer}")
                }
            }
        }
    };

    let meta = json!({
        "scope": "replaced_history_only",
        "summaryId": summary_id,
        "startUnitId": start_unit_id,
        "endUnitId": end_unit_id,
        "startMsgIndex": start_msg_index,
        "endMsgIndex": end_msg_index,
        "unitCount": leaf_count,
        "preservedRefs": preserved_refs,
    });
    build_runtime_event_message(
        None,
        EVENT_COMPACTED_CONTEXT_ANCHOR,
        content,
        Some(meta),
        None,
        None,
        None,
        None,
    )
}

/// Build a durable `route_handoff` `role: "event"` message.
pub(crate) fn build_route_handoff_event_message(
    index: u64,
    from_model: &str,
    to_model: &str,
    turn_id: Option<&str>,
    request_id: Option<&str>,
    created_at: &str,
) -> Value {
    build_runtime_event_message(
        Some(index),
        EVENT_ROUTE_HANDOFF,
        ROUTE_HANDOFF_MESSAGE,
        Some(json!({
            "fromModel": from_model,
            "toModel": to_model,
        })),
        None,
        turn_id,
        request_id,
        Some(created_at),
    )
}

/// Build a durable `strict_mode_nudge` `role: "event"` message.
pub(crate) fn build_strict_mode_nudge_event_message(
    index: u64,
    turn_id: Option<&str>,
    request_id: Option<&str>,
    created_at: &str,
) -> Value {
    let content = json!({
        "error": {
            "code": "completion-output-required",
            "message": "Output contract mode is strict: you MUST call submit_turn_output with valid structured JSON to complete this turn.",
        }
    })
    .to_string();
    build_runtime_event_message(
        Some(index),
        EVENT_STRICT_MODE_NUDGE,
        content,
        Some(json!({
            "mode": "strict",
            "requiredTool": "submit_turn_output",
        })),
        None,
        turn_id,
        request_id,
        Some(created_at),
    )
}

/// Build a durable `task_board_settle_reminder` `role: "event"` message.
pub(crate) fn build_task_board_settle_reminder_event_message(
    index: u64,
    rev: u64,
    in_progress_ids: &[String],
    turn_id: Option<&str>,
    request_id: Option<&str>,
    created_at: &str,
) -> Value {
    let content = json!({
        "error": {
            "code": "task-board-in-progress",
            "inProgressIds": in_progress_ids,
            "message": "One or more task_board items are still in_progress. Update their status to completed or cancelled via task_board before concluding this turn.",
        }
    })
    .to_string();
    build_runtime_event_message(
        Some(index),
        EVENT_TASK_BOARD_SETTLE_REMINDER,
        content,
        Some(json!({ "rev": rev })),
        None,
        turn_id,
        request_id,
        Some(created_at),
    )
}

/// Build a durable `completion_settle_feedback` `role: "event"` message (unified JSON format).
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_completion_settle_feedback_event_message(
    index: u64,
    feedback: &str,
    bounce_count: u64,
    max_bounces: u64,
    preset: Option<&str>,
    source: Option<&str>,
    turn_id: Option<&str>,
    request_id: Option<&str>,
    created_at: &str,
) -> Value {
    let mut body = json!({
        "action": "continue",
        "feedback": feedback,
        "bounceCount": bounce_count,
        "maxBounces": max_bounces,
    });
    let mut meta = json!({
        "action": "continue",
        "bounceCount": bounce_count,
        "maxBounces": max_bounces,
    });
    if let Some(p) = preset.filter(|s| !s.is_empty()) {
        body["preset"] = json!(p);
        meta["preset"] = json!(p);
    }
    if let Some(src) = source.filter(|s| !s.is_empty()) {
        meta["source"] = json!(src);
    }
    build_runtime_event_message(
        Some(index),
        EVENT_COMPLETION_SETTLE_FEEDBACK,
        body.to_string(),
        Some(meta),
        None,
        turn_id,
        request_id,
        Some(created_at),
    )
}

/// Build a durable `conversation_consulted` spec for `SidebandCommit::record_event`.
pub(crate) fn build_conversation_consulted_spec(
    from_conversation_id: &str,
    question: &str,
    answer: &str,
    answered_by: &str,
) -> Value {
    let content = json!({
        "fromConversationId": from_conversation_id,
        "question": question,
        "answer": answer,
        "answeredBy": answered_by,
    })
    .to_string();
    json!({
        "event": EVENT_CONVERSATION_CONSULTED,
        "content": content,
        "meta": {
            "fromConversationId": from_conversation_id,
            "answeredBy": answered_by,
        },
    })
}

/// Build a durable `delegation_assigned` `role: "event"` message with deterministic JSON `content`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_delegation_assigned_event_message(
    index: u64,
    delegation_ref: &str,
    from_conversation_id: &str,
    from_turn_id: &str,
    prompt: &str,
    artifact_refs: Option<&[String]>,
    turn_id: &str,
    request_id: &str,
    created_at: &str,
) -> Value {
    let mut body = Map::new();
    body.insert("delegationRef".into(), json!(delegation_ref));
    body.insert("fromConversationId".into(), json!(from_conversation_id));
    body.insert("prompt".into(), json!(prompt));
    let mut meta = Map::new();
    meta.insert("delegationRef".into(), json!(delegation_ref));
    meta.insert("fromConversationId".into(), json!(from_conversation_id));
    meta.insert("fromTurnId".into(), json!(from_turn_id));
    if let Some(refs) = artifact_refs.filter(|r| !r.is_empty()) {
        body.insert("artifactRefs".into(), json!(refs));
        meta.insert("artifactRefs".into(), json!(refs));
    }
    build_runtime_event_message(
        Some(index),
        EVENT_DELEGATION_ASSIGNED,
        Value::Object(body).to_string(),
        Some(Value::Object(meta)),
        None,
        Some(turn_id),
        Some(request_id),
        Some(created_at),
    )
}

/// Build a durable `delegation_settled` `role: "event"` message from a settled `delegation:<callRef>` record.
pub(crate) fn build_delegation_settled_event_message(
    index: u64,
    delegation: &Value,
    turn_id: &str,
    request_id: &str,
    created_at: &str,
) -> Value {
    let dref = delegation["delegationRef"].as_str().unwrap_or_default();
    let target_cid = delegation["targetConversationId"]
        .as_str()
        .unwrap_or_default();
    let status = delegation["status"].as_str().unwrap_or_default();
    let target_tid = delegation
        .get("targetTurnId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());

    let mut body = Map::new();
    body.insert("delegationRef".into(), json!(dref));
    body.insert("targetConversationId".into(), json!(target_cid));
    body.insert(
        "targetTurnId".into(),
        target_tid.map_or(Value::Null, |t| json!(t)),
    );
    body.insert("status".into(), json!(status));

    let mut meta = Map::new();
    meta.insert("delegationRef".into(), json!(dref));
    meta.insert("targetConversationId".into(), json!(target_cid));
    if let Some(tid) = target_tid {
        meta.insert("targetTurnId".into(), json!(tid));
    }
    meta.insert("status".into(), json!(status));

    if let Some(outcome) = delegation.get("outcome").and_then(Value::as_object) {
        if let Some(summary) = outcome.get("summary").filter(|v| !v.is_null()) {
            body.insert("summary".into(), summary.clone());
        }
        if let Some(output) = outcome.get("output").filter(|v| !v.is_null()) {
            body.insert("output".into(), output.clone());
        }
        if let Some(err) = outcome.get("error").filter(|v| !v.is_null()) {
            body.insert("error".into(), err.clone());
        }
        if let Some(pr) = outcome.get("pauseReason").filter(|v| !v.is_null()) {
            body.insert("pauseReason".into(), pr.clone());
        }
    }
    if let Some(pr) = delegation
        .get("pauseReason")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        body.entry("pauseReason".to_owned())
            .or_insert_with(|| json!(pr));
        meta.insert("pauseReason".into(), json!(pr));
    }

    build_runtime_event_message(
        Some(index),
        EVENT_DELEGATION_SETTLED,
        Value::Object(body).to_string(),
        Some(Value::Object(meta)),
        None,
        Some(turn_id),
        Some(request_id),
        Some(created_at),
    )
}

/// Convenience helper returning current ISO timestamp if caller did not pass one.
#[allow(dead_code)]
pub(crate) fn default_event_timestamp() -> String {
    now()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn closed_12_event_catalog_partitioned_into_9_persistent_and_3_transient() {
        assert_eq!(PERSISTENT_RUNTIME_EVENT_KINDS.len(), 9);
        assert_eq!(TRANSIENT_RUNTIME_EVENT_KINDS.len(), 3);
        assert_eq!(RUNTIME_EVENT_KINDS.len(), 12);
        for k in PERSISTENT_RUNTIME_EVENT_KINDS {
            assert!(is_durable_runtime_event(k));
            assert!(is_runtime_event_kind(k));
        }
        for k in TRANSIENT_RUNTIME_EVENT_KINDS {
            assert!(!is_durable_runtime_event(k));
            assert!(is_runtime_event_kind(k));
        }
    }

    #[test]
    fn durable_event_spec_rejects_transient_only_and_unknown_kinds() {
        for bad in [
            "compacted_context_anchor",
            "task_board_notice",
            "tool_changes_notice",
            "unknown_event",
            "",
        ] {
            let err = validate_durable_runtime_event_spec(&json!({
                "event": bad,
                "content": "hello",
            }))
            .unwrap_err();
            assert_eq!(err.code, "invalid-input");
            assert_eq!(err.status, 400);
        }
        let ok = validate_durable_runtime_event_spec(&json!({
            "event": "conversation_consulted",
            "content": "{\"ok\":true}",
            "meta": {"fromConversationId": "main"},
        }))
        .unwrap();
        assert_eq!(ok["event"], "conversation_consulted");
    }

    #[test]
    fn event_message_never_writes_legacy_tool_or_synthetic_fields() {
        let msg = build_route_handoff_event_message(
            5,
            "p/a",
            "p/b",
            Some("t1"),
            Some("r1"),
            "2026-01-01T00:00:00.000Z",
        );
        assert_eq!(msg["role"], "event");
        assert_eq!(msg["event"], "route_handoff");
        assert_eq!(msg["index"], 5);
        for forbidden in ["synthetic", "toolCalls", "callId", "callRef", "name", "isError"] {
            assert!(msg.get(forbidden).is_none(), "forbidden key {forbidden} present");
        }
    }

    #[test]
    fn compacted_context_anchor_escapes_xml_formats_spine_and_enforces_proportional_and_sampling_caps() {
        let msgs = vec![
            json!({
                "index": 0,
                "role": "user",
                "content": "Fix </compacted_context> & <summary> \"bug\"\nwith \x0B  spaces  ".to_owned() + &"x".repeat(400)
            }),
            json!({
                "index": 1,
                "role": "assistant",
                "content": "Checking <files> & running\ttools",
                "toolCalls": [
                    {"id": "tc1", "callRef": "c1", "name": "read_file", "arguments": "{}"},
                    {"id": "tc2", "callRef": "c2", "name": "read_file", "arguments": "{}"},
                    {"id": "tc3", "callRef": "c3", "name": "run_cmd", "arguments": "{}"},
                ]
            }),
            json!({"index": 2, "role": "tool", "callId": "tc1", "callRef": "c1", "name": "read_file", "content": "ok ".repeat(150), "isError": false}),
            json!({"index": 3, "role": "tool", "callId": "tc2", "callRef": "c2", "name": "read_file", "content": "ok ".repeat(150), "isError": false}),
            json!({"index": 4, "role": "tool", "callId": "tc3", "callRef": "c3", "name": "run_cmd", "content": "err ".repeat(150), "isError": true}),
            json!({"index": 5, "role": "event", "event": "route_handoff", "content": "Switched to <model_b>"}),
            json!({"index": 6, "role": "assistant", "content": "Resolved & verified <all>".to_owned() + &"y".repeat(200)}),
        ];
        let msg_by_idx: BTreeMap<u64, &Value> = msgs.iter().map(|m| (m["index"].as_u64().unwrap(), m)).collect();
        let entry = json!({
            "kind": "compact",
            "summaryId": "c_1",
            "startUnitId": "u_1",
            "endUnitId": "u_4",
            "startMsgIndex": 0,
            "endMsgIndex": 6,
            "summary": "Fixed <deadlock> & closed </summary>",
            "preservedRefs": ["ref<1>", "ref&2"],
            "unitRanges": [
                {"unitId": "u_1", "startMsgIndex": 0, "endMsgIndex": 0},
                {"unitId": "u_2", "startMsgIndex": 1, "endMsgIndex": 4},
                {"unitId": "u_3", "startMsgIndex": 5, "endMsgIndex": 5},
                {"unitId": "u_4", "startMsgIndex": 6, "endMsgIndex": 6},
            ]
        });

        let anchor = build_compacted_context_anchor_event(&entry, &msg_by_idx, 2_048);
        assert_eq!(anchor["role"], "event");
        assert_eq!(anchor["event"], "compacted_context_anchor");
        let text = anchor["content"].as_str().unwrap();
        assert!(text.starts_with("<compacted_context unit=\"c_1\" units=\"u_1..u_4\" messages=\"0..6\" scope=\"replaced_history_only\">\n"));
        // Dynamic summary & preservedRefs strictly XML-escaped (zero unescaped closing tags)
        assert!(text.contains("Fixed &lt;deadlock&gt; &amp; closed &lt;/summary&gt;"));
        assert!(text.contains("<preserved_refs>ref&lt;1&gt;, ref&amp;2</preserved_refs>"));
        assert_eq!(text.matches("</compacted_context>").count(), 1);
        // Spine lines match all 4 leaf shapes
        assert!(text.contains("<unit_spine count=\"4\">\n"));
        assert!(text.contains("u_1 [user] \"Fix &lt;/compacted_context&gt; &amp; &lt;summary&gt; \"bug\" with spaces "));
        assert!(text.contains("u_2 [tools: read_filex2, run_cmd(err)] \"Checking &lt;files&gt; &amp; running tools\""));
        assert!(text.contains("u_3 [event:route_handoff] \"Switched to &lt;model_b&gt;\""));
        assert!(text.contains("u_4 [assistant] \"Resolved &amp; verified &lt;all&gt;"));

        // spine_max_bytes == 0 omits <unit_spine> completely
        let no_spine = build_compacted_context_anchor_event(&entry, &msg_by_idx, 0);
        assert!(!no_spine["content"].as_str().unwrap().contains("<unit_spine"));

        // Small raw payload where 30% net savings < 160 B omits <unit_spine>
        let tiny_msgs = vec![
            json!({"index": 0, "role": "user", "content": "hi"}),
            json!({"index": 1, "role": "assistant", "content": "hello"}),
        ];
        let tiny_map: BTreeMap<u64, &Value> = tiny_msgs.iter().map(|m| (m["index"].as_u64().unwrap(), m)).collect();
        let tiny_entry = json!({
            "kind": "compact",
            "summaryId": "c_1",
            "startUnitId": "u_1",
            "endUnitId": "u_2",
            "startMsgIndex": 0,
            "endMsgIndex": 1,
            "summary": "Brief greeting",
            "preservedRefs": [],
            "unitRanges": [
                {"unitId": "u_1", "startMsgIndex": 0, "endMsgIndex": 0},
                {"unitId": "u_2", "startMsgIndex": 1, "endMsgIndex": 1},
            ]
        });
        let tiny_anchor = build_compacted_context_anchor_event(&tiny_entry, &tiny_map, 2_048);
        let tiny_txt = tiny_anchor["content"].as_str().unwrap();
        assert!(!tiny_txt.contains("<unit_spine"));
        assert!(!tiny_txt.contains("<preserved_refs>"));

        // 40%/60% greedy head/tail sampling when many units exceed spine_max_bytes
        let mut many_msgs = Vec::new();
        let mut many_ranges = Vec::new();
        for i in 0..30u64 {
            many_msgs.push(json!({
                "index": i,
                "role": "user",
                "content": format!("Unit {i:02} {}", "payload-token ".repeat(40))
            }));
            many_ranges.push(json!({
                "unitId": format!("u_{}", i + 1),
                "startMsgIndex": i,
                "endMsgIndex": i
            }));
        }
        let many_map: BTreeMap<u64, &Value> = many_msgs.iter().map(|m| (m["index"].as_u64().unwrap(), m)).collect();
        let many_entry = json!({
            "kind": "compact",
            "summaryId": "c_1",
            "startUnitId": "u_1",
            "endUnitId": "u_30",
            "startMsgIndex": 0,
            "endMsgIndex": 29,
            "summary": "Thirty units compacted.",
            "preservedRefs": [],
            "unitRanges": many_ranges,
        });
        let sampled_anchor = build_compacted_context_anchor_event(&many_entry, &many_map, 800);
        let stxt = sampled_anchor["content"].as_str().unwrap();
        assert!(stxt.contains("<unit_spine count=\"30\">\n"));
        assert!(stxt.contains("units omitted; use recall_context({ query }) to search) ..."));
        assert!(stxt.contains("u_1 [user]"));
        assert!(stxt.contains("u_30 [user]"));
        let spine_start = stxt.find("<unit_spine ").unwrap();
        let spine_end = stxt.find("</unit_spine>\n").unwrap() + "</unit_spine>\n".len();
        assert!(spine_end - spine_start <= 800, "sampled spine must respect cap");
    }
}
