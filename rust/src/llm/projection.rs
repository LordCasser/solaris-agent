//! Shared Layer 2 outbound wire projection helpers for the three built-in streaming protocols.
//!
//! Pure transformation over neutral `ModelPayload.messages` (zero I/O, zero `unsafe`,
//! depending only on `definitions::LAYER7_NOTICE_NAMES` + `std` + `serde_json`).

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::definitions::LAYER7_NOTICE_NAMES;

pub(crate) const WIRE_RAW_ARGUMENTS_FALLBACK_BYTES: usize = 8_192;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WireProtocol {
    ChatCompletions,
    OpenaiResponses,
    AnthropicMessages,
}

/// UTF-8 codepoint-safe prefix bounded to `<= max_bytes` bytes (zero `unsafe`).
pub(crate) fn utf8_codepoint_prefix(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// Protocol-specific legality check for outbound real tool call IDs.
pub(crate) fn is_valid_protocol_tool_id(id: &str, protocol: WireProtocol) -> bool {
    if id.is_empty() {
        return false;
    }
    match protocol {
        WireProtocol::AnthropicMessages => {
            id.len() <= 64
                && id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        }
        WireProtocol::ChatCompletions => id.chars().count() <= 40,
        WireProtocol::OpenaiResponses => id.chars().count() <= 64,
    }
}

/// Deterministic outbound tool ID compliance map (Step 2 of the fixed 4-step L2 pipeline).
///
/// - Scans ONLY real `assistant.toolCalls[].id` and `role: "tool"` `callId` values.
/// - Zero-allocation fast path: returns an empty map when every real tool ID is already valid.
/// - Slow path: maps each invalid real ID in encounter order to `tc_<sha256_24>` (resolving
///   collisions against `reserved ∪ allocated` with `_1`, `_2`, ...).
pub(crate) fn build_protocol_tool_id_map(
    source_msgs: &[Value],
    protocol: WireProtocol,
) -> HashMap<String, String> {
    let mut real_ids_order: Vec<String> = Vec::new();
    let mut reserved: HashSet<String> = HashSet::new();

    for msg in source_msgs {
        match msg.get("role").and_then(Value::as_str) {
            Some("assistant") => {
                if let Some(calls) = msg.get("toolCalls").and_then(Value::as_array) {
                    for tc in calls {
                        if let Some(id) = tc
                            .get("id")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                            && reserved.insert(id.to_owned())
                        {
                            real_ids_order.push(id.to_owned());
                        }
                    }
                }
            }
            Some("tool") => {
                if let Some(cid) = msg
                    .get("callId")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    && reserved.insert(cid.to_owned())
                {
                    real_ids_order.push(cid.to_owned());
                }
            }
            _ => {}
        }
    }

    if real_ids_order
        .iter()
        .all(|id| is_valid_protocol_tool_id(id, protocol))
    {
        return HashMap::new();
    }

    let mut mapping: HashMap<String, String> = HashMap::new();
    let mut allocated: HashSet<String> = HashSet::new();
    for id in real_ids_order {
        if is_valid_protocol_tool_id(&id, protocol) || mapping.contains_key(&id) {
            continue;
        }
        let hex = format!("{:x}", Sha256::digest(id.as_bytes()));
        let base = format!("tc_{}", &hex[..24]);
        let mut cand = base.clone();
        let mut suffix = 1u64;
        while reserved.contains(&cand) || allocated.contains(&cand) {
            cand = format!("{base}_{suffix}");
            suffix += 1;
        }
        allocated.insert(cand.clone());
        mapping.insert(id, cand);
    }
    mapping
}

/// Resolve an outbound tool call ID through `tool_id_map`.
pub(crate) fn map_wire_tool_id<'a>(
    raw_id: &'a str,
    tool_id_map: &'a HashMap<String, String>,
) -> &'a str {
    tool_id_map
        .get(raw_id)
        .map(String::as_str)
        .unwrap_or(raw_id)
}

/// Sanitize historical `toolCalls[].arguments` for strict wire transmission (`chat-completions`
/// and `openai-responses`):
/// - Empty/whitespace -> `"{}"`
/// - Valid finite RFC 8259 JSON object string -> verbatim passthrough (preserves KV cache bytes)
/// - Valid non-object JSON -> `{"_value": parsed}`
/// - Malformed/truncated/non-finite JSON -> `{"_raw": utf8_codepoint_prefix(raw, 8192)}`
pub(crate) fn sanitize_wire_tool_arguments(raw: Option<&Value>) -> String {
    match raw {
        None | Some(Value::Null) => "{}".to_owned(),
        Some(Value::Object(_)) => raw.unwrap().to_string(),
        Some(Value::String(s)) => {
            if s.trim().is_empty() {
                return "{}".to_owned();
            }
            match serde_json::from_str::<Value>(s) {
                Ok(Value::Object(_)) => s.clone(),
                Ok(non_object) => json!({"_value": non_object}).to_string(),
                Err(_) => {
                    json!({"_raw": utf8_codepoint_prefix(s, WIRE_RAW_ARGUMENTS_FALLBACK_BYTES)})
                        .to_string()
                }
            }
        }
        Some(other) => json!({"_value": other}).to_string(),
    }
}

/// Validate a live inline multimodal image part: `type == "image"` with non-empty `mediaType`
/// AND non-empty `data`.
pub(crate) fn live_image_part(part: &Value) -> Option<(&str, &str)> {
    if part.get("type").and_then(Value::as_str) != Some("image") {
        return None;
    }
    let mime = part
        .get("mediaType")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())?;
    let data = part
        .get("data")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())?;
    Some((mime, data))
}

/// Return `true` iff `parts` contains at least one valid live inline multimodal image part.
pub(crate) fn has_live_image_part(parts: Option<&Vec<Value>>) -> bool {
    parts.is_some_and(|arr| arr.iter().any(|p| live_image_part(p).is_some()))
}

/// Unconditionally strip ALL trailing transient Layer 7 `role: "event"` notices
/// (`task_board_notice`, `tool_changes_notice`) from `raw_all`, returning
/// `(durable_messages, notice_texts_in_original_order)`.
pub(crate) fn strip_trailing_layer7_notices(raw_all: &[Value]) -> (&[Value], Vec<&str>) {
    let mut source_msgs = raw_all;
    let mut trailing_notices: Vec<&str> = Vec::new();
    while let Some(tail) = source_msgs.last() {
        if tail.get("role").and_then(Value::as_str) == Some("event")
            && tail
                .get("event")
                .and_then(Value::as_str)
                .is_some_and(|ev| LAYER7_NOTICE_NAMES.contains(&ev))
        {
            source_msgs = &source_msgs[..source_msgs.len() - 1];
            if let Some(txt) = tail
                .get("content")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                trailing_notices.push(txt);
            }
        } else {
            break;
        }
    }
    trailing_notices.reverse();
    (source_msgs, trailing_notices)
}

/// Projected outbound representation for a native `role: "event"` message.
/// Strictly derived from `event` + `content` (+ valid `parts`); `meta` is NEVER serialized on wire.
pub(crate) enum RuntimeEventProjection<'a> {
    /// `compacted_context_anchor`: verbatim passthrough of `content` (plus any valid live images).
    RawAnchor { content: &'a str },
    /// All other runtime events: wrapped in `<runtime_event name="...">{content}</runtime_event>`.
    Wrapped { text: String },
}

pub(crate) fn project_runtime_event<'a>(
    msg: &'a Value,
    content_str: &'a str,
) -> RuntimeEventProjection<'a> {
    let ev_name = msg
        .get("event")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or("runtime_event");
    if ev_name == "compacted_context_anchor" {
        RuntimeEventProjection::RawAnchor {
            content: content_str,
        }
    } else {
        RuntimeEventProjection::Wrapped {
            text: format!("<runtime_event name=\"{ev_name}\">{content_str}</runtime_event>"),
        }
    }
}

/// Extract plain assistant text from `blocks` (concatenating `type == "text"`) with fallback to
/// `content`.
pub(crate) fn extract_assistant_text<'a>(msg: &'a Value, fallback: &'a str) -> Cow<'a, str> {
    let mut text_collected = String::new();
    if let Some(blocks) = msg.get("blocks").and_then(Value::as_array) {
        for b in blocks {
            if b.get("type").and_then(Value::as_str) == Some("text")
                && let Some(t) = b.get("text").and_then(Value::as_str)
            {
                text_collected.push_str(t);
            }
        }
    }
    if !text_collected.is_empty() {
        Cow::Owned(text_collected)
    } else {
        Cow::Borrowed(fallback)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn live_image_part_requires_non_empty_media_type_and_data() {
        assert_eq!(
            live_image_part(&json!({"type": "image", "mediaType": "image/png", "data": "AAAA"})),
            Some(("image/png", "AAAA"))
        );
        assert!(
            live_image_part(&json!({"type": "image", "mediaType": "", "data": "AAAA"})).is_none()
        );
        assert!(
            live_image_part(&json!({"type": "image", "mediaType": "image/png", "data": ""}))
                .is_none()
        );
        assert!(live_image_part(&json!({"type": "image", "data": "AAAA"})).is_none());
        assert!(live_image_part(&json!({"type": "text", "text": "hi"})).is_none());
    }

    #[test]
    fn strip_trailing_layer7_notices_strips_consecutive_event_notices_only() {
        let msgs = vec![
            json!({"role": "user", "content": "hi"}),
            json!({
                "role": "event",
                "event": "route_handoff",
                "content": "switch",
            }),
            json!({
                "role": "event",
                "event": "task_board_notice",
                "content": "<task_board_notice/>",
            }),
            json!({
                "role": "event",
                "event": "tool_changes_notice",
                "content": "<tool_changes/>",
            }),
        ];
        let (durable, notices) = strip_trailing_layer7_notices(&msgs);
        assert_eq!(durable.len(), 2);
        assert_eq!(notices, vec!["<task_board_notice/>", "<tool_changes/>"]);
    }

    #[test]
    fn project_runtime_event_passthrough_anchor_and_wraps_others_ignoring_meta() {
        let anchor = json!({
            "role": "event",
            "event": "compacted_context_anchor",
            "content": "{\"scope\":\"replaced_history_only\"}",
            "meta": {"secretAudit": "never-on-wire"},
        });
        match project_runtime_event(&anchor, anchor["content"].as_str().unwrap()) {
            RuntimeEventProjection::RawAnchor { content } => {
                assert_eq!(content, "{\"scope\":\"replaced_history_only\"}");
            }
            _ => panic!("expected RawAnchor"),
        }

        let handoff = json!({
            "role": "event",
            "event": "route_handoff",
            "content": "handoff body",
            "meta": {"fromModel": "p/a", "toModel": "p/b"},
        });
        match project_runtime_event(&handoff, "handoff body") {
            RuntimeEventProjection::Wrapped { text } => {
                assert_eq!(text, "<runtime_event name=\"route_handoff\">handoff body</runtime_event>");
                assert!(!text.contains("fromModel"));
            }
            _ => panic!("expected Wrapped"),
        }
    }
}
