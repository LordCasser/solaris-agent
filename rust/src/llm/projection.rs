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
/// - Scans ONLY real non-synthetic `assistant.toolCalls[].id` and real non-synthetic `role: "tool"`
///   `callId` values using identical `SyntheticCallsMap` tracking so synthetic IDs never trigger
///   the slow path.
/// - Zero-allocation fast path: returns an empty map when every real tool ID is already valid.
/// - Slow path: maps each invalid real ID in encounter order to `tc_<sha256_24>` (resolving
///   collisions against `reserved ∪ allocated` with `_1`, `_2`, ...).
pub(crate) fn build_protocol_tool_id_map(
    source_msgs: &[Value],
    protocol: WireProtocol,
) -> HashMap<String, String> {
    let mut synthetic_calls = SyntheticCallsMap::new();
    let mut real_ids_order: Vec<String> = Vec::new();
    let mut reserved: HashSet<String> = HashSet::new();

    for msg in source_msgs {
        let role = msg.get("role").and_then(Value::as_str);
        match role {
            Some("assistant") => {
                let is_synthetic = msg.get("synthetic").and_then(Value::as_bool) == Some(true);
                let tcs = msg.get("toolCalls").and_then(Value::as_array);
                let has_tool_calls = tcs.is_some_and(|calls| !calls.is_empty());
                if is_synthetic && has_tool_calls {
                    if let Some(calls) = tcs {
                        record_synthetic_calls(calls, &mut synthetic_calls);
                    }
                    continue;
                }
                if let Some(calls) = tcs {
                    clear_real_tool_calls(calls, &mut synthetic_calls);
                    for tc in calls {
                        if let Some(id) = tc
                            .get("id")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                        {
                            if reserved.insert(id.to_owned()) {
                                real_ids_order.push(id.to_owned());
                            }
                        }
                    }
                }
            }
            Some("tool") => {
                if resolve_synthetic_tool_projection(msg, "", &mut synthetic_calls).is_some() {
                    continue;
                }
                if let Some(cid) = msg
                    .get("callId")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                {
                    if reserved.insert(cid.to_owned()) {
                        real_ids_order.push(cid.to_owned());
                    }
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

/// Map from synthetic tool call ID -> `(tool_name, raw_arguments)` used while projecting
/// paired `synthetic: true` assistant/tool exchanges onto outbound `user` messages.
pub(crate) type SyntheticCallsMap = HashMap<String, (String, String)>;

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

/// Unconditionally strip ALL trailing transient Layer 7 synthetic notice pairs
/// (`task_board_notice`, `tool_changes_notice`) from `raw_all`, returning
/// `(durable_messages, notice_texts_in_original_order)`.
///
/// Requires `assistant` (`synthetic: true`, single `toolCalls[0]` whose `name` is in
/// `LAYER7_NOTICE_NAMES` with a non-empty `id`) immediately followed by `tool`
/// (`synthetic: true` with exact matching `callId`).
pub(crate) fn strip_trailing_layer7_notices(raw_all: &[Value]) -> (&[Value], Vec<&str>) {
    let mut source_msgs = raw_all;
    let mut trailing_notices: Vec<&str> = Vec::new();
    while source_msgs.len() >= 2 {
        let prev = &source_msgs[source_msgs.len() - 2];
        let tail = &source_msgs[source_msgs.len() - 1];
        if prev.get("role").and_then(Value::as_str) == Some("assistant")
            && prev.get("synthetic").and_then(Value::as_bool) == Some(true)
            && let Some(tcs) = prev.get("toolCalls").and_then(Value::as_array)
            && tcs.len() == 1
            && let Some(tname) = tcs[0].get("name").and_then(Value::as_str)
            && LAYER7_NOTICE_NAMES.contains(&tname)
            && tail.get("role").and_then(Value::as_str) == Some("tool")
            && tail.get("synthetic").and_then(Value::as_bool) == Some(true)
            && tcs[0]
                .get("id")
                .and_then(Value::as_str)
                .is_some_and(|id| {
                    !id.is_empty() && tail.get("callId").and_then(Value::as_str) == Some(id)
                })
        {
            source_msgs = &source_msgs[..source_msgs.len() - 2];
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

/// Record synthetic assistant tool calls into `synthetic_calls` (`id -> (name, arguments)`).
pub(crate) fn record_synthetic_calls(calls: &[Value], synthetic_calls: &mut SyntheticCallsMap) {
    for tc in calls {
        if let Some(cid) = tc
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            let name = tc
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            let args = match tc.get("arguments") {
                Some(Value::String(s)) => s.clone(),
                Some(v) if !v.is_null() => v.to_string(),
                _ => String::new(),
            };
            synthetic_calls.insert(cid.to_owned(), (name, args));
        }
    }
}

/// Remove real non-synthetic assistant tool call IDs from `synthetic_calls` so stale orphaned
/// synthetic IDs can never hijack a subsequent real `role: "tool"` receipt.
pub(crate) fn clear_real_tool_calls(calls: &[Value], synthetic_calls: &mut SyntheticCallsMap) {
    for tc in calls {
        if let Some(cid) = tc
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            synthetic_calls.remove(cid);
        }
    }
}

/// Projected outbound representation for a synthetic `role: "tool"` message.
pub(crate) enum SyntheticToolProjection<'a> {
    /// `compacted_context_anchor`: emit verbatim anchor content (plus any live images).
    RawAnchor { content: &'a str },
    /// All other synthetic runtime events: wrapped in `<runtime_event name="...">`.
    RuntimeEvent { text: String },
}

/// If `msg` (`role: "tool"`) is `synthetic: true` or its non-empty `callId` hits
/// `synthetic_calls`, consume (`.remove(call_id)`) that entry and return its outbound projection.
pub(crate) fn resolve_synthetic_tool_projection<'a>(
    msg: &'a Value,
    content_str: &'a str,
    synthetic_calls: &mut SyntheticCallsMap,
) -> Option<SyntheticToolProjection<'a>> {
    let call_id = msg.get("callId").and_then(Value::as_str).unwrap_or_default();
    let is_synthetic = msg.get("synthetic").and_then(Value::as_bool) == Some(true);
    let recorded = if !call_id.is_empty() {
        synthetic_calls.remove(call_id)
    } else {
        None
    };
    if !is_synthetic && recorded.is_none() {
        return None;
    }
    let (recorded_name, recorded_args) = recorded.unwrap_or_default();
    let tool_name = if !recorded_name.is_empty() {
        recorded_name.as_str()
    } else {
        msg.get("name")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or("runtime_event")
    };
    if tool_name == "compacted_context_anchor" {
        return Some(SyntheticToolProjection::RawAnchor {
            content: content_str,
        });
    }
    let trimmed_args = recorded_args.trim();
    let text = if !trimmed_args.is_empty() && trimmed_args != "{}" {
        format!(
            "<runtime_event name=\"{tool_name}\">\n<arguments>{trimmed_args}</arguments>\n<result>{content_str}</result>\n</runtime_event>"
        )
    } else {
        format!("<runtime_event name=\"{tool_name}\">{content_str}</runtime_event>")
    };
    Some(SyntheticToolProjection::RuntimeEvent { text })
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
        assert!(live_image_part(&json!({"type": "image", "mediaType": "", "data": "AAAA"})).is_none());
        assert!(live_image_part(&json!({"type": "image", "mediaType": "image/png", "data": ""})).is_none());
        assert!(live_image_part(&json!({"type": "image", "data": "AAAA"})).is_none());
        assert!(live_image_part(&json!({"type": "text", "text": "hi"})).is_none());
    }

    #[test]
    fn strip_trailing_layer7_notices_preserves_order_and_requires_synthetic_tail() {
        let msgs = vec![
            json!({"role": "user", "content": "hi"}),
            json!({
                "role": "assistant",
                "synthetic": true,
                "toolCalls": [{"id": "n1", "name": "task_board_notice", "arguments": "{}"}],
            }),
            json!({
                "role": "tool",
                "synthetic": true,
                "callId": "n1",
                "content": "<task_board/>",
            }),
            json!({
                "role": "assistant",
                "synthetic": true,
                "toolCalls": [{"id": "n2", "name": "tool_changes_notice", "arguments": "{}"}],
            }),
            json!({
                "role": "tool",
                "synthetic": true,
                "callId": "n2",
                "content": "<tool_changes/>",
            }),
        ];
        let (durable, notices) = strip_trailing_layer7_notices(&msgs);
        assert_eq!(durable.len(), 1);
        assert_eq!(notices, vec!["<task_board/>", "<tool_changes/>"]);

        // Non-synthetic tool tail is NOT stripped.
        let non_syn = vec![
            json!({
                "role": "assistant",
                "synthetic": true,
                "toolCalls": [{"id": "n1", "name": "task_board_notice", "arguments": "{}"}],
            }),
            json!({
                "role": "tool",
                "callId": "n1",
                "content": "<task_board/>",
            }),
        ];
        let (durable2, notices2) = strip_trailing_layer7_notices(&non_syn);
        assert_eq!(durable2.len(), 2);
        assert!(notices2.is_empty());
    }

    #[test]
    fn synthetic_calls_remove_on_consume_and_clear_on_real_tool_call() {
        let mut map = SyntheticCallsMap::new();
        record_synthetic_calls(
            &[
                json!({"id": "c_dup", "name": "conversation_inbox_delivery", "arguments": "{\"a\":1}"}),
                json!({"id": "c_orphan", "name": "compacted_context_anchor", "arguments": "{}"}),
            ],
            &mut map,
        );
        // Real assistant reuses `c_orphan` -> must clear it so subsequent real tool isn't hijacked.
        clear_real_tool_calls(
            &[json!({"id": "c_orphan", "name": "read_file", "arguments": "{}"})],
            &mut map,
        );
        let real_tool = json!({"role": "tool", "callId": "c_orphan", "content": "file data"});
        assert!(resolve_synthetic_tool_projection(&real_tool, "file data", &mut map).is_none());

        // Consuming `c_dup` removes it so a later non-synthetic tool with the same id is NOT hijacked.
        let syn_tool = json!({"role": "tool", "synthetic": true, "callId": "c_dup", "content": "ok"});
        match resolve_synthetic_tool_projection(&syn_tool, "ok", &mut map) {
            Some(SyntheticToolProjection::RuntimeEvent { text }) => {
                assert!(text.contains("conversation_inbox_delivery"));
                assert!(text.contains("<arguments>{\"a\":1}</arguments>"));
            }
            _ => panic!("expected RuntimeEvent"),
        }
        let later_real = json!({"role": "tool", "callId": "c_dup", "content": "real"});
        assert!(resolve_synthetic_tool_projection(&later_real, "real", &mut map).is_none());

        // Orphan synthetic tool falls back to `msg.name ?? "runtime_event"`.
        let orphan_named = json!({"role": "tool", "synthetic": true, "callId": "missing", "name": "custom_ev", "content": "body"});
        match resolve_synthetic_tool_projection(&orphan_named, "body", &mut map) {
            Some(SyntheticToolProjection::RuntimeEvent { text }) => {
                assert_eq!(text, "<runtime_event name=\"custom_ev\">body</runtime_event>");
            }
            _ => panic!("expected RuntimeEvent"),
        }
        let orphan_unnamed = json!({"role": "tool", "synthetic": true, "callId": "missing2", "content": "body"});
        match resolve_synthetic_tool_projection(&orphan_unnamed, "body", &mut map) {
            Some(SyntheticToolProjection::RuntimeEvent { text }) => {
                assert_eq!(text, "<runtime_event name=\"runtime_event\">body</runtime_event>");
            }
            _ => panic!("expected RuntimeEvent"),
        }
    }
}
