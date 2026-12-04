//! Protocol-aware static input token estimation (Layer 2).
//!
//! Enforces strict L2 intra-layer DAG:
//! `projection -> {chat_completions, openai_responses, anthropic_messages} -> estimate`
//! with zero back-imports/re-exports from protocol adapters and zero `unsafe`.

use serde_json::Value;

use super::anthropic_messages;
use super::chat_completions;
use super::openai_responses;
use super::projection::{has_live_image_part, live_image_part};

pub(crate) const DEFAULT_VISION_FALLBACK_TOKENS: usize = 1_600;

/// Conservative tile-based vision token estimate (never inflates by base64 string byte count).
pub(crate) fn estimate_image_part_tokens(part: &Value) -> usize {
    if let (Some(w), Some(h)) = (part["width"].as_u64(), part["height"].as_u64())
        && w > 0
        && h > 0
    {
        let tiles = w.div_ceil(512).saturating_mul(h.div_ceil(512));
        return (tiles.saturating_mul(170).saturating_add(85)).clamp(255, 2560) as usize;
    }
    DEFAULT_VISION_FALLBACK_TOKENS
}

fn encode_for_protocol(payload: &Value, provider_type: Option<&str>) -> Value {
    match provider_type.unwrap_or("chat-completions") {
        "openai-responses" => openai_responses::wire_body(payload, None),
        "anthropic-messages" => anthropic_messages::wire_body(payload, &Value::Null, None),
        _ => chat_completions::wire_input(payload),
    }
}

/// Protocol-aware static input token estimation over neutral `ModelPayload`.
///
/// 1. Accumulates conservative tile-based vision token counts for all valid live inline image
///    `parts` and strips those live image `parts` uniformly BEFORE invoking the target protocol's
///    pure wire encoder (preventing base64 payloads from inflating text byte counts).
/// 2. Dispatches to the effective `provider_type` (`"chat-completions"` default,
///    `"openai-responses"`, `"anthropic-messages"`) so protocol-specific outbound fields
///    (such as OpenAI Responses `reasoningSummary` and Anthropic content/thinking blocks)
///    accurately contribute to context budget and compaction fitting.
pub(crate) fn estimate_input_tokens(payload: &Value, provider_type: Option<&str>) -> usize {
    let mut vision_tokens = 0usize;
    let mut has_images = false;
    if let Some(msgs) = payload.get("messages").and_then(Value::as_array) {
        for m in msgs {
            if let Some(parts) = m.get("parts").and_then(Value::as_array) {
                for p in parts {
                    if live_image_part(p).is_some() {
                        has_images = true;
                        vision_tokens =
                            vision_tokens.saturating_add(estimate_image_part_tokens(p));
                    }
                }
            }
        }
    }
    let encoded = if !has_images {
        encode_for_protocol(payload, provider_type)
    } else {
        let mut stripped = payload.clone();
        if let Some(msgs) = stripped.get_mut("messages").and_then(Value::as_array_mut) {
            for m in msgs {
                if has_live_image_part(m.get("parts").and_then(Value::as_array))
                    && let Some(obj) = m.as_object_mut()
                {
                    if let Some(Value::Array(arr)) = obj.get("parts") {
                        let non_image: Vec<Value> = arr
                            .iter()
                            .filter(|p| live_image_part(p).is_none())
                            .cloned()
                            .collect();
                        if non_image.is_empty() {
                            obj.remove("parts");
                        } else {
                            obj.insert("parts".into(), Value::Array(non_image));
                        }
                    } else {
                        obj.remove("parts");
                    }
                }
            }
        }
        encode_for_protocol(&stripped, provider_type)
    };
    let text_tokens = (serde_json::to_vec(&encoded).map_or(0, |bytes| bytes.len()) + 2) / 3;
    text_tokens.saturating_add(vision_tokens)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn estimate_counts_the_wire_messages_tools_and_utf8_bytes() {
        let payload = json!({
            "model": "m",
            "messages": [{"role": "user", "content": "你好"}],
            "tools": [{"name": "lookup", "description": "d", "parameters": {"type": "object"}}],
            "maxOutputTokens": 50
        });
        let wire = json!({
            "messages": [{"role": "user", "content": "你好"}],
            "tools": [{"type": "function", "function": {"name": "lookup", "description": "d", "parameters": {"type": "object"}}}]
        });
        let bytes = serde_json::to_vec(&wire).unwrap().len();
        assert_eq!(estimate_input_tokens(&payload, None), (bytes + 2) / 3);
        assert_eq!(
            estimate_input_tokens(&payload, Some("chat-completions")),
            (bytes + 2) / 3
        );
    }

    #[test]
    fn tool_messages_use_provider_wire_names() {
        let payload = json!({"messages": [{"role": "tool", "callId": "c1", "content": "done"}]});
        let wire = json!({"messages": [{"role": "tool", "tool_call_id": "c1", "content": "done"}]});
        assert_eq!(
            estimate_input_tokens(&payload, None),
            (serde_json::to_vec(&wire).unwrap().len() + 2) / 3
        );
    }

    #[test]
    fn broken_image_parts_do_not_add_vision_tokens() {
        let broken_img = json!({
            "messages": [
                {
                    "role": "user",
                    "content": "",
                    "parts": [
                        {"type": "image", "data": "AAAA"},
                        {"type": "image", "mediaType": "image/png", "data": ""},
                    ],
                }
            ]
        });
        assert!(estimate_input_tokens(&broken_img, None) < 50);
        assert!(estimate_input_tokens(&broken_img, Some("openai-responses")) < 80);
        assert!(estimate_input_tokens(&broken_img, Some("anthropic-messages")) < 80);
    }

    #[test]
    fn openai_responses_estimate_reflects_reasoning_summary_growth() {
        let make_payload = |summary_len: usize| {
            json!({
                "model": "o3",
                "activeModelKey": "oa/o3",
                "activeModelBindingHash": "h1",
                "maxOutputTokens": 2048,
                "messages": [
                    {"role": "user", "content": "solve"},
                    {
                        "role": "assistant",
                        "model": "oa/o3",
                        "modelBindingHash": "h1",
                        "content": "done",
                        "blocks": [
                            {
                                "type": "reasoning",
                                "reasoningFormat": "content",
                                "text": "chain",
                                "reasoningSummary": "s".repeat(summary_len),
                            },
                            {"type": "text", "text": "done"},
                        ]
                    },
                    {"role": "user", "content": "next"},
                ]
            })
        };
        let short_est = estimate_input_tokens(&make_payload(28), Some("openai-responses"));
        let long_est = estimate_input_tokens(&make_payload(2_240), Some("openai-responses"));
        assert!(
            long_est > short_est + 500,
            "expected significant growth for openai-responses reasoningSummary: short={short_est}, long={long_est}"
        );
    }

    #[test]
    fn live_images_stripped_uniformly_across_all_three_protocols() {
        let huge_b64 = "A".repeat(30_000);
        let payload = json!({
            "model": "m1",
            "maxOutputTokens": 1024,
            "messages": [{
                "role": "user",
                "content": "look",
                "parts": [
                    {"type": "text", "text": "look"},
                    {"type": "image", "mediaType": "image/png", "data": huge_b64, "width": 512, "height": 512},
                ]
            }]
        });
        for proto in ["chat-completions", "openai-responses", "anthropic-messages"] {
            let est = estimate_input_tokens(&payload, Some(proto));
            // Base64 would inflate by ~10,000 tokens if not stripped; tile estimate for 512x512 is 255.
            assert!(
                est < 1_000,
                "protocol {proto} inflated estimate to {est} (base64 was not stripped!)"
            );
            assert!(
                est >= 255,
                "protocol {proto} dropped vision token estimate ({est})"
            );
        }
    }
}
