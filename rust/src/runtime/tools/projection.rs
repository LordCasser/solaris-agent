//! Bounded tool output projection for model tool receipts (including multimodal `to_model_parts`).

use std::path::Path;

use serde_json::{Value, json};

use crate::runtime::tools::image_artifact::{store_validated_image, validate_image_part_json};
use crate::definitions::{ContentPart, ToolDefinition};
use crate::errors::Result;

const MAX_MODEL_TOOL_RECEIPT_CHARS: usize = 12_000;

pub(crate) struct ProjectedOutput {
    pub content: String,
    pub continuation: Option<Value>,
    pub parts: Option<Vec<Value>>,
}

fn bound_text(rendered: String, call_ref: &str) -> (String, Option<Value>) {
    let chars: Vec<char> = rendered.chars().collect();
    if chars.len() <= MAX_MODEL_TOOL_RECEIPT_CHARS {
        return (rendered, None);
    }
    let preview: String = chars[..MAX_MODEL_TOOL_RECEIPT_CHARS].iter().collect();
    let continuation = json!({
        "callRef": call_ref,
        "totalLength": chars.len(),
        "previewLength": MAX_MODEL_TOOL_RECEIPT_CHARS,
        "truncated": true,
    });
    let envelope = json!({
        "preview": preview,
        "truncated": true,
        "callRef": call_ref,
        "totalLength": chars.len(),
        "hint": format!("Use read_artifact with callRef='{call_ref}' and offset={MAX_MODEL_TOOL_RECEIPT_CHARS} to read more."),
    })
    .to_string();
    (envelope, Some(continuation))
}

pub(crate) fn projected_content(
    tool_def: &ToolDefinition,
    raw_value: &Value,
    call_ref: &str,
    artifacts_dir: &Path,
) -> Result<ProjectedOutput> {
    if let Some(ref to_parts) = tool_def.to_model_parts {
        let declared_parts = to_parts(raw_value);
        let mut stored_parts: Vec<Value> = Vec::with_capacity(declared_parts.len());
        let mut text_segments: Vec<String> = Vec::new();
        let mut remaining_chars = MAX_MODEL_TOOL_RECEIPT_CHARS;
        let mut parts_text_truncated = false;
        for item in declared_parts {
            match item {
                ContentPart::Text { text } => {
                    text_segments.push(text.clone());
                    // P1-2②: Enforce `MAX_MODEL_TOOL_RECEIPT_CHARS` across `text` parts in `stored_parts` too!
                    let chars: Vec<char> = text.chars().collect();
                    if remaining_chars > 0 {
                        if chars.len() <= remaining_chars {
                            remaining_chars -= chars.len();
                            stored_parts.push(json!({"type": "text", "text": text}));
                        } else {
                            let mut preview: String = chars[..remaining_chars].iter().collect();
                            remaining_chars = 0;
                            parts_text_truncated = true;
                            preview.push_str(&format!(
                                "\n...[truncated; use read_artifact with callRef='{call_ref}' and offset={MAX_MODEL_TOOL_RECEIPT_CHARS} to read more]"
                            ));
                            stored_parts.push(json!({"type": "text", "text": preview}));
                        }
                    } else {
                        parts_text_truncated = true;
                    }
                }
                ContentPart::Image { media_type, data } => {
                    let raw_json = json!({
                        "type": "image",
                        "mediaType": media_type,
                        "data": data,
                    });
                    let validated = validate_image_part_json(
                        raw_json.as_object().expect("image json object"),
                    )?;
                    let persisted = store_validated_image(&validated, artifacts_dir)?;
                    stored_parts.push(persisted);
                }
            }
        }
        let joined = text_segments.join("\n");
        let (content, mut continuation) = bound_text(joined, call_ref);
        if parts_text_truncated && continuation.is_none() {
            let total_chars: usize = text_segments.iter().map(|s| s.chars().count()).sum();
            continuation = Some(json!({
                "callRef": call_ref,
                "totalLength": total_chars,
                "previewLength": MAX_MODEL_TOOL_RECEIPT_CHARS,
                "truncated": true,
            }));
        }
        return Ok(ProjectedOutput {
            content,
            continuation,
            parts: if stored_parts.is_empty() {
                None
            } else {
                Some(stored_parts)
            },
        });
    }

    let rendered = if let Some(ref to_model) = tool_def.to_model {
        to_model(raw_value)
    } else if let Some(s) = raw_value.as_str() {
        s.to_owned()
    } else {
        raw_value.to_string()
    };
    let (content, continuation) = bound_text(rendered, call_ref);
    Ok(ProjectedOutput {
        content,
        continuation,
        parts: None,
    })
}
