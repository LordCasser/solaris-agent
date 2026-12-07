//! Tool CallRecord helpers and bounded structured error receipts (`<= ERROR_CONTENT_MAX_BYTES`).

use serde_json::{Value, json};

use crate::definitions::{ERROR_CONTENT_MAX_BYTES, ToolDefinition};
use crate::runtime::tools::arguments::{serialized_inner_json_bytes, serialized_prefix};

pub(crate) fn call_key(call_ref: &str) -> String {
    format!("call:{call_ref}")
}

pub(crate) fn call_change(record: Value) -> Value {
    let cref = record["callRef"].as_str().unwrap_or_default().to_owned();
    json!({"id": call_key(&cref), "value": record})
}

/// Built-in system tool names whose replay classification is always `"safe"` (including on legacy
/// v1.0.0 `call:*` records that predate persisted `"replay"`).
pub(crate) fn is_builtin_system_tool_name(name: &str) -> bool {
    matches!(
        name,
        "submit_turn_output"
            | "read_artifact"
            | "recall_context"
            | "search_tools"
            | "search_skills"
            | "load_skill"
            | "conversation_spawn"
            | "conversation_configure"
            | "conversation_observe"
            | "conversation_ask"
            | "conversation_delegate"
            | "conversation_send"
            | "conversation_cancel"
            | "conversation_terminate"
            | "background_task"
            | "ask_user"
            | "task_board"
    )
}

/// Resolve `"replay": "safe" | "unsafe"` to persist onto `call:<callRef>` at admission/dispatch.
pub(crate) fn resolve_call_replay(name: &str, def: Option<&ToolDefinition>) -> &'static str {
    if is_builtin_system_tool_name(name)
        || def.is_some_and(|d| d.system.is_some() || d.replay == "safe")
    {
        "safe"
    } else {
        "unsafe"
    }
}

/// Determine replay safety of an already-dispatched `call:<callRef>` strictly from persisted
/// `call["replay"]` (never consulting post-restart or hot-updated host tool definitions).
///
/// Legacy records lacking `"replay"` default conservatively to unsafe (`false`), except for
/// built-in system tools.
pub(crate) fn is_persisted_call_replay_safe(call: &Value) -> bool {
    match call.get("replay").and_then(Value::as_str) {
        Some("safe") => true,
        Some(_) => false,
        None => call
            .get("name")
            .and_then(Value::as_str)
            .is_some_and(is_builtin_system_tool_name),
    }
}

fn bound_error_code(code: &str) -> String {
    if serialized_inner_json_bytes(code) > 256 {
        serialized_prefix(code, 256)
    } else {
        code.to_owned()
    }
}

/// Binary-search the longest UTF-8 char-boundary prefix of `message` (suffixed with `"..."`)
/// such that `{"error": {"code": safe_code, "message": truncated, ("details": details)?}}`
/// fits within `ERROR_CONTENT_MAX_BYTES`. Returns `None` if even `"..."` cannot fit.
fn truncate_message_for_envelope(
    safe_code: &str,
    message: &str,
    details: Option<&Value>,
) -> Option<String> {
    let mut boundaries = vec![0usize];
    for (idx, ch) in message.char_indices() {
        let end = idx + ch.len_utf8();
        if end > ERROR_CONTENT_MAX_BYTES {
            break;
        }
        boundaries.push(end);
    }
    let mut lo = 0usize;
    let mut hi = boundaries.len();
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let end = boundaries[mid];
        let truncated = format!("{}...", &message[..end]);
        let mut err = json!({"code": safe_code, "message": truncated});
        if let Some(d) = details {
            err["details"] = d.clone();
        }
        let cand = json!({"error": err}).to_string();
        if serialized_inner_json_bytes(&cand) <= ERROR_CONTENT_MAX_BYTES {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    if lo > 0 {
        let best_end = boundaries[lo - 1];
        Some(format!("{}...", &message[..best_end]))
    } else {
        None
    }
}

pub(crate) fn error_content(code: &str, message: Option<&str>) -> String {
    let safe_code = bound_error_code(code);
    let mut err = json!({"code": safe_code});
    if let Some(m) = message {
        err["message"] = json!(m);
    }
    let full = json!({"error": err}).to_string();
    if serialized_inner_json_bytes(&full) <= ERROR_CONTENT_MAX_BYTES {
        return full;
    }

    let Some(m) = message else {
        return json!({"error": {"code": safe_code}}).to_string();
    };
    if let Some(truncated) = truncate_message_for_envelope(&safe_code, m, None) {
        return json!({"error": {"code": safe_code, "message": truncated}}).to_string();
    }
    json!({"error": {"code": safe_code}}).to_string()
}

/// Build a bounded structured error receipt (`{"error": {"code", "message"?, "details"?}}`)
/// and its matching `CallRecord.error` JSON object, strictly enforcing:
/// - `serialized_inner_json_bytes(code) <= 256` even on the fast path;
/// - `serialized_inner_json_bytes(receipt) <= ERROR_CONTENT_MAX_BYTES`;
/// - On overflow, truncates `message` (UTF-8 char-boundary binary search) BEFORE dropping `details`;
///   only drops `details` when `{"error": {"code": safe_code, "details": d}}` itself exceeds budget.
pub(crate) fn bounded_error_receipt_and_record(
    code: &str,
    message: Option<&str>,
    details: Option<&Value>,
) -> (String, Value) {
    let safe_code = bound_error_code(code);
    let non_null_details = details.filter(|v| !v.is_null());
    if let Some(d) = non_null_details {
        let mut err = json!({"code": safe_code});
        if let Some(m) = message {
            err["message"] = json!(m);
        }
        err["details"] = d.clone();
        let full = json!({"error": err}).to_string();
        if serialized_inner_json_bytes(&full) <= ERROR_CONTENT_MAX_BYTES {
            return (full, err);
        }
        // Check if `details` itself fits when `message` is omitted.
        let details_only_err = json!({"code": safe_code, "details": d});
        let details_only_full = json!({"error": details_only_err}).to_string();
        if serialized_inner_json_bytes(&details_only_full) <= ERROR_CONTENT_MAX_BYTES {
            if let Some(m) = message
                && let Some(truncated) = truncate_message_for_envelope(&safe_code, m, Some(d))
            {
                let trunc_err = json!({
                    "code": safe_code,
                    "message": truncated,
                    "details": d,
                });
                let trunc_full = json!({"error": trunc_err}).to_string();
                return (trunc_full, trunc_err);
            }
            return (details_only_full, details_only_err);
        }
    }
    let receipt = error_content(&safe_code, message);
    let record = serde_json::from_str::<Value>(&receipt)
        .ok()
        .and_then(|v| v.get("error").cloned())
        .unwrap_or_else(|| json!({"code": safe_code}));
    (receipt, record)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_content_bounds_huge_and_escaped_messages_to_error_content_max_bytes() {
        let small = error_content("tool-error", Some("short msg"));
        assert_eq!(small, json!({"error": {"code": "tool-error", "message": "short msg"}}).to_string());

        let huge_nuls = "\x00\"\\中文".repeat(5_000);
        let bounded = error_content("tool-error", Some(&huge_nuls));
        assert!(
            serialized_inner_json_bytes(&bounded) <= ERROR_CONTENT_MAX_BYTES,
            "got {} > {}",
            serialized_inner_json_bytes(&bounded),
            ERROR_CONTENT_MAX_BYTES
        );
        let parsed: Value = serde_json::from_str(&bounded).unwrap();
        assert_eq!(parsed["error"]["code"], json!("tool-error"));
        assert!(parsed["error"]["message"].as_str().unwrap().ends_with("..."));
    }

    #[test]
    fn bounded_error_receipt_and_record_preserves_details_truncates_message_first_and_caps_code() {
        // 1. Small details preserved cleanly (no hint).
        let details = json!({
            "conversationId": "child-1",
            "retention": "ephemeral",
            "canAsk": true,
        });
        let (receipt, record) = bounded_error_receipt_and_record(
            "target-closed",
            Some("Use conversation_ask instead."),
            Some(&details),
        );
        assert!(serialized_inner_json_bytes(&receipt) <= ERROR_CONTENT_MAX_BYTES);
        let parsed: Value = serde_json::from_str(&receipt).unwrap();
        assert_eq!(parsed["error"], record);
        assert_eq!(record["code"], json!("target-closed"));
        assert_eq!(record["details"]["canAsk"], json!(true));

        // 2. Fast path ALWAYS caps `code` <= 256 serialized UTF-8 bytes even when total < 8 KiB.
        let huge_code = "c\"\\".repeat(120);
        let (code_receipt, code_record) =
            bounded_error_receipt_and_record(&huge_code, Some("short"), Some(&details));
        assert!(serialized_inner_json_bytes(&code_receipt) <= ERROR_CONTENT_MAX_BYTES);
        assert!(serialized_inner_json_bytes(code_record["code"].as_str().unwrap()) <= 256);
        assert_eq!(code_record["details"], details);

        // 3. Oversized `message` + small `details`: MUST truncate `message` while KEEPING `details`!
        let huge_msg = "中文\"\\".repeat(4_000);
        let (trunc_receipt, trunc_record) =
            bounded_error_receipt_and_record("target-closed", Some(&huge_msg), Some(&details));
        assert!(serialized_inner_json_bytes(&trunc_receipt) <= ERROR_CONTENT_MAX_BYTES);
        assert_eq!(
            serde_json::from_str::<Value>(&trunc_receipt).unwrap()["error"],
            trunc_record
        );
        assert_eq!(
            trunc_record["details"], details,
            "structured details MUST survive oversized message truncation"
        );
        assert!(trunc_record["message"].as_str().unwrap().ends_with("..."));

        // 4. Null details are omitted.
        let (null_receipt, null_record) =
            bounded_error_receipt_and_record("err", Some("msg"), Some(&Value::Null));
        assert!(null_record.get("details").is_none());
        assert_eq!(
            serde_json::from_str::<Value>(&null_receipt).unwrap()["error"],
            null_record
        );

        // 5. Oversized details alone (> 8 KiB) are dropped and message is bounded.
        let huge_details = json!({"blob": "\x00\"\\".repeat(3_000)});
        let (bounded_receipt, bounded_record) = bounded_error_receipt_and_record(
            "resolve-failed",
            Some(&"x".repeat(12_000)),
            Some(&huge_details),
        );
        assert!(serialized_inner_json_bytes(&bounded_receipt) <= ERROR_CONTENT_MAX_BYTES);
        assert!(
            serialized_inner_json_bytes(&bounded_record.to_string()) <= ERROR_CONTENT_MAX_BYTES
        );
        assert!(bounded_record.get("details").is_none());
        assert!(bounded_record["message"].as_str().unwrap().ends_with("..."));
    }
}
