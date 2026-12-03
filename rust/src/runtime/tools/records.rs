//! Tool CallRecord helpers and bounded structured error receipts (`<= ERROR_CONTENT_MAX_BYTES`).

use serde_json::{Value, json};

use crate::definitions::ERROR_CONTENT_MAX_BYTES;
use crate::runtime::tools::arguments::{serialized_inner_json_bytes, serialized_prefix};

pub(crate) fn call_key(call_ref: &str) -> String {
    format!("call:{call_ref}")
}

pub(crate) fn call_change(record: Value) -> Value {
    let cref = record["callRef"].as_str().unwrap_or_default().to_owned();
    json!({"id": call_key(&cref), "value": record})
}

pub(crate) fn error_content(code: &str, message: Option<&str>) -> String {
    let mut err = json!({"code": code});
    if let Some(m) = message {
        err["message"] = json!(m);
    }
    let full = json!({"error": err}).to_string();
    if serialized_inner_json_bytes(&full) <= ERROR_CONTENT_MAX_BYTES {
        return full;
    }

    let safe_code = if serialized_inner_json_bytes(code) > 256 {
        serialized_prefix(code, 256)
    } else {
        code.to_owned()
    };
    let Some(m) = message else {
        return json!({"error": {"code": safe_code}}).to_string();
    };

    // Binary search longest UTF-8 char-boundary prefix of `m` whose error envelope
    // satisfies `serialized_inner_json_bytes <= ERROR_CONTENT_MAX_BYTES`.
    let mut boundaries = vec![0usize];
    for (idx, ch) in m.char_indices() {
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
        let truncated = format!("{}...", &m[..end]);
        let cand = json!({"error": {"code": safe_code, "message": truncated}}).to_string();
        if serialized_inner_json_bytes(&cand) <= ERROR_CONTENT_MAX_BYTES {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    if lo > 0 {
        let best_end = boundaries[lo - 1];
        let truncated = format!("{}...", &m[..best_end]);
        return json!({"error": {"code": safe_code, "message": truncated}}).to_string();
    }
    json!({"error": {"code": safe_code}}).to_string()
}

/// Build a bounded structured error receipt (`{"error": {"code", "message"?, "details"?}}`)
/// and its matching `CallRecord.error` JSON object, strictly enforcing
/// `serialized_inner_json_bytes <= ERROR_CONTENT_MAX_BYTES`.
///
/// Omits `"details"` when `None` or `Value::Null`, and drops `"details"` (falling back to
/// `error_content(code, message)`) whenever including it would exceed `ERROR_CONTENT_MAX_BYTES`.
pub(crate) fn bounded_error_receipt_and_record(
    code: &str,
    message: Option<&str>,
    details: Option<&Value>,
) -> (String, Value) {
    let non_null_details = details.filter(|v| !v.is_null());
    if let Some(d) = non_null_details {
        let mut err = json!({"code": code});
        if let Some(m) = message {
            err["message"] = json!(m);
        }
        err["details"] = d.clone();
        let full = json!({"error": err}).to_string();
        if serialized_inner_json_bytes(&full) <= ERROR_CONTENT_MAX_BYTES {
            return (full, err);
        }
    }
    let receipt = error_content(code, message);
    let record = serde_json::from_str::<Value>(&receipt)
        .ok()
        .and_then(|v| v.get("error").cloned())
        .unwrap_or_else(|| json!({"code": code}));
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
    fn bounded_error_receipt_and_record_preserves_small_details_and_drops_oversized() {
        let details = json!({
            "conversationId": "child-1",
            "retention": "ephemeral",
            "canAsk": true,
            "hint": "Use conversation_ask instead."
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

        // Null details are omitted.
        let (null_receipt, null_record) =
            bounded_error_receipt_and_record("err", Some("msg"), Some(&Value::Null));
        assert!(null_record.get("details").is_none());
        assert_eq!(
            serde_json::from_str::<Value>(&null_receipt).unwrap()["error"],
            null_record
        );

        // Oversized details (including escape-heavy strings) are dropped and message is bounded.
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
