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
}
