//! Pure local deterministic 3-mode `recall_context` engine (v2.0.0, Schema v8, Layer 4):
//!
//! 1. **Search** (`{ query, cursor?, limit? }`): zero-regex pure-codepoint tokenizer (ASCII
//!    lowercase, `_`/camelCase/digit identifier splitting, CJK 2-gram + unigram), 64-bit pure-`i64`
//!    4-field BM25F (`user(30) > sig(22) > assistant(18) > tool(10)`) + recency weighting,
//!    message/toolCall anti-echo, 5-part 128-bit watermark lineage cursor
//!    `rc1.<mac22>.<wmTag11>.<watermark_b36>.<rank_b36>`, and unified raw UTF-8 `hitOffset`
//!    coordinates (zero `artifacts/` disk reads).
//! 2. **Range** (`{ startUnitId, endUnitId?, detail?, limit? }`): resolves `u_<N>`, active `c_<N>`,
//!    and multi-generation `summaryRanges` `c_<N>`, emits lightweight `in_active_context` stubs
//!    for `keep`/`RawTail` units, preserves `callId`/`callRef`/`isError`/`event`/`artifactRef`/`toolCalls`,
//!    applies `detail: "compact"` observation masking with exact `resumeOffset`, and guarantees
//!    `>= 1` unit progress via a 4-rung escalation ladder (512B -> 128B -> 0B -> Rung 4 window).
//! 3. **MessageSlice** (`{ messageIndex, callId?, offset?, limit? }`): lossless UTF-8 byte slicing
//!    sharing the exact raw coordinate space with Search & Range, transparently reading verified
//!    `call.continuation` or offloaded `rawArguments` CAS artifacts (`503 artifact-unavailable` on
//!    missing/tampered/symlink files) and handling `argumentsOversized: true`.
//!
//! Zero LLM calls, zero network I/O, zero secondary `p1.` wrapping (`continuation` is always `None`).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::definitions::{
    BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES, MIN_BATCH_PER_CALL_OUTPUT_BYTES, MIN_RECALL_MAX_PAGE_BYTES,
};
use crate::errors::{Error, Result};
use crate::records::conversation::load_compaction_view;
use crate::records::summary::{CallMeta, parse_offload_stub};
use crate::runtime::context::units::{parse_unit_ranges_array, segment_raw_units};
use crate::runtime::host::SessionCore;
use crate::runtime::tools::arguments::serialized_inner_json_bytes;
use crate::runtime::tools::evidence::read_cas_artifact_bytes_verified;

const ALLOWED_MODES: [&str; 3] = [
    "search: { query, cursor?, limit? }",
    "range: { startUnitId, endUnitId?, detail?, limit? }",
    "message_slice: { messageIndex, callId?, offset?, limit? }",
];

const DEFAULT_SEARCH_LIMIT: usize = 8;
const MAX_SEARCH_LIMIT: usize = 20;
const DEFAULT_RANGE_LIMIT: usize = 8;
const MAX_RANGE_LIMIT: usize = 20;

const COMPACT_TOOL_INLINE_BYTES: usize = 1_152;
const COMPACT_TOOL_HEAD_BYTES: usize = 896;
const COMPACT_TOOL_TAIL_BYTES: usize = 256;

const COMPACT_MSG_INLINE_BYTES: usize = 4_224;
const COMPACT_MSG_HEAD_BYTES: usize = 3_072;
const COMPACT_MSG_TAIL_BYTES: usize = 1_152;

const RUNG1_INLINE_BYTES: usize = 512;
const RUNG1_HEAD_BYTES: usize = 384;
const RUNG1_TAIL_BYTES: usize = 128;

const RUNG2_INLINE_BYTES: usize = 128;
const RUNG2_HEAD_BYTES: usize = 96;
const RUNG2_TAIL_BYTES: usize = 32;

const MAX_QUERY_SERIALIZED_BYTES: usize = 512;
const MAX_SAFE_INT_U64: u64 = 9_007_199_254_740_991;

const SNIPPET_MAX_BYTES: usize = 240;

const FIELD_WEIGHTS: [i64; 4] = [30, 22, 18, 10]; // user, sig, assistant, tool
const FIELD_NAMES: [&str; 4] = ["user", "sig", "assistant", "tool"];
const K1_M: i64 = 1200;
const B_M: i64 = 750;

const LOG2_FRAC_1E4: [i64; 17] = [
    0, 875, 1699, 2479, 3219, 3923, 4594, 5236, 5850, 6439, 7004, 7549, 8074, 8580, 9069, 9542,
    10000,
];

const B64URL_ALPHABET: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RecallDetail {
    Compact,
    Full,
}

impl RecallDetail {
    fn as_str(self) -> &'static str {
        match self {
            Self::Compact => "compact",
            Self::Full => "full",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum RecallArgs {
    Search {
        query: String,
        cursor: Option<String>,
        limit: usize,
    },
    Range {
        start_unit_id: String,
        end_unit_id: String,
        detail: RecallDetail,
        limit: usize,
    },
    MessageSlice {
        message_index: u64,
        call_id: Option<String>,
        offset: usize,
        limit: Option<usize>,
    },
}

/// Batch-aware terminal page budget for `recall_context`:
///
/// - `batch_cap_per_call = max(1_024, floor(393_216 / max(1, batch_size)))`
/// - `hard_ceiling = min(configured_max, effective_tool_limit, batch_cap_per_call)`
/// - `floor_bytes = min(2_048, hard_ceiling)`
/// - `window_share = floor(max(0, remaining_input_tokens) * 3 / (4 * max(1, recall_batch_count)))`
/// - `effective_recall_budget = clamp(window_share, floor_bytes, hard_ceiling)`
pub(crate) fn compute_effective_recall_budget(
    configured_max: usize,
    effective_tool_limit: usize,
    batch_size: usize,
    recall_batch_count: usize,
    remaining_input_tokens: i64,
) -> usize {
    let batch_cap_per_call = (BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES / batch_size.max(1))
        .max(MIN_BATCH_PER_CALL_OUTPUT_BYTES);
    let hard_ceiling = configured_max
        .min(effective_tool_limit)
        .min(batch_cap_per_call);
    let floor_bytes = MIN_RECALL_MAX_PAGE_BYTES.min(hard_ceiling);
    let window_share =
        (remaining_input_tokens.max(0) as usize).saturating_mul(3) / (4 * recall_batch_count.max(1));
    window_share.clamp(floor_bytes, hard_ceiling)
}

/// Strictly validate and dispatch the flat 9-key `recall_context` argument object into one of
/// three mutually exclusive modes, returning structured `400 invalid-arguments` diagnostics.
pub(crate) fn parse_recall_arguments(raw: &Value) -> Result<RecallArgs> {
    let Some(obj) = raw.as_object() else {
        return Err(Error::new("invalid-arguments", 400).with_details(json!({
            "reason": "expected-object",
            "allowedModes": ALLOWED_MODES,
        })));
    };

    let mut unexpected: Vec<&str> = obj
        .keys()
        .map(String::as_str)
        .filter(|k| {
            !matches!(
                *k,
                "query"
                    | "cursor"
                    | "startUnitId"
                    | "endUnitId"
                    | "detail"
                    | "messageIndex"
                    | "callId"
                    | "offset"
                    | "limit"
            )
        })
        .collect();
    if !unexpected.is_empty() {
        unexpected.sort_unstable();
        return Err(Error::new("invalid-arguments", 400).with_details(json!({
            "reason": "unexpected-keys",
            "unexpectedKeys": unexpected,
            "allowedModes": ALLOWED_MODES,
        })));
    }

    let has_query = obj.contains_key("query");
    let has_start = obj.contains_key("startUnitId");
    let has_msg = obj.contains_key("messageIndex");

    let mut primaries: Vec<&str> = Vec::new();
    if has_query {
        primaries.push("query");
    }
    if has_start {
        primaries.push("startUnitId");
    }
    if has_msg {
        primaries.push("messageIndex");
    }

    if primaries.is_empty() {
        return Err(Error::new("invalid-arguments", 400).with_details(json!({
            "reason": "missing-mode-key",
            "allowedModes": ALLOWED_MODES,
        })));
    }
    if primaries.len() > 1 {
        return Err(Error::new("invalid-arguments", 400).with_details(json!({
            "reason": "conflicting-modes",
            "conflictingFields": primaries,
            "allowedModes": ALLOWED_MODES,
        })));
    }

    let parse_positive_usize = |val: &Value, field: &str| -> Result<usize> {
        let Some(n) = val.as_u64().filter(|&n| n >= 1) else {
            return Err(Error::new("invalid-arguments", 400).with_details(json!({
                "field": field,
                "reason": "invalid-limit",
                "allowedModes": ALLOWED_MODES,
            })));
        };
        usize::try_from(n).map_err(|_| {
            Error::new("invalid-arguments", 400).with_details(json!({
                "field": field,
                "reason": "invalid-limit",
                "allowedModes": ALLOWED_MODES,
            }))
        })
    };

    if has_query {
        let mut conflicting: Vec<&str> = obj
            .keys()
            .map(String::as_str)
            .filter(|k| matches!(*k, "endUnitId" | "detail" | "callId" | "offset"))
            .collect();
        if !conflicting.is_empty() {
            conflicting.sort_unstable();
            return Err(Error::new("invalid-arguments", 400).with_details(json!({
                "reason": "conflicting-fields",
                "mode": "search",
                "conflictingFields": conflicting,
                "allowedModes": ALLOWED_MODES,
            })));
        }
        let Some(q_raw) = obj.get("query").and_then(Value::as_str) else {
            return Err(Error::new("invalid-arguments", 400).with_details(json!({
                "field": "query",
                "reason": "invalid-query",
                "allowedModes": ALLOWED_MODES,
            })));
        };
        let query = q_raw.trim().to_owned();
        if query.is_empty()
            || serialized_inner_json_bytes(&query) > MAX_QUERY_SERIALIZED_BYTES
        {
            return Err(Error::new("invalid-arguments", 400).with_details(json!({
                "field": "query",
                "reason": "invalid-query",
                "allowedModes": ALLOWED_MODES,
            })));
        }
        let cursor = match obj.get("cursor") {
            None => None,
            Some(v) => {
                let Some(c) = v
                    .as_str()
                    .filter(|s| !s.is_empty() && s.len() <= 512)
                else {
                    return Err(Error::new("invalid-arguments", 400).with_details(json!({
                        "field": "cursor",
                        "reason": "invalid-cursor",
                        "allowedModes": ALLOWED_MODES,
                    })));
                };
                Some(c.to_owned())
            }
        };
        let limit = match obj.get("limit") {
            None => DEFAULT_SEARCH_LIMIT,
            Some(v) => parse_positive_usize(v, "limit")?.min(MAX_SEARCH_LIMIT),
        };
        return Ok(RecallArgs::Search {
            query,
            cursor,
            limit,
        });
    }

    if has_start {
        let mut conflicting: Vec<&str> = obj
            .keys()
            .map(String::as_str)
            .filter(|k| matches!(*k, "cursor" | "callId" | "offset"))
            .collect();
        if !conflicting.is_empty() {
            conflicting.sort_unstable();
            return Err(Error::new("invalid-arguments", 400).with_details(json!({
                "reason": "conflicting-fields",
                "mode": "range",
                "conflictingFields": conflicting,
                "allowedModes": ALLOWED_MODES,
            })));
        }
        let Some(start_uid) = obj
            .get("startUnitId")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        else {
            return Err(Error::new("invalid-arguments", 400).with_details(json!({
                "field": "startUnitId",
                "reason": "invalid-unit-id",
                "allowedModes": ALLOWED_MODES,
            })));
        };
        let end_uid = match obj.get("endUnitId") {
            None => start_uid.to_owned(),
            Some(v) => {
                let Some(s) = v.as_str().filter(|s| !s.is_empty()) else {
                    return Err(Error::new("invalid-arguments", 400).with_details(json!({
                        "field": "endUnitId",
                        "reason": "invalid-unit-id",
                        "allowedModes": ALLOWED_MODES,
                    })));
                };
                s.to_owned()
            }
        };
        let detail = match obj.get("detail") {
            None => RecallDetail::Compact,
            Some(v) => match v.as_str() {
                Some("compact") => RecallDetail::Compact,
                Some("full") => RecallDetail::Full,
                _ => {
                    return Err(Error::new("invalid-arguments", 400).with_details(json!({
                        "field": "detail",
                        "reason": "invalid-detail",
                        "allowedModes": ALLOWED_MODES,
                    })));
                }
            },
        };
        let limit = match obj.get("limit") {
            None => DEFAULT_RANGE_LIMIT,
            Some(v) => parse_positive_usize(v, "limit")?.min(MAX_RANGE_LIMIT),
        };
        return Ok(RecallArgs::Range {
            start_unit_id: start_uid.to_owned(),
            end_unit_id: end_uid,
            detail,
            limit,
        });
    }

    // MessageSlice mode
    let mut conflicting: Vec<&str> = obj
        .keys()
        .map(String::as_str)
        .filter(|k| matches!(*k, "cursor" | "endUnitId" | "detail"))
        .collect();
    if !conflicting.is_empty() {
        conflicting.sort_unstable();
        return Err(Error::new("invalid-arguments", 400).with_details(json!({
            "reason": "conflicting-fields",
            "mode": "message_slice",
            "conflictingFields": conflicting,
            "allowedModes": ALLOWED_MODES,
        })));
    }
    let Some(message_index) = obj.get("messageIndex").and_then(Value::as_u64) else {
        return Err(Error::new("invalid-arguments", 400).with_details(json!({
            "field": "messageIndex",
            "reason": "invalid-message-index",
            "allowedModes": ALLOWED_MODES,
        })));
    };
    let call_id = match obj.get("callId") {
        None => None,
        Some(v) => {
            let Some(s) = v.as_str().filter(|s| !s.is_empty()) else {
                return Err(Error::new("invalid-arguments", 400).with_details(json!({
                    "field": "callId",
                    "reason": "invalid-call-id",
                    "allowedModes": ALLOWED_MODES,
                })));
            };
            Some(s.to_owned())
        }
    };
    let offset = match obj.get("offset") {
        None => 0usize,
        Some(v) => {
            let Some(n) = v.as_u64() else {
                return Err(Error::new("invalid-arguments", 400).with_details(json!({
                    "field": "offset",
                    "reason": "invalid-offset",
                    "allowedModes": ALLOWED_MODES,
                })));
            };
            usize::try_from(n).map_err(|_| {
                Error::new("invalid-arguments", 400).with_details(json!({
                    "field": "offset",
                    "reason": "invalid-offset",
                    "allowedModes": ALLOWED_MODES,
                }))
            })?
        }
    };
    let limit = match obj.get("limit") {
        None => None,
        Some(v) => Some(parse_positive_usize(v, "limit")?),
    };
    Ok(RecallArgs::MessageSlice {
        message_index,
        call_id,
        offset,
        limit,
    })
}

// ==================== Pure Integer Math, Tokenizer & Cursor ====================

/// Pure 64-bit integer fixed-point `ln(num / den) * 10_000` via 16-entry `LOG2_FRAC_1E4`
/// piecewise-linear interpolation (zero `libm::log` cross-platform drift).
pub(crate) fn ln_scaled_1e4(num: i64, den: i64) -> i64 {
    if num <= den || den <= 0 {
        return 0;
    }
    let q = (num / den) as u64;
    let k = 63 - q.leading_zeros();
    let mant = (((num as i128) << 16) / ((den as i128) << k)).clamp(65536, 131071) as i64;
    let frac = mant - 65536;
    let idx = (frac >> 12) as usize;
    let rem = frac & 4095;
    let log2_frac =
        LOG2_FRAC_1E4[idx] + ((LOG2_FRAC_1E4[idx + 1] - LOG2_FRAC_1E4[idx]) * rem) / 4096;
    let log2_1e4 = (k as i64) * 10000 + log2_frac;
    ((log2_1e4 * 693_147) / 1_000_000).max(1)
}

/// Pure integer BM25+ IDF scaled by `10_000`: `ln((2*N + 2) / (2*df + 1))`.
pub(crate) fn bm25_idf_1e4(n: i64, df: i64) -> i64 {
    ln_scaled_1e4(2 * n + 2, 2 * df + 1)
}

fn is_cjk_char(c: char) -> bool {
    let cp = c as u32;
    matches!(
        cp,
        0x3040..=0x30FF
            | 0x31F0..=0x31FF
            | 0x3400..=0x4DBF
            | 0x4E00..=0x9FFF
            | 0xAC00..=0xD7AF
            | 0xF900..=0xFAFF
            | 0x20000..=0x323AF
    )
}

fn is_word_char(c: char) -> bool {
    if is_cjk_char(c) {
        return false;
    }
    let cp = c as u32;
    if cp < 0x80 {
        return matches!(cp, 0x30..=0x39 | 0x41..=0x5A | 0x61..=0x7A | 0x5F);
    }
    (matches!(cp, 0x00C0..=0x02AF) && cp != 0x00D7 && cp != 0x00F7)
        || matches!(
            cp,
            0x0370..=0x052F
                | 0x0590..=0x06FF
                | 0x0900..=0x0DFF
                | 0x0E00..=0x0FFF
                | 0x1E00..=0x1FFF
        )
}

fn split_ascii_camel_and_digits(part: &str, out: &mut Vec<String>) {
    let chars: Vec<char> = part.chars().collect();
    if chars.is_empty() {
        return;
    }
    let mut start = 0usize;
    for i in 1..chars.len() {
        let prev = chars[i - 1];
        let curr = chars[i];
        let next = chars.get(i + 1).copied();
        let camel_split = (prev.is_ascii_lowercase() && curr.is_ascii_uppercase())
            || (prev.is_ascii_uppercase()
                && curr.is_ascii_uppercase()
                && next.is_some_and(|n| n.is_ascii_lowercase()));
        let digit_split = (prev.is_ascii_alphabetic() && curr.is_ascii_digit())
            || (prev.is_ascii_digit() && curr.is_ascii_alphabetic());
        if camel_split || digit_split {
            let seg: String = chars[start..i]
                .iter()
                .map(|c| c.to_ascii_lowercase())
                .collect();
            if !seg.is_empty() {
                out.push(seg);
            }
            start = i;
        }
    }
    let seg: String = chars[start..]
        .iter()
        .map(|c| c.to_ascii_lowercase())
        .collect();
    if !seg.is_empty() {
        out.push(seg);
    }
}

/// Zero-regex pure-codepoint tokenizer emitting `(term, weight_milli)` postings:
/// - CJK runs of length 1 -> `[(c, 1000)]`
/// - CJK runs of length `m >= 2` -> 2-grams at `1000` AND unigrams at `350`
/// - Word runs (explicit Unicode scalar integer ranges, zero stdlib `is_alphanumeric`) -> skip
///   pure `'_'` runs; emit `(full_lower, 1000)`, then split on `'_'` + ASCII camelCase/digit
///   transitions and emit each non-empty `sp != full_lower` at `1000` (without deduplication).
pub(crate) fn tokenize_weighted(text: &str) -> Vec<(String, i64)> {
    let mut out: Vec<(String, i64)> = Vec::new();
    let chars: Vec<char> = text.chars().collect();
    let n = chars.len();
    let mut i = 0usize;
    while i < n {
        let c = chars[i];
        if is_cjk_char(c) {
            let start = i;
            while i < n && is_cjk_char(chars[i]) {
                i += 1;
            }
            let run = &chars[start..i];
            if run.len() == 1 {
                out.push((run[0].to_string(), 1000));
            } else {
                for w in run.windows(2) {
                    let mut bg = String::with_capacity(w[0].len_utf8() + w[1].len_utf8());
                    bg.push(w[0]);
                    bg.push(w[1]);
                    out.push((bg, 1000));
                }
                for &ch in run {
                    out.push((ch.to_string(), 350));
                }
            }
            continue;
        }
        if is_word_char(c) {
            let start = i;
            while i < n && is_word_char(chars[i]) {
                i += 1;
            }
            let raw: String = chars[start..i].iter().collect();
            if raw.chars().all(|ch| ch == '_') {
                continue;
            }
            let full_lower: String = raw.chars().map(|ch| ch.to_ascii_lowercase()).collect();
            out.push((full_lower.clone(), 1000));

            let mut sub_parts: Vec<String> = Vec::new();
            for under_part in raw.split('_') {
                if under_part.is_empty() {
                    continue;
                }
                sub_parts.clear();
                split_ascii_camel_and_digits(under_part, &mut sub_parts);
                for sp in &sub_parts {
                    if !sp.is_empty() && sp != &full_lower {
                        out.push((sp.clone(), 1000));
                    }
                }
            }
            continue;
        }
        i += 1;
    }
    out
}

fn base64url_no_pad(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    let mut i = 0usize;
    while i + 3 <= bytes.len() {
        let v = ((bytes[i] as u32) << 16) | ((bytes[i + 1] as u32) << 8) | (bytes[i + 2] as u32);
        out.push(B64URL_ALPHABET[((v >> 18) & 0x3F) as usize] as char);
        out.push(B64URL_ALPHABET[((v >> 12) & 0x3F) as usize] as char);
        out.push(B64URL_ALPHABET[((v >> 6) & 0x3F) as usize] as char);
        out.push(B64URL_ALPHABET[(v & 0x3F) as usize] as char);
        i += 3;
    }
    let rem = bytes.len() - i;
    if rem == 1 {
        let v = (bytes[i] as u32) << 16;
        out.push(B64URL_ALPHABET[((v >> 18) & 0x3F) as usize] as char);
        out.push(B64URL_ALPHABET[((v >> 12) & 0x3F) as usize] as char);
    } else if rem == 2 {
        let v = ((bytes[i] as u32) << 16) | ((bytes[i + 1] as u32) << 8);
        out.push(B64URL_ALPHABET[((v >> 18) & 0x3F) as usize] as char);
        out.push(B64URL_ALPHABET[((v >> 12) & 0x3F) as usize] as char);
        out.push(B64URL_ALPHABET[((v >> 6) & 0x3F) as usize] as char);
    }
    out
}

fn encode_base36(mut n: u64) -> String {
    const DIGITS: &[u8; 36] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    if n == 0 {
        return "0".to_owned();
    }
    let mut buf = Vec::new();
    while n > 0 {
        buf.push(DIGITS[(n % 36) as usize]);
        n /= 36;
    }
    buf.reverse();
    String::from_utf8(buf).unwrap_or_else(|_| "0".to_owned())
}

fn decode_base36_u64(s: &str) -> Option<u64> {
    if s.is_empty()
        || (s.len() > 1 && s.starts_with('0'))
        || !s
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'z'))
    {
        return None;
    }
    let val = u64::from_str_radix(s, 36).ok()?;
    (val <= MAX_SAFE_INT_U64).then_some(val)
}

fn is_valid_b64url(s: &str, expected_len: usize) -> bool {
    s.len() == expected_len
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// Deterministic 11-char base64url lineage tag (`64` bits) for the watermark message on the branch.
pub(crate) fn compute_watermark_tag(msg: &Value) -> String {
    let role = msg["role"].as_str().unwrap_or("");
    let created_at = msg["createdAt"].as_str().unwrap_or("");
    let turn_id = msg["turnId"].as_str().unwrap_or("");
    let content = msg["content"].as_str().unwrap_or("");
    let wm_payload = format!("wm1\0{role}\0{created_at}\0{turn_id}\0{content}");
    let digest = Sha256::digest(wm_payload.as_bytes());
    base64url_no_pad(&digest[..8])
}

/// Deterministic 22-char base64url MAC (`128` bits: slice `&digest[..16]` BEFORE base64url).
fn cursor_mac22(cid: &str, wm_tag11: &str, query: &str, watermark: u64, rank: usize) -> String {
    let payload = format!("rc1\0{cid}\0{wm_tag11}\0{query}\0{watermark}\0{rank}");
    let digest = Sha256::digest(payload.as_bytes());
    base64url_no_pad(&digest[..16])
}

pub(crate) fn encode_recall_cursor(
    cid: &str,
    wm_tag11: &str,
    query: &str,
    watermark: u64,
    rank: usize,
) -> String {
    let mac = cursor_mac22(cid, wm_tag11, query, watermark, rank);
    format!(
        "rc1.{mac}.{wm_tag11}.{}.{}",
        encode_base36(watermark),
        encode_base36(rank as u64)
    )
}

fn decode_and_verify_cursor(cid: &str, query: &str, cursor: &str) -> Result<(String, u64, usize)> {
    let invalid = || {
        Error::new("invalid-arguments", 400).with_details(json!({
            "field": "cursor",
            "reason": "invalid-cursor",
        }))
    };
    let parts: Vec<&str> = cursor.split('.').collect();
    if parts.len() != 5
        || parts[0] != "rc1"
        || !is_valid_b64url(parts[1], 22)
        || !is_valid_b64url(parts[2], 11)
    {
        return Err(invalid());
    }
    let wm_tag11 = parts[2];
    let watermark = decode_base36_u64(parts[3]).ok_or_else(invalid)?;
    let rank_u64 = decode_base36_u64(parts[4]).ok_or_else(invalid)?;
    let rank = usize::try_from(rank_u64).map_err(|_| invalid())?;
    let expected = cursor_mac22(cid, wm_tag11, query, watermark, rank);
    if parts[1] != expected {
        return Err(invalid());
    }
    Ok((wm_tag11.to_owned(), watermark, rank))
}

fn budget_too_small_error() -> Error {
    Error::new("invalid-arguments", 400).with_details(json!({
        "reason": "budget-too-small",
    }))
}

fn ensure_within_budget(resp: Value, max_json_bytes: usize) -> Result<Value> {
    if serialized_inner_json_bytes(&resp.to_string()) > max_json_bytes {
        return Err(budget_too_small_error());
    }
    Ok(resp)
}

// ==================== UTF-8 & Unified Coordinate Space Helpers ====================

fn floor_char_boundary(s: &str, mut byte_idx: usize) -> usize {
    byte_idx = byte_idx.min(s.len());
    while byte_idx > 0 && !s.is_char_boundary(byte_idx) {
        byte_idx -= 1;
    }
    byte_idx
}

fn ceil_char_boundary(s: &str, mut byte_idx: usize) -> usize {
    byte_idx = byte_idx.min(s.len());
    while byte_idx < s.len() && !s.is_char_boundary(byte_idx) {
        byte_idx += 1;
    }
    byte_idx
}

fn align_start_forward(data: &[u8], offset: usize) -> usize {
    let mut pos = offset.min(data.len());
    while pos < data.len() && (data[pos] & 0xC0) == 0x80 {
        pos += 1;
    }
    pos
}

fn align_end_backward(data: &[u8], end: usize) -> usize {
    let mut pos = end.min(data.len());
    while pos > 0 && pos < data.len() && (data[pos] & 0xC0) == 0x80 {
        pos -= 1;
    }
    pos
}

fn next_char_boundary(data: &[u8], start: usize) -> usize {
    if start >= data.len() {
        return data.len();
    }
    let mut pos = start + 1;
    while pos < data.len() && (data[pos] & 0xC0) == 0x80 {
        pos += 1;
    }
    pos
}

fn extract_msg_plain_text(msg: &Value) -> String {
    if let Some(c) = msg
        .get("content")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        return c.to_owned();
    }
    if let Some(parts) = msg.get("parts").and_then(Value::as_array) {
        let mut texts = Vec::new();
        for p in parts {
            if p.get("type").and_then(Value::as_str) == Some("text")
                && let Some(t) = p.get("text").and_then(Value::as_str)
                && !t.is_empty()
            {
                texts.push(t);
            }
        }
        return texts.join("\n");
    }
    String::new()
}

struct ToolVisiblePayload {
    /// Raw unescaped UTF-8 prefix matching the underlying artifact's exact `[0..text.len()]` bytes.
    text: String,
    /// Authoritative total raw UTF-8 bytes (equals `continuation.bytes` when offloaded via `p1.`).
    total_bytes: usize,
    /// `p1.<sha256>` artifact reference if offloaded via `call.continuation`.
    artifact_ref: Option<String>,
    /// True when `text` is only a prefix of a larger `p1.` artifact (`text.len() < total_bytes`).
    from_p1_envelope: bool,
}

/// Extract unified raw UTF-8 payload for a `role == "tool"` message WITHOUT reading `artifacts/`.
/// When `call_meta.p1` is present and `msg.content` is the matching truncation envelope,
/// unwraps `envelope["preview"]` so offsets align 1:1 with the underlying CAS bytes.
fn extract_tool_visible_payload(msg: &Value, call_meta: Option<&CallMeta>) -> ToolVisiblePayload {
    let raw_content = extract_msg_plain_text(msg);
    if let Some(cm) = call_meta
        && let Some(ref p1) = cm.p1
        && let Ok(parsed) = serde_json::from_str::<Value>(&raw_content)
        && parsed.get("truncated").and_then(Value::as_bool) == Some(true)
        && parsed.get("artifactRef").and_then(Value::as_str) == Some(p1.as_str())
        && let Some(preview) = parsed.get("preview").and_then(Value::as_str)
    {
        let total = cm
            .continuation_bytes
            .or_else(|| parsed.get("totalBytes").and_then(Value::as_u64))
            .map(|b| b as usize)
            .unwrap_or(preview.len());
        return ToolVisiblePayload {
            text: preview.to_owned(),
            total_bytes: total.max(preview.len()),
            artifact_ref: Some(p1.clone()),
            from_p1_envelope: true,
        };
    }
    let len = raw_content.len();
    ToolVisiblePayload {
        text: raw_content,
        total_bytes: len,
        artifact_ref: call_meta.and_then(|cm| cm.p1.clone()),
        from_p1_envelope: false,
    }
}

fn is_anti_echo_tool(name: &str) -> bool {
    name == "recall_context" || name == "read_artifact"
}

fn classify_leaf_unit_kind(u_msgs: &[&Value]) -> &'static str {
    let Some(first) = u_msgs.first() else {
        return "assistant";
    };
    match first["role"].as_str().unwrap_or_default() {
        "user" => "user",
        "event" => "event",
        "assistant" => {
            if first["toolCalls"]
                .as_array()
                .is_some_and(|a| !a.is_empty())
            {
                "tool_step"
            } else {
                "assistant"
            }
        }
        _ => "assistant",
    }
}

fn fold_head_only(text: &str, head_bytes: usize, total_bytes: usize) -> (String, usize) {
    if head_bytes == 0 {
        return (String::new(), 0);
    }
    let head_end = floor_char_boundary(text, head_bytes.min(text.len()));
    let omitted = total_bytes.saturating_sub(head_end);
    (
        format!("{}\n[... {omitted} bytes omitted ...]", &text[..head_end]),
        head_end,
    )
}

fn fold_head_tail(
    text: &str,
    head_bytes: usize,
    tail_bytes: usize,
    total_bytes: usize,
) -> (String, usize) {
    if head_bytes == 0 && tail_bytes == 0 {
        return (String::new(), 0);
    }
    let head_end = floor_char_boundary(text, head_bytes.min(text.len()));
    let head = &text[..head_end];
    if tail_bytes == 0 || head_end >= text.len() {
        let omitted = total_bytes.saturating_sub(head_end);
        return (format!("{head}\n[... {omitted} bytes omitted ...]"), head_end);
    }
    let tail_target = text.len().saturating_sub(tail_bytes).max(head_end);
    let tail_start = ceil_char_boundary(text, tail_target);
    let tail = &text[tail_start..];
    let omitted = total_bytes.saturating_sub(head_end + tail.len());
    (
        format!("{head}\n[... {omitted} bytes omitted ...]\n{tail}"),
        head_end,
    )
}

// ==================== Branch Leaf Unit Catalog ====================

#[derive(Clone, Debug)]
struct BranchLeafUnit {
    unit_id: String,
    start_msg_index: u64,
    end_msg_index: u64,
    summary_id: Option<String>, // Some("c_...") if compacted, None if keep/RawTail
}

struct BranchRecallCatalog {
    leaves: Vec<BranchLeafUnit>,
    /// Lookup for active `c_<N>` AND multi-gen nested `summaryRanges` `c_<N>` -> `(start, end)`.
    summary_ranges: HashMap<String, (u64, u64)>,
}

fn build_branch_recall_catalog(
    raw_msgs: &[Value],
    comp_view: Option<&Value>,
) -> BranchRecallCatalog {
    let mut leaves: Vec<BranchLeafUnit> = Vec::new();
    let mut summary_ranges: HashMap<String, (u64, u64)> = HashMap::new();

    if let Some(view) = comp_view {
        let covered_through = view["coveredThroughMsgIndex"].as_i64().unwrap_or(-1);
        let next_u = view["nextUnitOrdinal"].as_u64().unwrap_or(1);
        if let Some(entries) = view["entries"].as_array() {
            for entry in entries {
                match entry["kind"].as_str() {
                    Some("keep") => {
                        for ur in parse_unit_ranges_array(&entry["unitRanges"]) {
                            leaves.push(BranchLeafUnit {
                                unit_id: ur.unit_id,
                                start_msg_index: ur.start_msg_index,
                                end_msg_index: ur.end_msg_index,
                                summary_id: None,
                            });
                        }
                    }
                    Some("compact") => {
                        let sid = entry["summaryId"].as_str().unwrap_or_default().to_owned();
                        let s_idx = entry["startMsgIndex"].as_u64().unwrap_or(0);
                        let e_idx = entry["endMsgIndex"].as_u64().unwrap_or(s_idx);
                        if !sid.is_empty() {
                            summary_ranges.insert(sid.clone(), (s_idx, e_idx));
                        }
                        for sr in parse_unit_ranges_array(&entry["summaryRanges"]) {
                            summary_ranges
                                .entry(sr.unit_id)
                                .or_insert((sr.start_msg_index, sr.end_msg_index));
                        }
                        for ur in parse_unit_ranges_array(&entry["unitRanges"]) {
                            leaves.push(BranchLeafUnit {
                                unit_id: ur.unit_id,
                                start_msg_index: ur.start_msg_index,
                                end_msg_index: ur.end_msg_index,
                                summary_id: Some(sid.clone()),
                            });
                        }
                    }
                    _ => {}
                }
            }
        }
        let tail: Vec<Value> = raw_msgs
            .iter()
            .filter(|m| m["index"].as_i64().unwrap_or(-1) > covered_through)
            .cloned()
            .collect();
        if !tail.is_empty() {
            let (tail_units, _) = segment_raw_units(&tail, next_u);
            for tu in tail_units {
                leaves.push(BranchLeafUnit {
                    unit_id: tu.unit_id,
                    start_msg_index: tu.start_msg_index,
                    end_msg_index: tu.end_msg_index,
                    summary_id: None,
                });
            }
        }
    } else {
        let (all_raw, _) = segment_raw_units(raw_msgs, 1);
        for tu in all_raw {
            leaves.push(BranchLeafUnit {
                unit_id: tu.unit_id,
                start_msg_index: tu.start_msg_index,
                end_msg_index: tu.end_msg_index,
                summary_id: None,
            });
        }
    }

    leaves.sort_by(|a, b| {
        (a.start_msg_index, a.end_msg_index, a.unit_id.as_str()).cmp(&(
            b.start_msg_index,
            b.end_msg_index,
            b.unit_id.as_str(),
        ))
    });

    BranchRecallCatalog {
        leaves,
        summary_ranges,
    }
}

fn collect_call_meta_map(
    journal: &crate::storage::Journal,
    raw_msgs: &[Value],
) -> HashMap<String, CallMeta> {
    let mut out = HashMap::new();
    for m in raw_msgs {
        if let Some(cr) = m["callRef"].as_str().filter(|s| !s.is_empty())
            && !out.contains_key(cr)
            && let Some((_, meta)) = journal.resolve_call_meta_in_branch(cr, None)
        {
            out.insert(cr.to_owned(), meta.clone());
        }
        if let Some(tcs) = m["toolCalls"].as_array() {
            for tc in tcs {
                if let Some(cr) = tc["callRef"].as_str().filter(|s| !s.is_empty())
                    && !out.contains_key(cr)
                    && let Some((_, meta)) = journal.resolve_call_meta_in_branch(cr, None)
                {
                    out.insert(cr.to_owned(), meta.clone());
                }
            }
        }
    }
    out
}

// ==================== Mode 1: Search (BM25F + Watermark Cursor) ====================

struct IndexedDoc {
    leaf_pos: usize,
    unit_id: String,
    summary_id: String,
    kind: &'static str,
    start_msg_index: u64,
    end_msg_index: u64,
    tf_m: [HashMap<String, i64>; 4],
    len_m: [i64; 4],
    searchable_msgs: Vec<SearchableMsg>,
}

struct SearchableMsg {
    message_index: u64,
    role: String,
    name: Option<String>,
    call_id: Option<String>,
    /// Raw UTF-8 text in unified coordinate space for `hitOffset` & snippet generation.
    raw_text: String,
    /// Additional identifier metadata (name/callId/callRef/event) for matching check.
    meta_text: String,
}

fn find_first_hit_offset(
    raw_text: &str,
    query: &str,
    q_terms: &BTreeMap<String, i64>,
) -> Option<usize> {
    if raw_text.is_empty() {
        return None;
    }
    let hay = raw_text.to_ascii_lowercase();
    let q_low = query.to_ascii_lowercase();
    if !q_low.is_empty()
        && let Some(pos) = hay.find(&q_low)
    {
        return Some(pos);
    }
    // Prefer higher-weight (1000 before 350) and longer query terms, taking earliest byte match.
    let mut best_1000: Option<usize> = None;
    let mut best_350: Option<usize> = None;
    for (term, &w) in q_terms {
        if term.is_empty() {
            continue;
        }
        if let Some(pos) = hay.find(term.as_str()) {
            if w >= 1000 {
                best_1000 = Some(best_1000.map_or(pos, |cur| cur.min(pos)));
            } else {
                best_350 = Some(best_350.map_or(pos, |cur| cur.min(pos)));
            }
        }
    }
    best_1000.or(best_350)
}

fn extract_snippet_around(raw_text: &str, hit_offset: usize, max_bytes: usize) -> String {
    if raw_text.is_empty() || max_bytes == 0 {
        return String::new();
    }
    let clean = raw_text.replace(['\r', '\n', '\t'], " ");
    if clean.len() <= max_bytes {
        return clean;
    }
    let lead_context = max_bytes / 3;
    let start_raw = hit_offset.saturating_sub(lead_context);
    let start = ceil_char_boundary(&clean, start_raw);
    let prefix = if start > 0 { "..." } else { "" };
    let avail = max_bytes.saturating_sub(prefix.len());
    let mut end = floor_char_boundary(&clean, (start + avail).min(clean.len()));
    let suffix = if end < clean.len() {
        end = floor_char_boundary(&clean, (start + avail.saturating_sub(3)).min(clean.len()));
        "..."
    } else {
        ""
    };
    if end < start {
        return String::new();
    }
    format!("{prefix}{}{suffix}", &clean[start..end])
}

fn execute_search_mode(
    cid: &str,
    raw_msgs: &[Value],
    comp_view: Option<&Value>,
    call_metas: &HashMap<String, CallMeta>,
    query: &str,
    cursor: Option<&str>,
    page_limit: usize,
    effective_recall_budget: usize,
) -> Result<Value> {
    let catalog = build_branch_recall_catalog(raw_msgs, comp_view);
    let msg_by_idx: BTreeMap<u64, &Value> = raw_msgs
        .iter()
        .filter_map(|m| m["index"].as_u64().map(|idx| (idx, m)))
        .collect();

    let (watermark_opt, wm_tag_opt, start_rank) = match cursor {
        Some(c) => {
            // Phase 1: parse 5 parts, canonical base36, charsets, and 128-bit MAC -> invalid-cursor
            let (wm_tag, wm, rank) = decode_and_verify_cursor(cid, query, c)?;
            // Phase 2: lineage & active compacted coverage check -> stale-cursor
            let wm_covered_by_compact = comp_view.is_some()
                && catalog.leaves.iter().any(|l| {
                    l.summary_id.is_some() && l.start_msg_index <= wm && wm <= l.end_msg_index
                });
            let wm_lineage_ok = wm_covered_by_compact
                && msg_by_idx
                    .get(&wm)
                    .is_some_and(|m| compute_watermark_tag(m) == wm_tag);
            if !wm_lineage_ok {
                return Err(Error::new("invalid-arguments", 400).with_details(json!({
                    "field": "cursor",
                    "reason": "stale-cursor",
                })));
            }
            (Some(wm), Some(wm_tag), rank)
        }
        None => (None, None, 0usize),
    };

    let has_any_compacted_leaf =
        comp_view.is_some() && catalog.leaves.iter().any(|l| l.summary_id.is_some());
    if !has_any_compacted_leaf {
        return ensure_within_budget(
            json!({
                "mode": "search",
                "status": "no_compacted_history",
                "query": query,
                "totalMatched": 0,
                "hits": [],
                "hasMore": false,
            }),
            effective_recall_budget,
        );
    }

    // Build corpus strictly over compacted leaf units (filtered to `end_msg_index <= watermark` if cursor present).
    let mut docs: Vec<IndexedDoc> = Vec::new();
    let mut max_compacted_msg_index: Option<u64> = None;

    for (leaf_pos, leaf) in catalog.leaves.iter().enumerate() {
        let Some(ref summary_id) = leaf.summary_id else {
            continue;
        };
        if let Some(wm) = watermark_opt
            && leaf.end_msg_index > wm
        {
            continue;
        }
        if msg_by_idx.contains_key(&leaf.end_msg_index) {
            max_compacted_msg_index = Some(
                max_compacted_msg_index.map_or(leaf.end_msg_index, |m| m.max(leaf.end_msg_index)),
            );
        }

        let u_msgs: Vec<&Value> = (leaf.start_msg_index..=leaf.end_msg_index)
            .filter_map(|idx| msg_by_idx.get(&idx).copied())
            .collect();
        if u_msgs.is_empty() {
            continue;
        }
        let unit_kind = classify_leaf_unit_kind(&u_msgs);
        let has_assistant_in_unit = u_msgs.iter().any(|m| m["role"].as_str() == Some("assistant"));
        let mut echo_call_refs: HashSet<&str> = HashSet::new();
        let mut echo_call_ids: HashSet<&str> = HashSet::new();
        for &m in &u_msgs {
            if m["role"].as_str() == Some("assistant")
                && let Some(tcs) = m["toolCalls"].as_array()
            {
                for tc in tcs {
                    let tname = tc["name"].as_str().unwrap_or_default();
                    if is_anti_echo_tool(tname) {
                        if let Some(cr) = tc["callRef"].as_str().filter(|s| !s.is_empty()) {
                            echo_call_refs.insert(cr);
                        }
                        if let Some(cid) = tc["id"].as_str().filter(|s| !s.is_empty()) {
                            echo_call_ids.insert(cid);
                        }
                    }
                }
            }
        }

        let mut tf_m: [HashMap<String, i64>; 4] = Default::default();
        let mut len_m: [i64; 4] = [0; 4];
        let mut has_non_echo = false;
        let mut searchable_msgs: Vec<SearchableMsg> = Vec::new();

        let ingest_tokens = |f: usize,
                             text: &str,
                             tf_m: &mut [HashMap<String, i64>; 4],
                             len_m: &mut [i64; 4]|
         -> bool {
            let toks = tokenize_weighted(text);
            if toks.is_empty() {
                return false;
            }
            for (term, w) in toks {
                *tf_m[f].entry(term).or_insert(0) += w;
                len_m[f] = len_m[f].saturating_add(w);
            }
            true
        };
        let ingest_literal_id = |f: usize,
                                 raw_id: &str,
                                 tf_m: &mut [HashMap<String, i64>; 4],
                                 len_m: &mut [i64; 4]|
         -> bool {
            let trimmed = raw_id.trim();
            if trimmed.is_empty() {
                return false;
            }
            let low: String = trimmed.chars().map(|ch| ch.to_ascii_lowercase()).collect();
            *tf_m[f].entry(low).or_insert(0) += 1000;
            len_m[f] = len_m[f].saturating_add(1000);
            true
        };

        for &m in &u_msgs {
            let role = m["role"].as_str().unwrap_or_default();
            let msg_idx = m["index"].as_u64().unwrap_or(0);
            match role {
                "system" => {}
                "user" => {
                    let text = extract_msg_plain_text(m);
                    if ingest_tokens(0, &text, &mut tf_m, &mut len_m) {
                        has_non_echo = true;
                    }
                    if !text.is_empty() {
                        searchable_msgs.push(SearchableMsg {
                            message_index: msg_idx,
                            role: "user".to_owned(),
                            name: None,
                            call_id: None,
                            raw_text: text,
                            meta_text: String::new(),
                        });
                    }
                }
                "event" => {
                    let ev = m["event"].as_str().unwrap_or_default();
                    let text = extract_msg_plain_text(m);
                    if !ev.is_empty() && ingest_tokens(1, ev, &mut tf_m, &mut len_m) {
                        has_non_echo = true;
                    }
                    if ingest_tokens(2, &text, &mut tf_m, &mut len_m) {
                        has_non_echo = true;
                    }
                    if !ev.is_empty() || !text.is_empty() {
                        searchable_msgs.push(SearchableMsg {
                            message_index: msg_idx,
                            role: "event".to_owned(),
                            name: (!ev.is_empty()).then(|| ev.to_owned()),
                            call_id: None,
                            raw_text: text,
                            meta_text: ev.to_owned(),
                        });
                    }
                }
                "assistant" => {
                    let text = extract_msg_plain_text(m);
                    if ingest_tokens(2, &text, &mut tf_m, &mut len_m) {
                        has_non_echo = true;
                    }
                    if !text.is_empty() {
                        searchable_msgs.push(SearchableMsg {
                            message_index: msg_idx,
                            role: "assistant".to_owned(),
                            name: None,
                            call_id: None,
                            raw_text: text,
                            meta_text: String::new(),
                        });
                    }
                    if let Some(tcs) = m["toolCalls"].as_array() {
                        for tc in tcs {
                            let name = tc["name"].as_str().unwrap_or_default();
                            if is_anti_echo_tool(name) {
                                continue;
                            }
                            let tc_id = tc["id"].as_str().unwrap_or_default();
                            let tc_ref = tc["callRef"].as_str().unwrap_or_default();
                            let args_str = tc["arguments"].as_str().unwrap_or_default();
                            has_non_echo = true;
                            ingest_tokens(1, name, &mut tf_m, &mut len_m);
                            ingest_literal_id(1, tc_id, &mut tf_m, &mut len_m);
                            ingest_literal_id(1, tc_ref, &mut tf_m, &mut len_m);
                            ingest_tokens(3, args_str, &mut tf_m, &mut len_m);
                            searchable_msgs.push(SearchableMsg {
                                message_index: msg_idx,
                                role: "assistant".to_owned(),
                                name: (!name.is_empty()).then(|| name.to_owned()),
                                call_id: (!tc_id.is_empty()).then(|| tc_id.to_owned()),
                                raw_text: args_str.to_owned(),
                                meta_text: format!("{name} {tc_id} {tc_ref}"),
                            });
                        }
                    }
                }
                "tool" => {
                    let name = m["name"].as_str().unwrap_or_default();
                    let tc_id = m["callId"].as_str().unwrap_or_default();
                    let tc_ref = m["callRef"].as_str().unwrap_or_default();
                    if is_anti_echo_tool(name)
                        || (!tc_ref.is_empty() && echo_call_refs.contains(tc_ref))
                        || (!tc_id.is_empty() && echo_call_ids.contains(tc_id))
                    {
                        continue;
                    }
                    let cm = (!tc_ref.is_empty())
                        .then(|| call_metas.get(tc_ref))
                        .flatten();
                    let visible = extract_tool_visible_payload(m, cm);
                    // Only ingest name/callId/callRef on orphan tool messages (avoid double-counting when paired with assistant).
                    if !has_assistant_in_unit {
                        if ingest_tokens(1, name, &mut tf_m, &mut len_m) {
                            has_non_echo = true;
                        }
                        if ingest_literal_id(1, tc_id, &mut tf_m, &mut len_m) {
                            has_non_echo = true;
                        }
                        if ingest_literal_id(1, tc_ref, &mut tf_m, &mut len_m) {
                            has_non_echo = true;
                        }
                    }
                    if ingest_tokens(3, &visible.text, &mut tf_m, &mut len_m) {
                        has_non_echo = true;
                    }
                    let meta_text = format!("{name} {tc_id} {tc_ref}");
                    searchable_msgs.push(SearchableMsg {
                        message_index: msg_idx,
                        role: "tool".to_owned(),
                        name: (!name.is_empty()).then(|| name.to_owned()),
                        call_id: (!tc_id.is_empty()).then(|| tc_id.to_owned()),
                        raw_text: visible.text,
                        meta_text,
                    });
                }
                _ => {}
            }
        }

        // Message/toolCall-level anti-echo: skip unit ONLY when all non-echo fields are empty.
        if !has_non_echo {
            continue;
        }
        ingest_literal_id(1, &leaf.unit_id, &mut tf_m, &mut len_m);

        docs.push(IndexedDoc {
            leaf_pos,
            unit_id: leaf.unit_id.clone(),
            summary_id: summary_id.clone(),
            kind: unit_kind,
            start_msg_index: leaf.start_msg_index,
            end_msg_index: leaf.end_msg_index,
            tf_m,
            len_m,
            searchable_msgs,
        });
    }

    let effective_watermark = watermark_opt.unwrap_or_else(|| max_compacted_msg_index.unwrap_or(0));
    let effective_wm_tag = wm_tag_opt.unwrap_or_else(|| {
        msg_by_idx
            .get(&effective_watermark)
            .map(|m| compute_watermark_tag(m))
            .unwrap_or_else(|| compute_watermark_tag(&Value::Null))
    });
    let n_docs = docs.len();
    if n_docs == 0 {
        if start_rank > 0 {
            return Err(Error::new("invalid-arguments", 400).with_details(json!({
                "field": "cursor",
                "reason": "invalid-cursor",
            })));
        }
        return ensure_within_budget(
            json!({
                "mode": "search",
                "status": "no_matches",
                "query": query,
                "totalMatched": 0,
                "hits": [],
                "hasMore": false,
            }),
            effective_recall_budget,
        );
    }

    let is_wildcard = query == "*";
    let mut q_terms: BTreeMap<String, i64> = BTreeMap::new();
    if !is_wildcard {
        for (t, w) in tokenize_weighted(query) {
            q_terms
                .entry(t)
                .and_modify(|cur| *cur = (*cur).max(w))
                .or_insert(w);
        }
    }

    // Corpus statistics (pure 64-bit integer)
    let mut avg_len_m = [1i64; 4];
    let mut df_map: HashMap<String, i64> = HashMap::new();
    if !is_wildcard {
        let mut sum_len = [0i128; 4];
        for doc in &docs {
            for f in 0..4 {
                sum_len[f] += doc.len_m[f] as i128;
            }
            for term in q_terms.keys() {
                if (0..4).any(|f| doc.tf_m[f].contains_key(term)) {
                    *df_map.entry(term.clone()).or_insert(0) += 1;
                }
            }
        }
        for f in 0..4 {
            avg_len_m[f] = ((sum_len[f] / (n_docs as i128)) as i64).max(1);
        }
    }

    // Score each document
    struct RankedHit {
        doc_idx: usize,
        score: i64,
        matched_fields: Vec<&'static str>,
    }

    let mut ranked: Vec<RankedHit> = Vec::new();
    let denom_pos = (n_docs.saturating_sub(1)).max(1) as i64;
    for (pos, doc) in docs.iter().enumerate() {
        let recency_m = 1000 + (150 * (pos as i64)) / denom_pos;
        if is_wildcard {
            let matched_fields: Vec<&'static str> = (0..4)
                .filter(|&f| doc.len_m[f] > 0)
                .map(|f| FIELD_NAMES[f])
                .collect();
            ranked.push(RankedHit {
                doc_idx: pos,
                score: 0,
                matched_fields,
            });
            continue;
        }
        let mut field_hit = [false; 4];
        let mut base_score: i64 = 0;
        for (term, &qw) in &q_terms {
            let df = df_map.get(term).copied().unwrap_or(0);
            if df <= 0 {
                continue;
            }
            let mut pseudo_tf_m: i64 = 0;
            for f in 0..4 {
                if let Some(&tf) = doc.tf_m[f].get(term)
                    && tf > 0
                {
                    field_hit[f] = true;
                    let norm_m = (((1000 - B_M) as i128)
                        + ((B_M as i128) * (doc.len_m[f] as i128)) / (avg_len_m[f] as i128))
                        .max(1);
                    let contrib =
                        ((FIELD_WEIGHTS[f] as i128) * (tf as i128) * 100 / norm_m) as i64;
                    pseudo_tf_m = pseudo_tf_m.saturating_add(contrib);
                }
            }
            if pseudo_tf_m > 0 {
                let idf = bm25_idf_1e4(n_docs as i64, df);
                // Truncate `tf_sat` FIRST, then compute `term_score` for bit-exact cross-language parity.
                let tf_sat = ((pseudo_tf_m as i128) * ((K1_M + 1000) as i128))
                    / ((pseudo_tf_m + K1_M) as i128);
                let term_score = (((idf as i128) * tf_sat * (qw as i128)) / 1_000_000) as i64;
                base_score = base_score.saturating_add(term_score.max(1));
            }
        }
        if base_score > 0 {
            let final_score = ((((base_score as i128) * (recency_m as i128)) / 1000) as i64).max(1);
            let mut matched_fields = Vec::new();
            for f in 0..4 {
                if field_hit[f] {
                    matched_fields.push(FIELD_NAMES[f]);
                }
            }
            ranked.push(RankedHit {
                doc_idx: pos,
                score: final_score,
                matched_fields,
            });
        }
    }

    // Deterministic tie-break: `(score DESC, endMsgIndex DESC, unitId ASC)`
    ranked.sort_by(|a, b| {
        let da = &docs[a.doc_idx];
        let db = &docs[b.doc_idx];
        b.score
            .cmp(&a.score)
            .then_with(|| db.end_msg_index.cmp(&da.end_msg_index))
            .then_with(|| da.unit_id.cmp(&db.unit_id))
    });

    let total_matched = ranked.len();
    if start_rank > total_matched {
        return Err(Error::new("invalid-arguments", 400).with_details(json!({
            "field": "cursor",
            "reason": "invalid-cursor",
        })));
    }

    let build_hit_json = |rh: &RankedHit, snippet_cap: usize, max_matched_msgs: usize| -> Value {
        let doc = &docs[rh.doc_idx];
        let mut matched_messages: Vec<Value> = Vec::new();
        let mut snippet_src: Option<(&str, usize)> = None;

        for sm in &doc.searchable_msgs {
            if is_wildcard {
                if matched_messages.len() < max_matched_msgs {
                    let mut mm = json!({
                        "messageIndex": sm.message_index,
                        "role": sm.role,
                        "hitOffset": 0,
                    });
                    if let Some(ref n) = sm.name {
                        mm["name"] = json!(n);
                    }
                    if let Some(ref cid_v) = sm.call_id {
                        mm["callId"] = json!(cid_v);
                    }
                    matched_messages.push(mm);
                }
                if snippet_src.is_none() && !sm.raw_text.is_empty() {
                    snippet_src = Some((&sm.raw_text, 0));
                }
                continue;
            }
            let text_hit = find_first_hit_offset(&sm.raw_text, query, &q_terms);
            let meta_hit = if text_hit.is_none() {
                find_first_hit_offset(&sm.meta_text, query, &q_terms)
            } else {
                None
            };
            if text_hit.is_some() || meta_hit.is_some() {
                let off = text_hit.unwrap_or(0);
                if snippet_src.is_none() && !sm.raw_text.is_empty() {
                    snippet_src = Some((&sm.raw_text, off));
                }
                if matched_messages.len() < max_matched_msgs {
                    let mut mm = json!({
                        "messageIndex": sm.message_index,
                        "role": sm.role,
                        "hitOffset": off,
                    });
                    if let Some(ref n) = sm.name {
                        mm["name"] = json!(n);
                    }
                    if let Some(ref cid_v) = sm.call_id {
                        mm["callId"] = json!(cid_v);
                    }
                    matched_messages.push(mm);
                }
            }
        }

        if max_matched_msgs > 0
            && matched_messages.is_empty()
            && let Some(first_sm) = doc.searchable_msgs.first()
        {
            let mut mm = json!({
                "messageIndex": first_sm.message_index,
                "role": first_sm.role,
                "hitOffset": 0,
            });
            if let Some(ref n) = first_sm.name {
                mm["name"] = json!(n);
            }
            if let Some(ref cid_v) = first_sm.call_id {
                mm["callId"] = json!(cid_v);
            }
            matched_messages.push(mm);
            if snippet_src.is_none() && !first_sm.raw_text.is_empty() {
                snippet_src = Some((&first_sm.raw_text, 0));
            }
        }

        let snippet = match snippet_src {
            Some((src, off)) => extract_snippet_around(src, off, snippet_cap),
            None => String::new(),
        };

        let mut neighbors = Map::new();
        if doc.leaf_pos > 0 {
            neighbors.insert(
                "prev".into(),
                json!(catalog.leaves[doc.leaf_pos - 1].unit_id),
            );
        }
        if doc.leaf_pos + 1 < catalog.leaves.len() {
            neighbors.insert(
                "next".into(),
                json!(catalog.leaves[doc.leaf_pos + 1].unit_id),
            );
        }

        json!({
            "unitId": doc.unit_id,
            "summaryId": doc.summary_id,
            "kind": doc.kind,
            "startMsgIndex": doc.start_msg_index,
            "endMsgIndex": doc.end_msg_index,
            "score": rh.score,
            "matchedFields": rh.matched_fields,
            "snippet": snippet,
            "matchedMessages": matched_messages,
            "neighbors": Value::Object(neighbors),
        })
    };

    let build_resp = |hits: &[Value], next_rank: usize| -> Value {
        let has_more = next_rank < total_matched;
        let status = if hits.is_empty() { "no_matches" } else { "ok" };
        let mut resp = json!({
            "mode": "search",
            "status": status,
            "query": query,
            "totalMatched": total_matched,
            "hits": hits,
            "hasMore": has_more,
        });
        if has_more {
            resp["nextCursor"] = json!(encode_recall_cursor(
                cid,
                &effective_wm_tag,
                query,
                effective_watermark,
                next_rank
            ));
        }
        resp
    };

    let slice_end = (start_rank + page_limit).min(total_matched);
    let mut hits: Vec<Value> = Vec::new();
    for (offset_in_page, rh) in ranked[start_rank..slice_end].iter().enumerate() {
        let candidate_hit = build_hit_json(rh, SNIPPET_MAX_BYTES, 8);
        let mut trial_hits = hits.clone();
        trial_hits.push(candidate_hit);
        let cand_resp = build_resp(&trial_hits, start_rank + trial_hits.len());
        if serialized_inner_json_bytes(&cand_resp.to_string()) <= effective_recall_budget {
            hits = trial_hits;
            continue;
        }
        if offset_in_page == 0 {
            // Shrink snippet & matchedMessages so the first hit fits strictly within budget.
            let mut fitted = None;
            for (snip_cap, mm_cap) in [(96, 2), (32, 1), (0, 1), (0, 0)] {
                let small_hit = build_hit_json(rh, snip_cap, mm_cap);
                let small_resp = build_resp(std::slice::from_ref(&small_hit), start_rank + 1);
                if serialized_inner_json_bytes(&small_resp.to_string()) <= effective_recall_budget {
                    fitted = Some(small_hit);
                    break;
                }
            }
            if let Some(fh) = fitted {
                hits.push(fh);
            } else {
                // Never emit a stalled cursor (`hits: [], hasMore: true, next_rank == start_rank`)!
                return Err(budget_too_small_error());
            }
        }
        break;
    }

    let final_resp = build_resp(&hits, start_rank + hits.len());
    ensure_within_budget(final_resp, effective_recall_budget)
}

// ==================== Mode 2: Range (Observation Masking + 4-Rung Ladder) ====================

#[derive(Clone, Copy)]
enum RangeFoldRung {
    DetailCompact,
    DetailFull,
    Rung1Bytes512,
    Rung2Bytes128,
    Rung3Skeleton,
}

fn fold_string_for_rung(
    text: &str,
    total_bytes: usize,
    is_tool_like: bool,
    from_p1_envelope: bool,
    rung: RangeFoldRung,
) -> (String, bool, Option<usize>) {
    match rung {
        RangeFoldRung::DetailFull => {
            if from_p1_envelope && text.len() < total_bytes {
                (text.to_owned(), true, Some(text.len()))
            } else {
                (text.to_owned(), false, None)
            }
        }
        RangeFoldRung::DetailCompact => {
            let (thresh, head_b, tail_b) = if is_tool_like {
                (
                    COMPACT_TOOL_INLINE_BYTES,
                    COMPACT_TOOL_HEAD_BYTES,
                    COMPACT_TOOL_TAIL_BYTES,
                )
            } else {
                (
                    COMPACT_MSG_INLINE_BYTES,
                    COMPACT_MSG_HEAD_BYTES,
                    COMPACT_MSG_TAIL_BYTES,
                )
            };
            if text.len() > thresh {
                let (folded, resume) = if from_p1_envelope {
                    fold_head_only(text, head_b, total_bytes)
                } else {
                    fold_head_tail(text, head_b, tail_b, total_bytes)
                };
                (folded, true, Some(resume))
            } else if from_p1_envelope && text.len() < total_bytes {
                (text.to_owned(), true, Some(text.len()))
            } else {
                (text.to_owned(), false, None)
            }
        }
        RangeFoldRung::Rung1Bytes512 => {
            if text.len() > RUNG1_INLINE_BYTES {
                let (folded, resume) = if from_p1_envelope {
                    fold_head_only(text, RUNG1_HEAD_BYTES, total_bytes)
                } else {
                    fold_head_tail(text, RUNG1_HEAD_BYTES, RUNG1_TAIL_BYTES, total_bytes)
                };
                (folded, true, Some(resume))
            } else if from_p1_envelope && text.len() < total_bytes {
                (text.to_owned(), true, Some(text.len()))
            } else {
                (text.to_owned(), false, None)
            }
        }
        RangeFoldRung::Rung2Bytes128 => {
            if text.len() > RUNG2_INLINE_BYTES {
                let (folded, resume) = if from_p1_envelope {
                    fold_head_only(text, RUNG2_HEAD_BYTES, total_bytes)
                } else {
                    fold_head_tail(text, RUNG2_HEAD_BYTES, RUNG2_TAIL_BYTES, total_bytes)
                };
                (folded, true, Some(resume))
            } else if from_p1_envelope && text.len() < total_bytes {
                (text.to_owned(), true, Some(text.len()))
            } else {
                (text.to_owned(), false, None)
            }
        }
        RangeFoldRung::Rung3Skeleton => {
            if total_bytes > 0 {
                (String::new(), true, Some(0))
            } else {
                (String::new(), false, None)
            }
        }
    }
}

fn render_range_message(
    m: &Value,
    call_metas: &HashMap<String, CallMeta>,
    rung: RangeFoldRung,
) -> Value {
    let role = m["role"].as_str().unwrap_or_default();
    let mut item = json!({
        "index": m["index"],
        "role": role,
    });
    if role == "event"
        && let Some(ev) = m.get("event").and_then(Value::as_str)
        && !ev.is_empty()
    {
        item["event"] = json!(ev);
    }

    if role == "tool" {
        if let Some(name) = m.get("name").and_then(Value::as_str)
            && !name.is_empty()
        {
            item["name"] = json!(name);
        }
        if let Some(cid) = m.get("callId").and_then(Value::as_str)
            && !cid.is_empty()
        {
            item["callId"] = json!(cid);
        }
        let cref = m.get("callRef").and_then(Value::as_str).filter(|s| !s.is_empty());
        if let Some(cr) = cref {
            item["callRef"] = json!(cr);
        }
        if let Some(ie) = m.get("isError").and_then(Value::as_bool) {
            item["isError"] = json!(ie);
        }
        let cm = cref.and_then(|cr| call_metas.get(cr));
        let vis = extract_tool_visible_payload(m, cm);
        if let Some(ref aref) = vis.artifact_ref {
            item["artifactRef"] = json!(aref);
        }
        let (content, truncated, resume_offset) =
            fold_string_for_rung(&vis.text, vis.total_bytes, true, vis.from_p1_envelope, rung);
        item["content"] = json!(content);
        if truncated {
            item["truncated"] = json!(true);
            item["totalBytes"] = json!(vis.total_bytes);
            if let Some(ro) = resume_offset {
                item["resumeOffset"] = json!(ro);
            }
        }
        return item;
    }

    // user / assistant / event
    let raw_text = extract_msg_plain_text(m);
    let total_bytes = raw_text.len();
    let (content, truncated, resume_offset) =
        fold_string_for_rung(&raw_text, total_bytes, false, false, rung);
    item["content"] = json!(content);
    if truncated {
        item["truncated"] = json!(true);
        item["totalBytes"] = json!(total_bytes);
        if let Some(ro) = resume_offset {
            item["resumeOffset"] = json!(ro);
        }
    }

    if role == "assistant"
        && let Some(tcs) = m.get("toolCalls").and_then(Value::as_array)
        && !tcs.is_empty()
    {
        let mut mapped_tcs = Vec::with_capacity(tcs.len());
        for tc in tcs {
            let mut tc_obj = json!({
                "id": tc["id"],
                "name": tc["name"],
            });
            let cref = tc
                .get("callRef")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty());
            if let Some(cr) = cref {
                tc_obj["callRef"] = json!(cr);
            }
            let cm = cref.and_then(|cr| call_metas.get(cr));
            let msg_args = tc.get("arguments").and_then(Value::as_str).unwrap_or("");
            let args_oversized = cm.is_some_and(|c| c.arguments_oversized);
            let args_artifact_ref = cm.and_then(|c| c.args_artifact_ref.as_deref());
            let true_args_bytes = cm
                .and_then(|c| c.arguments_bytes)
                .map(|b| b as usize)
                .unwrap_or(msg_args.len());
            if let Some(aref) = args_artifact_ref {
                tc_obj["argumentsArtifactRef"] = json!(aref);
            }
            if args_oversized {
                tc_obj["arguments"] = json!(if matches!(rung, RangeFoldRung::Rung3Skeleton) {
                    ""
                } else {
                    msg_args
                });
                tc_obj["argumentsOversized"] = json!(true);
                tc_obj["truncated"] = json!(true);
                tc_obj["argumentsBytes"] = json!(true_args_bytes);
            } else {
                let summarized_total_bytes = serde_json::from_str::<Value>(msg_args)
                    .ok()
                    .and_then(|v| {
                        (v.get("_argumentsTruncated").and_then(Value::as_bool) == Some(true))
                            .then(|| {
                                v.get("_totalBytes")
                                    .and_then(Value::as_u64)
                                    .map(|b| b as usize)
                            })
                            .flatten()
                    });
                if let Some(raw_total) = summarized_total_bytes {
                    let (folded_args, _, _) =
                        fold_string_for_rung(msg_args, raw_total, true, false, rung);
                    tc_obj["arguments"] = json!(folded_args);
                    tc_obj["truncated"] = json!(true);
                    tc_obj["argumentsBytes"] = json!(raw_total);
                    tc_obj["resumeOffset"] = json!(0);
                } else {
                    let exact_len = msg_args.len();
                    let (folded_args, tc_trunc, tc_resume) =
                        fold_string_for_rung(msg_args, exact_len, true, false, rung);
                    tc_obj["arguments"] = json!(folded_args);
                    tc_obj["argumentsBytes"] = json!(exact_len);
                    if tc_trunc {
                        tc_obj["truncated"] = json!(true);
                        if let Some(ro) = tc_resume {
                            tc_obj["resumeOffset"] = json!(ro);
                        }
                    }
                }
            }
            mapped_tcs.push(tc_obj);
        }
        item["toolCalls"] = Value::Array(mapped_tcs);
    }

    item
}

fn render_range_unit(
    leaf: &BranchLeafUnit,
    msg_by_idx: &BTreeMap<u64, &Value>,
    call_metas: &HashMap<String, CallMeta>,
    rung: RangeFoldRung,
) -> Value {
    let u_msgs: Vec<&Value> = (leaf.start_msg_index..=leaf.end_msg_index)
        .filter_map(|idx| msg_by_idx.get(&idx).copied())
        .collect();
    let kind = classify_leaf_unit_kind(&u_msgs);
    let Some(ref summary_id) = leaf.summary_id else {
        // Interleaved `keep` or `RawTail` live unit: lightweight stub, zero duplicate flooding!
        return json!({
            "unitId": leaf.unit_id,
            "kind": kind,
            "status": "in_active_context",
            "startMsgIndex": leaf.start_msg_index,
            "endMsgIndex": leaf.end_msg_index,
        });
    };
    let rendered_msgs: Vec<Value> = u_msgs
        .iter()
        .map(|m| render_range_message(m, call_metas, rung))
        .collect();
    json!({
        "unitId": leaf.unit_id,
        "kind": kind,
        "status": "compacted",
        "summaryId": summary_id,
        "startMsgIndex": leaf.start_msg_index,
        "endMsgIndex": leaf.end_msg_index,
        "messages": rendered_msgs,
    })
}

fn execute_range_mode(
    raw_msgs: &[Value],
    comp_view: Option<&Value>,
    call_metas: &HashMap<String, CallMeta>,
    start_uid: &str,
    end_uid: &str,
    detail: RecallDetail,
    max_units: usize,
    effective_recall_budget: usize,
) -> Result<Value> {
    let catalog = build_branch_recall_catalog(raw_msgs, comp_view);
    let msg_by_idx: BTreeMap<u64, &Value> = raw_msgs
        .iter()
        .filter_map(|m| m["index"].as_u64().map(|idx| (idx, m)))
        .collect();

    let resolve_coord = |id: &str| -> Option<(u64, u64)> {
        if let Some(&r) = catalog.summary_ranges.get(id) {
            return Some(r);
        }
        catalog
            .leaves
            .iter()
            .find(|l| l.unit_id == id)
            .map(|l| (l.start_msg_index, l.end_msg_index))
    };

    let (Some(sr), Some(er)) = (resolve_coord(start_uid), resolve_coord(end_uid)) else {
        return Err(Error::new("recall-not-found", 404).with_details(json!({
            "startUnitId": start_uid,
            "endUnitId": end_uid,
        })));
    };
    if er.1 < sr.0 {
        return Err(Error::new("invalid-arguments", 400).with_details(json!({
            "reason": "inverted-unit-range",
            "startUnitId": start_uid,
            "endUnitId": end_uid,
        })));
    }

    let selected: Vec<&BranchLeafUnit> = catalog
        .leaves
        .iter()
        .filter(|l| l.start_msg_index >= sr.0 && l.end_msg_index <= er.1)
        .collect();
    if selected.is_empty() {
        return Err(Error::new("recall-not-found", 404).with_details(json!({
            "startUnitId": start_uid,
            "endUnitId": end_uid,
        })));
    }

    let total_selected = selected.len();
    let build_resp = |units_json: &[Value], packed_count: usize| -> Value {
        let remaining = total_selected.saturating_sub(packed_count);
        let has_more = remaining > 0;
        let mut resp = json!({
            "mode": "range",
            "detail": detail.as_str(),
            "units": units_json,
            "hasMore": has_more,
            "remainingUnits": remaining,
        });
        if has_more {
            resp["nextStartUnitId"] = json!(selected[packed_count].unit_id);
        }
        resp
    };

    let base_rung = match detail {
        RecallDetail::Compact => RangeFoldRung::DetailCompact,
        RecallDetail::Full => RangeFoldRung::DetailFull,
    };

    // Pack Unit 0 using the 4-rung escalation ladder (guaranteed >= 1 unit progress & <= budget).
    let unit0_leaf = selected[0];
    let mut packed_units: Vec<Value> = Vec::new();
    let mut unit0_fit_at_base = false;
    for (idx, rung) in [
        base_rung,
        RangeFoldRung::Rung1Bytes512,
        RangeFoldRung::Rung2Bytes128,
        RangeFoldRung::Rung3Skeleton,
    ]
    .into_iter()
    .enumerate()
    {
        let u0 = render_range_unit(unit0_leaf, &msg_by_idx, call_metas, rung);
        let cand = build_resp(std::slice::from_ref(&u0), 1);
        if serialized_inner_json_bytes(&cand.to_string()) <= effective_recall_budget {
            packed_units.push(u0);
            unit0_fit_at_base = idx == 0;
            break;
        }
    }

    if packed_units.is_empty() {
        // Rung 4: Ultra-wide single-step window safety valve (`unitPartial: true, omittedMessageRange`).
        let u0_skel = render_range_unit(
            unit0_leaf,
            &msg_by_idx,
            call_metas,
            RangeFoldRung::Rung3Skeleton,
        );
        let all_msgs = u0_skel["messages"].as_array().cloned().unwrap_or_default();
        let last_msg_idx = all_msgs
            .last()
            .and_then(|m| m["index"].as_u64())
            .unwrap_or(unit0_leaf.end_msg_index);

        let make_partial_unit = |msgs_slice: Vec<Value>, omit_start: u64, omit_end: u64| -> Value {
            let mut u = u0_skel.clone();
            u["messages"] = Value::Array(msgs_slice);
            u["unitPartial"] = json!(true);
            u["omittedMessageRange"] = json!({
                "startMsgIndex": omit_start,
                "endMsgIndex": omit_end,
            });
            u
        };

        // First try keeping a prefix of skeleton messages (`>= 1`).
        let mut chosen_u0: Option<Value> = None;
        if all_msgs.len() > 1 {
            let mut lo = 1usize;
            let mut hi = all_msgs.len() - 1;
            while lo <= hi {
                let mid = lo + (hi - lo) / 2;
                let omit_start = all_msgs[mid]["index"]
                    .as_u64()
                    .unwrap_or(unit0_leaf.start_msg_index);
                let u_cand = make_partial_unit(all_msgs[..mid].to_vec(), omit_start, last_msg_idx);
                let r_cand = build_resp(std::slice::from_ref(&u_cand), 1);
                if serialized_inner_json_bytes(&r_cand.to_string()) <= effective_recall_budget {
                    chosen_u0 = Some(u_cand);
                    lo = mid + 1;
                } else {
                    if mid == 1 {
                        break;
                    }
                    hi = mid - 1;
                }
            }
        }

        // If even `all_msgs[0]` alone exceeds budget (e.g. 60+ parallel toolCalls on one assistant msg),
        // binary-search the largest prefix of `toolCalls` that fits inside `effective_recall_budget`.
        if chosen_u0.is_none() {
            if let Some(first_msg) = all_msgs.first() {
                let omit_start = all_msgs
                    .get(1)
                    .and_then(|m| m["index"].as_u64())
                    .unwrap_or(unit0_leaf.start_msg_index);
                let tcs = first_msg["toolCalls"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default();
                let mut lo = 0usize;
                let mut hi = tcs.len();
                let mut best_k = 0usize;
                while lo <= hi {
                    let mid = lo + (hi - lo) / 2;
                    let mut m0 = first_msg.clone();
                    m0["toolCalls"] = Value::Array(tcs[..mid].to_vec());
                    if mid < tcs.len() {
                        m0["omittedToolCallsCount"] = json!(tcs.len() - mid);
                    }
                    let u_cand = make_partial_unit(vec![m0], omit_start, last_msg_idx);
                    let r_cand = build_resp(std::slice::from_ref(&u_cand), 1);
                    if serialized_inner_json_bytes(&r_cand.to_string()) <= effective_recall_budget {
                        best_k = mid;
                        chosen_u0 = Some(u_cand);
                        lo = mid + 1;
                    } else if mid == 0 {
                        break;
                    } else {
                        hi = mid - 1;
                    }
                }
                if chosen_u0.is_none() {
                    let mut m0 = first_msg.clone();
                    m0["toolCalls"] = Value::Array(Vec::new());
                    if !tcs.is_empty() {
                        m0["omittedToolCallsCount"] = json!(tcs.len() - best_k);
                    }
                    chosen_u0 = Some(make_partial_unit(vec![m0], omit_start, last_msg_idx));
                }
            } else {
                chosen_u0 = Some(make_partial_unit(
                    Vec::new(),
                    unit0_leaf.start_msg_index,
                    unit0_leaf.end_msg_index,
                ));
            }
        }
        packed_units.push(chosen_u0.unwrap());
    }

    // Only attempt to pack additional units when Unit 0 fit cleanly without escalating rungs.
    if unit0_fit_at_base {
        let cap_units = max_units.min(total_selected);
        for leaf in selected.iter().take(cap_units).skip(1) {
            let rendered = render_range_unit(leaf, &msg_by_idx, call_metas, base_rung);
            let mut trial = packed_units.clone();
            trial.push(rendered);
            let cand = build_resp(&trial, trial.len());
            if serialized_inner_json_bytes(&cand.to_string()) <= effective_recall_budget {
                packed_units = trial;
            } else {
                break;
            }
        }
    }

    let final_resp = build_resp(&packed_units, packed_units.len());
    ensure_within_budget(final_resp, effective_recall_budget)
}

// ==================== Mode 3: MessageSlice (Lossless UTF-8 Byte Paging) ====================

enum SliceTarget {
    InlineBytes {
        bytes: Vec<u8>,
        role: String,
        event: Option<String>,
        name: Option<String>,
        call_id: Option<String>,
        call_ref: Option<String>,
        is_error: Option<bool>,
        artifact_ref: Option<String>,
    },
    ContinuationCas {
        digest: String,
        p1: Option<String>,
        role: String,
        name: Option<String>,
        call_id: Option<String>,
        call_ref: Option<String>,
        is_error: Option<bool>,
    },
    ArgumentsCas {
        artifact_ref: String,
        name: Option<String>,
        call_id: String,
        call_ref: Option<String>,
    },
    ArgumentsOversized {
        total_bytes: usize,
        name: Option<String>,
        call_id: String,
        call_ref: Option<String>,
    },
}

#[allow(clippy::too_many_arguments)]
fn encode_message_slice_page(
    data: &[u8],
    message_index: u64,
    role: &str,
    event: Option<&str>,
    name: Option<&str>,
    call_id: Option<&str>,
    call_ref: Option<&str>,
    is_error: Option<bool>,
    artifact_ref: Option<&str>,
    offset: usize,
    requested_limit: usize,
    max_json_bytes: usize,
) -> Result<Value> {
    let total = data.len();
    let start = align_start_forward(data, offset);

    let build_page = |slice: &[u8], next_offset: usize| -> Value {
        let mut obj = json!({
            "mode": "message_slice",
            "messageIndex": message_index,
            "role": role,
            "offset": start,
            "nextOffset": next_offset,
            "totalBytes": total,
            "text": String::from_utf8_lossy(slice),
            "done": next_offset >= total,
        });
        if let Some(ev) = event {
            obj["event"] = json!(ev);
        }
        if let Some(n) = name {
            obj["name"] = json!(n);
        }
        if let Some(cid) = call_id {
            obj["callId"] = json!(cid);
        }
        if let Some(cr) = call_ref {
            obj["callRef"] = json!(cr);
        }
        if is_error == Some(true) {
            obj["isError"] = json!(true);
        }
        if let Some(ar) = artifact_ref {
            obj["artifactRef"] = json!(ar);
        }
        obj
    };

    if start >= total {
        return ensure_within_budget(build_page(&[], total), max_json_bytes);
    }

    let raw_end = start.saturating_add(requested_limit).min(total);
    let mut max_end = align_end_backward(data, raw_end);
    if max_end <= start {
        // Non-EOF `limit = 1..3` narrower than multibyte char at `start`: advance >= 1 codepoint.
        max_end = next_char_boundary(data, start);
    }

    let full_page = build_page(&data[start..max_end], max_end);
    if serialized_inner_json_bytes(&full_page.to_string()) <= max_json_bytes {
        return Ok(full_page);
    }

    // Verify at least 1 full UTF-8 codepoint fits inside `max_json_bytes` before binary searching.
    let first_end = next_char_boundary(data, start);
    let first_page = build_page(&data[start..first_end], first_end);
    if serialized_inner_json_bytes(&first_page.to_string()) > max_json_bytes {
        return Err(budget_too_small_error());
    }

    let mut boundaries: Vec<usize> = Vec::new();
    let mut cur = start;
    while cur < max_end {
        cur = next_char_boundary(data, cur);
        if cur < max_end {
            boundaries.push(cur);
        }
    }
    if boundaries.is_empty() {
        return Ok(first_page);
    }

    let mut lo = 0usize;
    let mut hi = boundaries.len();
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let end = boundaries[mid];
        let cand = build_page(&data[start..end], end);
        if serialized_inner_json_bytes(&cand.to_string()) <= max_json_bytes {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }

    if lo == 0 {
        return Ok(first_page);
    }
    let chosen_end = boundaries[lo - 1];
    ensure_within_budget(build_page(&data[start..chosen_end], chosen_end), max_json_bytes)
}

fn execute_message_slice_mode(
    session: &Arc<SessionCore>,
    conversation_id: &str,
    message_index: u64,
    call_id: Option<&str>,
    offset: usize,
    limit: Option<usize>,
    effective_recall_budget: usize,
) -> Result<Value> {
    let target = session.with_state(|st| -> Result<SliceTarget> {
        let slot_seq = st
            .journal
            .secondary()
            .active_msgs_by_conv
            .get(conversation_id)
            .and_then(|m| m.get(&message_index))
            .map(|slot| slot.seq)
            .ok_or_else(|| {
                Error::new("recall-not-found", 404).with_details(json!({
                    "messageIndex": message_index,
                }))
            })?;
        let Some(msg) = st
            .journal
            .read_message_at_seq(conversation_id, message_index, slot_seq)?
        else {
            return Err(Error::new("recall-not-found", 404).with_details(json!({
                "messageIndex": message_index,
            })));
        };
        let role = msg["role"].as_str().unwrap_or_default().to_owned();
        if role == "system" {
            return Err(Error::new("recall-not-found", 404).with_details(json!({
                "messageIndex": message_index,
            })));
        }

        if let Some(target_call_id) = call_id {
            if role != "assistant" {
                return Err(Error::new("recall-not-found", 404).with_details(json!({
                    "messageIndex": message_index,
                    "callId": target_call_id,
                })));
            }
            let tc = msg
                .get("toolCalls")
                .and_then(Value::as_array)
                .and_then(|arr| {
                    arr.iter()
                        .find(|tc| tc["id"].as_str() == Some(target_call_id))
                        .or_else(|| {
                            arr.iter()
                                .find(|tc| tc["callRef"].as_str() == Some(target_call_id))
                        })
                })
                .ok_or_else(|| {
                    Error::new("recall-not-found", 404).with_details(json!({
                        "messageIndex": message_index,
                        "callId": target_call_id,
                    }))
                })?;
            let tc_name = tc
                .get("name")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let tc_id = tc
                .get("id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or(target_call_id)
                .to_owned();
            let tc_ref = tc
                .get("callRef")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let lookup_ref = tc_ref.as_deref().unwrap_or(tc_id.as_str());
            if let Some(call_rec) = st
                .journal
                .get_record(&format!("call:{lookup_ref}"))?
                .filter(|v| v.is_object())
            {
                if call_rec.get("argumentsOversized").and_then(Value::as_bool) == Some(true) {
                    let total = call_rec
                        .get("argumentsBytes")
                        .and_then(Value::as_u64)
                        .unwrap_or(0) as usize;
                    return Ok(SliceTarget::ArgumentsOversized {
                        total_bytes: total,
                        name: tc_name,
                        call_id: tc_id,
                        call_ref: tc_ref,
                    });
                }
                if let Some((aref, _)) = call_rec.get("rawArguments").and_then(parse_offload_stub) {
                    return Ok(SliceTarget::ArgumentsCas {
                        artifact_ref: aref.to_owned(),
                        name: tc_name,
                        call_id: tc_id,
                        call_ref: tc_ref,
                    });
                }
                if let Some(raw_str) = call_rec.get("rawArguments").and_then(Value::as_str) {
                    return Ok(SliceTarget::InlineBytes {
                        bytes: raw_str.as_bytes().to_vec(),
                        role: "assistant".to_owned(),
                        event: None,
                        name: tc_name,
                        call_id: Some(tc_id),
                        call_ref: tc_ref,
                        is_error: None,
                        artifact_ref: None,
                    });
                }
            }
            let fallback_args = tc.get("arguments").and_then(Value::as_str).unwrap_or("");
            return Ok(SliceTarget::InlineBytes {
                bytes: fallback_args.as_bytes().to_vec(),
                role: "assistant".to_owned(),
                event: None,
                name: tc_name,
                call_id: Some(tc_id),
                call_ref: tc_ref,
                is_error: None,
                artifact_ref: None,
            });
        }

        // Message body slice (`callId` omitted)
        let event = if role == "event" {
            msg.get("event")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        } else {
            None
        };
        let name = msg
            .get("name")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let msg_call_id = msg
            .get("callId")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let msg_call_ref = msg
            .get("callRef")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let is_error = msg.get("isError").and_then(Value::as_bool);

        if role == "tool"
            && let Some(ref cr) = msg_call_ref
            && let Some(call_rec) = st
                .journal
                .get_record(&format!("call:{cr}"))?
                .filter(|v| v.is_object())
            && let Some(digest) = call_rec
                .pointer("/continuation/digest")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
        {
            let p1 = call_rec
                .pointer("/continuation/p1")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            return Ok(SliceTarget::ContinuationCas {
                digest: digest.to_owned(),
                p1,
                role,
                name,
                call_id: msg_call_id,
                call_ref: msg_call_ref,
                is_error,
            });
        }

        let text = extract_msg_plain_text(&msg);
        Ok(SliceTarget::InlineBytes {
            bytes: text.into_bytes(),
            role,
            event,
            name,
            call_id: msg_call_id,
            call_ref: msg_call_ref,
            is_error,
            artifact_ref: None,
        })
    })?;

    // Hydrate any backing CAS artifact OUTSIDE `with_state` lock.
    let (raw_bytes, role, event, name, cid_out, cref_out, is_error, artifact_ref) = match target {
        SliceTarget::ArgumentsOversized {
            total_bytes,
            name,
            call_id,
            call_ref,
        } => {
            if offset > total_bytes {
                return Err(Error::new("invalid-arguments", 400).with_details(json!({
                    "field": "offset",
                    "offset": offset,
                    "totalBytes": total_bytes,
                })));
            }
            let mut obj = json!({
                "mode": "message_slice",
                "messageIndex": message_index,
                "role": "assistant",
                "callId": call_id,
                "oversized": true,
                "offset": offset,
                "nextOffset": offset,
                "totalBytes": total_bytes,
                "text": "",
                "done": true,
            });
            if let Some(n) = name {
                obj["name"] = json!(n);
            }
            if let Some(cr) = call_ref {
                obj["callRef"] = json!(cr);
            }
            return ensure_within_budget(obj, effective_recall_budget);
        }
        SliceTarget::InlineBytes {
            bytes,
            role,
            event,
            name,
            call_id,
            call_ref,
            is_error,
            artifact_ref,
        } => (
            bytes,
            role,
            event,
            name,
            call_id,
            call_ref,
            is_error,
            artifact_ref,
        ),
        SliceTarget::ContinuationCas {
            digest,
            p1,
            role,
            name,
            call_id,
            call_ref,
            is_error,
        } => {
            let bytes = read_cas_artifact_bytes_verified(session.artifacts_dir(), &digest)?;
            (bytes, role, None, name, call_id, call_ref, is_error, p1)
        }
        SliceTarget::ArgumentsCas {
            artifact_ref,
            name,
            call_id,
            call_ref,
        } => {
            let cas_bytes =
                read_cas_artifact_bytes_verified(session.artifacts_dir(), &artifact_ref)?;
            let parsed: Value = serde_json::from_slice(&cas_bytes).map_err(|_| {
                Error::new("artifact-unavailable", 503)
                    .with_details(json!({"artifactRef": artifact_ref}))
            })?;
            let raw = parsed.get("raw").and_then(Value::as_str).ok_or_else(|| {
                Error::new("artifact-unavailable", 503)
                    .with_details(json!({"artifactRef": artifact_ref}))
            })?;
            (
                raw.as_bytes().to_vec(),
                "assistant".to_owned(),
                None,
                name,
                Some(call_id),
                call_ref,
                None,
                Some(artifact_ref),
            )
        }
    };

    if offset > raw_bytes.len() {
        return Err(Error::new("invalid-arguments", 400).with_details(json!({
            "field": "offset",
            "offset": offset,
            "totalBytes": raw_bytes.len(),
        })));
    }

    let req_limit = limit
        .unwrap_or(effective_recall_budget)
        .clamp(1, effective_recall_budget);
    encode_message_slice_page(
        &raw_bytes,
        message_index,
        &role,
        event.as_deref(),
        name.as_deref(),
        cid_out.as_deref(),
        cref_out.as_deref(),
        is_error,
        artifact_ref.as_deref(),
        offset,
        req_limit,
        effective_recall_budget,
    )
}

// ==================== Entry Point ====================

/// Execute pure local deterministic `recall_context` (zero LLM calls, zero secondary `p1.` wrapping).
pub(crate) fn run_recall_context(
    session: &Arc<SessionCore>,
    conversation_id: &str,
    args: &RecallArgs,
    effective_recall_budget: usize,
) -> Result<Value> {
    match args {
        RecallArgs::MessageSlice {
            message_index,
            call_id,
            offset,
            limit,
        } => execute_message_slice_mode(
            session,
            conversation_id,
            *message_index,
            call_id.as_deref(),
            *offset,
            *limit,
            effective_recall_budget,
        ),
        RecallArgs::Search {
            query,
            cursor,
            limit,
        } => {
            let (raw_msgs, comp_view, call_metas) = session.with_state(|st| -> Result<_> {
                let msgs = st.journal.load_conversation_messages(conversation_id)?;
                let comp = load_compaction_view(st.journal.working_set(), conversation_id);
                let metas = collect_call_meta_map(&st.journal, &msgs);
                Ok((msgs, comp, metas))
            })?;
            execute_search_mode(
                conversation_id,
                &raw_msgs,
                comp_view.as_ref(),
                &call_metas,
                query,
                cursor.as_deref(),
                *limit,
                effective_recall_budget,
            )
        }
        RecallArgs::Range {
            start_unit_id,
            end_unit_id,
            detail,
            limit,
        } => {
            let (raw_msgs, comp_view, call_metas) = session.with_state(|st| -> Result<_> {
                let msgs = st.journal.load_conversation_messages(conversation_id)?;
                let comp = load_compaction_view(st.journal.working_set(), conversation_id);
                let metas = collect_call_meta_map(&st.journal, &msgs);
                Ok((msgs, comp, metas))
            })?;
            execute_range_mode(
                &raw_msgs,
                comp_view.as_ref(),
                &call_metas,
                start_unit_id,
                end_unit_id,
                *detail,
                *limit,
                effective_recall_budget,
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn golden_bm25_idf_1e4_vectors_match_bit_for_bit() {
        assert_eq!(bm25_idf_1e4(1, 1), 2873);
        assert_eq!(bm25_idf_1e4(2, 1), 6931);
        assert_eq!(bm25_idf_1e4(5, 1), 13862);
        assert_eq!(bm25_idf_1e4(10, 2), 14811);
        assert_eq!(bm25_idf_1e4(42, 1), 33555);
        assert_eq!(bm25_idf_1e4(42, 20), 7404);
        assert_eq!(bm25_idf_1e4(100, 1), 42094);
    }

    #[test]
    fn golden_tokenizer_vectors_match_bit_for_bit() {
        let eq = |input: &str, expected: &[(&str, i64)]| {
            let got = tokenize_weighted(input);
            let exp: Vec<(String, i64)> = expected
                .iter()
                .map(|&(s, w)| (s.to_owned(), w))
                .collect();
            assert_eq!(got, exp, "tokenizer mismatch for input {input:?}");
        };

        eq(
            "parse_HTTPResponse2",
            &[
                ("parse_httpresponse2", 1000),
                ("parse", 1000),
                ("http", 1000),
                ("response", 1000),
                ("2", 1000),
            ],
        );
        eq(
            "foo_foo",
            &[("foo_foo", 1000), ("foo", 1000), ("foo", 1000)],
        );
        eq(
            "死锁恢复",
            &[
                ("死锁", 1000),
                ("锁恢", 1000),
                ("恢复", 1000),
                ("死", 350),
                ("锁", 350),
                ("恢", 350),
                ("复", 350),
            ],
        );
        eq("锁", &[("锁", 1000)]);
        eq("café 🚀 ___", &[("café", 1000)]);
    }

    #[test]
    fn golden_cursor_vectors_and_canonical_base36_validation() {
        let wm_msg = json!({
            "role": "assistant",
            "createdAt": "2026-12-18T00:00:00.000Z",
            "turnId": "t_1",
            "content": "done"
        });
        let wm_tag = compute_watermark_tag(&wm_msg);
        assert_eq!(wm_tag, "XkVpuNpSv34");

        let cur = encode_recall_cursor("main", &wm_tag, "deadlock_fix", 42, 8);
        assert_eq!(cur, "rc1.Rz11czeiLupTDk5MIfq52A.XkVpuNpSv34.16.8");

        let (tag, wm, rank) = decode_and_verify_cursor("main", "deadlock_fix", &cur).unwrap();
        assert_eq!((tag.as_str(), wm, rank), ("XkVpuNpSv34", 42, 8));

        // Leading-zero base36 MUST be rejected with 400 invalid-cursor
        let lz_err = decode_and_verify_cursor(
            "main",
            "deadlock_fix",
            "rc1.Rz11czeiLupTDk5MIfq52A.XkVpuNpSv34.016.8",
        )
        .unwrap_err();
        assert_eq!(lz_err.status, 400);
        assert_eq!(lz_err.code, "invalid-arguments");
        assert_eq!(lz_err.details.as_ref().unwrap()["reason"], "invalid-cursor");

        // Wrong cid / query / tampered mac / leading-zero rank / > 2^53-1 rejected
        assert!(decode_and_verify_cursor("other", "deadlock_fix", &cur).is_err());
        assert!(decode_and_verify_cursor("main", "other", &cur).is_err());
        assert!(decode_and_verify_cursor("main", "deadlock_fix", &format!("{cur}x")).is_err());
        assert!(decode_base36_u64("016").is_none());
        assert!(decode_base36_u64("00").is_none());
        assert_eq!(decode_base36_u64("0"), Some(0));
        assert!(decode_base36_u64("zzzzzzzzzzz").is_none());
    }

    #[test]
    fn golden_three_doc_bm25f_corpus_matches_exact_scores_and_fields() {
        let raw_msgs = vec![
            json!({
                "index": 0,
                "role": "user",
                "content": "investigate parse_HTTPResponse2 deadlock",
                "createdAt": "2026-12-18T00:00:00.000Z",
                "turnId": "t_1"
            }),
            json!({
                "index": 1,
                "role": "assistant",
                "content": "checking logs",
                "toolCalls": [{
                    "id": "call_1",
                    "callRef": "cref_1",
                    "name": "grep_logs",
                    "arguments": "{\"pattern\":\"deadlock\"}"
                }],
                "createdAt": "2026-12-18T00:00:01.000Z",
                "turnId": "t_1"
            }),
            json!({
                "index": 2,
                "role": "tool",
                "callId": "call_1",
                "callRef": "cref_1",
                "name": "grep_logs",
                "content": "found HTTPResponse2 timeout in worker",
                "isError": false
            }),
            json!({
                "index": 3,
                "role": "event",
                "event": "delegation_settled",
                "content": "child finished café check",
                "createdAt": "2026-12-18T00:00:02.000Z",
                "turnId": "t_1"
            }),
        ];
        let comp_view = json!({
            "generation": 1,
            "coveredThroughMsgIndex": 3,
            "nextUnitOrdinal": 4,
            "nextSummaryOrdinal": 2,
            "entries": [{
                "kind": "compact",
                "summaryId": "c_1",
                "startUnitId": "u_1",
                "endUnitId": "u_3",
                "startMsgIndex": 0,
                "endMsgIndex": 3,
                "summary": "Golden corpus summary.",
                "preservedRefs": [],
                "unitRanges": [
                    {"unitId": "u_1", "startMsgIndex": 0, "endMsgIndex": 0},
                    {"unitId": "u_2", "startMsgIndex": 1, "endMsgIndex": 2},
                    {"unitId": "u_3", "startMsgIndex": 3, "endMsgIndex": 3},
                ]
            }]
        });
        let metas = HashMap::new();

        let run_q = |q: &str| -> Vec<(String, i64, Vec<String>)> {
            let res =
                execute_search_mode("main", &raw_msgs, Some(&comp_view), &metas, q, None, 8, 16_384)
                    .unwrap();
            assert_eq!(res["status"], json!("ok"));
            res["hits"]
                .as_array()
                .unwrap()
                .iter()
                .map(|h| {
                    (
                        h["unitId"].as_str().unwrap().to_owned(),
                        h["score"].as_i64().unwrap(),
                        h["matchedFields"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|f| f.as_str().unwrap().to_owned())
                            .collect(),
                    )
                })
                .collect()
        };

        assert_eq!(
            run_q("deadlock"),
            vec![
                ("u_1".into(), 5166, vec!["user".into()]),
                ("u_2".into(), 2776, vec!["tool".into()]),
            ]
        );
        assert_eq!(
            run_q("HTTPResponse2"),
            vec![
                ("u_1".into(), 15498, vec!["user".into()]),
                ("u_2".into(), 14126, vec!["tool".into()]),
            ]
        );
        assert_eq!(
            run_q("u_3"),
            vec![("u_3".into(), 15661, vec!["sig".into()])]
        );
        assert_eq!(
            run_q("call_1"),
            vec![("u_2".into(), 12837, vec!["sig".into()])]
        );
        assert_eq!(
            run_q("grep"),
            vec![("u_2".into(), 12837, vec!["sig".into()])]
        );
        assert_eq!(
            run_q("café"),
            vec![("u_3".into(), 11444, vec!["assistant".into()])]
        );

        // Wildcard returns score=0, matchedFields = non-empty fields in FIELD_NAMES order, newest first
        assert_eq!(
            run_q("*"),
            vec![
                ("u_3".into(), 0, vec!["sig".into(), "assistant".into()]),
                (
                    "u_2".into(),
                    0,
                    vec!["sig".into(), "assistant".into(), "tool".into()]
                ),
                ("u_1".into(), 0, vec!["user".into(), "sig".into()]),
            ]
        );

        // Tight budget (80 bytes) MUST return 400 budget-too-small across Search, Range, MessageSlice (no panic, no stalled cursor!)
        let err_s_hit = execute_search_mode("main", &raw_msgs, Some(&comp_view), &metas, "deadlock", None, 8, 80).unwrap_err();
        assert_eq!(err_s_hit.status, 400);
        assert_eq!(err_s_hit.details.as_ref().unwrap()["reason"], "budget-too-small");

        let err_s_empty = execute_search_mode("main", &raw_msgs, None, &metas, "deadlock", None, 8, 40).unwrap_err();
        assert_eq!(err_s_empty.status, 400);
        assert_eq!(err_s_empty.details.as_ref().unwrap()["reason"], "budget-too-small");

        let err_r = execute_range_mode(&raw_msgs, Some(&comp_view), &metas, "u_1", "u_3", RecallDetail::Compact, 8, 80).unwrap_err();
        assert_eq!(err_r.status, 400);
        assert_eq!(err_r.details.as_ref().unwrap()["reason"], "budget-too-small");

        let err_ms = encode_message_slice_page(b"hello world", 0, "user", None, None, None, None, None, None, 0, 100, 80).unwrap_err();
        assert_eq!(err_ms.status, 400);
        assert_eq!(err_ms.details.as_ref().unwrap()["reason"], "budget-too-small");

        let err_ms_eof = encode_message_slice_page(b"hello", 0, "user", None, None, None, None, None, None, 5, 100, 40).unwrap_err();
        assert_eq!(err_ms_eof.status, 400);
        assert_eq!(err_ms_eof.details.as_ref().unwrap()["reason"], "budget-too-small");
    }

    #[test]
    fn parser_enforces_strict_mutual_exclusion_high_escape_query_and_rejects_legacy_fields() {
        // Legacy `question` rejected
        let err = parse_recall_arguments(&json!({
            "startUnitId": "c_1",
            "endUnitId": "c_1",
            "question": "what happened?"
        }))
        .unwrap_err();
        assert_eq!(err.code, "invalid-arguments");
        assert_eq!(err.details.as_ref().unwrap()["reason"], "unexpected-keys");

        // High-escape query (`"\"".repeat(260)` -> 520 serialized inner JSON bytes > 512) rejected!
        let err_esc = parse_recall_arguments(&json!({
            "query": "\"".repeat(260)
        }))
        .unwrap_err();
        assert_eq!(err_esc.status, 400);
        assert_eq!(err_esc.code, "invalid-arguments");
        assert_eq!(err_esc.details.as_ref().unwrap()["field"], "query");
        assert_eq!(err_esc.details.as_ref().unwrap()["reason"], "invalid-query");

        // Search default limit is 8
        let parsed_s = parse_recall_arguments(&json!({"query": "deadlock"})).unwrap();
        assert_eq!(
            parsed_s,
            RecallArgs::Search {
                query: "deadlock".to_owned(),
                cursor: None,
                limit: 8,
            }
        );

        // Conflicting primary modes rejected
        let err = parse_recall_arguments(&json!({
            "query": "abc",
            "startUnitId": "u_1"
        }))
        .unwrap_err();
        assert_eq!(err.details.as_ref().unwrap()["reason"], "conflicting-modes");

        // Cross-mode secondary field rejected
        let err = parse_recall_arguments(&json!({
            "query": "abc",
            "offset": 0
        }))
        .unwrap_err();
        assert_eq!(err.details.as_ref().unwrap()["reason"], "conflicting-fields");

        // Empty object rejected
        let err = parse_recall_arguments(&json!({})).unwrap_err();
        assert_eq!(err.details.as_ref().unwrap()["reason"], "missing-mode-key");

        // Range defaults endUnitId to startUnitId
        let parsed = parse_recall_arguments(&json!({"startUnitId": "u_3"})).unwrap();
        assert_eq!(
            parsed,
            RecallArgs::Range {
                start_unit_id: "u_3".to_owned(),
                end_unit_id: "u_3".to_owned(),
                detail: RecallDetail::Compact,
                limit: 8,
            }
        );
    }

    #[test]
    fn p1_preview_folds_head_only_without_fake_mid_file_tail() {
        let preview = format!("{}MID_FILE_PREVIEW_END_MARKER", "A".repeat(2_000));
        let (folded, truncated, resume) =
            fold_string_for_rung(&preview, 50_000, true, true, RangeFoldRung::DetailCompact);
        assert!(truncated);
        assert_eq!(resume, Some(COMPACT_TOOL_HEAD_BYTES));
        assert!(folded.starts_with(&"A".repeat(COMPACT_TOOL_HEAD_BYTES)));
        assert!(folded.contains(&format!("[... {} bytes omitted ...]", 50_000 - COMPACT_TOOL_HEAD_BYTES)));
        assert!(
            !folded.contains("MID_FILE_PREVIEW_END_MARKER"),
            "p1. preview MUST fold head-only and NEVER append preview end bytes as a fake tail: {folded}"
        );
    }
}
