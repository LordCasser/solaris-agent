//! Tool argument byte bounds (1 MiB raw limit, 64 KiB serialized artifact offloading),
//! JSON inner-serialization byte measurement, deterministic Tier-1/Tier-2 argument summaries,
//! and `BatchAdmit` message argument budget selection.

use std::fs::{self, File};
use std::io::Write;
use std::path::Path;

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::errors::{Error, Result};
use crate::records::summary::{INLINE_ARGUMENT_BYTES, parse_offload_stub};
use crate::util::ids::new_ref;

pub(crate) const MAX_RAW_ARGUMENTS_BYTES: usize = 1_048_576;
pub(crate) const MESSAGE_TOOL_ARGUMENTS_INLINE_BYTES: usize = 262_144;
pub(crate) const BATCH_MESSAGE_ARGUMENTS_BUDGET_BYTES: usize = 393_216;
pub(crate) const BATCH_ADMIT_ROW_CAP_BYTES: usize = 917_504;
pub(crate) const ARG_SUMMARY_MAX_FIELD_BYTES: usize = 512;
pub(crate) const ARG_SUMMARY_MAX_SCALARS_BYTES: usize = 4_096;
pub(crate) const ARG_SUMMARY_MAX_OMITTED_NAMES: usize = 64;
pub(crate) const ARG_SUMMARY_MAX_OMITTED_KEY_BYTES: usize = 128;
pub(crate) const ARG_SUMMARY_MAX_OMITTED_TOTAL_BYTES: usize = 2_048;
pub(crate) const ARG_SUMMARY_MAX_TOTAL_BYTES: usize = 8_192;
pub(crate) const ARG_SUMMARY_INVALID_PREVIEW_BYTES: usize = 1_024;
pub(crate) const ARG_SUMMARY_PARSE_LIMIT_BYTES: usize = 2_097_152;

const RESERVED_SUMMARY_KEYS: &[&str] = &[
    "_argumentsTruncated",
    "_argumentsOversized",
    "_invalidJsonArguments",
    "_totalBytes",
    "_omittedFields",
    "_omittedFieldCount",
    "_artifactRef",
    "_nonObject",
    "_preview",
];

pub(crate) fn is_oversized_raw_arguments(raw: &str) -> bool {
    raw.len() > MAX_RAW_ARGUMENTS_BYTES
}

/// UTF-8 byte length of JSON-stringified `s` minus the 2 surrounding quote bytes `""`.
/// Accurately captures JSON escape expansion (`\u0000` -> 6 B, `"`/`\`/`\n` -> 2 B) while
/// matching raw UTF-8 length 1:1 on ordinary ASCII/UTF-8 text.
pub(crate) fn serialized_inner_json_bytes(s: &str) -> usize {
    serde_json::to_string(s)
        .map(|encoded| encoded.len().saturating_sub(2))
        .unwrap_or(s.len())
}

/// Return the longest UTF-8 code-point prefix `p` of `s` with
/// `serialized_inner_json_bytes(p) <= max_serialized_inner_bytes`.
pub(crate) fn serialized_prefix(s: &str, max_serialized_inner_bytes: usize) -> String {
    if serialized_inner_json_bytes(s) <= max_serialized_inner_bytes {
        return s.to_owned();
    }
    if max_serialized_inner_bytes == 0 {
        return String::new();
    }
    // `serialized_inner_json_bytes(p) >= p.len()` always holds for valid UTF-8 `&str`,
    // so no char boundary past `max_serialized_inner_bytes` can ever fit.
    let mut boundaries = vec![0usize];
    for (idx, ch) in s.char_indices() {
        let end = idx + ch.len_utf8();
        if end > max_serialized_inner_bytes {
            break;
        }
        boundaries.push(end);
    }
    let mut lo = 0usize;
    let mut hi = boundaries.len();
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if serialized_inner_json_bytes(&s[..boundaries[mid]]) <= max_serialized_inner_bytes {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    let best = if lo > 0 { boundaries[lo - 1] } else { 0 };
    s[..best].to_owned()
}

fn canonical_compact_json_string(val: &Value) -> String {
    String::from_utf8(crate::util::canonical_json_bytes(val))
        .unwrap_or_else(|_| val.to_string())
}

/// Tier-2 ultra-compact valid JSON summary (`<= 160` bytes).
pub(crate) fn minimal_argument_summary(
    total_bytes: usize,
    is_oversized: bool,
    artifact_ref: Option<&str>,
) -> String {
    let mut map = serde_json::Map::new();
    if is_oversized {
        map.insert("_argumentsOversized".to_owned(), json!(true));
    } else {
        map.insert("_argumentsTruncated".to_owned(), json!(true));
    }
    map.insert("_totalBytes".to_owned(), json!(total_bytes));
    if !is_oversized
        && let Some(aref) = artifact_ref
        && !aref.is_empty()
    {
        map.insert("_artifactRef".to_owned(), json!(aref));
    }
    canonical_compact_json_string(&Value::Object(map))
}

/// Tier-1 deterministic valid JSON summary (`serialized_inner_json_bytes <= 8,192` hard cap),
/// preserving top-level short scalar fields (e.g. `file_path`, `command`, `path`) in UTF-8
/// code-point ascending order (independent of `serde_json/preserve_order`).
pub(crate) fn summarize_tool_arguments(
    raw_arguments: &str,
    is_oversized: bool,
    artifact_ref: Option<&str>,
) -> String {
    let total_bytes = raw_arguments.len();
    if total_bytes > ARG_SUMMARY_PARSE_LIMIT_BYTES {
        return minimal_argument_summary(total_bytes, is_oversized, artifact_ref);
    }
    match serde_json::from_str::<Value>(raw_arguments) {
        Ok(Value::Object(obj)) => {
            let mut out = serde_json::Map::new();
            let mut preserved_bytes = 0usize;
            let mut omitted_all: Vec<&str> = Vec::new();
            // Explicitly sort keys in UTF-8 / Unicode code-point order so results are
            // deterministic even when downstream enables `serde_json/preserve_order`.
            let mut keys: Vec<&str> = obj.keys().map(String::as_str).collect();
            keys.sort_unstable();

            for key in keys {
                if RESERVED_SUMMARY_KEYS.contains(&key) {
                    omitted_all.push(key);
                    continue;
                }
                let val = &obj[key];
                let is_short_scalar = match val {
                    Value::Null | Value::Bool(_) => true,
                    Value::Number(n) => n.as_f64().is_none_or(f64::is_finite),
                    Value::String(s) => {
                        serialized_inner_json_bytes(s) <= ARG_SUMMARY_MAX_FIELD_BYTES
                    }
                    Value::Array(_) | Value::Object(_) => false,
                };
                if is_short_scalar {
                    let key_bytes = serde_json::to_string(key).map_or(key.len() + 2, |s| s.len());
                    let val_bytes = val.to_string().len();
                    let entry_bytes = key_bytes + val_bytes + 2;
                    if entry_bytes <= 640
                        && preserved_bytes + entry_bytes <= ARG_SUMMARY_MAX_SCALARS_BYTES
                    {
                        out.insert(key.to_owned(), val.clone());
                        preserved_bytes += entry_bytes;
                        continue;
                    }
                }
                omitted_all.push(key);
            }

            if is_oversized {
                out.insert("_argumentsOversized".to_owned(), json!(true));
            } else {
                out.insert("_argumentsTruncated".to_owned(), json!(true));
            }
            out.insert("_totalBytes".to_owned(), json!(total_bytes));
            if !is_oversized
                && let Some(aref) = artifact_ref
                && !aref.is_empty()
            {
                out.insert("_artifactRef".to_owned(), json!(aref));
            }

            if !omitted_all.is_empty() {
                let mut listed: Vec<Value> = Vec::new();
                let mut omitted_bytes = 2usize; // `[]`
                for k in omitted_all.iter().take(ARG_SUMMARY_MAX_OMITTED_NAMES) {
                    let safe_k = serialized_prefix(k, ARG_SUMMARY_MAX_OMITTED_KEY_BYTES);
                    let item_bytes = serialized_inner_json_bytes(&safe_k) + 3; // `""` + `,`
                    if omitted_bytes + item_bytes > ARG_SUMMARY_MAX_OMITTED_TOTAL_BYTES {
                        break;
                    }
                    listed.push(Value::String(safe_k));
                    omitted_bytes += item_bytes;
                }
                let listed_len = listed.len();
                if listed_len > 0 {
                    out.insert("_omittedFields".to_owned(), Value::Array(listed));
                }
                if listed_len < omitted_all.len() {
                    out.insert("_omittedFieldCount".to_owned(), json!(omitted_all.len()));
                }
            }

            let res = canonical_compact_json_string(&Value::Object(out));
            if serialized_inner_json_bytes(&res) > ARG_SUMMARY_MAX_TOTAL_BYTES {
                return minimal_argument_summary(total_bytes, is_oversized, artifact_ref);
            }
            res
        }
        Ok(_) => {
            let mut out = serde_json::Map::new();
            if is_oversized {
                out.insert("_argumentsOversized".to_owned(), json!(true));
            } else {
                out.insert("_argumentsTruncated".to_owned(), json!(true));
            }
            out.insert("_totalBytes".to_owned(), json!(total_bytes));
            out.insert("_nonObject".to_owned(), json!(true));
            if !is_oversized
                && let Some(aref) = artifact_ref
                && !aref.is_empty()
            {
                out.insert("_artifactRef".to_owned(), json!(aref));
            }
            canonical_compact_json_string(&Value::Object(out))
        }
        Err(_) => {
            let preview = serialized_prefix(raw_arguments, ARG_SUMMARY_INVALID_PREVIEW_BYTES);
            let mut out = serde_json::Map::new();
            out.insert("_invalidJsonArguments".to_owned(), json!(true));
            if is_oversized {
                out.insert("_argumentsOversized".to_owned(), json!(true));
            }
            out.insert("_totalBytes".to_owned(), json!(total_bytes));
            out.insert("_preview".to_owned(), Value::String(preview));
            if !is_oversized
                && let Some(aref) = artifact_ref
                && !aref.is_empty()
            {
                out.insert("_artifactRef".to_owned(), json!(aref));
            }
            let res = canonical_compact_json_string(&Value::Object(out));
            if serialized_inner_json_bytes(&res) > ARG_SUMMARY_MAX_TOTAL_BYTES {
                return minimal_argument_summary(total_bytes, is_oversized, artifact_ref);
            }
            res
        }
    }
}

pub(crate) struct MessageToolArgInput<'a> {
    pub raw_arguments: &'a str,
    pub is_oversized: bool,
    pub artifact_ref: Option<&'a str>,
}

/// Select verbatim vs Tier-1/Tier-2 summarized `toolCalls[].arguments` for a `BatchAdmit`
/// Commit 1 row, subtracting `fixed_commit_overhead` from `BATCH_ADMIT_ROW_CAP_BYTES` (`896 KiB`).
pub(crate) fn select_message_tool_arguments(
    entries: &[MessageToolArgInput<'_>],
    fixed_commit_overhead: usize,
) -> Vec<String> {
    if entries.is_empty() {
        return Vec::new();
    }
    let mut remaining_batch_budget = BATCH_ADMIT_ROW_CAP_BYTES
        .saturating_sub(fixed_commit_overhead)
        .min(BATCH_MESSAGE_ARGUMENTS_BUDGET_BYTES);

    let raw_ser: Vec<usize> = entries
        .iter()
        .map(|e| serialized_inner_json_bytes(e.raw_arguments))
        .collect();
    let mut forced: Vec<usize> = Vec::new();
    let mut eligible: Vec<usize> = Vec::new();
    for (i, e) in entries.iter().enumerate() {
        if !e.is_oversized && raw_ser[i] <= MESSAGE_TOOL_ARGUMENTS_INLINE_BYTES {
            eligible.push(i);
        } else {
            forced.push(i);
        }
    }

    let mut out = vec![String::new(); entries.len()];

    if !forced.is_empty() {
        let t1: Vec<String> = forced
            .iter()
            .map(|&i| {
                summarize_tool_arguments(
                    entries[i].raw_arguments,
                    entries[i].is_oversized,
                    entries[i].artifact_ref,
                )
            })
            .collect();
        let forced_t1_total: usize = t1.iter().map(|s| serialized_inner_json_bytes(s)).sum();
        if forced_t1_total <= remaining_batch_budget {
            for (&i, s) in forced.iter().zip(t1) {
                out[i] = s;
            }
            remaining_batch_budget -= forced_t1_total;
        } else {
            let mut forced_t2_total = 0usize;
            for &i in &forced {
                let s = minimal_argument_summary(
                    entries[i].raw_arguments.len(),
                    entries[i].is_oversized,
                    entries[i].artifact_ref,
                );
                forced_t2_total += serialized_inner_json_bytes(&s);
                out[i] = s;
            }
            remaining_batch_budget = remaining_batch_budget.saturating_sub(forced_t2_total);
        }
    }

    let eligible_raw_total: usize = eligible.iter().map(|&i| raw_ser[i]).sum();
    if eligible_raw_total <= remaining_batch_budget {
        for &i in &eligible {
            out[i] = entries[i].raw_arguments.to_owned();
        }
        return out;
    }

    let t1_elig: Vec<String> = eligible
        .iter()
        .map(|&i| {
            summarize_tool_arguments(
                entries[i].raw_arguments,
                entries[i].is_oversized,
                entries[i].artifact_ref,
            )
        })
        .collect();
    let t1_elig_total: usize = t1_elig.iter().map(|s| serialized_inner_json_bytes(s)).sum();
    let mut fallback: Vec<String> = if t1_elig_total <= remaining_batch_budget {
        t1_elig
    } else {
        eligible
            .iter()
            .map(|&i| {
                minimal_argument_summary(
                    entries[i].raw_arguments.len(),
                    entries[i].is_oversized,
                    entries[i].artifact_ref,
                )
            })
            .collect()
    };
    let fallback_ser: Vec<usize> = fallback
        .iter()
        .map(|s| serialized_inner_json_bytes(s))
        .collect();
    let base_fallback_total: usize = fallback_ser.iter().sum();
    let mut extra_budget = remaining_batch_budget.saturating_sub(base_fallback_total);

    let mut order: Vec<(usize, usize)> = eligible
        .iter()
        .enumerate()
        .map(|(pos, &orig_idx)| (pos, orig_idx))
        .collect();
    order.sort_by_key(|&(_, orig_idx)| (raw_ser[orig_idx], orig_idx));

    for (pos, orig_idx) in order {
        let delta = raw_ser[orig_idx].saturating_sub(fallback_ser[pos]);
        if delta <= extra_budget {
            out[orig_idx] = entries[orig_idx].raw_arguments.to_owned();
            extra_budget -= delta;
        } else {
            out[orig_idx] = std::mem::take(&mut fallback[pos]);
        }
    }
    out
}

fn write_artifact_bytes(artifacts_dir: &Path, bytes: &[u8]) -> Result<Value> {
    let digest = format!("{:x}", Sha256::digest(bytes));
    fs::create_dir_all(artifacts_dir).map_err(|_| Error::new("storage-failed", 503))?;
    let target = artifacts_dir.join(format!("{digest}.json"));
    if !target.exists() {
        let tmp = artifacts_dir.join(format!(".arg-{}", new_ref()));
        let mut f = File::create(&tmp).map_err(|_| Error::new("storage-failed", 503))?;
        f.write_all(bytes)
            .and_then(|()| f.sync_all())
            .map_err(|_| Error::new("storage-failed", 503))?;
        drop(f);
        fs::rename(&tmp, &target).map_err(|_| {
            let _ = fs::remove_file(&tmp);
            Error::new("storage-failed", 503)
        })?;
    }
    Ok(json!({"artifactRef": digest, "bytes": bytes.len()}))
}

pub(crate) fn persist_raw_arguments(raw: &str, artifacts_dir: &Path) -> Result<Value> {
    let bytes =
        serde_json::to_vec(&json!({"raw": raw})).map_err(|_| Error::new("invalid-json", 400))?;
    if bytes.len() <= INLINE_ARGUMENT_BYTES {
        return Ok(Value::String(raw.to_owned()));
    }
    write_artifact_bytes(artifacts_dir, &bytes)
}

pub(crate) fn reference_prepared(prepared: &Value, artifacts_dir: &Path) -> Value {
    let bytes = crate::util::canonical_json_bytes(prepared);
    if bytes.len() <= INLINE_ARGUMENT_BYTES {
        return prepared.clone();
    }
    write_artifact_bytes(artifacts_dir, &bytes).unwrap_or(Value::Null)
}

pub(crate) fn resolve_prepared_reference(value: &Value, artifacts_dir: &Path) -> Result<Value> {
    if let Some((aref, _)) = parse_offload_stub(value) {
        let target = artifacts_dir.join(format!("{aref}.json"));
        let text = fs::read_to_string(target).map_err(|_| Error::new("artifact-unavailable", 503))?;
        return serde_json::from_str(&text).map_err(|_| Error::new("corrupt-session", 503));
    }
    Ok(value.clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_prepared_reference_ignores_small_inline_business_objects_and_resolves_real_stubs() {
        let dir = tempfile::tempdir().unwrap();
        let fake_sha = "a".repeat(64);
        // Inline business objects (bytes <= 64 KiB, extra key, uppercase hex) MUST NOT touch disk!
        for inline in [
            json!({"artifactRef": fake_sha, "bytes": 42}),
            json!({"artifactRef": fake_sha, "bytes": INLINE_ARGUMENT_BYTES}),
            json!({"artifactRef": fake_sha, "bytes": 100_000, "extra": true}),
            json!({"artifactRef": "A".repeat(64), "bytes": 100_000}),
        ] {
            let resolved = resolve_prepared_reference(&inline, dir.path()).unwrap();
            assert_eq!(resolved, inline);
        }

        // Genuine offloaded prepared (> 64 KiB) writes CAS file and resolves round-trip.
        let big = json!({"payload": "x".repeat(INLINE_ARGUMENT_BYTES + 100)});
        let stub = reference_prepared(&big, dir.path());
        assert!(parse_offload_stub(&stub).is_some());
        let resolved = resolve_prepared_reference(&stub, dir.path()).unwrap();
        assert_eq!(resolved, big);
    }

    #[test]
    fn persist_raw_arguments_offloads_nul_escape_bloat_and_preserves_stub_invariant() {
        let dir = tempfile::tempdir().unwrap();
        // 20 KiB of NUL bytes serializes to ~120 KiB (> 64 KiB) and MUST offload!
        let nuls = "\x00".repeat(20_000);
        let persisted = persist_raw_arguments(&nuls, dir.path()).unwrap();
        let (aref, bytes) = parse_offload_stub(&persisted).expect("must offload > 64 KiB serialized");
        assert!(bytes > INLINE_ARGUMENT_BYTES as u64);
        let raw_on_disk = fs::read_to_string(dir.path().join(format!("{aref}.json"))).unwrap();
        let parsed: Value = serde_json::from_str(&raw_on_disk).unwrap();
        assert_eq!(parsed["raw"], json!(nuls));
    }

    #[test]
    fn summarize_tool_arguments_respects_hard_cap_sorted_keys_and_non_object_invalid_cases() {
        let big_content = "x".repeat(300_000);
        let raw = json!({
            "z_flag": true,
            "file_path": "/tmp/poc/poc.c",
            "content": big_content,
            "_totalBytes": 999,
            "a_mode": "overwrite",
        })
        .to_string();
        let s = summarize_tool_arguments(&raw, false, Some(&"b".repeat(64)));
        assert!(serialized_inner_json_bytes(&s) <= ARG_SUMMARY_MAX_TOTAL_BYTES);
        let parsed: Value = serde_json::from_str(&s).unwrap();
        assert_eq!(parsed["a_mode"], json!("overwrite"));
        assert_eq!(parsed["file_path"], json!("/tmp/poc/poc.c"));
        assert_eq!(parsed["z_flag"], json!(true));
        assert_eq!(parsed["_argumentsTruncated"], json!(true));
        assert_eq!(parsed["_totalBytes"], json!(raw.len()));
        assert_eq!(parsed["_artifactRef"], json!("b".repeat(64)));
        assert_eq!(parsed["_omittedFields"], json!(["_totalBytes", "content"]));

        // Non-object JSON
        let non_obj = summarize_tool_arguments("[1,2,3]", false, None);
        let p_non: Value = serde_json::from_str(&non_obj).unwrap();
        assert_eq!(p_non["_nonObject"], json!(true));

        // Invalid JSON (including non-finite number)
        let bad = summarize_tool_arguments("{\"x\": NaN, \"y\": \"abc", true, None);
        let p_bad: Value = serde_json::from_str(&bad).unwrap();
        assert_eq!(p_bad["_invalidJsonArguments"], json!(true));
        assert_eq!(p_bad["_argumentsOversized"], json!(true));
        assert!(serialized_inner_json_bytes(p_bad["_preview"].as_str().unwrap()) <= ARG_SUMMARY_INVALID_PREVIEW_BYTES);

        // > 2 MiB uniform handling (NOT mislabeled as _invalidJsonArguments)
        let huge_valid = format!("{{\"content\":\"{}\"}}", "a".repeat(ARG_SUMMARY_PARSE_LIMIT_BYTES + 10));
        let p_huge: Value = serde_json::from_str(&summarize_tool_arguments(&huge_valid, true, None)).unwrap();
        assert_eq!(p_huge["_argumentsOversized"], json!(true));
        assert!(p_huge.get("_invalidJsonArguments").is_none());
    }
}
