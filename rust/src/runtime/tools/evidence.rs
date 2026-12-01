//! Content-addressed tool evidence persistence, unified `address_display` (`p1.<sha256>`),
//! binary-search `encode_artifact_page` (<= 8192 UTF-8 JSON bytes), and strictly scoped `read_artifact`.

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::errors::{Error, Result};
use crate::util::ids::new_ref;

const INLINE_EVIDENCE_BYTES: usize = 16 * 1024;
pub(crate) const MODEL_OUTPUT_BYTES: usize = 8_192;
pub(crate) const SKILL_INLINE_RECEIPT_BYTES: usize = 32_768;
pub(crate) const DEFAULT_READ_ARTIFACT_LIMIT: usize = 8_192;
pub(crate) const MAX_READ_ARTIFACT_LIMIT: usize = 8_192;

fn is_lower_hex_64(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Unified artifact reference format validator (`^p1\.[0-9a-f]{64}$` or `^[0-9a-f]{64}$`).
/// Explicitly rejects bare UUIDs and arbitrary strings.
pub(crate) fn is_valid_artifact_ref(s: &str) -> bool {
    if let Some(rest) = s.strip_prefix("p1.") {
        is_lower_hex_64(rest)
    } else {
        is_lower_hex_64(s)
    }
}

/// Deterministic producer-scoped continuation handle:
/// `"p1." + sha256("p1\0" + sessionId + "\0" + callRef + "\0" + kind)`.
pub(crate) fn producer_ref(session_id: &str, call_ref: &str, kind: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"p1\0");
    hasher.update(session_id.as_bytes());
    hasher.update(b"\0");
    hasher.update(call_ref.as_bytes());
    hasher.update(b"\0");
    hasher.update(kind.as_bytes());
    format!("p1.{:x}", hasher.finalize())
}

fn write_cas_artifact_bytes(artifacts_dir: &Path, digest: &str, raw: &[u8]) -> Result<()> {
    fs::create_dir_all(artifacts_dir).map_err(|_| Error::new("storage-failed", 503))?;
    let target = artifacts_dir.join(format!("{digest}.json"));
    if let Ok(meta) = fs::symlink_metadata(&target) {
        if meta.file_type().is_symlink() || !meta.file_type().is_file() {
            return Err(Error::new("storage-failed", 503));
        }
        return Ok(());
    }
    let tmp = artifacts_dir.join(format!(".art-{}", new_ref()));
    let mut f = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&tmp)
        .map_err(|_| Error::new("storage-failed", 503))?;
    if f.write_all(raw).and_then(|()| f.sync_all()).is_err() {
        drop(f);
        let _ = fs::remove_file(&tmp);
        return Err(Error::new("storage-failed", 503));
    }
    drop(f);
    fs::rename(&tmp, &target).map_err(|_| {
        let _ = fs::remove_file(&tmp);
        Error::new("storage-failed", 503)
    })?;
    Ok(())
}

fn read_cas_artifact_bytes_verified(artifacts_dir: &Path, digest: &str) -> Result<Vec<u8>> {
    if !is_lower_hex_64(digest) {
        return Err(Error::new("artifact-unavailable", 503));
    }
    let target = artifacts_dir.join(format!("{digest}.json"));
    let meta = fs::symlink_metadata(&target).map_err(|_| Error::new("artifact-unavailable", 503))?;
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return Err(Error::new("artifact-unavailable", 503));
    }
    let bytes = fs::read(&target).map_err(|_| Error::new("artifact-unavailable", 503))?;
    let actual = format!("{:x}", Sha256::digest(&bytes));
    if actual != digest {
        return Err(Error::new("artifact-unavailable", 503));
    }
    Ok(bytes)
}

/// Persist raw (un-re-JSON-encoded) display UTF-8 bytes to `<artifacts_dir>/<sha256>.json`
/// and return the canonical `call.continuation` descriptor `{ p1, kind, digest, bytes }`.
pub(crate) fn address_display(
    raw_utf8: &[u8],
    session_id: &str,
    call_ref: &str,
    kind: &str,
    artifacts_dir: &Path,
) -> Result<Value> {
    let digest = format!("{:x}", Sha256::digest(raw_utf8));
    write_cas_artifact_bytes(artifacts_dir, &digest, raw_utf8)?;
    let p1 = producer_ref(session_id, call_ref, kind);
    Ok(json!({
        "p1": p1,
        "kind": kind,
        "digest": digest,
        "bytes": raw_utf8.len(),
    }))
}

pub(crate) fn store_evidence(value: &Value, artifacts_dir: &Path) -> Result<Value> {
    let raw = serde_json::to_vec(value).map_err(|_| Error::new("invalid-json", 400))?;
    if raw.len() <= INLINE_EVIDENCE_BYTES {
        return Ok(json!({"value": value, "bytes": raw.len()}));
    }
    let digest = format!("{:x}", Sha256::digest(&raw));
    write_cas_artifact_bytes(artifacts_dir, &digest, &raw)?;
    Ok(json!({"artifactRef": digest, "bytes": raw.len()}))
}

pub(crate) fn load_evidence_value(evidence: &Value, artifacts_dir: &Path) -> Result<Option<Value>> {
    let Some(obj) = evidence.as_object() else {
        return Ok(None);
    };
    if let Some(val) = obj.get("value") {
        return Ok(Some(val.clone()));
    }
    if let Some(aref) = obj.get("artifactRef").and_then(Value::as_str) {
        let bytes = read_cas_artifact_bytes_verified(artifacts_dir, aref)?;
        let parsed: Value =
            serde_json::from_slice(&bytes).map_err(|_| Error::new("corrupt-session", 503))?;
        return Ok(Some(parsed));
    }
    Ok(None)
}

pub(crate) fn is_closed_artifact_producer(call_record: &Value) -> bool {
    let status_ok = matches!(
        call_record["status"].as_str(),
        Some("succeeded" | "backgrounded")
    );
    if !status_ok {
        return false;
    }
    let has_cont = call_record
        .get("continuation")
        .is_some_and(|c| c.is_object() && c["digest"].as_str().is_some());
    let has_ev_ref = call_record
        .get("evidence")
        .and_then(|e| e.get("artifactRef"))
        .and_then(Value::as_str)
        .is_some();
    has_cont || has_ev_ref
}

/// Scope artifact access strictly to producer conversation OR already-delivered inbox recipient.
pub(crate) fn can_conversation_access_artifact(
    records: &BTreeMap<String, Value>,
    caller_cid: &str,
    call_record: &Value,
) -> bool {
    if call_record["conversationId"].as_str() == Some(caller_cid) {
        return true;
    }
    let target_p1 = call_record["continuation"]["p1"].as_str();
    let target_cont_digest = call_record["continuation"]["digest"].as_str();
    let target_ev_ref = call_record["evidence"]["artifactRef"].as_str();
    let prefix = format!("conv:{caller_cid}:inbox:");
    for (k, v) in records {
        if !k.starts_with(&prefix) || v["status"].as_str() != Some("delivered") {
            continue;
        }
        if let Some(refs) = v["artifactRefs"].as_array() {
            for r in refs.iter().filter_map(Value::as_str) {
                if (target_p1.is_some() && target_p1 == Some(r))
                    || (target_cont_digest.is_some() && target_cont_digest == Some(r))
                    || (target_ev_ref.is_some() && target_ev_ref == Some(r))
                {
                    return true;
                }
            }
        }
    }
    false
}

/// Resolve an accessible closed producer call record matching `artifact_ref` (`p1.<sha256>` or `<sha256>`).
/// `p1.` strictly matches `call.continuation.p1` verbatim (never recomputed with current `sessionId`).
pub(crate) fn find_accessible_artifact_producer<'a>(
    records: &'a BTreeMap<String, Value>,
    caller_cid: &str,
    artifact_ref: &str,
) -> Option<(&'a Value, String)> {
    if !is_valid_artifact_ref(artifact_ref) {
        return None;
    }
    let is_p1 = artifact_ref.starts_with("p1.");

    // Prefer continuation match first (exact display bytes), then evidence.artifactRef.
    for (k, v) in records {
        if !k.starts_with("call:") || !v.is_object() || !is_closed_artifact_producer(v) {
            continue;
        }
        if is_p1 {
            if v["continuation"]["p1"].as_str() == Some(artifact_ref)
                && let Some(digest) = v["continuation"]["digest"].as_str()
                && can_conversation_access_artifact(records, caller_cid, v)
            {
                return Some((v, digest.to_owned()));
            }
        } else if v["continuation"]["digest"].as_str() == Some(artifact_ref)
            && can_conversation_access_artifact(records, caller_cid, v)
        {
            return Some((v, artifact_ref.to_owned()));
        }
    }

    if !is_p1 {
        for (k, v) in records {
            if !k.starts_with("call:") || !v.is_object() || !is_closed_artifact_producer(v) {
                continue;
            }
            if v["evidence"]["artifactRef"].as_str() == Some(artifact_ref)
                && can_conversation_access_artifact(records, caller_cid, v)
            {
                return Some((v, artifact_ref.to_owned()));
            }
        }
    }

    None
}

/// Check whether `cid` has delivered inbox artifacts or its own persisted call artifacts
/// (used by the unified `read_artifact` mount predicate).
pub(crate) fn conversation_has_artifact_access_sources(
    records: &BTreeMap<String, Value>,
    cid: &str,
) -> (bool, bool) {
    let mut has_inbox = false;
    let mut has_own = false;
    let inbox_prefix = format!("conv:{cid}:inbox:");
    for (k, v) in records {
        if !has_inbox
            && k.starts_with(&inbox_prefix)
            && v["status"].as_str() == Some("delivered")
            && v["artifactRefs"]
                .as_array()
                .is_some_and(|arr| !arr.is_empty())
        {
            has_inbox = true;
        } else if !has_own
            && k.starts_with("call:")
            && v["conversationId"].as_str() == Some(cid)
            && is_closed_artifact_producer(v)
        {
            has_own = true;
        }
        if has_inbox && has_own {
            break;
        }
    }
    (has_inbox, has_own)
}

/// Align a byte offset forward to the next valid UTF-8 code-point boundary in `data`.
fn align_start_forward(data: &[u8], offset: usize) -> usize {
    let mut pos = offset.min(data.len());
    while pos < data.len() && (data[pos] & 0xC0) == 0x80 {
        pos += 1;
    }
    pos
}

/// Align a byte offset backward to a valid UTF-8 code-point boundary in `data`.
fn align_end_backward(data: &[u8], end: usize) -> usize {
    let mut pos = end.min(data.len());
    while pos > 0 && pos < data.len() && (data[pos] & 0xC0) == 0x80 {
        pos -= 1;
    }
    pos
}

/// Advance from a valid UTF-8 code-point start to the end of that single code point.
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

fn build_page_json(
    artifact_ref: &str,
    slice: &[u8],
    next_offset: usize,
    total_bytes: usize,
) -> Value {
    let text = String::from_utf8_lossy(slice);
    json!({
        "artifactRef": artifact_ref,
        "text": text,
        "nextOffset": next_offset,
        "totalBytes": total_bytes,
        "done": next_offset >= total_bytes,
    })
}

/// Binary-search self-capping page encoder guaranteeing the COMPLETE serialized JSON page
/// `{ artifactRef, text, nextOffset, totalBytes, done }` is strictly `<= max_json_bytes` UTF-8 bytes
/// (including all JSON escape expansion for `"`, `\`, `\n`, `\u00xx`), aligns UTF-8 code points,
/// and advances at least 1 complete code point whenever `start < data.len()`.
pub(crate) fn encode_artifact_page(
    data: &[u8],
    artifact_ref: &str,
    offset: usize,
    effective_limit: usize,
    max_json_bytes: usize,
) -> Value {
    let total = data.len();
    let start = align_start_forward(data, offset);
    if start >= total {
        return build_page_json(artifact_ref, &[], total, total);
    }

    let raw_end = start.saturating_add(effective_limit).min(total);
    let mut max_end = align_end_backward(data, raw_end);
    if max_end <= start {
        // `effective_limit` (e.g. 1..3) is narrower than the multibyte code point at `start`:
        // advance to the end of that single complete code point so non-EOF always progresses >= 1 char.
        max_end = next_char_boundary(data, start);
    }

    // Fast path: full window fits inside `max_json_bytes` (also handles `done: true` 1-byte drop at EOF).
    let full_page = build_page_json(artifact_ref, &data[start..max_end], max_end, total);
    if full_page.to_string().len() <= max_json_bytes {
        return full_page;
    }

    // Collect valid UTF-8 code-point boundaries in `[start..=max_end]`.
    // Because `full_page` exceeded `max_json_bytes`, any smaller boundary has `done == false`
    // (strictly monotonic serialized JSON length with respect to boundary index!).
    let mut boundaries: Vec<usize> = Vec::new();
    let mut cur = start;
    while cur < max_end {
        cur = next_char_boundary(data, cur);
        if cur < max_end {
            boundaries.push(cur);
        }
    }

    if boundaries.is_empty() {
        // Only a single code point was in `[start..max_end]` (rare unless `max_json_bytes` tiny).
        return full_page;
    }

    // Binary search for the largest boundary index whose serialized JSON <= `max_json_bytes`.
    let mut lo = 0usize;
    let mut hi = boundaries.len();
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let end = boundaries[mid];
        let cand = build_page_json(artifact_ref, &data[start..end], end, total);
        if cand.to_string().len() <= max_json_bytes {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }

    // Always advance at least 1 complete code point when `start < total`.
    let chosen_end = if lo > 0 {
        boundaries[lo - 1]
    } else {
        boundaries[0]
    };
    build_page_json(artifact_ref, &data[start..chosen_end], chosen_end, total)
}

/// Terminal `read_artifact({ artifactRef, offset?, limit? })` implementation.
/// - Invalid format / `offset > totalBytes` -> `400 invalid-arguments`
/// - Missing or unauthorized ref -> `404 artifact-not-found`
/// - Missing or corrupted backing file -> `503 artifact-unavailable`
/// - `limit > 8192` is clamped safely to `8192`.
pub(crate) fn read_artifact_slice(
    records: &BTreeMap<String, Value>,
    artifacts_dir: &Path,
    caller_cid: &str,
    artifact_ref: &str,
    offset: usize,
    limit: usize,
) -> Result<Value> {
    if !is_valid_artifact_ref(artifact_ref) {
        return Err(Error::new("invalid-arguments", 400)
            .with_details(json!({"field": "artifactRef", "artifactRef": artifact_ref})));
    }
    let (_, digest) = find_accessible_artifact_producer(records, caller_cid, artifact_ref)
        .ok_or_else(|| {
            Error::new("artifact-not-found", 404).with_details(json!({"artifactRef": artifact_ref}))
        })?;
    let bytes = read_cas_artifact_bytes_verified(artifacts_dir, &digest)?;
    if offset > bytes.len() {
        return Err(Error::new("invalid-arguments", 400).with_details(json!({
            "field": "offset",
            "offset": offset,
            "totalBytes": bytes.len(),
        })));
    }
    let effective_limit = limit.clamp(1, MAX_READ_ARTIFACT_LIMIT);
    Ok(encode_artifact_page(
        &bytes,
        artifact_ref,
        offset,
        effective_limit,
        MODEL_OUTPUT_BYTES,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encode_artifact_page_respects_8192_json_cap_under_heavy_escapes_and_cjk() {
        // Mix of quotes, backslashes, newlines, NUL control chars, and 3-byte Chinese chars.
        let pattern = "\"\\\n\x00中文测试";
        let mut buf = String::new();
        while buf.len() < 20_000 {
            buf.push_str(pattern);
        }
        let raw = buf.as_bytes();
        let p1 = producer_ref("sess-1", "call-1", "projection");

        let mut offset = 0usize;
        let mut reconstructed = String::new();
        let mut pages = 0usize;
        loop {
            let page = encode_artifact_page(raw, &p1, offset, 8192, MODEL_OUTPUT_BYTES);
            let serialized = page.to_string();
            assert!(
                serialized.len() <= MODEL_OUTPUT_BYTES,
                "page {pages} serialized to {} > {}",
                serialized.len(),
                MODEL_OUTPUT_BYTES
            );
            let text = page["text"].as_str().unwrap();
            let next_off = page["nextOffset"].as_u64().unwrap() as usize;
            let done = page["done"].as_bool().unwrap();
            assert_eq!(page["totalBytes"].as_u64().unwrap() as usize, raw.len());
            assert!(next_off > offset || done);
            reconstructed.push_str(text);
            offset = next_off;
            pages += 1;
            if done {
                break;
            }
            assert!(pages < 200, "infinite pagination guard");
        }
        assert_eq!(reconstructed, buf);

        // EOF read at offset == totalBytes
        let eof = encode_artifact_page(raw, &p1, raw.len(), 8192, MODEL_OUTPUT_BYTES);
        assert_eq!(eof["text"], json!(""));
        assert_eq!(eof["nextOffset"], json!(raw.len()));
        assert_eq!(eof["done"], json!(true));
    }

    #[test]
    fn encode_artifact_page_advances_single_multibyte_char_when_limit_smaller_than_char() {
        let s = "中文A";
        let raw = s.as_bytes();
        let p1 = producer_ref("s", "c", "projection");

        // At offset 0 ('中' is 3 bytes), limit=1 must still advance full 3-byte char!
        let p = encode_artifact_page(raw, &p1, 0, 1, MODEL_OUTPUT_BYTES);
        assert_eq!(p["text"], json!("中"));
        assert_eq!(p["nextOffset"], json!(3));
        assert_eq!(p["done"], json!(false));

        // Offset inside '中' (byte 1) aligns forward to '文' (byte 3).
        let p2 = encode_artifact_page(raw, &p1, 1, 2, MODEL_OUTPUT_BYTES);
        assert_eq!(p2["text"], json!("文"));
        assert_eq!(p2["nextOffset"], json!(6));
        assert_eq!(p2["done"], json!(false));
    }
}
