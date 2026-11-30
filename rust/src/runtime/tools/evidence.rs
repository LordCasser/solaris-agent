//! Content-addressed tool evidence persistence and strictly owner-scoped `read_artifact` slicing.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::Path;

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::errors::{Error, Result};
use crate::util::ids::new_ref;

const INLINE_EVIDENCE_BYTES: usize = 16 * 1024;
pub(crate) const DEFAULT_READ_ARTIFACT_CHARS: usize = 8_000;
const MAX_READ_ARTIFACT_CHARS: usize = 32_000;

pub(crate) fn store_evidence(value: &Value, artifacts_dir: &Path) -> Result<Value> {
    let raw = serde_json::to_vec(value).map_err(|_| Error::new("invalid-json", 400))?;
    if raw.len() <= INLINE_EVIDENCE_BYTES {
        return Ok(json!({"value": value, "bytes": raw.len()}));
    }
    let digest = format!("{:x}", Sha256::digest(&raw));
    fs::create_dir_all(artifacts_dir).map_err(|_| Error::new("storage-failed", 503))?;
    let target = artifacts_dir.join(format!("{digest}.json"));
    if !target.exists() {
        let tmp = artifacts_dir.join(format!(".ev-{}", new_ref()));
        let mut f = File::create(&tmp).map_err(|_| Error::new("storage-failed", 503))?;
        f.write_all(&raw)
            .and_then(|()| f.sync_all())
            .map_err(|_| Error::new("storage-failed", 503))?;
        drop(f);
        fs::rename(&tmp, &target).map_err(|_| {
            let _ = fs::remove_file(&tmp);
            Error::new("storage-failed", 503)
        })?;
    }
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
        let target = artifacts_dir.join(format!("{aref}.json"));
        let text = fs::read_to_string(target).map_err(|_| Error::new("artifact-unavailable", 503))?;
        let parsed: Value =
            serde_json::from_str(&text).map_err(|_| Error::new("corrupt-session", 503))?;
        return Ok(Some(parsed));
    }
    Ok(None)
}

/// P1-9: Scope artifact access strictly to producer conversation OR already-delivered inbox recipient!
pub(crate) fn can_conversation_access_artifact(
    records: &BTreeMap<String, Value>,
    caller_cid: &str,
    call_record: &Value,
) -> bool {
    if call_record["conversationId"].as_str() == Some(caller_cid) {
        return true;
    }
    let target_call_ref = call_record["callRef"].as_str();
    let target_art_ref = call_record["evidence"]["artifactRef"].as_str();
    let prefix = format!("conv:{caller_cid}:inbox:");
    for (k, v) in records {
        if !k.starts_with(&prefix) || v["status"].as_str() != Some("delivered") {
            continue;
        }
        if let Some(refs) = v["artifactRefs"].as_array() {
            for r in refs.iter().filter_map(Value::as_str) {
                if target_call_ref == Some(r) || target_art_ref == Some(r) {
                    return true;
                }
            }
        }
    }
    false
}

pub(crate) fn read_artifact_slice(
    records: &BTreeMap<String, Value>,
    artifacts_dir: &Path,
    caller_cid: &str,
    call_ref: &str,
    offset: usize,
    limit: usize,
) -> Result<Value> {
    let call_rec = records
        .get(&format!("call:{call_ref}"))
        .filter(|v| v.is_object())
        .ok_or_else(|| Error::new("artifact-not-found", 404).with_details(json!({"callRef": call_ref})))?;
    if !can_conversation_access_artifact(records, caller_cid, call_rec) {
        return Err(Error::new("artifact-forbidden", 403).with_details(json!({"callRef": call_ref})));
    }
    let val = load_evidence_value(&call_rec["evidence"], artifacts_dir)?
        .ok_or_else(|| Error::new("artifact-not-found", 404).with_details(json!({"callRef": call_ref})))?;
    let text = if let Some(s) = val.as_str() {
        s.to_owned()
    } else {
        val.to_string()
    };
    let chars: Vec<char> = text.chars().collect();
    let clamped_offset = offset.min(chars.len());
    let clamped_limit = limit.clamp(1, MAX_READ_ARTIFACT_CHARS);
    let end = (clamped_offset + clamped_limit).min(chars.len());
    let chunk: String = chars[clamped_offset..end].iter().collect();
    let has_more = end < chars.len();
    let mut res = json!({
        "callRef": call_ref,
        "offset": clamped_offset,
        "length": end - clamped_offset,
        "totalLength": chars.len(),
        "hasMore": has_more,
        "content": chunk,
    });
    if has_more {
        res["nextOffset"] = json!(end);
    }
    Ok(res)
}
