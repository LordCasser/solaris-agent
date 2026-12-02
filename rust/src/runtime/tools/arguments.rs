//! Tool argument byte bounds (1 MiB raw limit, 64 KiB artifact offloading).

use std::fs::{self, File};
use std::io::Write;
use std::path::Path;

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::errors::{Error, Result};
use crate::records::summary::{INLINE_ARGUMENT_BYTES, parse_offload_stub};
use crate::util::ids::new_ref;

pub(crate) const MAX_RAW_ARGUMENTS_BYTES: usize = 1024 * 1024;

pub(crate) fn is_oversized_raw_arguments(raw: &str) -> bool {
    raw.len() > MAX_RAW_ARGUMENTS_BYTES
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
    if raw.len() <= INLINE_ARGUMENT_BYTES {
        return Ok(Value::String(raw.to_owned()));
    }
    let bytes = serde_json::to_vec(&json!({"raw": raw})).map_err(|_| Error::new("invalid-json", 400))?;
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
}
