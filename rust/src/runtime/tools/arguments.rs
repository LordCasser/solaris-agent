//! Tool argument byte bounds (1 MiB raw limit, 64 KiB artifact offloading).

use std::fs::{self, File};
use std::io::Write;
use std::path::Path;

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::errors::{Error, Result};
use crate::util::ids::new_ref;

pub(crate) const MAX_RAW_ARGUMENTS_BYTES: usize = 1024 * 1024;
pub(crate) const INLINE_ARGUMENT_BYTES: usize = 64 * 1024;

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
    let Ok(bytes) = serde_json::to_vec(prepared) else {
        return Value::Null;
    };
    if bytes.len() <= INLINE_ARGUMENT_BYTES {
        return prepared.clone();
    }
    write_artifact_bytes(artifacts_dir, &bytes).unwrap_or(Value::Null)
}

pub(crate) fn resolve_prepared_reference(value: &Value, artifacts_dir: &Path) -> Result<Value> {
    if let Some(obj) = value.as_object()
        && obj.len() == 2
        && let (Some(aref), Some(_)) = (obj.get("artifactRef").and_then(Value::as_str), obj.get("bytes"))
    {
        let target = artifacts_dir.join(format!("{aref}.json"));
        let text = fs::read_to_string(target).map_err(|_| Error::new("artifact-unavailable", 503))?;
        return serde_json::from_str(&text).map_err(|_| Error::new("corrupt-session", 503));
    }
    Ok(value.clone())
}
