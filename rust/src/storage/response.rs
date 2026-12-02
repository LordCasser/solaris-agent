//! Private request/attempt/message/turn/payload response encoding. Journal owns publication.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::errors::{Error, Result};

const INLINE_BODY_BYTES: usize = 8192;
const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;

fn parse_ortho_message_key(id: &str) -> Option<(&str, u64)> {
    let rest = id.strip_prefix("conv:")?;
    let (cid, idx_str) = rest.split_once(":msg:")?;
    if cid.is_empty() || cid.contains(':') {
        return None;
    }
    let idx = idx_str.parse::<u64>().ok()?;
    Some((cid, idx))
}

fn parse_ortho_turn_key(id: &str) -> Option<(&str, &str)> {
    let rest = id.strip_prefix("conv:")?;
    let (cid, tid) = rest.split_once(":turn:")?;
    if cid.is_empty() || tid.is_empty() || cid.contains(':') || tid.contains(':') {
        return None;
    }
    Some((cid, tid))
}

fn is_message_id(id: &str) -> bool {
    parse_ortho_message_key(id).is_some()
}

fn is_turn_id(id: &str) -> bool {
    parse_ortho_turn_key(id).is_some()
}

/// Shallowly decode ONLY `result.{text, blocks, stop}` of a physical `request:<ref>` record
/// (reading at most 1 external `resultBody` artifact file), NEVER touching or recursing into
/// `request.messages`.
pub(super) fn decode_request_result_shallow(
    id: &str,
    value: &Value,
    path: &Path,
    artifacts_dir: Option<&Path>,
) -> Result<Value> {
    if !value.is_object() {
        return Err(corrupt());
    }
    request_ref(id, value)?;
    let result = value.get("result").filter(|r| !r.is_null()).ok_or_else(corrupt)?;
    let blocks = if let Some(descriptor) = value.get("resultBody") {
        exact_fields(result, &["stop"])?;
        read_body(path, artifacts_dir, descriptor)?
    } else {
        exact_fields(result, &["blocks", "stop"])?;
        result["blocks"].clone()
    };
    let hydrated = json!({
        "text": blocks_text(&blocks)?,
        "blocks": blocks,
        "stop": result["stop"],
    });
    validate_result(&hydrated)?;
    Ok(hydrated)
}

/// Shallowly hydrate a single physical `conv:<cid>:msg:<index>` record carrying `responseRef`
/// using the shallowly decoded `result` + `owner` metadata of `request:<responseRef>`.
pub(super) fn hydrate_single_message_shallow(
    id: &str,
    raw_msg: &Value,
    request_owner_cid: Option<&str>,
    result: &Value,
) -> Result<Value> {
    let (cid, parsed_idx) = parse_ortho_message_key(id).ok_or_else(corrupt)?;
    let index = raw_msg["index"]
        .as_u64()
        .filter(|index| *index <= MAX_SAFE_INTEGER && *index == parsed_idx)
        .ok_or_else(corrupt)?;
    let _reference = nonempty_string(&raw_msg["responseRef"])?;
    if raw_msg["role"] != "assistant" || index != parsed_idx {
        return Err(corrupt());
    }
    if request_owner_cid != Some(cid) {
        return Err(corrupt());
    }
    if raw_msg.get("content").is_some() || raw_msg.get("blocks").is_some() {
        return Err(corrupt());
    }
    validate_result(result)?;
    let mut out = raw_msg.clone();
    out["content"] = result["text"].clone();
    out["blocks"] = result["blocks"].clone();
    Ok(out)
}

/// Shallowly hydrate a single physical `conv:<cid>:turn:<tid>` record carrying `responseRef`.
pub(super) fn hydrate_single_turn_shallow(
    id: &str,
    raw_turn: &Value,
    request_owner_cid: Option<&str>,
    request_owner_tid: Option<&str>,
    result: &Value,
) -> Result<Value> {
    let (cid, tid) = parse_ortho_turn_key(id).ok_or_else(corrupt)?;
    let _reference = nonempty_string(&raw_turn["responseRef"])?;
    if raw_turn["turnId"].as_str() != Some(tid)
        || raw_turn["conversationId"].as_str() != Some(cid)
        || raw_turn["status"] != "completed"
    {
        return Err(corrupt());
    }
    if request_owner_cid != Some(cid) || request_owner_tid != Some(tid) {
        return Err(corrupt());
    }
    if raw_turn.get("output").is_some() {
        return Err(corrupt());
    }
    validate_result(result)?;
    if !matches!(result["stop"].as_str(), Some("stop" | "length")) {
        return Err(corrupt());
    }
    let mut out = raw_turn.clone();
    out["output"] = result["text"].clone();
    Ok(out)
}

/// Shallowly hydrate a single physical `attempt:<ref>` record carrying `responseRef`.
pub(super) fn hydrate_single_attempt_shallow(
    id: &str,
    raw_att: &Value,
    result: &Value,
) -> Result<Value> {
    let key = id.strip_prefix("attempt:").ok_or_else(corrupt)?;
    let number = raw_att["number"]
        .as_u64()
        .filter(|number| (1..=MAX_SAFE_INTEGER).contains(number))
        .ok_or_else(corrupt)?;
    let reference = match key.rsplit_once(':') {
        Some((reference, ordinal)) if ordinal.parse::<u64>().is_ok() => {
            if ordinal != number.to_string() {
                return Err(corrupt());
            }
            reference
        }
        _ => key,
    };
    if reference.is_empty()
        || raw_att["responseRef"].as_str() != Some(reference)
        || raw_att
            .get("requestRef")
            .is_some_and(|value| value.as_str() != Some(reference))
        || raw_att["status"] != "succeeded"
    {
        return Err(corrupt());
    }
    if raw_att.get("text").is_some()
        || raw_att.get("blocks").is_some()
        || raw_att.get("stop") != result.get("stop")
    {
        return Err(corrupt());
    }
    validate_result(result)?;
    let mut out = raw_att.clone();
    out["text"] = result["text"].clone();
    out["blocks"] = result["blocks"].clone();
    Ok(out)
}

/// Validate the entire logical batch before persisting any body files into an explicit artifacts directory.
pub(super) fn encode_with_dir(
    changes: &[Value],
    records: &BTreeMap<String, Value>,
    path: &Path,
    artifacts_dir: Option<&Path>,
) -> Result<Vec<Value>> {
    let candidate = candidate(changes, records);
    for change in changes {
        let id = change["id"].as_str().ok_or_else(corrupt)?;
        let value = &change["value"];
        if id.starts_with("request:") && value.is_object() {
            if value.get("resultBody").is_some() {
                return Err(corrupt());
            }
            if value.get("result").is_some_and(|result| !result.is_null()) {
                request_ref(id, value)?;
                validate_result(&value["result"])?;
            }
            for message in payload_messages(value) {
                let (_, result) = payload_original(value, message, &candidate)?;
                validate_message_body(message, result)?;
            }
        }
        if is_turn_id(id) && value.get("responseRef").is_some() {
            let result = turn_result(id, value, &candidate)?;
            if value.get("output") != result.get("text") {
                return Err(corrupt());
            }
        }
        if is_message_id(id) && value.get("responseRef").is_some() {
            let result = message_result(id, value, &candidate)?;
            validate_message_body(value, result)?;
        }
        if id.starts_with("attempt:") && value.get("responseRef").is_some() {
            let result = attempt_result(id, value, &candidate)?;
            if ["text", "blocks", "stop"]
                .iter()
                .any(|field| value.get(field) != result.get(field))
            {
                return Err(corrupt());
            }
        }
    }
    let mut physical = changes.to_vec();
    for change in &mut physical {
        let id = change["id"].as_str().ok_or_else(corrupt)?.to_owned();
        let value = &mut change["value"];
        if id.starts_with("request:") && value.get("result").is_some_and(|result| !result.is_null())
        {
            let result = &value["result"];
            let body = crate::util::canonical_json_bytes(&json!({"blocks": result["blocks"]}));
            let mut encoded = json!({"stop": result["stop"]});
            if body.len() <= INLINE_BODY_BYTES {
                encoded["blocks"] = result["blocks"].clone();
            } else {
                value["resultBody"] = write_body(path, artifacts_dir, &body)?;
            }
            value["result"] = encoded;
        } else if is_turn_id(&id) && value.get("responseRef").is_some() {
            value.as_object_mut().ok_or_else(corrupt)?.remove("output");
        } else if id.starts_with("attempt:") && value.get("responseRef").is_some() {
            let object = value.as_object_mut().ok_or_else(corrupt)?;
            object.remove("text");
            object.remove("blocks");
        } else if is_message_id(&id) && value.get("responseRef").is_some() {
            let object = value.as_object_mut().ok_or_else(corrupt)?;
            object.remove("content");
            object.remove("blocks");
        }
        // A request can own a result and frozen history in the same revision.
        if id.starts_with("request:") {
            for message in value
                .get_mut("messages")
                .and_then(Value::as_array_mut)
                .into_iter()
                .flatten()
            {
                if message.get("responseRef").is_some() {
                    let object = message.as_object_mut().ok_or_else(corrupt)?;
                    object.remove("content");
                    object.remove("blocks");
                }
            }
        }
    }
    Ok(physical)
}

/// Hydrate canonical requests, originals, and frozen history from an explicit artifacts directory.
pub(super) fn decode_with_dir(
    changes: &[Value],
    records: &BTreeMap<String, Value>,
    path: &Path,
    artifacts_dir: Option<&Path>,
) -> Result<Vec<Value>> {
    let mut logical = changes.to_vec();
    for change in &mut logical {
        let id = change["id"].as_str().ok_or_else(corrupt)?.to_owned();
        let value = &mut change["value"];
        if id.starts_with("request:")
            && value.is_object()
            && (value.get("result").is_some_and(|result| !result.is_null())
                || value.get("resultBody").is_some())
        {
            request_ref(&id, value)?;
            let result = &value["result"];
            let blocks = if let Some(descriptor) = value.get("resultBody") {
                exact_fields(result, &["stop"])?;
                read_body(path, artifacts_dir, descriptor)?
            } else {
                exact_fields(result, &["blocks", "stop"])?;
                result["blocks"].clone()
            };
            let result = json!({
                "text": blocks_text(&blocks)?, "blocks": blocks, "stop": result["stop"]
            });
            validate_result(&result)?;
            value
                .as_object_mut()
                .ok_or_else(corrupt)?
                .remove("resultBody");
            value["result"] = result;
        }
    }
    // Resolve original identities against all hydrated canonical requests.
    let canonical = candidate(&logical, records);
    let mut hydrated_attempts = Vec::new();
    let mut hydrated_turns = Vec::new();
    let mut hydrated_messages = Vec::new();
    for (index, change) in logical.iter().enumerate() {
        let id = change["id"].as_str().ok_or_else(corrupt)?;
        let value = &change["value"];
        if is_turn_id(id) && value.get("responseRef").is_some() {
            let result = turn_result(id, value, &canonical)?;
            if value.get("output").is_some() {
                return Err(corrupt());
            }
            hydrated_turns.push((index, result["text"].clone()));
        }
        if is_message_id(id) && value.get("responseRef").is_some() {
            let result = message_result(id, value, &canonical)?;
            if value.get("content").is_some() || value.get("blocks").is_some() {
                return Err(corrupt());
            }
            hydrated_messages.push((index, result["text"].clone(), result["blocks"].clone()));
        }
        if id.starts_with("attempt:") && value.get("responseRef").is_some() {
            let result = attempt_result(id, value, &canonical)?;
            if value.get("text").is_some()
                || value.get("blocks").is_some()
                || value.get("stop") != result.get("stop")
            {
                return Err(corrupt());
            }
            hydrated_attempts.push((index, result["text"].clone(), result["blocks"].clone()));
        }
    }
    for (index, text) in hydrated_turns {
        logical[index]["value"]["output"] = text;
    }
    for (index, text, blocks) in hydrated_attempts {
        logical[index]["value"]["text"] = text;
        logical[index]["value"]["blocks"] = blocks;
    }
    for (index, text, blocks) in hydrated_messages {
        logical[index]["value"]["content"] = text;
        logical[index]["value"]["blocks"] = blocks;
    }
    // Frozen history depends on fully hydrated originals, regardless of batch order.
    let candidate = candidate(&logical, records);
    let mut hydrated_payloads = Vec::new();
    for (index, change) in logical.iter().enumerate() {
        let id = change["id"].as_str().ok_or_else(corrupt)?;
        let value = &change["value"];
        if id.starts_with("request:") {
            for (ordinal, message) in value["messages"]
                .as_array()
                .into_iter()
                .flatten()
                .enumerate()
            {
                if message.get("responseRef").is_some() {
                    if message.get("content").is_some() || message.get("blocks").is_some() {
                        return Err(corrupt());
                    }
                    let (original, _) = payload_original(value, message, &candidate)?;
                    hydrated_payloads.push((index, ordinal, original.clone()));
                }
            }
        }
    }
    for (index, ordinal, message) in hydrated_payloads {
        logical[index]["value"]["messages"][ordinal] = message;
    }
    Ok(logical)
}

fn candidate<'a>(
    changes: &'a [Value],
    records: &'a BTreeMap<String, Value>,
) -> BTreeMap<&'a str, &'a Value> {
    let mut candidate: BTreeMap<_, _> = records
        .iter()
        .map(|(id, value)| (id.as_str(), value))
        .collect();
    for change in changes {
        if let Some(id) = change["id"].as_str() {
            candidate.insert(id, &change["value"]);
        }
    }
    candidate
}

fn exact_fields(value: &Value, fields: &[&str]) -> Result<()> {
    let object = value.as_object().ok_or_else(corrupt)?;
    if object.len() != fields.len() || fields.iter().any(|field| !object.contains_key(*field)) {
        return Err(corrupt());
    }
    Ok(())
}

fn blocks_text(blocks: &Value) -> Result<String> {
    let blocks = blocks.as_array().ok_or_else(corrupt)?;
    let mut text = String::new();
    for block in blocks {
        let obj = block.as_object().ok_or_else(corrupt)?;
        let content = block["text"].as_str().ok_or_else(corrupt)?;
        match block["type"].as_str() {
            Some("text") => {
                exact_fields(block, &["type", "text"])?;
                text.push_str(content);
            }
            Some("reasoning") => {
                for (k, v) in obj {
                    match k.as_str() {
                        "type" | "text" => {}
                        "signature"
                        | "redactedData"
                        | "encryptedContent"
                        | "reasoningId"
                        | "reasoningSummary" => {
                            if !v.as_str().is_some_and(|s| !s.is_empty()) {
                                return Err(corrupt());
                            }
                        }
                        "reasoningFormat" => {
                            if !matches!(v.as_str(), Some("content" | "summary")) {
                                return Err(corrupt());
                            }
                        }
                        _ => return Err(corrupt()),
                    }
                }
            }
            _ => return Err(corrupt()),
        }
    }
    Ok(text)
}

fn validate_result(result: &Value) -> Result<()> {
    exact_fields(result, &["text", "blocks", "stop"])?;
    if !matches!(result["stop"].as_str(), Some("stop" | "tools" | "length"))
        || result["text"].as_str() != Some(blocks_text(&result["blocks"])?.as_str())
    {
        return Err(corrupt());
    }
    Ok(())
}

fn request_ref<'a>(id: &'a str, value: &Value) -> Result<&'a str> {
    let reference = id.strip_prefix("request:").ok_or_else(corrupt)?;
    if reference.is_empty()
        || value
            .get("requestRef")
            .is_some_and(|value| value.as_str() != Some(reference))
    {
        return Err(corrupt());
    }
    Ok(reference)
}

fn attempt_result<'a>(
    id: &str,
    value: &Value,
    candidate: &BTreeMap<&str, &'a Value>,
) -> Result<&'a Value> {
    let key = id.strip_prefix("attempt:").ok_or_else(corrupt)?;
    let number = value["number"]
        .as_u64()
        .filter(|number| (1..=MAX_SAFE_INTEGER).contains(number))
        .ok_or_else(corrupt)?;
    let reference = match key.rsplit_once(':') {
        Some((reference, ordinal)) if ordinal.parse::<u64>().is_ok() => {
            if ordinal != number.to_string() {
                return Err(corrupt());
            }
            reference
        }
        _ => key,
    };
    if reference.is_empty()
        || value["responseRef"].as_str() != Some(reference)
        || value
            .get("requestRef")
            .is_some_and(|value| value.as_str() != Some(reference))
        || value["status"] != "succeeded"
    {
        return Err(corrupt());
    }
    let request_key = format!("request:{reference}");
    let request = candidate.get(request_key.as_str()).ok_or_else(corrupt)?;
    request_ref(&request_key, request)?;
    let result = &request["result"];
    validate_result(result)?;
    Ok(result)
}

/// Check terminal ownership on an orthogonal `conv:<cid>:turn:<tid>` record; Session owns completion.
fn turn_result<'a>(
    id: &str,
    value: &Value,
    candidate: &BTreeMap<&str, &'a Value>,
) -> Result<&'a Value> {
    let (cid, tid) = parse_ortho_turn_key(id).ok_or_else(corrupt)?;
    let reference = nonempty_string(&value["responseRef"])?;
    if value["turnId"].as_str() != Some(tid)
        || value["conversationId"].as_str() != Some(cid)
        || value["status"] != "completed"
    {
        return Err(corrupt());
    }
    let request_key = format!("request:{reference}");
    let request = candidate.get(request_key.as_str()).ok_or_else(corrupt)?;
    request_ref(&request_key, request)?;
    let owner = &request["owner"];
    if owner["conversationId"].as_str() != Some(cid) || owner["turnId"].as_str() != Some(tid) {
        return Err(corrupt());
    }
    let result = &request["result"];
    validate_result(result)?;
    if !matches!(result["stop"].as_str(), Some("stop" | "length")) {
        return Err(corrupt());
    }
    Ok(result)
}

/// Resolve an explicit orthogonal `conv:<cid>:msg:<index>` assistant message reference.
fn message_result<'a>(
    id: &str,
    value: &Value,
    candidate: &BTreeMap<&str, &'a Value>,
) -> Result<&'a Value> {
    let (cid, parsed_idx) = parse_ortho_message_key(id).ok_or_else(corrupt)?;
    let index = value["index"]
        .as_u64()
        .filter(|index| *index <= MAX_SAFE_INTEGER && *index == parsed_idx)
        .ok_or_else(corrupt)?;
    let reference = nonempty_string(&value["responseRef"])?;
    if value["role"] != "assistant" || index != parsed_idx {
        return Err(corrupt());
    }
    let request_key = format!("request:{reference}");
    let request = candidate.get(request_key.as_str()).ok_or_else(corrupt)?;
    request_ref(&request_key, request)?;
    let owner = &request["owner"];
    if owner["conversationId"].as_str() != Some(cid) {
        return Err(corrupt());
    }
    let result = &request["result"];
    validate_result(result)?;
    Ok(result)
}

fn payload_messages(request: &Value) -> impl Iterator<Item = &Value> {
    request["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|message| message.get("responseRef").is_some())
}

fn validate_message_body(message: &Value, result: &Value) -> Result<()> {
    if message.get("content") != result.get("text") || message.get("blocks") != result.get("blocks")
    {
        return Err(corrupt());
    }
    Ok(())
}

/// Bind frozen `request.messages` history item to its orthogonal `conv:<cid>:msg:<index>` original.
fn payload_original<'a>(
    request: &Value,
    message: &Value,
    candidate: &BTreeMap<&str, &'a Value>,
) -> Result<(&'a Value, &'a Value)> {
    let owner = request["owner"].as_object().ok_or_else(corrupt)?;
    let cid = owner
        .get("conversationId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty() && !s.contains(':'))
        .ok_or_else(corrupt)?;
    let idx = message["index"]
        .as_u64()
        .filter(|n| *n <= MAX_SAFE_INTEGER)
        .ok_or_else(corrupt)?;
    let message_key = format!("conv:{cid}:msg:{idx}");
    let result = message_result(&message_key, message, candidate)?;
    let original = *candidate.get(message_key.as_str()).ok_or_else(corrupt)?;
    let expected = original.as_object().ok_or_else(corrupt)?;
    let actual = message.as_object().ok_or_else(corrupt)?;
    if !expected
        .keys()
        .chain(actual.keys())
        .filter(|key| !matches!(key.as_str(), "content" | "blocks"))
        .all(|key| expected.get(key) == actual.get(key))
    {
        return Err(corrupt());
    }
    validate_message_body(original, result)?;
    Ok((original, result))
}

fn nonempty_string(value: &Value) -> Result<&str> {
    value
        .as_str()
        .filter(|value| !value.is_empty())
        .ok_or_else(corrupt)
}

#[cfg(test)]
fn body_path(path: &Path, digest: &str) -> PathBuf {
    body_path_in(path, None, digest)
}

fn body_path_in(path: &Path, artifacts_dir: Option<&Path>, digest: &str) -> PathBuf {
    let dir = match artifacts_dir {
        Some(dir) => dir.to_path_buf(),
        None => path.with_file_name(format!(
            "{}.artifacts",
            path.file_stem().unwrap_or_default().to_string_lossy()
        )),
    };
    dir.join(format!("{digest}.json"))
}

fn digest(body: &[u8]) -> String {
    format!("{:x}", Sha256::digest(body))
}

fn sync_directory(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        File::open(path)?.sync_all()
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(())
    }
}

fn write_body(path: &Path, artifacts_dir: Option<&Path>, body: &[u8]) -> Result<Value> {
    let hash = digest(body);
    let target = body_path_in(path, artifacts_dir, &hash);
    let directory = target.parent().ok_or_else(storage_failed)?;
    let mut temporary = None;
    let written = (|| -> io::Result<()> {
        fs::create_dir_all(directory)?;
        sync_directory(
            directory
                .parent()
                .filter(|path| !path.as_os_str().is_empty())
                .unwrap_or(Path::new(".")),
        )?;
        match File::open(&target) {
            Ok(file) => {
                let existing = fs::read(&target)?;
                if existing.len() != body.len() || digest(&existing) != hash {
                    return Err(io::Error::other("response body address mismatch"));
                }
                #[cfg(unix)]
                file.sync_all()?;
                #[cfg(not(unix))]
                drop(file);
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let (temp, mut file) = create_temporary(directory, &hash)?;
                temporary = Some(temp.clone());
                body_write(&mut file, body)?;
                body_sync(&file)?;
                // Close writable handle before rename so Windows never fails with ERROR_SHARING_VIOLATION.
                drop(file);
                fs::rename(&temp, &target)?;
                temporary = None;
            }
            Err(error) => return Err(error),
        }
        sync_directory(directory)
    })();
    if let Some(temporary) = temporary {
        // Only the private file created above is eligible for cleanup.
        let _ = fs::remove_file(temporary);
    }
    written.map_err(|_| storage_failed())?;
    Ok(json!({"artifactRef": hash, "bytes": body.len()}))
}

fn create_temporary(directory: &Path, hash: &str) -> io::Result<(PathBuf, File)> {
    for suffix in 0..1024 {
        let path = directory.join(format!(".response-{hash}-{}-{suffix}", std::process::id()));
        match OpenOptions::new().write(true).create_new(true).open(&path) {
            Ok(file) => return Ok((path, file)),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::other("no available response temporary file"))
}

fn body_write(file: &mut File, body: &[u8]) -> io::Result<()> {
    #[cfg(test)]
    fail_body_at(BodyFailure::Write)?;
    file.write_all(body)
}

fn body_sync(file: &File) -> io::Result<()> {
    #[cfg(test)]
    fail_body_at(BodyFailure::Sync)?;
    file.sync_all()
}

#[cfg(test)]
thread_local! {
    static BODY_READ_BYTES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// 测试观察:自上次重置以来,正文附件实际读入的字节数。
#[cfg(test)]
pub(crate) fn reset_body_read_bytes() {
    BODY_READ_BYTES.with(|cell| cell.set(0));
}

/// 测试观察:见 [`reset_body_read_bytes`]。
#[cfg(test)]
pub(crate) fn body_read_bytes() -> u64 {
    BODY_READ_BYTES.with(|cell| cell.get())
}

fn read_body(path: &Path, artifacts_dir: Option<&Path>, descriptor: &Value) -> Result<Value> {
    exact_fields(descriptor, &["artifactRef", "bytes"])?;
    let hash = descriptor["artifactRef"]
        .as_str()
        .filter(|hash| {
            hash.len() == 64
                && hash
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        })
        .ok_or_else(corrupt)?;
    let bytes = descriptor["bytes"]
        .as_u64()
        .filter(|bytes| *bytes <= MAX_SAFE_INTEGER)
        .ok_or_else(corrupt)?;
    let body = fs::read(body_path_in(path, artifacts_dir, hash)).map_err(|_| corrupt())?;
    #[cfg(test)]
    BODY_READ_BYTES.with(|cell| cell.set(cell.get().saturating_add(body.len() as u64)));
    if body.len() as u64 != bytes || digest(&body) != hash {
        return Err(corrupt());
    }
    let value: Value = serde_json::from_slice(&body).map_err(|_| corrupt())?;
    exact_fields(&value, &["blocks"])?;
    blocks_text(&value["blocks"])?;
    Ok(value["blocks"].clone())
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}

fn storage_failed() -> Error {
    Error::new("storage-failed", 503)
}

#[cfg(test)]
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum BodyFailure {
    Write,
    Sync,
}

#[cfg(test)]
pub(crate) struct BodyFailureGuard(
    Option<BodyFailure>,
    std::marker::PhantomData<std::rc::Rc<()>>,
);

#[cfg(test)]
impl Drop for BodyFailureGuard {
    fn drop(&mut self) {
        BODY_FAILURE.with(|failure| failure.set(self.0));
    }
}

#[cfg(test)]
pub(crate) fn fail_body(failure: BodyFailure) -> BodyFailureGuard {
    let previous = BODY_FAILURE.with(|point| point.replace(Some(failure)));
    BodyFailureGuard(previous, std::marker::PhantomData)
}

#[cfg(test)]
thread_local! {
    static BODY_FAILURE: std::cell::Cell<Option<BodyFailure>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
fn fail_body_at(point: BodyFailure) -> io::Result<()> {
    if BODY_FAILURE.with(|failure| failure.get() == Some(point)) {
        return Err(io::Error::other("injected response body failure"));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
#[cfg(test)]
mod tests_message;
#[cfg(test)]
mod tests_payload;
#[cfg(test)]
mod tests_terminal;
