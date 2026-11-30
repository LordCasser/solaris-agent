//! Private request/attempt/message/turn/payload/cache response encoding. Journal owns publication.

use std::collections::{BTreeMap, BTreeSet};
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
    id.starts_with("message:") || parse_ortho_message_key(id).is_some()
}

fn is_turn_id(id: &str) -> bool {
    id.starts_with("turn:") || parse_ortho_turn_key(id).is_some()
}

/// Validate the entire logical batch before persisting any body files.
#[cfg_attr(not(test), allow(dead_code))]
pub(super) fn encode(
    changes: &[Value],
    records: &BTreeMap<String, Value>,
    path: &Path,
    snapshot: impl Fn(Option<&BTreeSet<u64>>, Option<u64>) -> BTreeMap<String, Value>,
) -> Result<Vec<Value>> {
    encode_with_dir(changes, records, path, None, snapshot)
}

/// Validate the entire logical batch before persisting any body files into an explicit artifacts directory.
pub(super) fn encode_with_dir(
    changes: &[Value],
    records: &BTreeMap<String, Value>,
    path: &Path,
    artifacts_dir: Option<&Path>,
    snapshot: impl Fn(Option<&BTreeSet<u64>>, Option<u64>) -> BTreeMap<String, Value>,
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
        if id == "workflow" {
            for (key, entry) in cache_entries(value) {
                validate_cache_entry(key, entry, value, &candidate, &snapshot)?;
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
            let body =
                serde_json::to_vec(&json!({"blocks": result["blocks"]})).map_err(|_| corrupt())?;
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
        if id == "workflow" {
            for entry in value
                .get_mut("requests")
                .and_then(Value::as_object_mut)
                .into_iter()
                .flat_map(|entries| entries.values_mut())
            {
                if entry.is_object() && entry.get("responseRef").is_some() {
                    entry.as_object_mut().ok_or_else(corrupt)?.remove("text");
                }
            }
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

/// Hydrate canonical requests, originals, frozen history, then explicit direct caches.
#[cfg_attr(not(test), allow(dead_code))]
pub(super) fn decode(
    changes: &[Value],
    records: &BTreeMap<String, Value>,
    path: &Path,
    snapshot: impl Fn(Option<&BTreeSet<u64>>, Option<u64>) -> BTreeMap<String, Value>,
) -> Result<Vec<Value>> {
    decode_with_dir(changes, records, path, None, snapshot)
}

/// Hydrate canonical requests, originals, frozen history, then explicit direct caches from an explicit artifacts directory.
pub(super) fn decode_with_dir(
    changes: &[Value],
    records: &BTreeMap<String, Value>,
    path: &Path,
    artifacts_dir: Option<&Path>,
    snapshot: impl Fn(Option<&BTreeSet<u64>>, Option<u64>) -> BTreeMap<String, Value>,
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
    // Cache identity includes the full logical entry, so restore text before checking inheritance.
    let candidate = self::candidate(&logical, records);
    let mut hydrated_caches = Vec::new();
    for (index, change) in logical.iter().enumerate() {
        if change["id"] != "workflow" {
            continue;
        }
        let workflow = &change["value"];
        for (key, entry) in cache_entries(workflow) {
            if entry.get("text").is_some() {
                return Err(corrupt());
            }
            let reference = nonempty_string(&entry["responseRef"])?;
            let request_key = format!("request:{reference}");
            let request = candidate.get(request_key.as_str()).ok_or_else(corrupt)?;
            let mut hydrated = entry.clone();
            hydrated["text"] = request["result"]["text"].clone();
            validate_cache_entry(key, &hydrated, workflow, &candidate, &snapshot)?;
            hydrated_caches.push((index, key.to_owned(), hydrated));
        }
    }
    for (index, key, entry) in hydrated_caches {
        logical[index]["value"]["requests"][key] = entry;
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
                        "signature" | "redactedData" | "encryptedContent" | "reasoningId" => {
                            if !v.is_string() {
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

/// Check terminal ownership only; Session decides whether a turn may complete.
fn turn_result<'a>(
    id: &str,
    value: &Value,
    candidate: &BTreeMap<&str, &'a Value>,
) -> Result<&'a Value> {
    if let Some((cid, tid)) = parse_ortho_turn_key(id) {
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
        return Ok(result);
    }

    let turn = nonempty_string(&value["turnId"])?;
    let submission = nonempty_string(&value["requestId"])?;
    let reference = nonempty_string(&value["responseRef"])?;
    if id.strip_prefix("turn:") != Some(turn) || value["status"] != "completed" {
        return Err(corrupt());
    }
    let request_key = format!("request:{reference}");
    let request = candidate.get(request_key.as_str()).ok_or_else(corrupt)?;
    request_ref(&request_key, request)?;
    let owner = &request["owner"];
    let (source_key, _) = source_identity(request)?;
    if request["purpose"] != "answer"
        || owner["turnId"].as_str() != Some(turn)
        || owner["submissionId"].as_str() != Some(submission)
        || owner["conversationKey"] != "conversation:main"
        || source_key != "conversation:main"
    {
        return Err(corrupt());
    }
    let result = &request["result"];
    validate_result(result)?;
    if result["stop"] != "stop" {
        return Err(corrupt());
    }
    Ok(result)
}

/// Resolve only an explicit original message reference against its frozen lifecycle.
fn message_result<'a>(
    id: &str,
    value: &Value,
    candidate: &BTreeMap<&str, &'a Value>,
) -> Result<&'a Value> {
    if let Some((cid, parsed_idx)) = parse_ortho_message_key(id) {
        let index = value["index"]
            .as_u64()
            .filter(|index| *index == parsed_idx)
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
        return Ok(result);
    }

    let key = id.strip_prefix("message:").ok_or_else(corrupt)?;
    let (cid, ordinal) = key.rsplit_once(':').ok_or_else(corrupt)?;
    let index = value["index"]
        .as_u64()
        .filter(|index| *index <= MAX_SAFE_INTEGER)
        .ok_or_else(corrupt)?;
    let reference = nonempty_string(&value["responseRef"])?;
    let turn = nonempty_string(&value["turnId"])?;
    if cid.is_empty() || ordinal != index.to_string() || value["role"] != "assistant" {
        return Err(corrupt());
    }
    let request_key = format!("request:{reference}");
    let request = candidate.get(request_key.as_str()).ok_or_else(corrupt)?;
    request_ref(&request_key, request)?;
    let owner = &request["owner"];
    let submission = nonempty_string(&owner["submissionId"])?;
    let owner_turn = nonempty_string(&owner["turnId"])?;
    let owner_key = nonempty_string(&owner["conversationKey"])?;
    let (source_key, source_cid) = source_identity(request)?;
    if request["purpose"] != "answer"
        || source_key != owner_key
        || source_cid != cid
        || owner_turn != turn
        || value
            .get("requestId")
            .is_some_and(|value| value.as_str() != Some(submission))
    {
        return Err(corrupt());
    }
    let result = &request["result"];
    validate_result(result)?;
    Ok(result)
}

fn source_identity(request: &Value) -> Result<(&str, &str)> {
    let source = &request["historySource"];
    Ok((
        nonempty_string(&source["conversationKey"])?,
        nonempty_string(&source["conversationId"])?,
    ))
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

/// Bind frozen history to the actual original, without rebinding it to the new owner.
fn payload_original<'a>(
    request: &Value,
    message: &Value,
    candidate: &BTreeMap<&str, &'a Value>,
) -> Result<(&'a Value, &'a Value)> {
    let source = source_identity(request)?;
    let message_key = format!("message:{}:{}", source.1, message["index"]);
    // This is the sole rule for the original answer's CID/index/turn/input identity.
    let result = message_result(&message_key, message, candidate)?;
    let request_key = format!("request:{}", nonempty_string(&message["responseRef"])?);
    let original_request = candidate.get(request_key.as_str()).ok_or_else(corrupt)?;
    if source_identity(original_request)? != source {
        return Err(corrupt());
    }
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

fn cache_entries(workflow: &Value) -> impl Iterator<Item = (&str, &Value)> {
    workflow
        .get("requests")
        .and_then(Value::as_object)
        .into_iter()
        .flat_map(|entries| entries.iter())
        .filter(|(_, entry)| entry.is_object() && entry.get("responseRef").is_some())
        .map(|(key, entry)| (key.as_str(), entry))
}

/// Validate direct cache integrity; current execution eligibility remains with Session.
fn validate_cache_entry(
    key: &str,
    entry: &Value,
    workflow: &Value,
    candidate: &BTreeMap<&str, &Value>,
    snapshot: &impl Fn(Option<&BTreeSet<u64>>, Option<u64>) -> BTreeMap<String, Value>,
) -> Result<()> {
    let reference = nonempty_string(&entry["responseRef"])?;
    if entry["status"] != "completed" {
        return Err(corrupt());
    }
    let request_key = format!("request:{reference}");
    let request = candidate.get(request_key.as_str()).ok_or_else(corrupt)?;
    request_ref(&request_key, request)?;
    let result = &request["result"];
    validate_result(result)?;
    if result["stop"] != "stop" || entry.get("text") != result.get("text") {
        return Err(corrupt());
    }
    let kind = candidate
        .get("session")
        .and_then(|session| session["kind"].as_str())
        .ok_or_else(corrupt)?;
    let origin = match kind {
        "workflow" => "investigation",
        "loop" => "loop-round",
        _ => return Err(corrupt()),
    };
    let input_ref = nonempty_string(&workflow["inputRef"])?;
    let input_key = format!("input:{input_ref}");
    let input = candidate.get(input_key.as_str()).ok_or_else(corrupt)?;
    if input["requestId"].as_str() != Some(input_ref) {
        return Err(corrupt());
    }
    if kind == "loop" {
        let input_round = positive_safe_integer(&input["round"])?;
        if input_round != positive_safe_integer(&workflow["round"])? {
            return Err(corrupt());
        }
    }
    let owner = request["owner"].as_object().ok_or_else(corrupt)?;
    let submission = nonempty_string(owner.get("submissionId").ok_or_else(corrupt)?)?;
    if request["purpose"] != "answer"
        || request["origin"] != origin
        || owner.contains_key("turnId")
        || owner.contains_key("conversationKey")
    {
        return Err(corrupt());
    }
    if submission != input_ref {
        inherited_cache(key, entry, input, candidate, snapshot)?;
    }
    Ok(())
}

fn positive_safe_integer(value: &Value) -> Result<u64> {
    value
        .as_u64()
        .filter(|number| (1..=MAX_SAFE_INTEGER).contains(number))
        .ok_or_else(corrupt)
}

fn inherited_cache(
    key: &str,
    entry: &Value,
    input: &Value,
    candidate: &BTreeMap<&str, &Value>,
    snapshot: &impl Fn(Option<&BTreeSet<u64>>, Option<u64>) -> BTreeMap<String, Value>,
) -> Result<()> {
    let continuation = &input["continuation"];
    let source_ref = nonempty_string(&continuation["requestId"])?;
    let head = nonempty_string(&continuation["head"])?;
    let branch_id = nonempty_string(&input["branchId"])?;
    // Only cross-input references need an owned record map for the pure timeline interpreter.
    let records = candidate
        .iter()
        .map(|(id, value)| ((*id).to_owned(), (*value).clone()))
        .collect();
    let index = crate::records::timeline::checked_timeline(&records)?;
    let branch = index.branches.get(branch_id).ok_or_else(corrupt)?;
    if branch.base_head != head {
        return Err(corrupt());
    }
    let range = crate::records::timeline::visible(&index, Some(branch_id), Some(head))?
        .ok_or_else(corrupt)?;
    let source = snapshot(range.seqs.as_ref(), range.until_seq);
    let source_workflow = source.get("workflow").ok_or_else(corrupt)?;
    let source_input_key = format!("input:{source_ref}");
    let source_input = source.get(&source_input_key).ok_or_else(corrupt)?;
    if source_input["requestId"].as_str() != Some(source_ref)
        || source_workflow["inputRef"].as_str() != Some(source_ref)
        || source_workflow
            .get("requests")
            .and_then(|entries| entries.get(key))
            != Some(entry)
    {
        return Err(corrupt());
    }
    Ok(())
}

fn nonempty_string(value: &Value) -> Result<&str> {
    value
        .as_str()
        .filter(|value| !value.is_empty())
        .ok_or_else(corrupt)
}

#[cfg_attr(not(test), allow(dead_code))]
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
#[path = "response_terminal_tests.rs"]
mod response_terminal_tests;

#[cfg(test)]
#[path = "response_cache_tests.rs"]
mod response_cache_tests;

#[cfg(test)]
#[path = "response_message_tests.rs"]
mod response_message_tests;

#[cfg(test)]
#[path = "response_payload_tests.rs"]
mod response_payload_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::Journal;
    use std::collections::BTreeSet;

    fn result(blocks: Value) -> Value {
        json!({"text": blocks_text(&blocks).unwrap(), "blocks": blocks, "stop": "stop"})
    }

    fn small_result() -> Value {
        result(json!([
            {"type": "reasoning", "text": "私有🧠\n"},
            {"type": "text", "text": ""},
            {"type": "text", "text": "A\"\\\n"},
            {"type": "reasoning", "text": ""},
            {"type": "text", "text": "é界🦀"}
        ]))
    }

    fn large_result() -> Value {
        result(json!([
            {"type": "text", "text": "界\"\\\n".repeat(37_500)},
            {"type": "reasoning", "text": "thought 🧠".repeat(12_000)},
            {"type": "text", "text": "界\"\\\n".repeat(37_500)}
        ]))
    }

    fn request(reference: &str, result: &Value) -> Value {
        json!({"id": format!("request:{reference}"), "value": {
            "requestRef": reference, "model": "provider/model", "result": result
        }})
    }

    fn attempt(reference: &str, result: &Value) -> Value {
        json!({"id": format!("attempt:{reference}:1"), "value": {
            "requestRef": reference, "responseRef": reference, "number": 1,
            "status": "succeeded", "text": result["text"], "blocks": result["blocks"],
            "stop": result["stop"], "usage": {"inputTokens": 3},
            "finalFields": ["inputTokens"], "toolCalls": [{"id": "call-1"}]
        }})
    }

    fn row(path: &Path) -> Value {
        let bytes = fs::read(path).unwrap();
        serde_json::from_slice(bytes.split(|byte| *byte == b'\n').next().unwrap()).unwrap()
    }

    fn assert_corrupt(path: &Path) {
        let before = fs::read(path).unwrap();
        assert_eq!(Journal::open(path).err().unwrap().code, "corrupt-session");
        assert_eq!(
            fs::read(path).unwrap(),
            before,
            "failed open must not alter journal bytes"
        );
    }

    #[test]
    fn response_same_batch_both_orders_and_later_reference_keep_exact_logical_versions() {
        for attempt_first in [true, false] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            let mut journal = Journal::open(&path).unwrap();
            let response = small_result();
            let mut changes = vec![request("r", &response), attempt("r", &response)];
            if attempt_first {
                changes.reverse();
            }
            let original = changes.clone();
            journal.append(&changes).unwrap();
            assert_eq!(changes, original);
            let expected = journal.records().clone();
            let order = journal.order().to_vec();
            assert_eq!(
                order,
                changes
                    .iter()
                    .map(|change| change["id"].as_str().unwrap().to_owned())
                    .collect::<Vec<_>>()
            );
            assert_eq!(journal.snapshot(None, None), expected);
            assert_eq!(
                journal.snapshot(Some(&BTreeSet::from([1])), Some(1)),
                expected
            );
            assert_eq!(
                journal.versions("request:r", None),
                vec![(1, request("r", &response)["value"].clone())]
            );
            assert_eq!(
                journal.versions("attempt:r:1", None),
                vec![(1, attempt("r", &response)["value"].clone())]
            );
            let first = journal.snapshot(None, Some(1));
            let mut changed = journal.versions("request:r", None);
            changed[0].1["result"]["blocks"][0]["text"] = json!("changed clone");
            assert_eq!(journal.snapshot(None, Some(1)), first);
            let physical = row(&path);
            let physical_request = physical["changes"]
                .as_array()
                .unwrap()
                .iter()
                .find(|change| change["id"] == "request:r")
                .unwrap();
            assert_eq!(
                physical_request["value"]["result"],
                json!({"blocks": response["blocks"], "stop": "stop"})
            );
            let physical_attempt = physical["changes"]
                .as_array()
                .unwrap()
                .iter()
                .find(|change| change["id"] == "attempt:r:1")
                .unwrap();
            assert!(physical_attempt["value"].get("text").is_none());
            assert!(physical_attempt["value"].get("blocks").is_none());
            assert_eq!(
                physical_attempt["value"]["usage"],
                json!({"inputTokens": 3})
            );
            let mut next = attempt("r", &response);
            next["id"] = json!("attempt:r:2");
            next["value"]["number"] = json!(2);
            journal.append(&[next]).unwrap();
            let latest = journal.snapshot(None, None);
            assert_eq!(journal.snapshot(None, Some(1)), first);
            journal.close();
            let cold = Journal::open(&path).unwrap();
            assert_eq!(cold.records(), &latest);
            assert_eq!(cold.snapshot(None, Some(1)), first);
            assert_eq!(cold.order()[..2], order);
            assert_eq!(
                cold.versions("request:r", None),
                journal.versions("request:r", None)
            );
            assert_eq!(
                cold.versions("attempt:r:2", None),
                journal.versions("attempt:r:2", None)
            );
        }
    }

    #[test]
    fn response_large_unicode_body_has_one_canonical_copy_and_queries_need_no_io() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Journal::open(&path).unwrap();
        let response = large_result();
        assert_eq!(response["text"].as_str().unwrap().chars().count(), 300_000);
        let changes = vec![attempt("large", &response), request("large", &response)];
        assert!(serde_json::to_vec(&changes).unwrap().len() > 1024 * 1024);
        journal.append(&changes).unwrap();
        let logical = journal.snapshot(None, None);
        let versions = journal.versions("request:large", None);
        let order = journal.order().to_vec();
        let physical = row(&path);
        let encoded_request = &physical["changes"][1]["value"];
        assert_eq!(encoded_request["result"], json!({"stop": "stop"}));
        let descriptor = &encoded_request["resultBody"];
        let artifact = body_path(&path, descriptor["artifactRef"].as_str().unwrap());
        let body = fs::read(&artifact).unwrap();
        assert_eq!(body.len() as u64, descriptor["bytes"].as_u64().unwrap());
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            json!({"blocks": response["blocks"]})
        );
        assert_eq!(fs::read_dir(artifact.parent().unwrap()).unwrap().count(), 1);
        assert!(fs::read(&path).unwrap().len() < 1024);
        journal.close();
        let mut cold = Journal::open(&path).unwrap();
        assert_eq!(cold.records(), &logical);
        assert_eq!(cold.order(), order);
        assert_eq!(cold.versions("request:large", None), versions);
        fs::remove_file(&artifact).unwrap();
        assert_eq!(cold.snapshot(None, None), logical);
        assert_eq!(cold.versions("request:large", None), versions);
        assert_eq!(cold.records(), &logical);
        cold.close();
        assert_eq!(cold.snapshot(None, None), logical);
        assert_corrupt(&path);
    }

    #[test]
    fn response_preserves_legacy_colon_reference_and_each_original_batch_version() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Journal::open(&path).unwrap();
        let response = large_result();
        let mut legacy = attempt("legacy:ref", &response);
        legacy["id"] = json!("attempt:legacy:ref");
        journal
            .append(&[legacy, request("legacy:ref", &response)])
            .unwrap();
        let old = journal.snapshot(None, None);
        let prior_attempt = journal.versions("attempt:legacy:ref", None);
        let next = small_result();
        let mut revised = attempt("legacy:ref", &next);
        revised["id"] = json!("attempt:legacy:ref");
        journal
            .append(&[request("legacy:ref", &next), revised])
            .unwrap();
        let latest = journal.snapshot(None, None);
        let order = journal.order().to_vec();
        assert_eq!(journal.snapshot(None, Some(1)), old);
        assert_eq!(journal.snapshot(Some(&BTreeSet::from([2])), None), latest);
        let versions = journal.versions("request:legacy:ref", None);
        assert_eq!(versions.len(), 2);
        assert_eq!(versions[0].1["result"], response);
        assert_eq!(versions[1].1["result"], next);
        assert_eq!(
            journal.versions("attempt:legacy:ref", Some(1)),
            prior_attempt
        );
        journal.close();
        let cold = Journal::open(&path).unwrap();
        assert_eq!(cold.snapshot(None, Some(1)), old);
        assert_eq!(cold.snapshot(None, None), latest);
        assert_eq!(cold.versions("request:legacy:ref", None), versions);
        assert_eq!(cold.versions("attempt:legacy:ref", Some(1)), prior_attempt);
        assert_eq!(cold.order(), order);
    }

    #[test]
    fn response_inline_threshold_counts_compact_utf8_bytes() {
        for bytes in [8191, 8192, 8193] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            let mut journal = Journal::open(&path).unwrap();
            let empty = json!({"blocks": [{"type": "text", "text": ""} ]});
            let overhead = serde_json::to_vec(&empty).unwrap().len();
            let remaining = bytes - overhead;
            let text = format!(
                "{}{}",
                "界".repeat(remaining / 3),
                "x".repeat(remaining % 3)
            );
            let response = result(json!([{"type": "text", "text": text}]));
            assert_eq!(
                serde_json::to_vec(&json!({"blocks": response["blocks"]}))
                    .unwrap()
                    .len(),
                bytes
            );
            journal.append(&[request("r", &response)]).unwrap();
            let physical = row(&path);
            assert_eq!(
                physical["changes"][0]["value"].get("resultBody").is_some(),
                bytes > INLINE_BODY_BYTES
            );
            journal.close();
            let cold = Journal::open(&path).unwrap();
            assert_eq!(cold.records()["request:r"]["result"], response);
        }
    }

    #[test]
    fn response_empty_blocks_adjacent_blocks_and_legacy_rows_round_trip() {
        for blocks in [
            json!([]),
            json!([{"type": "reasoning", "text": "only reasoning"}]),
            json!([
                {"type": "text", "text": ""}, {"type": "text", "text": "a"},
                {"type": "text", "text": ""}, {"type": "text", "text": "b"}
            ]),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            let response = result(blocks);
            let mut legacy_attempt = attempt("r", &response);
            legacy_attempt["id"] = json!("attempt:r");
            let changes = vec![
                request("r", &response),
                legacy_attempt,
                json!({"id":"request:no-result", "value":{"model":"x"}}),
                json!({"id":"request:null", "value":{"result":null}}),
                json!({"id":"attempt:old:1", "value":{"number":1,"status":"succeeded","text":"legacy"}}),
            ];
            let mut journal = Journal::open(&path).unwrap();
            journal.append(&changes).unwrap();
            let expected = journal.snapshot(None, None);
            let physical = row(&path);
            assert_eq!(physical["changes"].as_array().unwrap()[2..], changes[2..]);
            assert_eq!(journal.records()["attempt:r"]["blocks"], response["blocks"]);
            journal.close();
            assert_eq!(Journal::open(&path).unwrap().records(), &expected);
        }
    }

    #[test]
    fn response_bad_logical_values_reject_without_append_or_publication() {
        let response = small_result();
        let valid_request = request("r", &response);
        let valid_attempt = attempt("r", &response);
        let mut bad_changes = Vec::new();
        for (field, value) in [
            ("responseRef", json!("other")),
            ("requestRef", json!("other")),
            ("status", json!("pending")),
            ("text", json!("bad")),
            ("stop", json!("length")),
            ("blocks", json!([])),
            ("number", json!(0)),
            ("number", json!(-1)),
            ("number", json!(1.0)),
            ("number", json!(true)),
            ("number", json!(MAX_SAFE_INTEGER + 1)),
            ("responseRef", Value::Null),
        ] {
            let mut bad = valid_attempt.clone();
            bad["value"][field] = value;
            bad_changes.push(vec![bad, valid_request.clone()]);
        }
        for id in ["attempt:r:2", "attempt:r:01", "attempt:r:x", "attempt::1"] {
            let mut bad = valid_attempt.clone();
            bad["id"] = json!(id);
            bad_changes.push(vec![valid_request.clone(), bad]);
        }
        let mut missing = valid_attempt.clone();
        missing["value"].as_object_mut().unwrap().remove("blocks");
        bad_changes.push(vec![valid_request.clone(), missing]);
        let mut wrong_owner = valid_attempt.clone();
        wrong_owner["id"] = json!("attempt:other:1");
        wrong_owner["value"]["responseRef"] = json!("other");
        wrong_owner["value"]["requestRef"] = json!("other");
        bad_changes.push(vec![valid_request.clone(), wrong_owner]);
        for response in [
            json!({"text":"bad", "blocks":[],"stop":"stop"}),
            json!({"text":"", "blocks":[],"stop":"bad"}),
            json!({"text":"", "blocks":[],"stop":"stop", "extra":true}),
            json!({"text":"", "blocks":[{"type":"reasoning", "text":"r", "extra":true}],"stop":"stop"}),
            json!({"text":"", "blocks":[{"type":"other", "text":""}],"stop":"stop"}),
            json!({"text":"", "blocks":[{"type":"text", "text":1}],"stop":"stop"}),
            json!({"text":"", "blocks":{},"stop":"stop"}),
            json!({"text":null, "blocks":[],"stop":"stop"}),
            json!({"text":"", "blocks":[]}),
        ] {
            bad_changes.push(vec![request("r", &response)]);
        }
        let mut private = valid_request.clone();
        private["value"]["resultBody"] = json!({});
        bad_changes.push(vec![private]);
        let mut private_null = request("r", &Value::Null);
        private_null["value"]["resultBody"] = Value::Null;
        bad_changes.push(vec![private_null]);
        let mut wrong_request_ref = valid_request.clone();
        wrong_request_ref["value"]["requestRef"] = json!("other");
        bad_changes.push(vec![wrong_request_ref]);
        for changes in bad_changes {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            let mut journal = Journal::open(&path).unwrap();
            journal
                .append(&[json!({"id":"prior", "value":true})])
                .unwrap();
            let before = fs::read(&path).unwrap();
            let snapshot = journal.snapshot(None, None);
            let order = journal.order().to_vec();
            assert_eq!(
                journal.append(&changes).unwrap_err().code,
                "corrupt-session",
                "{changes:?}"
            );
            assert_eq!(journal.seq(), 1);
            assert_eq!(journal.snapshot(None, None), snapshot);
            assert_eq!(journal.order(), order);
            assert_eq!(fs::read(&path).unwrap(), before);
            journal
                .append(&[json!({"id":"small", "value":true})])
                .unwrap();
        }
    }

    #[test]
    fn response_equal_text_does_not_resolve_a_different_request() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Journal::open(&path).unwrap();
        let response = small_result();
        journal
            .append(&[request("r", &response), request("other", &response)])
            .unwrap();
        let before = fs::read(&path).unwrap();
        let mut wrong = attempt("r", &response);
        wrong["value"]["responseRef"] = json!("other");
        assert_eq!(
            journal.append(&[wrong]).unwrap_err().code,
            "corrupt-session"
        );
        assert_eq!(journal.seq(), 1);
        assert_eq!(fs::read(&path).unwrap(), before);
        assert!(journal.versions("attempt:r:1", None).is_empty());
    }

    struct ResetFailure;
    impl Drop for ResetFailure {
        fn drop(&mut self) {
            BODY_FAILURE.with(|failure| failure.set(None));
        }
    }

    #[test]
    fn response_body_write_and_sync_failures_allow_small_journal_cleanup() {
        for failure in [BodyFailure::Write, BodyFailure::Sync] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            let mut journal = Journal::open(&path).unwrap();
            journal
                .append(&[json!({"id":"prior", "value":true})])
                .unwrap();
            let snapshot = journal.snapshot(None, None);
            let bytes = fs::read(&path).unwrap();
            BODY_FAILURE.with(|point| point.set(Some(failure)));
            let reset = ResetFailure;
            let response = large_result();
            assert_eq!(
                journal
                    .append(&[request("large", &response), attempt("large", &response)])
                    .unwrap_err()
                    .code,
                "storage-failed"
            );
            assert_eq!(journal.seq(), 1);
            assert_eq!(journal.snapshot(None, None), snapshot);
            assert!(journal.versions("request:large", None).is_empty());
            assert_eq!(fs::read(&path).unwrap(), bytes);
            // The failing body seam is still active: small failure cleanup needs no body I/O.
            journal
                .append(&[json!({"id":"cleanup", "value":{"status":"failed"}})])
                .unwrap();
            assert_eq!(journal.seq(), 2);
            drop(reset);
            journal.append(&[request("large", &response)]).unwrap();
        }
    }

    #[test]
    fn response_existing_hash_file_is_verified_and_body_directory_failure_does_not_fault() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Journal::open(&path).unwrap();
        let response = large_result();
        let body = serde_json::to_vec(&json!({"blocks": response["blocks"]})).unwrap();
        let target = body_path(&path, &digest(&body));
        fs::create_dir_all(target.parent().unwrap()).unwrap();
        fs::write(&target, b"wrong").unwrap();
        assert_eq!(
            journal.append(&[request("r", &response)]).unwrap_err().code,
            "storage-failed"
        );
        assert_eq!(journal.seq(), 0);
        assert_eq!(fs::read(&target).unwrap(), b"wrong");
        let mut same_length = body.clone();
        same_length[0] = b'X';
        fs::write(&target, same_length).unwrap();
        assert_eq!(
            journal.append(&[request("r", &response)]).unwrap_err().code,
            "storage-failed"
        );
        assert_eq!(journal.seq(), 0);
        fs::write(&target, &body).unwrap();
        journal.append(&[request("r", &response)]).unwrap();
        journal.append(&[request("other", &response)]).unwrap();
        assert_eq!(fs::read_dir(target.parent().unwrap()).unwrap().count(), 1);
        let other_path = directory.path().join("blocked.jsonl");
        let mut blocked = Journal::open(&other_path).unwrap();
        fs::write(
            directory.path().join("blocked.artifacts"),
            b"not a directory",
        )
        .unwrap();
        assert_eq!(
            blocked.append(&[request("r", &response)]).unwrap_err().code,
            "storage-failed"
        );
        assert_eq!(blocked.seq(), 0);
        blocked
            .append(&[json!({"id":"cleanup", "value":true})])
            .unwrap();
    }

    #[test]
    fn response_real_oversize_other_field_rejects_and_orphan_is_never_adopted() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let mut journal = Journal::open(&path).unwrap();
        let response = large_result();
        let mut change = request("r", &response);
        change["value"]["other"] = json!("x".repeat(1024 * 1024));
        assert_eq!(
            journal.append(&[change]).unwrap_err().code,
            "record-too-large"
        );
        assert_eq!(journal.seq(), 0);
        assert!(journal.records().is_empty());
        assert!(journal.snapshot(None, None).is_empty());
        assert!(journal.versions("request:r", None).is_empty());
        assert!(fs::read(&path).unwrap().is_empty());
        assert_eq!(
            fs::read_dir(directory.path().join("session.artifacts"))
                .unwrap()
                .count(),
            1
        );
        journal.close();
        let mut cold = Journal::open(&path).unwrap();
        assert_eq!(cold.seq(), 0);
        assert!(cold.records().is_empty());
        cold.append(&[json!({"id":"small", "value":true})]).unwrap();
        assert_eq!(cold.seq(), 1);
        assert!(!cold.records().contains_key("request:r"));
    }

    #[test]
    fn response_corrupt_mandatory_files_and_descriptors_never_repair_complete_tail() {
        let valid_body = serde_json::to_vec(&json!({"blocks": small_result()["blocks"]})).unwrap();
        let bad_bodies: Vec<Option<Vec<u8>>> = vec![
            None,
            Some(b"wrong hash".to_vec()),
            Some(vec![0xff]),
            Some(b"{".to_vec()),
            Some(b"[]".to_vec()),
            Some(br#"{"blocks":[],"extra":1}"#.to_vec()),
            Some(br#"{"blocks":{}}"#.to_vec()),
            Some(br#"{"blocks":[{"type":"bad","text":""}]}"#.to_vec()),
            Some(br#"{"blocks":[{"type":"text","text":1}]}"#.to_vec()),
            Some(br#"{"blocks":[{"type":"text","text":"","extra":1}]}"#.to_vec()),
        ];
        for newline in [true, false] {
            for (index, body) in bad_bodies.iter().enumerate() {
                let directory = tempfile::tempdir().unwrap();
                let path = directory.path().join("session.jsonl");
                let actual = body.as_deref().unwrap_or(&valid_body);
                // Cases after hash corruption use matching digest/length to reach decoder validation.
                let hash = if index == 1 {
                    digest(&valid_body)
                } else {
                    digest(actual)
                };
                let target = body_path(&path, &hash);
                fs::create_dir_all(target.parent().unwrap()).unwrap();
                if let Some(body) = body {
                    fs::write(&target, body).unwrap();
                }
                let physical = json!({"version":1, "seq":1, "changes":[
                    {"id":"unrelated", "value":true},
                    {"id":"request:r", "value":{"result":{"stop":"stop"}, "resultBody":{"artifactRef":hash,"bytes":actual.len()}}}
                ]});
                let mut bytes = serde_json::to_vec(&physical).unwrap();
                if newline {
                    bytes.push(b'\n');
                }
                fs::write(&path, bytes).unwrap();
                assert_corrupt(&path);
            }
            let hash = digest(&valid_body);
            for descriptor in [
                json!({"artifactRef":hash,"bytes":valid_body.len()+1}),
                json!({"artifactRef":hash,"bytes":-1}),
                json!({"artifactRef":hash,"bytes":1.0}),
                json!({"artifactRef":hash,"bytes":true}),
                json!({"artifactRef":hash,"bytes":MAX_SAFE_INTEGER+1}),
                json!({"artifactRef":hash.to_uppercase(),"bytes":valid_body.len()}),
                json!({"artifactRef":"../escape","bytes":1}),
                json!({"artifactRef":hash,"bytes":valid_body.len(),"extra":true}),
                json!({"artifactRef":hash}),
                Value::Null,
            ] {
                let directory = tempfile::tempdir().unwrap();
                let path = directory.path().join("session.jsonl");
                let target = body_path(&path, &hash);
                fs::create_dir_all(target.parent().unwrap()).unwrap();
                fs::write(target, &valid_body).unwrap();
                let physical = json!({"version":1,"seq":1,"changes":[{"id":"request:r","value":{
                    "result":{"stop":"stop"},"resultBody":descriptor
                }}]});
                let mut bytes = serde_json::to_vec(&physical).unwrap();
                if newline {
                    bytes.push(b'\n');
                }
                fs::write(&path, bytes).unwrap();
                assert_corrupt(&path);
            }
        }
    }

    #[test]
    fn response_bad_physical_request_or_attempt_is_atomic_before_tail_repair() {
        let response = small_result();
        let directory = tempfile::tempdir().unwrap();
        let base_path = directory.path().join("source.jsonl");
        let mut journal = Journal::open(&base_path).unwrap();
        journal
            .append(&[request("r", &response), attempt("r", &response)])
            .unwrap();
        let physical = row(&base_path);
        let mut damaged = Vec::new();
        for (index, field, value) in [
            (0, "requestRef", json!("other")),
            (1, "responseRef", json!("other")),
            (1, "requestRef", json!("other")),
            (1, "number", json!(2)),
            (1, "status", json!("pending")),
            (1, "text", response["text"].clone()),
            (1, "blocks", response["blocks"].clone()),
            (1, "stop", json!("length")),
        ] {
            let mut bad = physical.clone();
            bad["changes"][index]["value"][field] = value;
            damaged.push(bad);
        }
        for bad_result in [
            json!({"stop":"bad","blocks":[]}),
            json!({"stop":"stop"}),
            json!({"stop":"stop","blocks":[],"text":""}),
            json!({"stop":"stop","blocks":[{"type":"text","text":false}]}),
        ] {
            let mut bad = physical.clone();
            bad["changes"][0]["value"]["result"] = bad_result;
            damaged.push(bad);
        }
        for newline in [true, false] {
            for bad in &damaged {
                let path = directory.path().join("damaged.jsonl");
                let mut bytes = serde_json::to_vec(bad).unwrap();
                if newline {
                    bytes.push(b'\n');
                }
                fs::write(&path, bytes).unwrap();
                assert_corrupt(&path);
            }
        }
    }

    #[test]
    fn response_complete_large_tail_hydrates_before_publish_and_restores_newline() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let response = large_result();
        let mut journal = Journal::open(&path).unwrap();
        journal
            .append(&[attempt("r", &response), request("r", &response)])
            .unwrap();
        let expected = journal.snapshot(None, None);
        let order = journal.order().to_vec();
        journal.close();
        let bytes = fs::read(&path).unwrap();
        fs::write(&path, &bytes[..bytes.len() - 1]).unwrap();
        let cold = Journal::open(&path).unwrap();
        assert_eq!(cold.seq(), 1);
        assert_eq!(cold.snapshot(None, None), expected);
        assert_eq!(cold.order(), order);
        assert_eq!(fs::read(&path).unwrap(), bytes);
    }
}

#[cfg(test)]
fn fail_body_at(point: BodyFailure) -> io::Result<()> {
    if BODY_FAILURE.with(|failure| failure.get() == Some(point)) {
        return Err(io::Error::other("injected response body failure"));
    }
    Ok(())
}
