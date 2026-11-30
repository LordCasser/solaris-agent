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
fn fail_body_at(point: BodyFailure) -> io::Result<()> {
    if BODY_FAILURE.with(|failure| failure.get() == Some(point)) {
        return Err(io::Error::other("injected response body failure"));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
#[cfg(test)]
mod tests_cache;
#[cfg(test)]
mod tests_message;
#[cfg(test)]
mod tests_payload;
#[cfg(test)]
mod tests_terminal;
