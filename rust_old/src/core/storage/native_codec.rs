use crate::core::storage::journal::Records;
use crate::definitions::session_id;
use crate::{Error, Result};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{fs, path::Path};

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}

pub(crate) fn store_response_body(
    folder: &Path,
    request_ref: &str,
    blocks: &Value,
    tool_calls: &Value,
) -> Result<Option<Value>> {
    if blocks.as_array().is_some_and(Vec::is_empty)
        && tool_calls.as_array().is_some_and(Vec::is_empty)
    {
        return Ok(None);
    }
    let bytes = serde_json::to_vec(
        &json!({"requestRef":request_ref,"blocks":blocks,"toolCalls":tool_calls}),
    )
    .map_err(|_| Error::new("invalid-json", 400))?;
    Ok(Some(store_artifact(folder, &bytes)?))
}

pub(crate) fn store_value_artifact(folder: &Path, bytes: &[u8]) -> Result<Value> {
    store_artifact(folder, bytes)
}

fn store_artifact(folder: &Path, bytes: &[u8]) -> Result<Value> {
    let artifact_ref = uuid::Uuid::new_v4().to_string();
    let artifacts = folder.join("artifacts");
    fs::create_dir_all(&artifacts).map_err(|_| Error::new("storage-failed", 503))?;
    let temporary = artifacts.join(format!("{artifact_ref}.tmp"));
    fs::write(&temporary, &bytes).map_err(|_| Error::new("storage-failed", 503))?;
    fs::rename(&temporary, artifacts.join(format!("{artifact_ref}.json")))
        .map_err(|_| Error::new("storage-failed", 503))?;
    Ok(json!({
        "ref":artifact_ref,
        "bytes":bytes.len(),
        "sha256":format!("{:x}", Sha256::digest(&bytes)),
    }))
}

fn read_artifact(folder: &Path, descriptor: &Value) -> Result<Vec<u8>> {
    let artifact_ref = descriptor["ref"].as_str().ok_or_else(corrupt)?;
    session_id(artifact_ref).map_err(|_| corrupt())?;
    let bytes = fs::read(
        folder
            .join("artifacts")
            .join(format!("{artifact_ref}.json")),
    )
    .map_err(|_| corrupt())?;
    let digest = format!("{:x}", Sha256::digest(&bytes));
    if descriptor["bytes"].as_u64() != Some(bytes.len() as u64)
        || descriptor["sha256"].as_str() != Some(digest.as_str())
    {
        return Err(corrupt());
    }
    Ok(bytes)
}

pub(crate) fn encode_value(id: &str, value: &Value) -> Value {
    let mut encoded = value.clone();
    if id.starts_with("request:")
        && !encoded["result"].is_null()
        && !encoded["resultBody"].is_null()
    {
        if let Some(result) = encoded["result"].as_object_mut() {
            result.remove("text");
            result.remove("blocks");
            result.remove("toolCalls");
        }
    } else if id.starts_with("message:") && encoded["responseRef"].is_string() {
        if let Some(message) = encoded.as_object_mut() {
            message.remove("content");
            message.remove("blocks");
            message.remove("toolCalls");
        }
    } else if id.starts_with("call:") && encoded["responseRef"].is_string() {
        if let Some(call) = encoded.as_object_mut() {
            call.remove("rawArguments");
            if !call.get("preparedArtifact").is_none_or(Value::is_null) {
                call.remove("prepared");
            }
        }
    } else if id.starts_with("conversation:")
        && encoded["turn"]["terminal"]["responseRef"].is_string()
    {
        if let Some(terminal) = encoded["turn"]["terminal"].as_object_mut() {
            terminal.remove("text");
        }
    } else if id.starts_with("input:") && encoded["terminal"]["responseRef"].is_string() {
        if let Some(terminal) = encoded["terminal"].as_object_mut() {
            terminal.remove("output");
        }
    } else if id.starts_with("timeline-node:") {
        encode_conversation(&mut encoded["conversation"]);
    } else if id.starts_with("safe-point:") {
        encode_conversation(&mut encoded["conversation"]);
        encode_input(&mut encoded["input"]);
    }
    encoded
}

fn encode_conversation(conversation: &mut Value) {
    if conversation["turn"]["terminal"]["responseRef"].is_string()
        && let Some(terminal) = conversation["turn"]["terminal"].as_object_mut()
    {
        terminal.remove("text");
    }
}

fn encode_input(input: &mut Value) {
    if input["terminal"]["responseRef"].is_string()
        && let Some(terminal) = input["terminal"].as_object_mut()
    {
        terminal.remove("output");
    }
}

pub(crate) fn decode_value(
    folder: &Path,
    records: &Records,
    id: &str,
    mut value: Value,
) -> Result<Value> {
    if id.starts_with("request:") && !value["result"].is_null() && !value["resultBody"].is_null() {
        if value["result"].get("text").is_some()
            || value["result"].get("blocks").is_some()
            || value["result"].get("toolCalls").is_some()
        {
            return Err(corrupt());
        }
        let bytes = read_artifact(folder, &value["resultBody"])?;
        let body: Value = serde_json::from_slice(&bytes).map_err(|_| corrupt())?;
        if body["requestRef"] != value["requestRef"] || !body["toolCalls"].is_array() {
            return Err(corrupt());
        }
        let blocks = body["blocks"].as_array().ok_or_else(corrupt)?;
        let text = blocks
            .iter()
            .filter(|block| block["type"] == "text")
            .map(|block| block["text"].as_str().ok_or_else(corrupt))
            .collect::<Result<String>>()?;
        value["result"]["text"] = json!(text);
        value["result"]["blocks"] = body["blocks"].clone();
        if !body["toolCalls"].as_array().is_some_and(Vec::is_empty) {
            value["result"]["toolCalls"] = body["toolCalls"].clone();
        }
    } else if id.starts_with("message:") && value["responseRef"].is_string() {
        if value.get("content").is_some()
            || value.get("blocks").is_some()
            || value.get("toolCalls").is_some()
        {
            return Err(corrupt());
        }
        let result = response(records, value["responseRef"].as_str().ok_or_else(corrupt)?)?;
        value["content"] = result["text"].clone();
        value["blocks"] = result["blocks"].clone();
        if result["toolCalls"]
            .as_array()
            .is_some_and(|calls| !calls.is_empty())
        {
            value["toolCalls"] = result["toolCalls"].clone();
        }
    } else if id.starts_with("conversation:")
        && value["turn"]["terminal"]["responseRef"].is_string()
    {
        if value["turn"]["terminal"].get("text").is_some() {
            return Err(corrupt());
        }
        let result = response(
            records,
            value["turn"]["terminal"]["responseRef"]
                .as_str()
                .ok_or_else(corrupt)?,
        )?;
        value["turn"]["terminal"]["text"] = result["text"].clone();
    } else if id.starts_with("input:") && value["terminal"]["responseRef"].is_string() {
        if value["terminal"].get("output").is_some() {
            return Err(corrupt());
        }
        let result = response(
            records,
            value["terminal"]["responseRef"]
                .as_str()
                .ok_or_else(corrupt)?,
        )?;
        value["terminal"]["output"] = result["text"].clone();
    } else if id.starts_with("timeline-node:") {
        decode_conversation(records, &mut value["conversation"])?;
    } else if id.starts_with("safe-point:") {
        decode_conversation(records, &mut value["conversation"])?;
        decode_input(records, &mut value["input"])?;
    } else if id.starts_with("call:") && value["responseRef"].is_string() {
        if value.get("rawArguments").is_some() {
            return Err(corrupt());
        }
        let result = response(records, value["responseRef"].as_str().ok_or_else(corrupt)?)?;
        let calls = result["toolCalls"].as_array().ok_or_else(corrupt)?;
        let mut matching = calls.iter().filter(|candidate| {
            candidate["id"] == value["providerCallId"]
                && candidate["name"] == value["name"]
                && candidate["arguments"].is_string()
        });
        let candidate = matching.next().ok_or_else(corrupt)?;
        if matching.next().is_some() {
            return Err(corrupt());
        }
        value["rawArguments"] = candidate["arguments"].clone();
        if !value["preparedArtifact"].is_null() {
            if value.get("prepared").is_some() {
                return Err(corrupt());
            }
            let bytes = read_artifact(folder, &value["preparedArtifact"])?;
            value["prepared"] = serde_json::from_slice(&bytes).map_err(|_| corrupt())?;
        }
    }
    if id.starts_with("message:")
        && !value["responseRef"].is_null()
        && !value["responseRef"].is_string()
        || (id.starts_with("conversation:")
            || id.starts_with("timeline-node:")
            || id.starts_with("safe-point:"))
            && !value["conversation"]["turn"]["terminal"]["responseRef"].is_null()
            && !value["conversation"]["turn"]["terminal"]["responseRef"].is_string()
        || (id.starts_with("input:") || id.starts_with("safe-point:"))
            && !value["input"]["terminal"]["responseRef"].is_null()
            && !value["input"]["terminal"]["responseRef"].is_string()
        || id.starts_with("conversation:")
            && !value["turn"]["terminal"]["responseRef"].is_null()
            && !value["turn"]["terminal"]["responseRef"].is_string()
        || id.starts_with("input:")
            && !value["terminal"]["responseRef"].is_null()
            && !value["terminal"]["responseRef"].is_string()
    {
        return Err(corrupt());
    }
    Ok(value)
}

fn decode_conversation(records: &Records, conversation: &mut Value) -> Result<()> {
    if let Some(request_ref) = conversation["turn"]["terminal"]["responseRef"].as_str() {
        if conversation["turn"]["terminal"].get("text").is_some() {
            return Err(corrupt());
        }
        conversation["turn"]["terminal"]["text"] = response(records, request_ref)?["text"].clone();
    }
    Ok(())
}

fn decode_input(records: &Records, input: &mut Value) -> Result<()> {
    if let Some(request_ref) = input["terminal"]["responseRef"].as_str() {
        if input["terminal"].get("output").is_some() {
            return Err(corrupt());
        }
        input["terminal"]["output"] = response(records, request_ref)?["text"].clone();
    }
    Ok(())
}

fn response<'a>(records: &'a Records, request_ref: &str) -> Result<&'a Value> {
    let request = records
        .get(&format!("request:{request_ref}"))
        .ok_or_else(corrupt)?;
    if request["requestRef"] != request_ref || request["result"].is_null() {
        return Err(corrupt());
    }
    Ok(&request["result"])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn response_body_reference_is_validated_before_artifact_io() {
        let mut request = json!({
            "requestRef":"response",
            "result":{"stop":"stop"},
            "resultBody":{"ref":"../outside","bytes":1,"sha256":"00"}
        });
        let records = Records::new();
        let error = decode_value(
            Path::new("."),
            &records,
            "request:response",
            std::mem::take(&mut request),
        )
        .unwrap_err();
        assert_eq!(error.code, "corrupt-session");
    }

    #[test]
    fn response_reference_rejects_inline_body_conflicts() {
        let mut records = Records::new();
        records.insert(
            "request:response".into(),
            json!({"requestRef":"response","result":{"text":"saved","blocks":[{"type":"text","text":"saved"}]}}),
        );
        let error = decode_value(
            Path::new("."),
            &records,
            "message:history:0",
            json!({"role":"assistant","responseRef":"response","content":"forged"}),
        )
        .unwrap_err();
        assert_eq!(error.code, "corrupt-session");
    }

    #[test]
    fn response_artifact_integrity_is_required_during_replay() {
        let folder =
            std::env::temp_dir().join(format!("solaris-response-body-{}", uuid::Uuid::new_v4()));
        let artifact_ref = uuid::Uuid::new_v4().to_string();
        let artifacts = folder.join("artifacts");
        fs::create_dir_all(&artifacts).unwrap();
        fs::write(
            artifacts.join(format!("{artifact_ref}.json")),
            br#"{"blocks":[]}"#,
        )
        .unwrap();
        let request = json!({
            "requestRef":"response",
            "result":{"stop":"stop"},
            "resultBody":{"ref":artifact_ref,"bytes":13,"sha256":"00"}
        });
        let error =
            decode_value(&folder, &Records::new(), "request:response", request).unwrap_err();
        assert_eq!(error.code, "corrupt-session");
        fs::remove_dir_all(folder).unwrap();
    }
}
