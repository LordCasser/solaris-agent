//! Read-only projections over committed records plus response normalization.

use crate::{
    Error, Result,
    core::{
        execution::append_preview_block,
        records::{
            binding::input_for_submission,
            timeline::{branched, on_current, reachable},
        },
        session::Runtime,
        storage::journal::Records,
    },
    util::{array, err, number, text},
};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};

pub(crate) fn public_message(m: &Value) -> Value {
    let mut message = json!({"messageId":m["messageId"],"turnId":m["turnId"],"position":m["position"],"role":m["role"],"content":if m["role"]=="tool"{json!("Tool response saved.")}else{m["content"].clone()}});
    if m["role"] == "assistant" && m["blocks"].is_array() {
        message["blocks"] = m["blocks"].clone();
    }
    if !m["senderConversationId"].is_null() {
        message["senderConversationId"] = m["senderConversationId"].clone();
    }
    message
}
pub(crate) fn runtime_partials(state: &Runtime, scope: Option<&str>) -> Vec<Value> {
    let mut partials = state
        .previews
        .values()
        .filter(|partial| {
            scope.is_none_or(|conversation_id| partial["conversationId"] == conversation_id)
        })
        .cloned()
        .collect::<Vec<_>>();
    partials.sort_by(|a, b| {
        text(&a["requestRef"])
            .cmp(text(&b["requestRef"]))
            .then_with(|| number(&a["attempt"]).cmp(&number(&b["attempt"])))
    });
    partials
}
pub(crate) fn page_limit(limit: usize) -> Result<()> {
    if !(1..=200).contains(&limit) {
        return Err(err("invalid-limit"));
    }
    Ok(())
}
pub(crate) fn after(items: &[Value], cursor: Option<&str>, key: &str) -> Result<usize> {
    if let Some(cursor) = cursor {
        items
            .iter()
            .position(|i| i[key] == cursor)
            .map(|i| i + 1)
            .ok_or_else(|| err("invalid-cursor"))
    } else {
        Ok(0)
    }
}
pub(crate) fn page(items: Vec<Value>, limit: usize, key: &str) -> Value {
    let cursor = if items.len() > limit {
        Some(items[limit - 1][key].clone())
    } else {
        None
    };
    let mut result = json!({"items":items.into_iter().take(limit).collect::<Vec<_>>()});
    if let Some(cursor) = cursor {
        result["cursor"] = cursor;
    }
    result
}
pub(crate) fn tool_fingerprint(event: &Value) -> String {
    let mut value = event.clone();
    if let Some(object) = value.as_object_mut() {
        for key in ["type", "sessionId", "commitSeq"] {
            object.remove(key);
        }
    }
    value.to_string()
}
pub(crate) fn normalize_response(mut result: Value) -> Result<Value> {
    let original_text = result
        .get("text")
        .and_then(Value::as_str)
        .ok_or_else(|| Error::model("invalid-stream", false))?;
    let has_blocks = result.get("blocks").is_some();
    let blocks = if has_blocks {
        let blocks = result["blocks"]
            .as_array()
            .ok_or_else(|| Error::model("invalid-stream", false))?;
        let mut normalized = Vec::<Value>::new();
        for block in blocks {
            let kind = block["type"]
                .as_str()
                .filter(|kind| matches!(*kind, "text" | "reasoning"))
                .ok_or_else(|| Error::model("invalid-stream", false))?;
            let text = block["text"]
                .as_str()
                .ok_or_else(|| Error::model("invalid-stream", false))?;
            if !text.is_empty() {
                append_preview_block(&mut normalized, kind, text, None)?;
            }
        }
        normalized
    } else if original_text.is_empty() {
        vec![]
    } else {
        vec![json!({"type":"text","text":original_text})]
    };
    let text = blocks
        .iter()
        .filter(|block| block["type"] == "text")
        .map(|block| text(&block["text"]))
        .collect::<String>();
    if has_blocks && text != original_text {
        return Err(Error::model("invalid-stream", false));
    }
    result["text"] = json!(text);
    result["blocks"] = json!(blocks);
    Ok(result)
}

pub(crate) fn normalize_response_with_preview(
    mut result: Value,
    preview: Option<&Value>,
) -> Result<Value> {
    if result.get("blocks").is_none()
        && let Some(preview) = preview
    {
        let mut blocks = array(&preview["blocks"]);
        if blocks.iter().any(|block| block["type"] == "reasoning") {
            let streamed_text = blocks
                .iter()
                .filter(|block| block["type"] == "text")
                .map(|block| text(&block["text"]))
                .collect::<String>();
            let final_text = result["text"]
                .as_str()
                .ok_or_else(|| Error::model("invalid-stream", false))?;
            if !final_text.starts_with(&streamed_text) {
                return Err(Error::model("invalid-stream", false));
            }
            let suffix = &final_text[streamed_text.len()..];
            if !suffix.is_empty() {
                append_preview_block(&mut blocks, "text", suffix, None)?;
            }
            result["blocks"] = json!(blocks);
        }
    }
    normalize_response(result)
}

pub(crate) fn valid_response_blocks(result: &Value) -> bool {
    let Some(text) = result.get("text").and_then(Value::as_str) else {
        return false;
    };
    let Some(blocks) = result.get("blocks").and_then(Value::as_array) else {
        return false;
    };
    let mut body = String::new();
    let mut previous = None;
    for block in blocks {
        let Some(kind) = block.get("type").and_then(Value::as_str) else {
            return false;
        };
        let Some(content) = block.get("text").and_then(Value::as_str) else {
            return false;
        };
        if !matches!(kind, "text" | "reasoning") || content.is_empty() || previous == Some(kind) {
            return false;
        }
        if kind == "text" {
            body.push_str(content);
        }
        previous = Some(kind);
    }
    body == text
}

#[cfg(test)]
mod reasoning_response_tests {
    use super::{normalize_response_with_preview, valid_response_blocks};
    use serde_json::json;

    #[test]
    fn reasoning_preview_completes_text_only_protocol_result() {
        let preview = json!({
            "blocks":[
                {"type":"reasoning","text":"plan"},
                {"type":"text","text":"ans"}
            ]
        });
        let result =
            normalize_response_with_preview(json!({"text":"answer","stop":"stop"}), Some(&preview))
                .unwrap();
        assert_eq!(
            result["blocks"],
            json!([
                {"type":"reasoning","text":"plan"},
                {"type":"text","text":"answer"}
            ])
        );
        assert!(valid_response_blocks(&result));
    }

    #[test]
    fn text_only_protocol_result_keeps_a_plain_text_block() {
        let result =
            normalize_response_with_preview(json!({"text":"answer","stop":"stop"}), None).unwrap();
        assert_eq!(result["blocks"], json!([{"type":"text","text":"answer"}]));
    }
}

pub(crate) fn loop_activity_request_id(records: &Records) -> Option<String> {
    let loop_state = records.get("loop")?;
    if let Some(active) = loop_state["active"].as_str() {
        return Some(active.to_owned());
    }
    if loop_state["first"].is_null() {
        return None;
    }
    records
        .iter()
        .filter(|(key, _)| key.starts_with("input:"))
        .max_by_key(|(_, input)| number(&input["acceptedSeq"]))
        .map(|(_, input)| text(&input["requestId"]).to_owned())
}

pub(crate) fn request_origin_conversation<'a>(
    records: &'a Records,
    request: &'a Value,
    seen: &mut HashSet<String>,
) -> Result<Option<&'a Value>> {
    if let Some(key) = request["owner"]["conversationKey"].as_str()
        && let Some(conversation) = records.get(&format!("conversation:{key}"))
    {
        return Ok(Some(conversation));
    }
    let Some(source_ref) = request["summaryFor"].as_str() else {
        return Ok(None);
    };
    if !seen.insert(source_ref.to_owned()) {
        return Err(Error::new("corrupt-session", 503));
    }
    let source = records
        .iter()
        .find(|(key, value)| key.starts_with("request:") && value["requestRef"] == source_ref)
        .map(|(_, value)| value);
    match source {
        Some(source) => request_origin_conversation(records, source, seen),
        None => Ok(None),
    }
}

pub(crate) fn activity_request_status(
    request_key: &str,
    request: &Value,
    input: Option<&&Value>,
    requests_by_ref: &HashMap<String, (&str, &Value)>,
    latest_attempts: &HashMap<String, &Value>,
    active_requests: &HashSet<String>,
    records: &Records,
    seen: &mut HashSet<String>,
) -> Result<&'static str> {
    let request_ref = text(&request["requestRef"]);
    let attempt = latest_attempts.get(request_ref).copied();
    if !request["result"].is_null() || attempt.is_some_and(|a| a["outcome"] == "result") {
        return Ok("completed");
    }
    if let Some(replaced_by) = request["replacedBy"].as_str()
        && let Some((replacement_key, replacement)) = requests_by_ref.get(replaced_by)
    {
        if !seen.insert(replaced_by.to_owned()) {
            return Err(Error::new("corrupt-session", 503));
        }
        return activity_request_status(
            replacement_key,
            replacement,
            input,
            requests_by_ref,
            latest_attempts,
            active_requests,
            records,
            seen,
        );
    }
    let stop = request
        .get("stop")
        .filter(|v| !v.is_null())
        .or_else(|| input.and_then(|item| item["stop"].as_object().map(|_| &item["stop"])));
    if let Some(stop) = stop {
        return Ok(if stop["status"] == "cancelled" {
            "cancelled"
        } else {
            "failed"
        });
    }
    if attempt.is_some_and(|a| a["outcome"] == "error" && a["retryable"] == false) {
        return Ok("failed");
    }
    let active_owner = active_requests.contains(request_ref)
        && input.is_some_and(|item| item["terminal"].is_null() && item["stop"].is_null())
        && if let Some(conversation_key) = request["owner"]["conversationKey"].as_str() {
            records
                .get(&format!("conversation:{conversation_key}"))
                .is_some_and(|conversation| {
                    conversation["turn"]["id"] == request["owner"]["turnId"]
                        && conversation["turn"]["request"] == request_key
                        && conversation["turn"]["terminal"].is_null()
                        && conversation["turn"]["stop"].is_null()
                })
        } else {
            true
        };
    if active_owner {
        Ok("running")
    } else if attempt.is_some() {
        Ok("unknown")
    } else {
        Ok("pending")
    }
}

pub(crate) fn activity_tool_projection(
    records: &Records,
    commit_seq: u64,
    call_ref: &str,
    scope: Option<&str>,
    active_calls: &HashSet<String>,
    loop_request_id: Option<&str>,
) -> Option<Value> {
    use sha2::{Digest, Sha256};
    let call = records.get(&format!("call:{call_ref}"))?;
    let conversation = records.get(&format!("conversation:{}", text(&call["conversationKey"])));
    if scope.is_some_and(|id| conversation.is_none_or(|c| c["id"] != id)) {
        return None;
    }
    let owner_input = input_for_submission(records, text(&call["submissionId"]))?;
    if !on_current(records, owner_input) {
        return None;
    }
    if records["init"]["kind"] == "loop"
        && loop_request_id.is_none_or(|request_id| owner_input["requestId"] != request_id)
    {
        return None;
    }
    let current_turn_call = conversation.is_some_and(|c| {
        c["turn"]["id"] == call["turnId"]
            && array(&c["turn"]["batch"])
                .iter()
                .any(|entry| entry.as_str() == Some(call_ref) || entry["callRef"] == call_ref)
    });
    if branched(records) {
        let visible = if !call["terminalCommitSeq"].is_null() {
            records["timeline-current"]["head"]
                .as_str()
                .is_some_and(|head| reachable(records, head, number(&call["terminalCommitSeq"])))
        } else {
            current_turn_call
        };
        if !visible {
            return None;
        }
    }
    let running = active_calls.contains(call_ref)
        && number(&call["attempts"]) > 0
        && (conversation.is_none() || current_turn_call)
        && call["outcome"].is_null();
    let status = if !call["outcome"].is_null() {
        match text(&call["executionState"]) {
            "success" => "completed",
            "cancelled" => "cancelled",
            "not-executed" => "not-executed",
            "unknown" => "unknown",
            _ => "failed",
        }
    } else if number(&call["attempts"]) == 0 {
        "not-executed"
    } else if running {
        "running"
    } else {
        "unknown"
    };
    let digest = call["rawArguments"]
        .as_str()
        .map(|raw| format!("{:x}", Sha256::digest(raw.as_bytes())))
        .map_or(Value::Null, |hash| json!(hash));
    Some(json!({
        "type":"tool",
        "sessionId":records["init"]["sessionId"],
        "commitSeq":commit_seq,
        "conversationId":conversation.map_or(Value::Null,|c|c["id"].clone()),
        "turnId":call["turnId"],
        "callRef":call["callRef"],
        "name":call["name"],
        "status":status,
        "startedAt":call.get("startedAt").cloned().unwrap_or(Value::Null),
        "endedAt":call.get("endedAt").or_else(||call.get("terminalAt")).cloned().unwrap_or(Value::Null),
        "argsDigest":digest
    }))
}

pub(crate) fn activity_projection(
    records: &Records,
    commit_seq: u64,
    ready: bool,
    scope: Option<&str>,
    active_requests: &HashSet<String>,
) -> Result<Value> {
    use std::collections::HashMap;

    let init = records
        .get("init")
        .ok_or_else(|| Error::new("session-not-found", 404))?;
    let loop_request_id = (init["kind"] == "loop")
        .then(|| loop_activity_request_id(records))
        .flatten();
    let current_inputs = records
        .iter()
        .filter(|(key, input)| {
            key.starts_with("input:")
                && on_current(records, input)
                && (init["kind"] != "loop"
                    || loop_request_id
                        .as_deref()
                        .is_some_and(|request_id| input["requestId"] == request_id))
        })
        .map(|(_, input)| input)
        .collect::<Vec<_>>();
    let mut latest_attempts = HashMap::<String, &Value>::new();
    for (key, attempt) in records
        .iter()
        .filter(|(key, _)| key.starts_with("attempt:"))
    {
        let request_ref = text(&attempt["requestRef"]);
        if request_ref.is_empty() {
            continue;
        }
        let replace = latest_attempts
            .get(request_ref)
            .is_none_or(|prior| number(&attempt["number"]) > number(&prior["number"]));
        if replace {
            latest_attempts.insert(request_ref.to_owned(), attempt);
        }
        let _ = key;
    }
    let inputs_by_submission = current_inputs
        .iter()
        .map(|input| (text(&input["submissionId"]).to_owned(), *input))
        .collect::<HashMap<_, _>>();
    let conversations_by_key = records
        .iter()
        .filter(|(key, _)| key.starts_with("conversation:"))
        .map(|(key, conversation)| (key.clone(), conversation))
        .collect::<HashMap<_, _>>();
    let scoped = scope
        .map(|id| {
            conversations_by_key
                .values()
                .find(|conversation| {
                    conversation["id"] == id
                        && (inputs_by_submission
                            .contains_key(text(&conversation["ownerSubmissionId"]))
                            || (init["kind"] == "interactive"
                                && conversation["key"] == "main"
                                && text(&conversation["ownerSubmissionId"]).is_empty()))
                })
                .copied()
                .ok_or_else(|| Error::new("conversation-not-found", 404))
        })
        .transpose()?;
    let conversations = conversations_by_key
        .iter()
        .filter_map(|(_, conversation)| {
            if (!inputs_by_submission.contains_key(text(&conversation["ownerSubmissionId"]))
                && !(init["kind"] == "interactive"
                    && conversation["key"] == "main"
                    && text(&conversation["ownerSubmissionId"]).is_empty()))
                || scoped.is_some_and(|selected| conversation["id"] != selected["id"])
            {
                return None;
            }
            let parent = if conversation["parent"].is_null() {
                Value::Null
            } else {
                conversations_by_key
                    .get(&format!("conversation:{}", text(&conversation["parent"]["key"])))
                    .map_or(Value::Null, |parent| parent["id"].clone())
            };
            let terminal = text(&conversation["turn"]["terminal"]["status"]);
            let has_turn = !conversation["turn"].is_null();
            let status = if !terminal.is_empty() {
                terminal
            } else if !ready && has_turn {
                "blocked"
            } else if has_turn
                && (!conversation["turn"]["request"].is_null()
                    || conversation["turn"]["batch"].is_array())
            {
                "working"
            } else {
                "idle"
            };
            let batch_has_unfinished_call = array(&conversation["turn"]["batch"])
                .iter()
                .any(|entry| {
                    let call_ref = entry.as_str().unwrap_or_else(|| text(&entry["callRef"]));
                    !records
                        .get(&format!("call:{call_ref}"))
                        .is_some_and(|call| !call["outcome"].is_null())
                });
            let activity = if batch_has_unfinished_call {
                "tool"
            } else if !conversation["turn"]["request"].is_null() {
                "model"
            } else if status == "working" {
                "waiting"
            } else {
                "idle"
            };
            Some(json!({
                "conversationId":conversation["id"],
                "parentConversationId":parent,
                "generation":conversation["generation"],
                "status":status,
                "activity":activity,
                "modelCalls":conversation["turn"]["modelCalls"].as_u64().unwrap_or(0),
                "toolCalls":conversation["turn"]["toolCalls"].as_u64().unwrap_or(0),
                "turnId":if has_turn {conversation["turn"]["id"].clone()} else {Value::Null},
                "lastEventAt":conversation["turn"]["terminalAt"].as_u64().map_or(Value::Null,|v|json!(v))
            }))
        })
        .collect::<Vec<_>>();
    let requests_by_ref = records
        .iter()
        .filter(|(key, _)| key.starts_with("request:"))
        .map(|(key, request)| {
            (
                text(&request["requestRef"]).to_owned(),
                (key.as_str(), request),
            )
        })
        .collect::<HashMap<_, _>>();
    let mut requests = vec![];
    if init["kind"] != "loop" || loop_request_id.is_some() {
        for (key, request) in records
            .iter()
            .filter(|(key, _)| key.starts_with("request:"))
        {
            let submission_id = text(&request["owner"]["submissionId"]);
            let Some(input) = inputs_by_submission.get(submission_id) else {
                continue;
            };
            if init["kind"] == "loop"
                && input["requestId"] != loop_request_id.as_deref().unwrap_or("")
            {
                continue;
            }
            let mut seen = HashSet::new();
            let origin = request_origin_conversation(records, request, &mut seen)?;
            let conversation_id =
                origin.map_or(Value::Null, |conversation| conversation["id"].clone());
            if scoped.is_some_and(|selected| conversation_id != selected["id"]) {
                continue;
            }
            let request_ref = text(&request["requestRef"]);
            let status = activity_request_status(
                key,
                request,
                Some(input),
                &requests_by_ref,
                &latest_attempts,
                active_requests,
                records,
                &mut HashSet::new(),
            )?;
            requests.push(json!({
                "requestRef":request_ref,
                "purpose":request["purpose"],
                "status":status,
                "conversationId":conversation_id
            }));
        }
        requests.sort_by_key(|request| text(&request["requestRef"]).to_owned());
    }

    Ok(json!({
        "sessionId":init["sessionId"],
        "commitSeq":commit_seq,
        "conversations":conversations,
        "requests":requests
    }))
}
pub(crate) fn inputs_from(records: &Records) -> Vec<Value> {
    let mut items = records
        .iter()
        .filter(|(k, _)| k.starts_with("input:"))
        .map(|(_, v)| v.clone())
        .collect::<Vec<_>>();
    items.sort_by_key(|i| number(&i["acceptedSeq"]));
    items
}
pub(crate) fn terminal_view(view: &Value) -> bool {
    ["completed", "failed", "cancelled", "discarded"].contains(&text(&view["status"]))
}
pub(crate) fn project_input(state: &Runtime, input: &Value) -> Value {
    let init = &state.journal.records["init"];
    let workflow = state
        .journal
        .records
        .get(&format!("workflow:{}", text(&input["submissionId"])));
    let request = state
        .journal
        .records
        .get(&format!("request:g:{}", text(&input["submissionId"])));
    let working = workflow.is_some() || request.is_some() || input["delivery"] == "included";
    let status = input["terminal"]["status"]
        .as_str()
        .unwrap_or(if !input["stop"].is_null() {
            "working"
        } else if !state.ready {
            "blocked"
        } else if working {
            "working"
        } else {
            "accepted"
        });
    let phase = if !input["terminal"].is_null() {
        status
    } else if !input["stop"].is_null() {
        "stopping"
    } else if !state.ready {
        &state.blocked
    } else if input["delivery"] == "queued" {
        "queued"
    } else if input["delivery"] == "included" {
        "conversation"
    } else if workflow.is_some() {
        "workflow"
    } else if request.is_some_and(|r| !r["result"].is_null()) {
        "validating"
    } else if request.is_some_and(|r| {
        state
            .journal
            .records
            .contains_key(&format!("attempt:{}:1", text(&r["requestRef"])))
    }) {
        "generating"
    } else {
        "accepted"
    };
    let mut view = json!({"sessionId":init["sessionId"],"requestId":input["requestId"],"commitSeq":state.journal.seq,"contentVersion":init["config"]["version"],"status":status,"cancelRequested":input["stop"]["status"]=="cancelled","progress":{"phase":phase}});
    if init["kind"] == "interactive" {
        view["historyHead"] = input.get("historyHead").cloned().unwrap_or_else(|| {
            state
                .journal
                .records
                .get(&format!("timeline-branch:{}", text(&input["branchId"])))
                .map_or(Value::Null, |b| b["head"].clone())
        });
    }
    if let Some(w) = workflow {
        view["progress"]["details"] = w["progress"].clone();
    }
    for key in ["branchId", "delivery", "turnId", "source", "scheduledAt"] {
        if !input[key].is_null() {
            view[key] = input[key].clone();
        }
    }
    if !input["delivery"].is_null() || !input["source"].is_null() {
        view["deadlineAt"] = input["deadlineAt"].clone();
    }
    if status == "completed" {
        view["output"] = input["terminal"]["output"].clone();
    } else if !input["terminal"].is_null() {
        view["error"] =
            json!({"code":input["terminal"]["code"],"message":input["terminal"]["code"]});
        if !input["terminal"]["details"].is_null() {
            view["error"]["details"] = input["terminal"]["details"].clone();
        }
    }
    view
}
pub(crate) fn public_tool_value(call: &Value, field: &str, inline_limit: usize) -> Value {
    use sha2::{Digest, Sha256};
    let value = if field == "arguments" {
        &call["prepared"]
    } else {
        &call["evidence"]["data"]
    };
    if field == "arguments" && !call["preparedArtifact"].is_null() {
        let artifact = &call["preparedArtifact"];
        return json!({"ref":{"callRef":call["callRef"],"field":field,"bytes":artifact["bytes"],"sha256":artifact["sha256"]}});
    }
    if field == "evidence" && !call["evidence"]["artifact"].is_null() {
        let artifact = &call["evidence"]["artifact"];
        return json!({"ref":{"callRef":call["callRef"],"field":field,"bytes":artifact["bytes"],"sha256":artifact["sha256"]}});
    }
    let bytes = serde_json::to_vec(value).unwrap();
    if bytes.len() <= inline_limit {
        json!({"value":value})
    } else {
        json!({"ref":{"callRef":call["callRef"],"field":field,"bytes":bytes.len(),"sha256":format!("{:x}",Sha256::digest(&bytes))}})
    }
}
