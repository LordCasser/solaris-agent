//! Original request ownership shared by metadata projections; no attempts or IO.

use crate::errors::{Error, Result};
use crate::records::checkpoint::INVESTIGATION_PREFIX;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
type Records = BTreeMap<String, Value>;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Owner<'a> {
    pub(super) submission: Option<&'a str>,
    pub(super) turn: Option<&'a str>,
    pub(super) conversation: Option<&'a str>,
}

/// 空闲手动压缩采样的唯一归属校验:双向绑定操作记录、压缩范围与唯一的 summary 请求。
pub(crate) fn manual_owner<'a>(
    records: &'a Records,
    reference: &str,
    request: &'a Value,
) -> Result<&'a str> {
    let owner = request
        .get("owner")
        .and_then(Value::as_object)
        .ok_or_else(corrupt)?;
    if request["origin"].as_str() != Some("manual-compaction")
        || request["purpose"].as_str() != Some("summary")
        || owner.len() != 2
        || owner.get("conversationKey").and_then(Value::as_str)
            != Some(crate::core::conversation::RECORD_KEY)
    {
        return Err(corrupt());
    }
    let operation_id = owner
        .get("operationId")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .ok_or_else(corrupt)?;
    let expected_source = format!("manual:{operation_id}");
    if text(request, "summaryFor")? != expected_source {
        return Err(corrupt());
    }
    let op = record(records, &format!("compaction-op:{operation_id}"))?;
    let span = record(records, &format!("compaction:{expected_source}"))?;
    let main_conv = conversation(records, crate::core::conversation::RECORD_KEY)?;
    if text(op, "operationId")? != operation_id
        || op.get("model") != request.get("model")
        || text(span, "source")? != expected_source
        || text(span, "summary")? != reference
        || span.get("historyId") != main_conv.get("conversationId")
    {
        return Err(corrupt());
    }
    Ok(operation_id)
}

pub(super) fn request<'a>(records: &'a Records, reference: &str) -> Result<&'a Value> {
    if reference.is_empty() {
        return Err(corrupt());
    }
    let request = record(records, &format!("request:{reference}"))?;
    agrees(request, "requestRef", reference)?;
    Ok(request)
}
fn own(request: &Value) -> Result<Owner<'_>> {
    let owner = request.get("owner").ok_or_else(corrupt)?;
    if owner.get("operationId").is_some() {
        return Err(corrupt());
    }
    Ok(Owner {
        submission: Some(text(owner, "submissionId")?),
        turn: optional_text(owner, "turnId")?,
        conversation: optional_text(owner, "conversationKey")?,
    })
}
pub(super) fn owner<'a>(
    records: &'a Records,
    reference: &str,
    current: &'a Value,
) -> Result<Owner<'a>> {
    if current["origin"].as_str() == Some("manual-compaction") {
        manual_owner(records, reference, current)?;
        return Ok(Owner {
            submission: None,
            turn: None,
            conversation: Some(crate::core::conversation::RECORD_KEY),
        });
    }
    let resolved = resolved(records, current)?;
    check_owner(records, resolved)?;
    Ok(resolved)
}

/// 只沿 summary/recall 链解析冻结归属，不核对被引用的 input/turn/conversation。
///
/// 恢复读取一个输入的判定时只问「这条请求属于谁」：链条断了、同一摘要或召回服务的
/// 源请求与它自己写得不一样仍是损坏，但引用记录的现状（最新 turn、恢复换过
/// 生命周期的调查）不参与判断——原请求的 owner 是冻结事实，恢复不改写它。
pub(super) fn resolved<'a>(records: &'a Records, mut current: &'a Value) -> Result<Owner<'a>> {
    let mut seen = BTreeSet::new();
    loop {
        let resolved = own(current)?;
        if let Some(source) = optional_text(current, "summaryFor")? {
            if !seen.insert(source) {
                return Err(corrupt());
            }
            let served = request(records, source)?;
            let original = own(served)?;
            if resolved != original {
                return Err(corrupt());
            }
            current = served;
        } else if current["purpose"] == "recall" || current.get("recallFor").is_some() {
            if current["purpose"] != "recall" {
                return Err(corrupt());
            }
            let link = crate::core::model::parse_recall_link(
                current.get("recallFor").ok_or_else(corrupt)?,
            )?;
            let answer_ref = current["recallFor"]["answerRef"]
                .as_str()
                .ok_or_else(corrupt)?;
            if !seen.insert(answer_ref) {
                return Err(corrupt());
            }
            let served = request(records, answer_ref)?;
            if served["purpose"] != "answer" {
                return Err(corrupt());
            }
            let original = own(served)?;
            if resolved != original {
                return Err(corrupt());
            }
            let call = record(records, &format!("call:{}", link.call_ref))?;
            if call["callRef"].as_str() != Some(link.call_ref.as_str())
                || call["turnId"].as_str() != resolved.turn
                || call["requestId"].as_str() != resolved.submission
            {
                return Err(corrupt());
            }
            current = served;
        } else {
            return Ok(resolved);
        }
    }
}
pub(super) fn check_owner(records: &Records, owner: Owner<'_>) -> Result<()> {
    let submission = owner.submission.ok_or_else(corrupt)?;
    let input = record(records, &format!("input:{submission}"))?;
    if text(input, "requestId")? != submission {
        return Err(corrupt());
    }
    if let Some(turn) = owner.turn {
        if turn_owner(records, turn)? != submission {
            return Err(corrupt());
        }
    }
    let Some(key) = owner.conversation else {
        return Ok(());
    };
    let value = conversation(records, key)?;
    // Main accumulates physical turns; its latest turn is not an ownership
    // witness for a historical request.
    if key == "conversation:main" {
        return Ok(());
    }
    let turn = owner.turn.ok_or_else(corrupt)?;
    let current_turn = text(value, "turnId")?;
    if turn_owner(records, current_turn)? != submission {
        return Err(corrupt());
    }
    agrees(value, "requestId", submission)?;
    if current_turn == turn {
        return Ok(());
    }
    if !key.starts_with(INVESTIGATION_PREFIX) {
        return Err(corrupt());
    }
    // Recovery recreates investigations under the same key with a new lifecycle
    // id and turn. Latest records cannot reconstruct every historical mapping;
    // keep the original frozen owner unless another fixed conversation now
    // explicitly owns its turn. Do not alias it to the current checkpoint.
    if records.iter().any(|(other_key, other)| {
        other_key.starts_with("conversation:")
            && other_key != "conversation:main"
            && other_key != key
            && other["turnId"].as_str() == Some(turn)
    }) {
        return Err(corrupt());
    }
    Ok(())
}
pub(super) fn turn_owner<'a>(records: &'a Records, turn: &str) -> Result<&'a str> {
    let value = record(records, &format!("turn:{turn}"))?;
    if text(value, "turnId")? != turn {
        return Err(corrupt());
    }
    text(value, "requestId")
}
pub(super) fn conversation<'a>(records: &'a Records, key: &str) -> Result<&'a Value> {
    if !key.starts_with("conversation:") {
        return Err(corrupt());
    }
    let value = record(records, key)?;
    agrees(value, "key", key)?;
    text(value, "conversationId")?;
    Ok(value)
}
fn record<'a>(records: &'a Records, key: &str) -> Result<&'a Value> {
    records
        .get(key)
        .filter(|value| value.is_object())
        .ok_or_else(corrupt)
}
fn text<'a>(value: &'a Value, field: &str) -> Result<&'a str> {
    value
        .get(field)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(corrupt)
}
fn optional_text<'a>(value: &'a Value, field: &str) -> Result<Option<&'a str>> {
    match value.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(_) => text(value, field).map(Some),
    }
}
fn agrees(value: &Value, field: &str, identity: &str) -> Result<()> {
    if value.get(field).is_some() && text(value, field)? != identity {
        return Err(corrupt());
    }
    Ok(())
}
fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}
