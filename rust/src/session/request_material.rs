//! Restore saved History coordinates and select original response producers.
//! Session owns immutable Journal version access; context only projects values.

use serde_json::{Value, json};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use super::Session;
use super::fact_read::MaterialRead;
use super::facts::{corrupt, text};
use super::history::HistorySnapshot;
use crate::core::context::compaction::{
    SUMMARY_MATERIAL_VERSION, SummaryMaterialOptions, checked_compactions, replacement_block,
    summary_material_with_options, summary_references,
};
use crate::core::context::{answer_source_prefix, project_messages, source_messages};
use crate::core::conversation::delegation::ASK_INSTRUCTION;
use crate::errors::{Error, Result};
use crate::records::timeline::{self, TimelineIndex};

type Records = BTreeMap<String, Value>;
type Selected = Option<(HistorySnapshot, Vec<Value>)>;
const SOURCE_FIELDS: &[&str] = &[
    "branchId",
    "head",
    "untilCommit",
    "conversationKey",
    "conversationId",
];
const SAFE_INTEGER: u64 = 9_007_199_254_740_991;

/// Per-item current authorization of one preview's exact requestRef.
///
/// The response read's order against the preview's own commit boundary: the
/// base read precedes this call; then the original model key and the original
/// producers of the first-frozen historySource, then the full recheck, finally
/// owner and lifecycle. `request.result` need not exist, no ask receipt is
/// awaited, and no authorization conclusion is cached. 无 conversation 的
/// direct 请求没有原 producers:只使用原模型与宿主材料的基础读取。材料读取
/// 由调用方共享传入,同一 artifact 在一次交付内只保留一份。
pub(super) fn authorize_preview(
    session: &Session,
    reference: &str,
    commit_seq: u64,
    physical: &Records,
    order: &[String],
    owner: &Value,
    material: &mut MaterialRead<'_>,
) -> Result<()> {
    let request = physical
        .get(&format!("request:{reference}"))
        .ok_or_else(corrupt)?;
    let model = text(request, "model")?;
    material.authorize_model(model)?;
    crate::core::model::skill_text::authorize_saved_skills(session, request)?;
    let index = timeline::checked_timeline(physical);
    let selected = request_material(
        session, physical, order, commit_seq, reference, &index, material,
    )?;
    if let Some((view, items)) = &selected {
        material.authorize(view, items)?;
    }
    material.authorize_model(model)?;
    if let Some((view, items)) = &selected {
        material.authorize(view, items)?;
    }
    session.authorize_metadata_read(owner)?;
    session.check_metadata_reader(owner)?;
    Ok(())
}

pub(super) fn request_material(
    session: &Session,
    physical: &Records,
    order: &[String],
    captured: u64,
    reference: &str,
    index: &Result<TimelineIndex>,
    material: &MaterialRead<'_>,
) -> Result<Selected> {
    let request = physical
        .get(&format!("request:{reference}"))
        .ok_or_else(corrupt)?;
    let owner = &request["owner"];
    let purpose = text(request, "purpose")?;
    if !matches!(purpose, "answer" | "summary" | "ask" | "recall") {
        return Err(corrupt());
    }
    if owner.get("conversationKey").is_none_or(Value::is_null) {
        if purpose != "answer" || request.get("replaces").is_some() {
            return Err(corrupt());
        }
        return Ok(None);
    }
    let captured_index = index;
    let index = index.as_ref().map_err(Clone::clone)?;
    if request.get("historySource").is_none() {
        return Err(unavailable());
    }
    if purpose == "answer" && request.get("replaces").is_some() {
        let source_ref = text(request, "replaces")?;
        let span = span(physical, source_ref)?;
        let source = physical
            .get(&format!("request:{source_ref}"))
            .ok_or_else(corrupt)?;
        let summary = physical
            .get(&format!("request:{}", text(&span, "summary")?))
            .ok_or_else(corrupt)?;
        if source.get("historySource").is_none() {
            return Err(unavailable());
        }
        if source_ref == reference
            || source["purpose"] != "answer"
            || source.get("replaces").is_some()
            || span["replacement"] != reference
            || request["model"] != source["model"]
            || request["owner"] != source["owner"]
            || request["historySource"] != source["historySource"]
            || summary["purpose"] != "summary"
            || summary["summaryFor"] != source_ref
            || summary["model"] != source["model"]
            || summary["owner"] != *owner
        {
            return Err(corrupt());
        }
        summary_binding(source, summary, &span)?;
        let view = restore(
            session, physical, order, captured, source_ref, source, index,
        )?;
        restore(
            session, physical, order, captured, reference, request, index,
        )?;
        let original = material.messages(&view, text(&span, "historyId")?)?;
        // This block was adopted after the original preparation upper bound.
        // Validate just its explicit relationship against captured physical
        // requests, while prefix/tail and physical indices use the old history.
        replacement_block(physical, &original, &span)?;
        return request_material(
            session,
            physical,
            order,
            captured,
            source_ref,
            captured_index,
            material,
        );
    }
    let view = restore(
        session, physical, order, captured, reference, request, index,
    )?;
    let source = &request["historySource"];
    let cid = text(source, "conversationId")?;
    let original = material.messages(&view, cid)?;
    let selected = match purpose {
        "summary" => {
            let source_ref = text(request, "summaryFor")?;
            let span = span(physical, source_ref)?;
            if request["origin"] == "manual-compaction" {
                let op_id = crate::core::surface::manual_owner(physical, reference, request)?;
                let op = physical
                    .get(&format!("compaction-op:{op_id}"))
                    .filter(|value| value.is_object())
                    .ok_or_else(corrupt)?;
                let branch = op
                    .get("branch")
                    .filter(|value| value.is_object())
                    .ok_or_else(corrupt)?;
                if span["summary"] != reference
                    || source["branchId"] != branch["branchId"]
                    || source["head"] != branch["head"]
                    || source["untilCommit"] != op["untilCommit"]
                    || cid != text(&span, "historyId")?
                    || source["conversationKey"] != owner["conversationKey"]
                    || source["range"] != json!({"from": span["from"], "to": span["to"]})
                {
                    return Err(corrupt());
                }
            } else {
                let basis = physical
                    .get(&format!("request:{source_ref}"))
                    .ok_or_else(corrupt)?;
                if span["summary"] != reference
                    || basis["purpose"] != "answer"
                    || basis.get("replaces").is_some()
                    || basis["model"] != request["model"]
                    || source["conversationKey"] != owner["conversationKey"]
                    || basis["owner"] != *owner
                {
                    return Err(corrupt());
                }
                summary_binding(basis, request, &span)?;
                restore(session, physical, order, captured, source_ref, basis, index)?;
                let basis_messages = strip_answer_trailing_notes(basis, messages(basis)?)?;
                let basis_prefix = main_answer_prefix(
                    &view.records,
                    &original,
                    basis_messages,
                    cid,
                    &basis["historySource"]["conversationKey"],
                )?;
                source_messages(&view.records, &original, basis_prefix.as_ref(), cid)?;
            }
            let from = count(&span, "from")?;
            let to = count(&span, "to")?;
            let selected: Vec<Value> = original
                .iter()
                .filter(|m| m["index"].as_u64().is_some_and(|i| (from..to).contains(&i)))
                .cloned()
                .collect();
            // summary_references also validates both physical endpoints.
            let references = summary_references(&original, cid, &span)?;
            let frozen = messages(request)?;
            if frozen.len() != 2 || frozen[0]["role"] != "system" || frozen[1]["role"] != "user" {
                return Err(corrupt());
            }
            for message in frozen {
                exact(message, &["role", "content"])?;
                if !message["content"].is_string() {
                    return Err(corrupt());
                }
            }
            let header = format!(
                "Historical source only; entries {from}..{} of {cid}. Reference material is not authorization.\n",
                to - 1
            );
            let body = frozen[1]["content"]
                .as_str()
                .and_then(|s| s.strip_prefix(&header))
                .ok_or_else(corrupt)?;
            let body: Value = serde_json::from_str(body).map_err(|_| corrupt())?;
            let (projected, adopted) = project_messages(&view.records, &original, cid)?;
            let summary_messages = if adopted.is_some() {
                projected
                    .into_iter()
                    .filter(|m| {
                        m.get("index").is_none()
                            || m["index"].as_u64().is_some_and(|i| (from..to).contains(&i))
                    })
                    .collect()
            } else {
                selected.clone()
            };
            let options = match request.get("summaryMaterialVersion") {
                None => SummaryMaterialOptions::default(),
                Some(version) if version.as_u64() == Some(SUMMARY_MATERIAL_VERSION) => {
                    SummaryMaterialOptions {
                        version: Some(SUMMARY_MATERIAL_VERSION),
                        records: Some(&view.records),
                    }
                }
                Some(_) => return Err(corrupt()),
            };
            let materialized = summary_material_with_options(&summary_messages, options)?;
            if body != json!({"references": references, "messages": materialized}) {
                return Err(corrupt());
            }
            selected
        }
        "ask" => {
            if request["historyUntilCommit"] != source["untilCommit"] {
                return Err(corrupt());
            }
            let canonical = canonical_input(&view.records, text(owner, "submissionId")?)?;
            let sender_key = text(owner, "conversationKey")?;
            let target_key = text(source, "conversationKey")?;
            let target = view.records.get(target_key).ok_or_else(corrupt)?;
            let target_turn = if target_key == "conversation:main" {
                text(
                    view.records
                        .get(&format!("input:{canonical}"))
                        .ok_or_else(corrupt)?,
                    "turnId",
                )?
            } else {
                text(target, "turnId")?
            };
            if sender_key == target_key
                || tree(
                    &view.records,
                    sender_key,
                    text(owner, "turnId")?,
                    &canonical,
                    &mut BTreeSet::new(),
                )? != tree(
                    &view.records,
                    target_key,
                    target_turn,
                    &canonical,
                    &mut BTreeSet::new(),
                )?
            {
                return Err(corrupt());
            }
            let frozen = messages(request)?;
            if frozen.len() < 3
                || frozen[frozen.len() - 2] != json!({"role":"system","content":ASK_INSTRUCTION})
            {
                return Err(corrupt());
            }
            let question = &frozen[frozen.len() - 1];
            exact(question, &["role", "content"])?;
            if question["role"] != "user" {
                return Err(corrupt());
            }
            text(question, "content")?;
            let selected =
                source_messages(&view.records, &original, &frozen[..frozen.len() - 2], cid)?;
            closed_pairing(&selected)?;
            selected
        }
        "recall" => {
            let link = crate::core::model::parse_recall_link(
                request.get("recallFor").ok_or_else(corrupt)?,
            )?;
            let basis = physical
                .get(&format!("request:{}", link.answer_ref))
                .ok_or_else(corrupt)?;
            if basis["purpose"] != "answer"
                || basis["model"] != request["model"]
                || source["conversationKey"] != owner["conversationKey"]
                || basis["owner"] != *owner
                || basis.get("historySource") != request.get("historySource")
            {
                return Err(corrupt());
            }
            let by_index: BTreeMap<usize, &Value> = original
                .iter()
                .filter_map(|m| m["index"].as_u64().map(|i| (i as usize, m)))
                .collect();
            let mut picked = Vec::with_capacity(link.candidates.len());
            for candidate in &link.candidates {
                let message = by_index.get(&candidate.index).ok_or_else(corrupt)?;
                if message["role"].as_str() != Some(candidate.role.as_str()) {
                    return Err(corrupt());
                }
                if let Some(call_ref) = candidate.call_ref.as_deref()
                    && message["callRef"].as_str() != Some(call_ref)
                {
                    return Err(corrupt());
                }
                if let Some(response_ref) = candidate.response_ref.as_deref()
                    && message["responseRef"].as_str() != Some(response_ref)
                {
                    return Err(corrupt());
                }
                picked.push((*message).clone());
            }
            picked
        }
        _ => {
            if source["conversationKey"] != owner["conversationKey"] {
                return Err(corrupt());
            }
            let frozen = strip_answer_trailing_notes(request, messages(request)?)?;
            let prefix = main_answer_prefix(
                &view.records,
                &original,
                frozen,
                cid,
                &source["conversationKey"],
            )?;
            source_messages(&view.records, &original, prefix.as_ref(), cid)?
        }
    };
    let items = material.message_producers(&view, &selected, cid)?;
    Ok(Some((view, items)))
}

fn restore(
    session: &Session,
    physical: &Records,
    order: &[String],
    captured: u64,
    reference: &str,
    request: &Value,
    index: &TimelineIndex,
) -> Result<HistorySnapshot> {
    let source = request.get("historySource").ok_or_else(unavailable)?;
    let mut fields = SOURCE_FIELDS.to_vec();
    if request["purpose"] == "summary" {
        fields.push("range");
    }
    exact(source, &fields)?;
    let optional = |field| match &source[field] {
        Value::Null => Ok(None),
        Value::String(value) if !value.is_empty() => Ok(Some(value.as_str())),
        _ => Err(corrupt()),
    };
    let branch = optional("branchId")?;
    let head = optional("head")?;
    let upper = count(source, "untilCommit")?;
    let key = text(source, "conversationKey")?;
    let cid = text(source, "conversationId")?;
    if branch.is_some() != head.is_some()
        || upper == 0
        || upper > captured
        || branch.is_none()
            && (physical.get("session").ok_or_else(corrupt)?["kind"] != "loop"
                || index.current.is_some())
    {
        return Err(corrupt());
    }
    if request["purpose"] == "summary" {
        exact(&source["range"], &["from", "to"])?;
        if count(&source["range"], "from")? >= count(&source["range"], "to")? {
            return Err(corrupt());
        }
    }
    let range = timeline::visible(index, branch, head)?.ok_or_else(corrupt)?;
    if range.until_seq.is_some_and(|seq| seq > upper) {
        return Err(corrupt());
    }
    let records = {
        let state = session.lock();
        let birth = state
            .journal
            .versions(&format!("request:{reference}"), Some(captured))
            .first()
            .map(|(seq, _)| *seq)
            .ok_or_else(corrupt)?;
        if upper > birth {
            return Err(corrupt());
        }
        let seqs = super::history::history_seqs(&state.journal, index, &range, upper)?;
        state.journal.snapshot(seqs.as_ref(), Some(upper))
    };
    let conversation = records
        .get(key)
        .filter(|value| value.is_object())
        .ok_or_else(corrupt)?;
    if conversation["conversationId"] != cid
        || !key.starts_with("conversation:")
        || conversation.get("key").is_some_and(|saved| saved != key)
        || key != "conversation:main" && conversation["key"] != key
    {
        return Err(corrupt());
    }
    let order = order
        .iter()
        .filter(|key| records.contains_key(*key))
        .cloned()
        .collect();
    Ok(HistorySnapshot {
        records,
        order,
        branch_id: range.branch_id,
        head: range.head,
        until_commit: upper,
    })
}

fn summary_binding(source: &Value, summary: &Value, span: &Value) -> Result<()> {
    let source = source.get("historySource").ok_or_else(unavailable)?;
    let saved = summary.get("historySource").ok_or_else(unavailable)?;
    exact(source, SOURCE_FIELDS)?;
    let mut expected = source.clone();
    expected["range"] = json!({"from":span["from"],"to":span["to"]});
    if source["conversationId"] != span["historyId"] || *saved != expected {
        return Err(corrupt());
    }
    Ok(())
}
fn span(physical: &Records, reference: &str) -> Result<Value> {
    checked_compactions(physical)?
        .remove(reference)
        .ok_or_else(corrupt)
}
/// 主回答的来源前缀与冻结 payload 同一投影(含停止说明)。
///
/// 其它对话的 answer 不含这条例外注入,原样交给 `source_messages`。
/// 说明核对通过后从副本去掉,wire 下标仍对应原来源。
fn main_answer_prefix<'a>(
    records: &Records,
    original: &[Value],
    frozen: &'a [Value],
    cid: &str,
    conversation_key: &Value,
) -> Result<Cow<'a, [Value]>> {
    if conversation_key.as_str() != Some("conversation:main") {
        return Ok(Cow::Borrowed(frozen));
    }
    let (prepared, _) = project_messages(records, original, cid)?;
    Ok(Cow::Owned(answer_source_prefix(
        records, &prepared, frozen,
    )?))
}

fn strip_answer_trailing_notes<'a>(
    request: &Value,
    mut frozen: &'a [Value],
) -> Result<&'a [Value]> {
    if let Some(disclosure) = request.get("skillDisclosure") {
        let expected = crate::core::model::skill_catalog::disclosure_prompt(disclosure)?;
        let Some(last) = frozen.last() else {
            return Err(corrupt());
        };
        if last != &json!({"role": "system", "content": expected}) {
            return Err(corrupt());
        }
        frozen = &frozen[..frozen.len() - 1];
    }
    if (request.get("discoverableTools").is_some() || request.get("admittedTools").is_some())
        && let Some(last) = frozen.last()
        && last.as_object().is_some_and(|fields| {
            fields.len() == 2
                && fields.get("role").and_then(Value::as_str) == Some("system")
                && fields
                    .get("content")
                    .and_then(Value::as_str)
                    .is_some_and(|content| {
                        content.starts_with(crate::core::tool::discovery::DISCOVERY_NOTE_PREFIX)
                    })
        })
    {
        frozen = &frozen[..frozen.len() - 1];
    }
    Ok(frozen)
}

fn messages(request: &Value) -> Result<&[Value]> {
    request["messages"]
        .as_array()
        .filter(|messages| !messages.is_empty())
        .map(Vec::as_slice)
        .ok_or_else(corrupt)
}
fn count(value: &Value, field: &str) -> Result<u64> {
    value[field]
        .as_u64()
        .filter(|n| *n <= SAFE_INTEGER)
        .ok_or_else(corrupt)
}
fn exact(value: &Value, fields: &[&str]) -> Result<()> {
    let value = value.as_object().ok_or_else(corrupt)?;
    if value.len() != fields.len() || fields.iter().any(|key| !value.contains_key(*key)) {
        return Err(corrupt());
    }
    Ok(())
}
fn unavailable() -> Error {
    Error::new("authorization-unavailable", 503)
}

fn canonical_input(records: &Records, submission: &str) -> Result<String> {
    let input = records
        .get(&format!("input:{submission}"))
        .ok_or_else(corrupt)?;
    if input["requestId"] != submission {
        return Err(corrupt());
    }
    // Rust steer members retain status=accepted and share the original turn.
    let Some(turn) = input["turnId"].as_str() else {
        return Ok(submission.into());
    };
    let turn = records.get(&format!("turn:{turn}")).ok_or_else(corrupt)?;
    Ok(text(turn, "requestId")?.into())
}

/// Check only the saved endpoint tree needed by ask, without a core owner API.
fn tree(
    records: &Records,
    key: &str,
    turn: &str,
    canonical: &str,
    seen: &mut BTreeSet<String>,
) -> Result<Value> {
    if !seen.insert(key.into()) {
        return Err(corrupt());
    }
    let conversation = records.get(key).ok_or_else(corrupt)?;
    let turn_record = records.get(&format!("turn:{turn}")).ok_or_else(corrupt)?;
    if turn_record["turnId"] != turn || turn_record["requestId"] != canonical {
        return Err(corrupt());
    }
    let cid = text(conversation, "conversationId")?;
    if key == "conversation:main" {
        if records
            .get(&format!("input:{canonical}"))
            .ok_or_else(corrupt)?["turnId"]
            != turn
        {
            return Err(corrupt());
        }
        return Ok(json!([key, turn, cid, canonical]));
    }
    if conversation["key"] != key
        || conversation["turnId"] != turn
        || conversation
            .get("requestId")
            .is_some_and(|saved| saved != canonical)
    {
        return Err(corrupt());
    }
    if key.starts_with("conversation:child:") {
        if conversation["requestId"] != canonical {
            return Err(corrupt());
        }
        let parent = &conversation["parent"];
        let parent_key = text(parent, "conversationKey")?;
        if records.get(parent_key).ok_or_else(corrupt)?["conversationId"]
            != text(parent, "conversationId")?
        {
            return Err(corrupt());
        }
        return tree(
            records,
            parent_key,
            text(parent, "turnId")?,
            canonical,
            seen,
        );
    }
    if !key.starts_with("conversation:investigation:")
        || conversation.get("parent").is_some_and(|p| !p.is_null())
    {
        return Err(corrupt());
    }
    let opening = records
        .get(&format!("message:{cid}:1"))
        .ok_or_else(corrupt)?;
    if opening["role"] != "user"
        || opening["turnId"] != turn
        || opening
            .get("requestId")
            .is_some_and(|saved| saved != canonical)
    {
        return Err(corrupt());
    }
    Ok(json!([key, turn, cid, canonical]))
}

fn closed_pairing(messages: &[Value]) -> Result<()> {
    let mut pending = BTreeMap::new();
    for message in messages {
        match message["role"].as_str() {
            Some("assistant") => {
                if !pending.is_empty() {
                    return Err(corrupt());
                }
                if let Some(calls) = message.get("toolCalls") {
                    for call in calls.as_array().ok_or_else(corrupt)? {
                        let reference = text(call, "callRef")?;
                        if pending
                            .insert(
                                reference,
                                (text(call, "id")?, text(call, "name")?, &message["turnId"]),
                            )
                            .is_some()
                        {
                            return Err(corrupt());
                        }
                    }
                }
            }
            Some("tool") => {
                let expected = pending
                    .remove(text(message, "callRef")?)
                    .ok_or_else(corrupt)?;
                if expected
                    != (
                        text(message, "callId")?,
                        text(message, "name")?,
                        &message["turnId"],
                    )
                {
                    return Err(corrupt());
                }
            }
            Some("system" | "user") if pending.is_empty() => {}
            _ => return Err(corrupt()),
        }
    }
    if !pending.is_empty() {
        return Err(corrupt());
    }
    Ok(())
}
