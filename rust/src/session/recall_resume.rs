//! 中断召回辅助合成的显式恢复(design §5 第 2-5 行)。
//!
//! 第 1 行(原声明未过工具派发点)与第 3 行(attempt 已登记为 pending 且未有可靠终态)
//! 不在这里续做:由既有恢复收尾按保守 `not-executed` / `result-unknown` 结算,零额外采样。
//!
//! 第 2 行(辅助请求已冻结、尚无 attempt)在原期限与剩余额度内完成该次首次派发并配对一次。
//! 第 4 行(attempt 1 已保存完整候选或明确模型失败、工具尚未配对)不重搜、不重采,在原范围、
//! 原预算与当前授权复核后同 `callRef` 配对一次。
//! 第 5 行(配对已提交)跳过,冷开只读已提交事实,零重复调用与计费。

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use serde_json::{Value, json};

use super::fact_read::MaterialRead;
use super::recall::{
    RecallOutcome, authorize_item, execute_synthesis_attempt, history_of,
    is_resumable_failed_attempt, resolve_recall_candidates, target_for_key,
};
use super::state::{SessionState, change, deadline_of, stopped_terminal, stopped_turn};
use super::{Session, Submission, Target};
use crate::core::conversation::{RECORD_KEY, append_messages};
use crate::core::model::{RecallNext, RecallRequestLink, parse_recall_link};
use crate::core::recall::RECALL_RECEIPT_BYTES;
use crate::core::recall::synthesis::{build_recall_receipt, validate_synthesis_result};
use crate::core::tool::receipt;
use crate::errors::{Error, Result};
use crate::records::attempt::select_attempts;
use crate::util::expired;

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InterruptedRecallStage {
    Frozen,
    Candidate,
    FailedDefinite,
}

pub(crate) struct InterruptedRecall {
    pub(crate) stage: InterruptedRecallStage,
    pub(crate) recall_ref: String,
    pub(crate) recall_request: Value,
    pub(crate) link: RecallRequestLink,
    pub(crate) answer_request: Value,
    pub(crate) call: Value,
    pub(crate) conversation_key: String,
    pub(crate) conversation_id: String,
    pub(crate) saved_attempt: Option<Value>,
}

pub(crate) struct PendingRecall {
    pub(crate) submission: Arc<Submission>,
    pub(crate) record: Value,
    pub(crate) positions: Vec<InterruptedRecall>,
    pub(crate) from_blocked: bool,
}

pub(crate) enum RecallResumeOutcome {
    Paired,
    Blocked,
    Stopped,
    Failed(String),
}

/// 一条输入上全部可恢复的召回合成位置(第 2 行与第 4 行)。
pub(crate) fn unfinished_recalls(
    records: &BTreeMap<String, Value>,
    order: &[String],
    request_id: &str,
) -> Result<Vec<InterruptedRecall>> {
    let attempts = select_attempts(records, order)?;
    let mut found = Vec::new();
    for id in order {
        let Some(recall_ref) = id.strip_prefix("request:") else {
            continue;
        };
        let Some(value) = records.get(id) else {
            continue;
        };
        if value["purpose"] != "recall" {
            continue;
        }
        if value["owner"]["submissionId"].as_str() != Some(request_id) {
            continue;
        }
        let link = parse_recall_link(value.get("recallFor").ok_or_else(corrupt)?)?;
        let call = records
            .get(&format!("call:{}", link.call_ref))
            .filter(|v| v.is_object())
            .ok_or_else(corrupt)?;
        receipt::checked_continuation(call)?;
        // 第 5 行:已配对/已闭合。
        if call["status"] != "running" {
            continue;
        }
        // 第 1 行:从未越过工具派发点。
        if call.get("dispatchStarted") == Some(&json!(false)) {
            continue;
        }
        let conversation_key = value["owner"]["conversationKey"]
            .as_str()
            .filter(|key| !key.is_empty())
            .ok_or_else(corrupt)?
            .to_owned();
        let conversation_id = records
            .get(&conversation_key)
            .and_then(|conv| conv["conversationId"].as_str())
            .filter(|cid| !cid.is_empty())
            .ok_or_else(corrupt)?
            .to_owned();
        if has_committed_receipt(records, &conversation_id, &link.call_ref) {
            continue;
        }
        let answer_request = records
            .get(&format!("request:{}", link.answer_ref))
            .filter(|v| v.is_object() && v["purpose"] == "answer")
            .ok_or_else(corrupt)?
            .clone();

        let mut matching: Vec<_> = attempts
            .iter()
            .filter(|attempt| attempt.request_reference == recall_ref)
            .collect();
        matching.sort_by_key(|attempt| attempt.number);
        if matching.len() > 1 {
            return Err(corrupt());
        }
        if matching.is_empty() {
            found.push(InterruptedRecall {
                stage: InterruptedRecallStage::Frozen,
                recall_ref: recall_ref.to_owned(),
                recall_request: value.clone(),
                link,
                answer_request,
                call: call.clone(),
                conversation_key,
                conversation_id,
                saved_attempt: None,
            });
            continue;
        }
        let only = matching[0].value;
        match only["status"].as_str() {
            // 第 3 行:pending attempt 结果未知,绝不重采。
            Some("pending") => continue,
            Some("succeeded") => {
                found.push(InterruptedRecall {
                    stage: InterruptedRecallStage::Candidate,
                    recall_ref: recall_ref.to_owned(),
                    recall_request: value.clone(),
                    link,
                    answer_request,
                    call: call.clone(),
                    conversation_key,
                    conversation_id,
                    saved_attempt: Some(only.clone()),
                });
            }
            Some("failed") => {
                if !is_resumable_failed_attempt(only) {
                    continue;
                }
                found.push(InterruptedRecall {
                    stage: InterruptedRecallStage::FailedDefinite,
                    recall_ref: recall_ref.to_owned(),
                    recall_request: value.clone(),
                    link,
                    answer_request,
                    call: call.clone(),
                    conversation_key,
                    conversation_id,
                    saved_attempt: Some(only.clone()),
                });
            }
            _ => return Err(corrupt()),
        }
    }
    Ok(found)
}

/// 某条 conversation 是否仍由当前 session 持有可继续驱动的载体。
pub(crate) fn continuable(state: &SessionState, key: &str) -> bool {
    if key == RECORD_KEY {
        return state.interactive();
    }
    if let Some(child) = state.child(key) {
        return child.conversation["status"] == "working";
    }
    state.investigation(key).is_some()
}

/// 检查当前等待恢复或 blocked 输入是否存在可续做的召回合成位置。
///
/// 已保存的停止决定与已到期限优先:命中时返回 `None`,交由既有收尾闭合。
/// 只在存在开放召回位置后才在锁外读取时钟,避免持锁回调与无召回时的额外时钟读取。
pub(crate) fn interrupted_recall(
    session: &Session,
    blocked: &[(String, Arc<Submission>)],
) -> Result<Option<PendingRecall>> {
    let candidates = {
        let state = session.lock();
        let records = state.journal.records();
        let order = state.journal.order();

        let inspect = |submission: &Arc<Submission>,
                       from_blocked: bool|
         -> Result<Option<(PendingRecall, Option<String>)>> {
            let request_id = &submission.request_id;
            let positions: Vec<InterruptedRecall> = unfinished_recalls(records, order, request_id)?
                .into_iter()
                .filter(|pos| continuable(&state, &pos.conversation_key))
                .collect();
            if positions.is_empty() {
                return Ok(None);
            }
            let Some(record) = state.input(request_id).cloned() else {
                return Err(corrupt());
            };
            let turn = record["turnId"].as_str().and_then(|id| state.turns.get(id));
            let stopped = match turn {
                Some(turn) => stopped_turn(state.stop.as_ref(), turn).is_some(),
                None => stopped_terminal(state.stop.as_ref(), &record).is_some(),
            };
            if stopped {
                return Ok(None);
            }
            let deadline = turn.and_then(deadline_of).or_else(|| deadline_of(&record));
            Ok(Some((
                PendingRecall {
                    submission: Arc::clone(submission),
                    record,
                    positions,
                    from_blocked,
                },
                deadline,
            )))
        };

        let mut found = Vec::new();
        if let Some(recovering) = state.recovering.as_ref()
            && let Some(item) = inspect(recovering, false)?
        {
            found.push(item);
        }
        for (request_id, submission) in blocked {
            if session.channel().is_loop()
                && state
                    .schedule
                    .as_ref()
                    .is_none_or(|schedule| schedule["active"].as_str() != Some(request_id.as_str()))
            {
                continue;
            }
            if submission.is_driving() {
                continue;
            }
            if let Some(item) = inspect(submission, true)? {
                found.push(item);
            }
        }
        found
    };

    for (pending, deadline) in candidates {
        if !expired(deadline.as_deref()) {
            return Ok(Some(pending));
        }
    }
    Ok(None)
}

/// 执行每个开放的第 2 / 第 4 行召回合成恢复位置并同 `callRef` 配对一次。
pub(crate) async fn resume_interrupted_recall(
    session: &Arc<Session>,
    pending: &PendingRecall,
) -> Result<RecallResumeOutcome> {
    let request_id = pending.submission.request_id.as_str();
    let deadline = deadline_of(&session.main_turn_record(&pending.record))
        .or_else(|| deadline_of(&pending.record));

    for position in &pending.positions {
        if session.closing()
            || pending.submission.is_cancelled()
            || session.input_settled(request_id)
        {
            return Ok(RecallResumeOutcome::Stopped);
        }
        if expired(deadline.as_deref()) {
            return Ok(RecallResumeOutcome::Failed("deadline".to_owned()));
        }
        {
            let state = session.lock();
            let call_open = state
                .calls
                .get(&position.link.call_ref)
                .is_some_and(|call| call["status"] == "running");
            if !call_open
                || has_committed_receipt(
                    state.journal.records(),
                    &position.conversation_id,
                    &position.link.call_ref,
                )
            {
                continue;
            }
        }

        let target = target_for_key(&position.conversation_key);
        let turn = position.call["turnId"]
            .as_str()
            .filter(|t| !t.is_empty())
            .ok_or_else(corrupt)?;
        let step_result: Result<Option<String>> = async {
            let history = history_of(session, &position.answer_request, &position.link.answer_ref)?;
            let selected_owned = resolve_recall_candidates(&history, &position.link.candidates)?;
            let selected_refs: Vec<&crate::core::recall::RecallItem> =
                selected_owned.iter().collect();

            match position.stage {
                InterruptedRecallStage::Frozen => {
                    match execute_synthesis_attempt(
                        session,
                        &pending.submission,
                        request_id,
                        target,
                        turn,
                        &position.recall_ref,
                        &position.recall_request,
                        &position.link,
                        &history,
                        &selected_refs,
                        deadline.as_deref(),
                        None,
                    )
                    .await?
                    {
                        RecallOutcome::Delivered { content, .. } => Ok(Some(content)),
                        RecallOutcome::Stopped => Ok(None),
                    }
                }
                InterruptedRecallStage::Candidate | InterruptedRecallStage::FailedDefinite => {
                    // 第 4 行:零重采样,按原范围与原预算复核全部候选(含未引用)的当前授权。
                    session.check("read")?;
                    {
                        let mut reader =
                            MaterialRead::new(session, &history.owner, &history.physical);
                        for item in &selected_refs {
                            authorize_item(session, &history, &mut reader, item)?;
                        }
                    }
                    let model = position.recall_request["model"]
                        .as_str()
                        .filter(|m| !m.is_empty())
                        .ok_or_else(corrupt)?;
                    session.check_model_execute(model)?;
                    if session.closing()
                        || pending.submission.is_cancelled()
                        || session.input_settled(request_id)
                    {
                        return Ok(None);
                    }
                    if expired(deadline.as_deref()) {
                        return Err(Error::deadline());
                    }
                    let allowed_refs: HashSet<&str> = selected_refs
                        .iter()
                        .map(|item| item.reference.as_str())
                        .collect();
                    let candidate = if position.stage == InterruptedRecallStage::Candidate {
                        let attempt = position.saved_attempt.as_ref().ok_or_else(corrupt)?;
                        let saved = saved_model_result(attempt)?;
                        validate_synthesis_result(&saved, &allowed_refs)
                    } else {
                        None
                    };
                    let next_val = position.link.next.as_ref().map(RecallNext::to_value);
                    let (_, content) = build_recall_receipt(
                        &position.link.status,
                        &selected_refs,
                        &position.link.query,
                        position.link.cap,
                        next_val.as_ref(),
                        candidate.as_ref(),
                    )?;
                    Ok(Some(content))
                }
            }
        }
        .await;

        match step_result {
            Ok(None) => return Ok(RecallResumeOutcome::Stopped),
            Ok(Some(content)) => {
                if session.closing()
                    || pending.submission.is_cancelled()
                    || session.input_settled(request_id)
                {
                    return Ok(RecallResumeOutcome::Stopped);
                }
                if expired(deadline.as_deref()) {
                    return Ok(RecallResumeOutcome::Failed("deadline".to_owned()));
                }
                if let Err(error) = pair_recall_success(session, position, &content) {
                    if session.closing()
                        || pending.submission.is_cancelled()
                        || session.input_settled(request_id)
                    {
                        return Ok(RecallResumeOutcome::Stopped);
                    }
                    return Ok(RecallResumeOutcome::Failed(error.code));
                }
            }
            Err(error) => {
                if session.closing()
                    || pending.submission.is_cancelled()
                    || session.input_settled(request_id)
                {
                    return Ok(RecallResumeOutcome::Stopped);
                }
                if error.code == "cancelled" {
                    return Ok(RecallResumeOutcome::Stopped);
                }
                if error.code == "authorization-unavailable" {
                    return Ok(RecallResumeOutcome::Blocked);
                }
                if error.code == "forbidden" {
                    let _ = pair_recall_failure(session, position, "forbidden");
                    return Ok(RecallResumeOutcome::Failed("forbidden".to_owned()));
                }
                return Ok(RecallResumeOutcome::Failed(error.code));
            }
        }
    }
    Ok(RecallResumeOutcome::Paired)
}

fn pair_recall_success(
    session: &Session,
    position: &InterruptedRecall,
    content: &str,
) -> Result<()> {
    let cap = RECALL_RECEIPT_BYTES.min(position.link.cap);
    if content.len() > cap {
        return Err(Error::new("context-budget", 400));
    }
    let value: Value =
        serde_json::from_str(content).map_err(|_| Error::new("internal-error", 500))?;
    let mut terminal = position.call.clone();
    if let Some(obj) = terminal.as_object_mut() {
        obj.remove("dispatchStarted");
    }
    terminal["status"] = json!("succeeded");
    terminal["evidence"] = json!({"value": value});
    terminal["recallRequestRef"] = json!(position.recall_ref);
    commit_pairing_batch(session, position, terminal, content, false)
}

fn pair_recall_failure(session: &Session, position: &InterruptedRecall, code: &str) -> Result<()> {
    let mut terminal = position.call.clone();
    if let Some(obj) = terminal.as_object_mut() {
        obj.remove("dispatchStarted");
    }
    terminal["status"] = json!("failed");
    terminal["error"] = receipt::failure(code, None);
    let content = receipt::error_text(code, None);
    commit_pairing_batch(session, position, terminal, &content, true)
}

fn commit_pairing_batch(
    session: &Session,
    position: &InterruptedRecall,
    terminal_call: Value,
    receipt_content: &str,
    is_error: bool,
) -> Result<()> {
    let mut state = session.lock();
    if session.closing() {
        return Err(Error::new("cancelled", 409));
    }
    let call_ref = position.link.call_ref.as_str();
    let request_id = position.call["requestId"].as_str().unwrap_or_default();
    if state.settled_for(request_id) {
        return Err(Error::new("cancelled", 409));
    }
    if state
        .calls
        .get(call_ref)
        .is_none_or(|current| current["status"] != "running")
        || has_committed_receipt(state.journal.records(), &position.conversation_id, call_ref)
    {
        return Ok(());
    }
    let target = target_for_key(&position.conversation_key);
    if matches!(target, Target::Main) {
        let turn_id = position.call["turnId"].as_str().unwrap_or_default();
        if state
            .turns
            .get(turn_id)
            .is_none_or(|turn| turn["status"] != "running")
        {
            return Err(Error::new("cancelled", 409));
        }
    } else if let Target::Child(key) = target
        && state
            .child(key)
            .is_none_or(|child| child.conversation["status"] != "working")
    {
        return Err(Error::new("cancelled", 409));
    }
    let conversation = state.conversation_of(target).cloned().ok_or_else(corrupt)?;
    let history = state.messages_of(target).to_vec();
    let declaration = history
        .iter()
        .find(|message| {
            message
                .get("toolCalls")
                .and_then(Value::as_array)
                .is_some_and(|calls| calls.iter().any(|entry| entry["callRef"] == call_ref))
        })
        .ok_or_else(corrupt)?;
    let declared_entry = declaration["toolCalls"]
        .as_array()
        .and_then(|calls| calls.iter().find(|entry| entry["callRef"] == call_ref))
        .ok_or_else(corrupt)?;
    let turn_id = position.call["turnId"]
        .as_str()
        .filter(|t| !t.is_empty())
        .ok_or_else(corrupt)?
        .to_owned();

    let mut changes = vec![change(format!("call:{call_ref}"), terminal_call)];
    let mut messages = vec![receipt::tool_value(
        declared_entry,
        receipt_content,
        is_error,
    )];

    // 同批闭合同一条 assistant 声明中尚未派发的兄弟调用,保持工具配对合法。
    let directory = crate::core::artifacts_dir(state.journal.path());
    let input_record = state
        .input(request_id)
        .cloned()
        .unwrap_or_else(|| json!({"requestId": request_id}));
    if let Some(entries) = declaration.get("toolCalls").and_then(Value::as_array) {
        for entry in entries {
            let Some(sibling_ref) = entry["callRef"].as_str() else {
                continue;
            };
            if sibling_ref == call_ref {
                continue;
            }
            if has_committed_receipt(
                state.journal.records(),
                &position.conversation_id,
                sibling_ref,
            ) {
                continue;
            }
            let existing = state.calls.get(sibling_ref);
            let should_close = match existing {
                None => true,
                Some(call) => {
                    call["status"] == "running"
                        && call.get("dispatchStarted") == Some(&json!(false))
                }
            };
            if !should_close {
                continue;
            }
            let mut closed = match existing {
                Some(call) => {
                    let mut copy = call.clone();
                    if let Some(obj) = copy.as_object_mut() {
                        obj.remove("dispatchStarted");
                    }
                    copy["status"] = json!("not-executed");
                    copy["error"] = receipt::failure("result-unknown", None);
                    copy
                }
                None => receipt::rejected(
                    entry,
                    &input_record,
                    &turn_id,
                    "result-unknown",
                    None,
                    &directory,
                )?,
            };
            if let Some(obj) = closed.as_object_mut() {
                obj.remove("dispatchStarted");
            }
            changes.push(change(format!("call:{sibling_ref}"), closed));
            messages.push(receipt::tool_value(
                entry,
                &receipt::error_text("result-unknown", None),
                true,
            ));
        }
    }

    append_messages(
        &mut changes,
        &position.conversation_key,
        &conversation,
        messages,
        &turn_id,
    );
    state.append(&changes)?;
    state.apply(&changes);
    Ok(())
}

fn saved_model_result(attempt: &Value) -> Result<Value> {
    let stop = attempt["stop"]
        .as_str()
        .filter(|s| matches!(*s, "stop" | "tools" | "length"))
        .ok_or_else(corrupt)?;
    let text = attempt["text"].as_str().unwrap_or_default();
    Ok(json!({
        "stop": stop,
        "text": text,
        "toolCalls": [],
    }))
}

fn has_committed_receipt(
    records: &BTreeMap<String, Value>,
    conversation_id: &str,
    call_ref: &str,
) -> bool {
    let prefix = format!("message:{conversation_id}:");
    records.iter().any(|(id, value)| {
        id.starts_with(&prefix) && value["role"] == "tool" && value["callRef"] == call_ref
    })
}
