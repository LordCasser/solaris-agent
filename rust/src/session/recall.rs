//! 把单次系统 `recall` 调用绑定到发起调用的冻结 answer 所采用的唯一压缩范围。
//!
//! 历史读取上界永不推进到最新头:首次 `replacement` 通过 `replaces` 找到同批
//! adoption 并在原冻结 `historySource` 快照上校验物理两端;后续 answer 读取
//! 各自准备快照上已采用的压缩范围。候选正文只在当前读取授权全部通过后才
//! 参与评分、邻项选择或返回摘录。

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use serde_json::{Value, json};

use super::fact_read::MaterialRead;
use super::history::{HistorySnapshot, MessageQuery};
use super::state::{change, deadline_of};
use super::{CHILD_PREFIX, Session, Submission, Target};
use crate::core::context::compaction::{checked_compactions, project_messages};
use crate::core::conversation::RECORD_KEY;
use crate::core::execution::qualification::{self, Qualification};
use crate::core::execution::tree_quota::{self, ModelFreeze};
use crate::core::execution::{Dispatch, dispatch_qualified, expiry_first};
use crate::core::model::skill_text::authorize_request_read;
use crate::core::model::{
    Attribution, Purpose, RecallCandidateLocator, RecallNext, RecallRequestLink, build_request,
    failed_attempt, pending_attempt, started_at, succeeded_attempt,
};
use crate::core::recall::synthesis::{
    SynthesisModelBounds, build_recall_receipt, build_recall_synthesis_messages,
    build_skipped_receipt, has_parent_synthesis_room, recall_candidate_locators,
    validate_synthesis_result,
};
use crate::core::recall::{
    self, RECALL_RECEIPT_BYTES, RecallArguments, RecallIdentity, RecallItem,
};
use crate::errors::{Error, Result};
use crate::util::expired;

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}

fn unavailable() -> Error {
    Error::new("authorization-unavailable", 503)
}

pub(super) struct BoundHistory {
    pub(super) span: Value,
    pub(super) messages: Vec<Value>,
    pub(super) snapshot: HistorySnapshot,
    pub(super) physical: BTreeMap<String, Value>,
    pub(super) owner: Value,
    pub(super) instance: String,
    pub(super) branch: String,
    pub(super) conversation_id: String,
}

/// 单次系统 `recall` 执行结果。
pub(crate) enum RecallOutcome {
    /// 完整内联 JSON 回执与可选的 `purpose = "recall"` 辅助请求引用。
    Delivered {
        content: String,
        recall_request_ref: Option<String>,
    },
    /// 停止/取消/共享额度已将输入收尾,调用方不再配对或覆盖终态。
    Stopped,
}

pub(super) fn target_for_key(key: &str) -> Target<'_> {
    if key == RECORD_KEY {
        Target::Main
    } else if key.starts_with(CHILD_PREFIX) {
        Target::Child(key)
    } else {
        Target::Investigation(key)
    }
}

fn optional_string(object: &serde_json::Map<String, Value>, key: &str) -> Result<Option<String>> {
    match object.get(key) {
        Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => Ok(Some(text.clone())),
        _ => Err(corrupt()),
    }
}

/// 在一次短暂同步锁作用域内捕获冻结 answer 对应的不可变历史快照与实例摘要。
pub(super) fn history_of(
    session: &Session,
    request: &Value,
    request_ref: &str,
) -> Result<BoundHistory> {
    let source = request
        .get("historySource")
        .ok_or_else(unavailable)?
        .as_object()
        .ok_or_else(corrupt)?;
    let branch_id = optional_string(source, "branchId")?;
    let head = optional_string(source, "head")?;
    let until_commit = source
        .get("untilCommit")
        .and_then(Value::as_u64)
        .filter(|seq| *seq > 0)
        .ok_or_else(corrupt)?;
    let conversation_key = source
        .get("conversationKey")
        .and_then(Value::as_str)
        .filter(|key| !key.is_empty())
        .ok_or_else(corrupt)?
        .to_owned();
    let conversation_id = source
        .get("conversationId")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .ok_or_else(corrupt)?
        .to_owned();

    let (instance, physical, owner, snapshot) = {
        let state = session.lock();
        let birth = state.journal.versions("session", None);
        let Some((1, birth_value)) = birth.first() else {
            return Err(corrupt());
        };
        let instance = crate::storage::value_digest(birth_value)?;
        let physical = state.journal.records().clone();
        let owner = physical
            .get("session")
            .and_then(|record| record.get("owner"))
            .cloned()
            .ok_or_else(corrupt)?;
        let query = MessageQuery {
            branch_id: branch_id.clone(),
            head: head.clone(),
            until_commit: Some(until_commit),
            ..Default::default()
        };
        let snapshot = HistorySnapshot::capture(&state, &query).map_err(|error| {
            if error.status == 400 {
                corrupt()
            } else {
                error
            }
        })?;
        (instance, physical, owner, snapshot)
    };

    if snapshot.branch_id != branch_id
        || snapshot.until_commit != until_commit
        || snapshot.head != head
    {
        return Err(corrupt());
    }
    let stored_cid = snapshot
        .records
        .get(&conversation_key)
        .and_then(|record| record.get("conversationId"))
        .and_then(Value::as_str);
    if stored_cid != Some(conversation_id.as_str()) {
        return Err(corrupt());
    }
    let target = target_for_key(&conversation_key);
    let messages = snapshot.messages(target)?;

    let span = match request.get("replaces") {
        Some(replaces) => {
            let source_ref = replaces
                .as_str()
                .filter(|id| !id.is_empty())
                .ok_or_else(corrupt)?;
            let span = checked_compactions(&physical)?
                .remove(source_ref)
                .ok_or_else(corrupt)?;
            if span["replacement"].as_str() != Some(request_ref)
                || span["historyId"].as_str() != Some(conversation_id.as_str())
            {
                return Err(corrupt());
            }
            let from = span["from"].as_u64().ok_or_else(corrupt)?;
            let to = span["to"].as_u64().ok_or_else(corrupt)?;
            if from >= to {
                return Err(corrupt());
            }
            let has_from = messages
                .iter()
                .any(|message| message.get("index").and_then(Value::as_u64) == Some(from));
            let has_to = messages
                .iter()
                .any(|message| message.get("index").and_then(Value::as_u64) == Some(to - 1));
            if !has_from || !has_to {
                return Err(corrupt());
            }
            span
        }
        None => {
            let (_, adopted) = project_messages(&snapshot.records, &messages, &conversation_id)?;
            adopted.ok_or_else(recall::not_found)?
        }
    };

    Ok(BoundHistory {
        span,
        messages,
        snapshot,
        physical,
        owner,
        instance,
        branch: branch_id.unwrap_or_default(),
        conversation_id,
    })
}

/// 复核单条候选的原材料当前读取权:工具回执递归核验原 prepared/sources 闭包,
/// assistant 正文核验产出冻结请求的来源及当时已消费历史。
pub(super) fn authorize_item(
    session: &Session,
    history: &BoundHistory,
    reader: &mut MaterialRead<'_>,
    item: &RecallItem,
) -> Result<()> {
    if item.role == "tool" {
        let call_ref = item
            .message
            .get("callRef")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .ok_or_else(unavailable)?;
        if !history
            .snapshot
            .records
            .contains_key(&format!("call:{call_ref}"))
        {
            return Err(unavailable());
        }
        return reader.authorize(
            &history.snapshot,
            &[json!({
                "callRef": call_ref,
                "conversationId": history.conversation_id,
            })],
        );
    }
    let response_ref = item
        .message
        .get("responseRef")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .ok_or_else(unavailable)?;
    let producing_request = history
        .snapshot
        .records
        .get(&format!("request:{response_ref}"))
        .filter(|value| value.is_object())
        .ok_or_else(corrupt)?;
    authorize_request_read(session, producing_request)?;
    let consumed: Vec<Value> = history
        .messages
        .iter()
        .filter(|entry| {
            entry
                .get("index")
                .and_then(Value::as_u64)
                .is_some_and(|idx| (idx as usize) < item.index)
        })
        .cloned()
        .collect();
    let items = reader.message_producers(&history.snapshot, &consumed, &history.conversation_id)?;
    reader.authorize(&history.snapshot, &items)
}

/// 回执完整编码上限:恒不超过 4096 字节,且按父请求已知剩余窗口收缩。
fn receipt_cap(request: &Value) -> Result<usize> {
    let Some(basis) = request.get("contextBudget").and_then(Value::as_object) else {
        return Ok(RECALL_RECEIPT_BYTES);
    };
    let Some(window) = basis.get("contextTokens").and_then(Value::as_u64) else {
        return Ok(RECALL_RECEIPT_BYTES);
    };
    let reserved = basis
        .get("reservedOutputTokens")
        .and_then(Value::as_u64)
        .unwrap_or_else(|| request["maxOutputTokens"].as_u64().unwrap_or(0));
    let headroom = basis
        .get("headroomTokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let estimated = basis
        .get("estimatedInputTokens")
        .and_then(Value::as_u64)
        .ok_or_else(corrupt)?;
    let remaining = window
        .checked_sub(reserved)
        .and_then(|rest| rest.checked_sub(headroom))
        .and_then(|allowance| allowance.checked_sub(estimated))
        .unwrap_or(0);
    if remaining < 1 {
        return Err(Error::new("context-budget", 400));
    }
    let bytes = usize::try_from(remaining.saturating_mul(3)).unwrap_or(RECALL_RECEIPT_BYTES);
    Ok(RECALL_RECEIPT_BYTES.min(bytes))
}

/// 把持久化的候选定位集合精确还原回原冻结历史里的 `RecallItem`。
pub(super) fn resolve_recall_candidates(
    history: &BoundHistory,
    candidates: &[RecallCandidateLocator],
) -> Result<Vec<RecallItem>> {
    let adoption = history.span["source"]
        .as_str()
        .filter(|id| !id.is_empty())
        .ok_or_else(corrupt)?;
    let identity = RecallIdentity {
        instance: &history.instance,
        branch: &history.branch,
        conversation: &history.conversation_id,
        adoption,
    };
    let units = recall::recall_units(
        &history.messages,
        &history.span,
        &identity,
        Some(&history.snapshot.records),
    )?;
    let by_ref: HashMap<&str, &RecallItem> = units
        .iter()
        .flat_map(|unit| unit.items.iter())
        .map(|item| (item.reference.as_str(), item))
        .collect();
    let mut resolved = Vec::with_capacity(candidates.len());
    for locator in candidates {
        let Some(item) = by_ref.get(locator.reference.as_str()) else {
            return Err(corrupt());
        };
        if item.message_id != locator.message_id
            || item.role != locator.role
            || item.index != locator.index
        {
            return Err(corrupt());
        }
        if let Some(call_ref) = locator.call_ref.as_deref()
            && item.message.get("callRef").and_then(Value::as_str) != Some(call_ref)
        {
            return Err(corrupt());
        }
        if let Some(response_ref) = locator.response_ref.as_deref()
            && item.message.get("responseRef").and_then(Value::as_str) != Some(response_ref)
        {
            return Err(corrupt());
        }
        resolved.push((*item).clone());
    }
    Ok(resolved)
}

/// 定位当前对话载体的默认 provider(供 `resolve_frozen` 核对旧无指纹请求)。
pub(super) fn carrier_provider_for(session: &Session, target: Target<'_>) -> Result<Value> {
    match target {
        Target::Main => Ok(session.provider().clone()),
        Target::Investigation(key) => {
            let config_name = {
                let state = session.lock();
                state
                    .investigation(key)
                    .and_then(|inv| inv.conversation["configuration"].as_str())
                    .map(str::to_owned)
                    .ok_or_else(corrupt)?
            };
            session
                .resolved_configuration(&config_name)
                .map(|resolved| resolved.provider)
                .ok_or_else(corrupt)
        }
        Target::Child(key) => {
            let target_name = {
                let state = session.lock();
                state
                    .child(key)
                    .and_then(|child| child.conversation["target"].as_str())
                    .map(str::to_owned)
                    .ok_or_else(corrupt)?
            };
            session
                .delegation()
                .and_then(|binding| {
                    binding
                        .targets
                        .into_iter()
                        .find(|t| t.configuration.name == target_name)
                })
                .map(|resolved| resolved.provider)
                .ok_or_else(corrupt)
        }
    }
}

pub(crate) fn is_stopped(
    session: &Session,
    submission: &Submission,
    request_id: &str,
    target: Target<'_>,
    qualification: Option<&dyn Qualification>,
) -> bool {
    if session.closing() || submission.is_cancelled() || session.input_settled(request_id) {
        return true;
    }
    if let Target::Child(key) = target
        && session
            .lock()
            .child(key)
            .is_none_or(|child| child.conversation["status"] != "working")
    {
        return true;
    }
    if let Some(qual) = qualification
        && qualification::check(session, Some(qual)).is_err()
    {
        return true;
    }
    false
}

/// 明确的 provider/协议失败(不含授权/停止/期限/额度/损坏/绑定漂移),
/// 在当前授权与资格仍成立时降级交付 `unavailable` + 原文证据且零自动重试。
pub(crate) fn is_definite_model_error(error: &Error) -> bool {
    if matches!(
        error.code.as_str(),
        "deadline"
            | "cancelled"
            | "forbidden"
            | "authorization-unavailable"
            | "corrupt-session"
            | "storage-failed"
            | "session-closed"
            | "implementation-incompatible"
            | "model-call-limit"
            | "tool-call-limit"
            | "model-limit"
            | "context-budget"
            | "invalid-workflow-call"
            | "invalid-model"
    ) {
        return false;
    }
    crate::core::surface::model_retryable(&error.code).is_some()
        || error.status == 502
        || error.retryable
}

/// 已落盘的失败 attempt 是否属于可降级交付 `unavailable` 的明确模型失败。
pub(crate) fn is_resumable_failed_attempt(attempt: &Value) -> bool {
    let Some(code) = attempt["error"]["code"].as_str() else {
        return false;
    };
    !matches!(
        code,
        "stop-unknown"
            | "deadline"
            | "cancelled"
            | "forbidden"
            | "authorization-unavailable"
            | "corrupt-session"
            | "storage-failed"
            | "session-closed"
            | "implementation-incompatible"
            | "model-call-limit"
            | "tool-call-limit"
            | "model-limit"
            | "context-budget"
            | "invalid-workflow-call"
            | "invalid-model"
    )
}

fn effective_deadline(session: &Session, record: &Value, target: Target<'_>) -> Option<String> {
    if matches!(target, Target::Main) {
        deadline_of(&session.main_turn_record(record))
    } else {
        deadline_of(record)
    }
}

/// 执行一次系统 `recall` 调用(同步 B1 确定性入口,无辅助合成)。
#[allow(dead_code)]
pub(crate) fn execute(
    session: &Session,
    prepared: &Value,
    request_ref: &str,
    request: &Value,
) -> Result<String> {
    let args = recall::parse_arguments(prepared)?;
    session.check("read")?;
    let history = history_of(session, request, request_ref)?;
    let adoption = history.span["source"]
        .as_str()
        .filter(|id| !id.is_empty())
        .ok_or_else(corrupt)?;
    let identity = RecallIdentity {
        instance: &history.instance,
        branch: &history.branch,
        conversation: &history.conversation_id,
        adoption,
    };
    let units = recall::recall_units(
        &history.messages,
        &history.span,
        &identity,
        Some(&history.snapshot.records),
    )?;
    let cap = receipt_cap(request)?;
    let mut reader = MaterialRead::new(session, &history.owner, &history.physical);
    match args {
        RecallArguments::Read {
            reference,
            offset,
            limit,
        } => {
            let item = recall::recall_item(&units, &reference)?;
            authorize_item(session, &history, &mut reader, item)?;
            Ok(recall::recall_page(item, offset, limit, cap)?.1)
        }
        RecallArguments::Query { query, cursor } => {
            let from = history.span["from"].as_u64().ok_or_else(corrupt)?;
            let to = history.span["to"].as_u64().ok_or_else(corrupt)?;
            let scope = [
                identity.instance,
                identity.branch,
                identity.conversation,
                identity.adoption,
                &from.to_string(),
                &to.to_string(),
            ]
            .join("\0");
            let (_, content) =
                recall::recall_query(&units, &query, &scope, cursor.as_deref(), cap, |items| {
                    for item in items {
                        authorize_item(session, &history, &mut reader, item)?;
                    }
                    Ok(())
                })?;
            Ok(content)
        }
    }
}

/// 执行一次系统 `recall` 调用,在宿主冻结 `recallSynthesis = true` 且预算/额度/窗口可行时
/// 冻结至多一个 `purpose = "recall"` 请求并派发至多一次无工具辅助采样。
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run(
    session: &Arc<Session>,
    submission: &Submission,
    record: &Value,
    target: Target<'_>,
    turn: &str,
    call_ref: &str,
    prepared: &Value,
    answer_ref: &str,
    answer_request: &Value,
    qualification: Option<&dyn Qualification>,
) -> Result<RecallOutcome> {
    let args = recall::parse_arguments(prepared)?;
    session.check("read")?;
    let history = history_of(session, answer_request, answer_ref)?;
    let adoption = history.span["source"]
        .as_str()
        .filter(|id| !id.is_empty())
        .ok_or_else(corrupt)?
        .to_owned();
    let identity = RecallIdentity {
        instance: &history.instance,
        branch: &history.branch,
        conversation: &history.conversation_id,
        adoption: &adoption,
    };
    let units = recall::recall_units(
        &history.messages,
        &history.span,
        &identity,
        Some(&history.snapshot.records),
    )?;
    let cap = receipt_cap(answer_request)?;

    let (query, cursor, search_status, selected_owned, phrase, next_val) = {
        let mut reader = MaterialRead::new(session, &history.owner, &history.physical);
        match args {
            RecallArguments::Read {
                reference,
                offset,
                limit,
            } => {
                let item = recall::recall_item(&units, &reference)?;
                authorize_item(session, &history, &mut reader, item)?;
                let content = recall::recall_page(item, offset, limit, cap)?.1;
                return Ok(RecallOutcome::Delivered {
                    content,
                    recall_request_ref: None,
                });
            }
            RecallArguments::Query { query, cursor } => {
                let from = history.span["from"].as_u64().ok_or_else(corrupt)?;
                let to = history.span["to"].as_u64().ok_or_else(corrupt)?;
                let scope = [
                    identity.instance,
                    identity.branch,
                    identity.conversation,
                    identity.adoption,
                    &from.to_string(),
                    &to.to_string(),
                ]
                .join("\0");
                let search = recall::search_recall_query(
                    &units,
                    &query,
                    &scope,
                    cursor.as_deref(),
                    |items| {
                        for item in items {
                            authorize_item(session, &history, &mut reader, item)?;
                        }
                        Ok(())
                    },
                )?;
                let selected_owned: Vec<RecallItem> =
                    search.selected.into_iter().cloned().collect();
                (
                    query,
                    cursor,
                    search.status,
                    selected_owned,
                    search.phrase,
                    search.next,
                )
            }
        }
    };

    let selected_refs: Vec<&RecallItem> = selected_owned.iter().collect();
    if answer_request.get("recallSynthesis") != Some(&json!(true)) {
        let evidence = recall::recall_evidence_excerpts(
            &selected_refs,
            &phrase,
            cap,
            search_status,
            next_val.as_ref(),
            "off",
        )?;
        let result = json!({
            "status": search_status,
            "evidence": evidence.iter().map(|page| page.value()).collect::<Vec<_>>(),
            "synthesis": "off",
            "answer": Value::Null,
            "citations": [],
            "next": next_val.unwrap_or(Value::Null),
        });
        let content = serde_json::to_string(&result).unwrap_or_default();
        if content.len() > cap {
            return Err(Error::new("context-budget", 400));
        }
        return Ok(RecallOutcome::Delivered {
            content,
            recall_request_ref: None,
        });
    }

    if selected_refs.is_empty() {
        let (_, content) =
            build_skipped_receipt(search_status, &[], &phrase, cap, next_val.as_ref())?;
        return Ok(RecallOutcome::Delivered {
            content,
            recall_request_ref: None,
        });
    }

    let request_id = answer_request["owner"]["submissionId"]
        .as_str()
        .filter(|id| !id.is_empty())
        .unwrap_or(submission.request_id.as_str());
    let conversation_key = answer_request["owner"]["conversationKey"]
        .as_str()
        .filter(|key| !key.is_empty())
        .ok_or_else(corrupt)?;
    let deadline = effective_deadline(session, record, target);

    if is_stopped(session, submission, request_id, target, qualification) {
        return Ok(RecallOutcome::Stopped);
    }
    if expired(deadline.as_deref()) {
        return Err(Error::deadline());
    }
    qualification::check(session, qualification)?;

    // 绑定漂移必须以 `implementation-incompatible` 穿透,不得降级为 skipped 或 unavailable。
    let carrier_provider = carrier_provider_for(session, target)?;
    let frozen_model =
        crate::core::model::selection::resolve_frozen(session, answer_request, &carrier_provider)?;
    let sampling = frozen_model.sampling();

    let query_status = if search_status == "partial" {
        "partial"
    } else {
        "matches"
    };
    let has_budget_basis = answer_request
        .get("contextBudget")
        .and_then(Value::as_object)
        .is_some();
    let context_tokens = sampling.entry.get("contextTokens").and_then(Value::as_u64);
    let room_ok = if has_budget_basis && context_tokens.is_some() {
        has_parent_synthesis_room(
            query_status,
            &selected_refs,
            &phrase,
            cap,
            next_val.as_ref(),
        )?
    } else {
        false
    };
    if !room_ok {
        let (_, content) = build_skipped_receipt(
            query_status,
            &selected_refs,
            &phrase,
            cap,
            next_val.as_ref(),
        )?;
        return Ok(RecallOutcome::Delivered {
            content,
            recall_request_ref: None,
        });
    }

    // 策略预检:保留至少 2 份模型额度(本次合成 + 下一次主回答)。
    let shared_remaining = {
        let state = session.lock();
        tree_quota::remaining_shared_model_calls(&state, request_id)
    };
    if shared_remaining.is_some_and(|remaining| remaining < 2) {
        let (_, content) = build_skipped_receipt(
            query_status,
            &selected_refs,
            &phrase,
            cap,
            next_val.as_ref(),
        )?;
        return Ok(RecallOutcome::Delivered {
            content,
            recall_request_ref: None,
        });
    }
    let conv_remaining = tree_quota::remaining_conversation_model_calls(
        session,
        request_id,
        conversation_key,
        turn,
    )?;
    if conv_remaining.is_some_and(|remaining| remaining < 2) {
        let (_, content) = build_skipped_receipt(
            query_status,
            &selected_refs,
            &phrase,
            cap,
            next_val.as_ref(),
        )?;
        return Ok(RecallOutcome::Delivered {
            content,
            recall_request_ref: None,
        });
    }

    let max_output_tokens = answer_request["maxOutputTokens"]
        .as_u64()
        .ok_or_else(corrupt)?;
    let Some(aux_messages) = build_recall_synthesis_messages(
        &query,
        &selected_refs,
        &phrase,
        SynthesisModelBounds {
            model: sampling.model,
            max_output_tokens,
            context_tokens: context_tokens.unwrap(),
        },
    ) else {
        let (_, content) = build_skipped_receipt(
            query_status,
            &selected_refs,
            &phrase,
            cap,
            next_val.as_ref(),
        )?;
        return Ok(RecallOutcome::Delivered {
            content,
            recall_request_ref: None,
        });
    };

    // 冻结逻辑请求前检查当前 execute 权限。
    session
        .check_model_execute(sampling.model)
        .map_err(|error| expiry_first(deadline.as_deref(), error))?;
    if is_stopped(session, submission, request_id, target, qualification) {
        return Ok(RecallOutcome::Stopped);
    }
    if expired(deadline.as_deref()) {
        return Err(Error::deadline());
    }
    qualification::check(session, qualification)?;

    let link_next = match next_val.as_ref() {
        Some(val) => Some(RecallNext {
            query: val["query"].as_str().ok_or_else(corrupt)?.to_owned(),
            cursor: val["cursor"].as_str().ok_or_else(corrupt)?.to_owned(),
        }),
        None => None,
    };
    let link = RecallRequestLink {
        call_ref: call_ref.to_owned(),
        answer_ref: answer_ref.to_owned(),
        query,
        cursor,
        status: query_status.to_owned(),
        next: link_next,
        cap,
        candidates: recall_candidate_locators(&selected_refs),
    };
    let origin = answer_request["origin"]
        .as_str()
        .filter(|o| !o.is_empty())
        .ok_or_else(corrupt)?
        .to_owned();
    let (recall_ref, mut recall_request) = build_request(
        sampling,
        &aux_messages,
        &[],
        Attribution {
            origin,
            purpose: Purpose::Recall,
            owner: answer_request["owner"].clone(),
        },
    );
    recall_request["wireModel"] = answer_request["wireModel"].clone();
    recall_request["maxOutputTokens"] = json!(max_output_tokens);
    if let Some(hash) = answer_request.get("modelBindingHash") {
        recall_request["modelBindingHash"] = hash.clone();
    } else if let Some(obj) = recall_request.as_object_mut() {
        obj.remove("modelBindingHash");
    }
    if let Some(hs) = answer_request.get("historySource") {
        recall_request["historySource"] = hs.clone();
    }
    recall_request["recallFor"] = link.to_value();

    // 原子检查共享/对话额度并冻结 `purpose = "recall"` 请求。
    tree_quota::take_model_call(session, request_id, conversation_key, turn)?;
    if is_stopped(session, submission, request_id, target, qualification) {
        return Ok(RecallOutcome::Stopped);
    }
    if expired(deadline.as_deref()) {
        return Err(Error::deadline());
    }
    let committed = tree_quota::commit_model_changes(
        session,
        request_id,
        &[change(
            format!("request:{recall_ref}"),
            recall_request.clone(),
        )],
        qualification,
    )?;
    if committed != ModelFreeze::Committed {
        return Ok(RecallOutcome::Stopped);
    }

    execute_synthesis_attempt(
        session,
        submission,
        request_id,
        target,
        turn,
        &recall_ref,
        &recall_request,
        &link,
        &history,
        &selected_refs,
        deadline.as_deref(),
        qualification,
    )
    .await
}

/// 派发已冻结 `purpose = "recall"` 请求的唯一 attempt(实时路径与第 2 行恢复共用)。
#[allow(clippy::too_many_arguments)]
pub(super) async fn execute_synthesis_attempt(
    session: &Arc<Session>,
    submission: &Submission,
    request_id: &str,
    target: Target<'_>,
    turn: &str,
    recall_ref: &str,
    recall_request: &Value,
    link: &RecallRequestLink,
    history: &BoundHistory,
    selected: &[&RecallItem],
    deadline: Option<&str>,
    qualification: Option<&dyn Qualification>,
) -> Result<RecallOutcome> {
    let bounded = |error| expiry_first(deadline, error);
    if is_stopped(session, submission, request_id, target, qualification) {
        return Ok(RecallOutcome::Stopped);
    }
    if expired(deadline) {
        return Err(Error::deadline());
    }
    qualification::check(session, qualification)?;

    let carrier_provider = carrier_provider_for(session, target)?;
    let frozen_model =
        crate::core::model::selection::resolve_frozen(session, recall_request, &carrier_provider)?;
    let sampling = frozen_model.sampling();
    session
        .check_model_execute(sampling.model)
        .map_err(bounded)?;
    let secret = session
        .resolve_secret_for(sampling.provider)
        .map_err(bounded)?;
    if is_stopped(session, submission, request_id, target, qualification) {
        return Ok(RecallOutcome::Stopped);
    }
    if expired(deadline) {
        return Err(Error::deadline());
    }
    qualification::check(session, qualification)?;

    // 宿主回调之后、attempt 登记之前,复核全部候选(含未引用项)当前 read 与 execute 权限。
    session.check("read").map_err(bounded)?;
    {
        let mut reader = MaterialRead::new(session, &history.owner, &history.physical);
        for item in selected {
            authorize_item(session, history, &mut reader, item).map_err(bounded)?;
        }
    }
    session
        .check_model_execute(sampling.model)
        .map_err(bounded)?;
    let conversation_key = target.record_id();
    tree_quota::take_model_call(session, request_id, &conversation_key, turn)?;
    if is_stopped(session, submission, request_id, target, qualification) {
        return Ok(RecallOutcome::Stopped);
    }
    if expired(deadline) {
        return Err(Error::deadline());
    }
    qualification::check(session, qualification)?;

    let pending = pending_attempt();
    if !qualification::record_attempt(session, qualification, request_id, recall_ref, &pending)? {
        return Ok(RecallOutcome::Stopped);
    }
    let started = started_at(&pending);

    let next_val = link.next.as_ref().map(RecallNext::to_value);
    let outcome = dispatch_qualified(
        session,
        sampling,
        submission,
        recall_ref,
        1,
        recall_request,
        &secret,
        deadline,
        qualification,
    )
    .await;

    match outcome {
        Ok(Dispatch::Cancelled) => Ok(RecallOutcome::Stopped),
        Err(error) => {
            let terminal = failed_attempt(&error.code, started.as_deref(), error.details.as_ref());
            let _ = qualification::record_attempt(
                session,
                qualification,
                request_id,
                recall_ref,
                &terminal,
            );
            if is_stopped(session, submission, request_id, target, qualification) {
                return Ok(RecallOutcome::Stopped);
            }
            if error.code == "deadline" || expired(deadline) {
                return Err(Error::deadline());
            }
            if is_definite_model_error(&error) {
                // 明确模型失败:当前 read(全部候选含未引用)/execute 仍成立时交付 unavailable + 原文证据。
                session.check("read").map_err(bounded)?;
                {
                    let mut reader = MaterialRead::new(session, &history.owner, &history.physical);
                    for item in selected {
                        authorize_item(session, history, &mut reader, item).map_err(bounded)?;
                    }
                }
                session
                    .check_model_execute(sampling.model)
                    .map_err(bounded)?;
                if is_stopped(session, submission, request_id, target, qualification) {
                    return Ok(RecallOutcome::Stopped);
                }
                if expired(deadline) {
                    return Err(Error::deadline());
                }
                qualification::check(session, qualification)?;
                let (_, content) = build_recall_receipt(
                    &link.status,
                    selected,
                    &link.query,
                    link.cap,
                    next_val.as_ref(),
                    None,
                )?;
                return Ok(RecallOutcome::Delivered {
                    content,
                    recall_request_ref: Some(recall_ref.to_owned()),
                });
            }
            Err(error)
        }
        Ok(Dispatch::Result(result)) => {
            // 停止优先于迟到结果。
            if is_stopped(session, submission, request_id, target, qualification) {
                return Ok(RecallOutcome::Stopped);
            }
            let terminal = succeeded_attempt(&result, started.as_deref());
            if !qualification::record_attempt(
                session,
                qualification,
                request_id,
                recall_ref,
                &terminal,
            )? {
                return Ok(RecallOutcome::Stopped);
            }
            if is_stopped(session, submission, request_id, target, qualification) {
                return Ok(RecallOutcome::Stopped);
            }
            if expired(deadline) {
                return Err(Error::deadline());
            }
            qualification::check(session, qualification)?;

            // 交付前对全部实际候选(含未引用项)再做一次当前 read 与 execute 复核。
            session.check("read").map_err(bounded)?;
            {
                let mut reader = MaterialRead::new(session, &history.owner, &history.physical);
                for item in selected {
                    authorize_item(session, history, &mut reader, item).map_err(bounded)?;
                }
            }
            session
                .check_model_execute(sampling.model)
                .map_err(bounded)?;
            if is_stopped(session, submission, request_id, target, qualification) {
                return Ok(RecallOutcome::Stopped);
            }
            if expired(deadline) {
                return Err(Error::deadline());
            }
            qualification::check(session, qualification)?;

            let allowed_refs: HashSet<&str> = selected
                .iter()
                .map(|item| item.reference.as_str())
                .collect();
            let candidate = validate_synthesis_result(&result, &allowed_refs);
            let (_, content) = build_recall_receipt(
                &link.status,
                selected,
                &link.query,
                link.cap,
                next_val.as_ref(),
                candidate.as_ref(),
            )?;
            Ok(RecallOutcome::Delivered {
                content,
                recall_request_ref: Some(recall_ref.to_owned()),
            })
        }
    }
}
