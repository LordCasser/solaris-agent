//! 在 answer 派发前阻塞摘要并原子采用,只消费本轮已经授权的固定 History。
//!
//! 本地预算与 endpoint `context-overflow` 共用这个准备位置的一次机会。
//! 主轮、调查、loop 与委派 child 走同一入口;摘要请求不递归压缩。
//!
//! [`resume_interrupted`] 是这次机会在崩溃/取消/关闭之后的续做:摘要请求、
//! 压缩记录与它服务的源请求都已提交,恢复沿用同一个 `request:<summary>` 与
//! `compaction:<source>`——已保存候选只校验后采用,否则按同一请求的下一次
//! attempt 序号重发(至多两次、原期限),不新建摘要请求,也不开第二次压缩。
//! [`unfinished`] 是两侧共享的读取:恢复据此找到要续做的位置,触发门据此
//! 拒绝再花一次仍开放的机会。

use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::{Value, json};

use super::qualification::{self, Qualification};
use super::tree_quota::{self, ModelFreeze};
use super::{Dispatch, dispatch_qualified as dispatch, expiry_first};
use crate::core::context::build_interactive_messages;
use crate::core::context::compaction::{
    COMPACTION_PREFIX, FIXED_END, NOTE, RangeInput, SUMMARY_MATERIAL_VERSION, Verdict, adopted,
    check_summary, checked_compactions, closed_range, compaction_key, fits, new_compaction,
    replacement_messages, summary_input_for_range, summary_references,
};
use crate::core::conversation::RECORD_KEY;
use crate::core::model::selection;
use crate::core::model::{
    Attribution, Purpose, Sampling, build_request, failed_attempt, pending_attempt,
    reestimate_budget, save_estimated_input, started_at, stopped_unknown_attempt,
    succeeded_attempt,
};
use crate::core::recall::{RECALL_HINT, with_recall_tools};
use crate::errors::{Error, Result};
use crate::llm::chat_completions::estimate_input_tokens;
use crate::records::attempt::select_attempts;
use crate::records::closure::closed_step_ends;
use crate::session::{ContextHistory, Session, Submission, Target, change};
use crate::util::{expired, new_ref, now};

/// 一个准备位置的摘要机会:两次 attempt,轮内与恢复共用同一上限。
pub(crate) const SUMMARY_ATTEMPTS: u64 = 2;

/// 每个准备位置最多摘要一次;停止时返回 None,其它放弃路径保留原冻结请求。
///
/// `overflow` 是 endpoint 已经以 `context-overflow` 拒绝这次派发。本地
/// `P >= B` 与这次溢出花掉同一机会;请求已带 `compactionAttempted` 时直接
/// 交回原请求,由调用方收成 `context-budget`。原请求先由 prepare 冻结,
/// answer 的 pending 在本函数返回后才登记。摘要沿原采样绑定与期限,独立登记
/// 最多两次 attempt。预算 H=0,保留至少 B/4 原文;不新增 headroom、`keepRecent`。
/// 所有提交锁都局限在同步作用域。
pub(crate) async fn compact_before_dispatch(
    session: &Arc<Session>,
    submission: &Submission,
    target: Target<'_>,
    sampling: Sampling<'_>,
    history: &ContextHistory,
    frozen: (String, Value, String),
    deadline: Option<&'_ str>,
    qualification: Option<&dyn Qualification>,
    overflow: bool,
) -> Result<Option<(String, Value, String)>> {
    qualification::check(session, qualification)?;
    let (reference, request, secret) = &frozen;
    let input_id = owner_request_id(request, submission);
    if stopped(session, input_id) {
        return Ok(None);
    }
    let projected = crate::core::model::skill_text::estimate_outbound(session, request)?;
    let Some(budget) = frozen_input_budget(request, sampling.entry) else {
        return Ok(Some(frozen));
    };
    let locally_over = !fits(projected, budget);
    if !locally_over && !overflow {
        return Ok(Some(frozen));
    }
    // 只有技能正文改变本地压缩判定时，才提前复核冻结来源。
    let skill_triggered =
        !overflow && locally_over && fits(estimate_input_tokens(request) as u64, budget);
    if skill_triggered && !authorize_budget_sources(session, input_id, request, deadline)? {
        return Ok(None);
    }
    if !compressible(request) {
        return Ok(Some(frozen));
    }
    let conversation = request["owner"]["conversationKey"]
        .as_str()
        .unwrap_or_default();
    if !unfinished(
        session,
        owner_request_id(request, submission),
        Some(conversation),
    )?
    .is_empty()
    {
        // 这个位置的一次机会已经提交且仍开放:崩溃把它留给恢复,本轮不得为同一
        // conversation 再开一次摘要。输入按自己的预算错误收尾。
        return Ok(Some(frozen));
    }
    let key = target.record_id();
    let conversation_id = history
        .records
        .get(&key)
        .and_then(|conversation| conversation["conversationId"].as_str())
        .ok_or_else(|| Error::new("corrupt-session", 503))?;
    let closed_ends = closed_step_ends(&history.records, &history.order, &key, &history.original)?;
    let Some(span) = closed_range(
        conversation_id,
        RangeInput {
            messages: &history.original,
            closed_ends: &closed_ends,
            keep_recent: (budget / 4).max(1),
            fixed_end: FIXED_END,
            previous: history.compaction.as_ref(),
        },
    )?
    else {
        return Ok(Some(frozen));
    };
    let payload = summary_input_for_range(
        &history.original,
        conversation_id,
        &span,
        history
            .compaction
            .as_ref()
            .map(|_| history.messages.as_slice()),
        Some(&history.records),
    )?;
    let references = summary_references(&history.original, conversation_id, &span)?;
    let summary_messages = payload["messages"]
        .as_array()
        .ok_or_else(|| Error::new("corrupt-session", 503))?;
    let summary_sampling = Sampling {
        max_output_tokens: request["maxOutputTokens"].as_u64(),
        ..sampling
    };
    let (summary_ref, mut summary) = build_request(
        summary_sampling,
        summary_messages,
        &[],
        Attribution {
            origin: request["origin"].as_str().unwrap_or_default().to_owned(),
            purpose: Purpose::Summary,
            owner: request["owner"].clone(),
        },
    );
    summary["summaryFor"] = json!(reference);
    summary["summaryMaterialVersion"] = json!(SUMMARY_MATERIAL_VERSION);
    summary["model"] = request["model"].clone();
    summary["wireModel"] = request["wireModel"].clone();
    if let Some(hash) = request.get("modelBindingHash") {
        summary["modelBindingHash"] = hash.clone();
    } else if let Some(fields) = summary.as_object_mut() {
        fields.remove("modelBindingHash");
    }
    // 摘要沿用原请求已固定的技能来源,不按当前层重取。
    if let Some(sources) = request.get("sources") {
        summary["sources"] = sources.clone();
    }
    if let Some(history_source) = request.get("historySource") {
        let mut source = history_source.clone();
        source["range"] = json!({"from": span["from"], "to": span["to"]});
        summary["historySource"] = source;
    }
    let summary_estimate = save_projected_estimate(session, &mut summary)?;
    if !fits(summary_estimate, budget) {
        if !skill_triggered
            && fits(estimate_input_tokens(&summary) as u64, budget)
            && !authorize_budget_sources(session, input_id, &summary, deadline)?
        {
            return Ok(None);
        }
        return Ok(Some(frozen));
    }
    // 摘要 attempt 也是这条 conversation 自己的模型调用:在冻结标记、压缩记录
    // 与摘要请求之前先读剩余额度,超额时不留下一个永远不会被采样的半截位置。
    tree_quota::take_model_call(
        session,
        owner_request_id(request, submission),
        request["owner"]["conversationKey"]
            .as_str()
            .unwrap_or_default(),
        request["owner"]["turnId"].as_str().unwrap_or_default(),
    )?;
    let previous = history
        .compaction
        .as_ref()
        .and_then(|record| record["source"].as_str());
    let fact = new_compaction(reference, &summary_ref, &span, previous, None);
    let mut marker = request.clone();
    marker["compactionAttempted"] = json!(true);
    let changes = [
        change(format!("request:{reference}"), marker),
        change(compaction_key(reference), fact.clone()),
        change(format!("request:{summary_ref}"), summary.clone()),
    ];
    if tree_quota::commit_model_changes(session, input_id, &changes, qualification)?
        != ModelFreeze::Committed
    {
        return Ok(None);
    }
    let candidate = sample_summary(
        session,
        submission,
        summary_sampling,
        &summary_ref,
        &summary,
        secret,
        deadline,
        qualification,
        history,
        target,
        1,
    )
    .await?;
    qualification::check(session, qualification)?;
    if stopped(session, input_id) {
        return Ok(None);
    }
    if expired(deadline) {
        return Err(Error::deadline());
    }
    let Some(candidate) = candidate else {
        return Ok(Some(frozen));
    };
    let Verdict::Accepted(text) = check_summary(Some(&candidate), &references) else {
        return Ok(Some(frozen));
    };
    let mut replacement = build_replacement(
        request,
        reference,
        &history.original,
        &span,
        &text,
        session.channel().recall().synthesis,
    )?;
    let replacement_estimate = save_projected_estimate(session, &mut replacement)?;
    if !fits(replacement_estimate, budget) {
        if !skill_triggered
            && fits(estimate_input_tokens(&replacement) as u64, budget)
            && !authorize_budget_sources(session, input_id, &replacement, deadline)?
        {
            return Ok(None);
        }
        return Ok(Some(frozen));
    }
    // 授权仍针对原固定 snapshot,不在摘要等待后重抓 latest 或授权合成块。
    history
        .authorize(session, target)
        .map_err(|error| expiry_first(deadline, error))?;
    if !can_execute(session, input_id, sampling.model, deadline, qualification)? {
        return Ok(None);
    }
    let replacement_ref = new_ref();
    if expired(deadline) {
        return Err(Error::deadline());
    }
    let changes = [
        change(compaction_key(reference), adopted(&fact, &replacement_ref)?),
        change(format!("request:{replacement_ref}"), replacement.clone()),
    ];
    if tree_quota::commit_model_changes(session, input_id, &changes, qualification)?
        != ModelFreeze::Committed
    {
        return Ok(None);
    }
    Ok(Some((replacement_ref, replacement, secret.clone())))
}

/// 一次 `context-overflow` 之后,这个准备位置还剩的压缩结果。
pub(crate) enum Overflow {
    /// 输入已收束,或压缩在停止/关闭中放弃。不另报预算。
    Stopped,
    /// 失败不是这次溢出。调用方沿原错误收尾。
    Unchanged,
    /// 机会已用过,或这次无法采用。失败 attempt 仍记 provider 的 `context-overflow`。
    Budget,
    /// 采用了另一份请求。调用方按新派发重走窗口,不重发原 payload。
    Retry((String, Value, String)),
}

/// 本地预算与 endpoint 溢出共用 [`compact_before_dispatch`] 的一次机会。
pub(crate) async fn recover_overflow(
    session: &Arc<Session>,
    submission: &Submission,
    target: Target<'_>,
    sampling: Sampling<'_>,
    history: &ContextHistory,
    frozen: (String, Value, String),
    deadline: Option<&str>,
    qualification: Option<&dyn Qualification>,
    error: &Error,
) -> Result<Overflow> {
    let reference = frozen.0.clone();
    let input_id = owner_request_id(&frozen.1, submission).to_owned();
    let attempted = frozen.1["compactionAttempted"] == true;
    if error.code != "context-overflow" || attempted {
        return Ok(if error.code == "context-overflow" {
            Overflow::Budget
        } else {
            Overflow::Unchanged
        });
    }
    let Some(recovered) = compact_before_dispatch(
        session,
        submission,
        target,
        sampling,
        history,
        frozen,
        deadline,
        qualification,
        true,
    )
    .await?
    else {
        return Ok(Overflow::Stopped);
    };
    if recovered.0 == reference || recovered.1["compactionAttempted"] != true {
        return Ok(if session.input_settled(&input_id) {
            Overflow::Stopped
        } else {
            Overflow::Budget
        });
    }
    Ok(Overflow::Retry(recovered))
}

/// 只有尚未花掉机会的会话 answer 可以压缩,摘要与 generation/direct 不行。
fn compressible(request: &Value) -> bool {
    request["purpose"] == "answer"
        && request["compactionAttempted"] != true
        && matches!(
            request["origin"].as_str(),
            Some(
                "interactive-turn"
                    | "investigation"
                    | "loop-round"
                    | "child-interactive"
                    | "child-workflow"
                    | "child-loop"
            )
        )
}

/// 持久结算看请求归属的业务输入。child 的取消句柄不是这条输入。
fn owner_request_id<'a>(request: &'a Value, submission: &'a Submission) -> &'a str {
    request["owner"]["submissionId"]
        .as_str()
        .filter(|id| !id.is_empty())
        .unwrap_or(&submission.request_id)
}

fn stopped(session: &Session, request_id: &str) -> bool {
    let state = session.lock();
    session.closing() || state.settled_for(request_id)
}

/// 技能正文改变预算判定时复核请求的整份来源，停止和原期限优先于回调结果。
fn authorize_budget_sources(
    session: &Session,
    input_id: &str,
    request: &Value,
    deadline: Option<&str>,
) -> Result<bool> {
    if stopped(session, input_id) {
        return Ok(false);
    }
    if expired(deadline) {
        return Err(Error::deadline());
    }
    let authorized = crate::core::model::skill_text::authorize_request_read(session, request);
    if stopped(session, input_id) {
        return Ok(false);
    }
    if expired(deadline) {
        return Err(Error::deadline());
    }
    authorized?;
    Ok(true)
}

/// 宿主回调在锁外,先复核已保存停止,期限优先于当前执行授权失败。
fn can_execute(
    session: &Session,
    request_id: &str,
    model: &str,
    deadline: Option<&str>,
    qualification: Option<&dyn Qualification>,
) -> Result<bool> {
    qualification::check(session, qualification)?;
    if stopped(session, request_id) {
        return Ok(false);
    }
    if expired(deadline) {
        return Err(Error::deadline());
    }
    session
        .check_model_execute(model)
        .map_err(|error| expiry_first(deadline, error))?;
    qualification::check(session, qualification)?;
    if stopped(session, request_id) {
        return Ok(false);
    }
    if expired(deadline) {
        return Err(Error::deadline());
    }
    Ok(true)
}

async fn sample_summary(
    session: &Session,
    submission: &Submission,
    sampling: Sampling<'_>,
    reference: &str,
    request: &Value,
    secret: &str,
    deadline: Option<&'_ str>,
    qualification: Option<&dyn Qualification>,
    history: &ContextHistory,
    target: Target<'_>,
    first: u64,
) -> Result<Option<Value>> {
    let input_id = owner_request_id(request, submission);
    for number in first..=SUMMARY_ATTEMPTS {
        if !can_execute(session, input_id, sampling.model, deadline, qualification)? {
            return Ok(None);
        }
        // 每次发送都是这条 conversation 自己的又一次 attempt,无论是触发方开的
        // 第一次还是恢复续做的下一次;已写入的 attempt 记录让重试只多占一次,
        // 不会重扣它背后的调用。
        tree_quota::take_model_call(
            session,
            input_id,
            request["owner"]["conversationKey"]
                .as_str()
                .unwrap_or_default(),
            request["owner"]["turnId"].as_str().unwrap_or_default(),
        )?;
        // 摘要 attempt 的派发前窗口(design-f12 D4):execute 授权之后、发送
        // 之前,对同一冻结 History 复核一次材料当前读取权——摘要正文来自
        // 这份原文,业务可在任何宿主回调里撤它的权,先发后查会让被撤材料
        // 进 provider。拒绝沿既有失败路径(deny→failed,不明→经驱动器映射
        // blocked)收束本轮,provider 零调用;采用前复查保持。
        if let Err(error) = history.authorize(session, target) {
            let error = expiry_first(deadline, error);
            let mut terminal = failed_attempt(&error.code, None, error.details.as_ref());
            terminal["number"] = json!(number);
            qualification::record_attempt(session, qualification, input_id, reference, &terminal)?;
            return Err(error);
        }
        // 摘要请求带着它服务的请求的来源,所以同一窗口一并复核:被拒的摘要
        // 不登记 pending,provider 不会收到这份原文的投影。
        if let Err(error) = crate::core::model::skill_text::authorize_request_read(session, request)
        {
            let error = expiry_first(deadline, error);
            let mut terminal = failed_attempt(&error.code, None, error.details.as_ref());
            terminal["number"] = json!(number);
            qualification::record_attempt(session, qualification, input_id, reference, &terminal)?;
            return Err(error);
        }
        let mut pending = pending_attempt();
        pending["number"] = json!(number);
        if !qualification::record_attempt(session, qualification, input_id, reference, &pending)? {
            return Ok(None);
        }
        let started = started_at(&pending);
        let outcome = dispatch(
            session,
            sampling,
            submission,
            reference,
            number,
            request,
            secret,
            deadline,
            qualification,
        )
        .await;
        qualification::check(session, qualification)?;
        if stopped(session, input_id) {
            return Ok(None);
        }
        let mut terminal = match &outcome {
            Ok(Dispatch::Cancelled) => return Ok(None),
            Ok(Dispatch::Result(result)) => succeeded_attempt(result, started.as_deref()),
            Err(error) => failed_attempt(&error.code, started.as_deref(), error.details.as_ref()),
        };
        terminal["number"] = json!(number);
        if !qualification::record_attempt(session, qualification, input_id, reference, &terminal)? {
            return Ok(None);
        }
        if let Ok(Dispatch::Result(result)) = outcome {
            return Ok(Some(result));
        }
    }
    Ok(None)
}

/// 本输入已提交但未完成的压缩:恢复要续做的那一次机会。
pub(crate) struct Unfinished {
    source: String,
    source_request: Value,
    summary: String,
    summary_request: Value,
    span: Value,
}

/// 一次续做的结论:采用了一块摘要,或这次机会以预算失败结束。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Resumed {
    /// 替换请求已提交:输入随后按既有收尾路径收束。
    Adopted,
    /// 机会用尽:候选不合格、两次 attempt 用完,或替换仍不 fit。
    Budget,
}

/// 一条已采用、仍待派发的 replacement 位置。
pub(crate) struct Continuation {
    /// replacement 所属的 conversation 记录键(委派 child 的记录键)。
    pub(crate) conversation: String,
    /// 已提交的 replacement 请求引用与它的 payload。
    pub(crate) reference: String,
    pub(crate) request: Value,
}

/// 本输入已采用、仍待派发的 replacement 位置。
///
/// 读的是已提交事实:压缩记录已经挂上 `replacement`、它的源请求仍是本输入的
/// answer,位置本身仍在(委派 child 仍 working),且这条 replacement 仍是那条
/// conversation 自己的最新 answer——同一 turn 上后来又有 answer 的位置已经往下
/// 走了,不是待派发的中断点。当前只有委派 child 在这里续派:主 turn 与调查采用
/// 之后仍按各自的既有收尾,不由这个读取方派发。
pub(crate) fn continuations(session: &Session, request_id: &str) -> Result<Vec<Continuation>> {
    let state = session.lock();
    let records = state.journal.records();
    let order = state.journal.order();
    let compactions = checked_compactions(records)?;
    let mut found = Vec::new();
    for id in order {
        let Some(source) = id.strip_prefix(COMPACTION_PREFIX) else {
            continue;
        };
        let Some(span) = compactions.get(source) else {
            continue;
        };
        let Some(replacement) = span["replacement"].as_str() else {
            continue;
        };
        let Some(source_request) = records.get(&format!("request:{source}")) else {
            continue;
        };
        if !owned_answer(source_request, request_id) {
            continue;
        }
        let Some(key) = source_request["owner"]["conversationKey"].as_str() else {
            continue;
        };
        let Some(child) = state.child(key) else {
            continue;
        };
        if child.conversation["status"] != "working" {
            continue;
        }
        let reference = format!("request:{replacement}");
        let Some(request) = records.get(&reference) else {
            return Err(corrupt());
        };
        if request["replaces"].as_str() != Some(source) {
            return Err(corrupt());
        }
        if answered_later(records, order, &reference, key) {
            continue;
        }
        found.push(Continuation {
            conversation: key.to_owned(),
            reference: replacement.to_owned(),
            request: request.clone(),
        });
    }
    Ok(found)
}

/// 一条请求之后是否还有同一 conversation 的 answer 请求，或该请求已产出的助手消息 / 召回合成请求。
fn answered_later(
    records: &BTreeMap<String, Value>,
    order: &[String],
    target: &str,
    conversation: &str,
) -> bool {
    let source_ref = target.strip_prefix("request:");
    let mut seen = false;
    for id in order {
        if id == target {
            seen = true;
            continue;
        }
        if !seen {
            continue;
        }
        let Some(value) = records.get(id) else {
            continue;
        };
        if id.starts_with("request:") {
            if value["purpose"] == "answer"
                && value["owner"]["conversationKey"].as_str() == Some(conversation)
            {
                return true;
            }
            if source_ref.is_some()
                && value["purpose"] == "recall"
                && value["recallFor"]["answerRef"].as_str() == source_ref
            {
                return true;
            }
        } else if source_ref.is_some()
            && id.starts_with("interrupt:")
            && value["requestRef"].as_str() == source_ref
        {
            return true;
        } else if source_ref.is_some()
            && id.starts_with("message:")
            && value["role"] == "assistant"
            && value["responseRef"].as_str() == source_ref
        {
            return true;
        }
    }
    false
}

/// 本输入留下、尚未采用的压缩位置。
///
/// 一条压缩仍开放的条件是:记录没有 `replacement`、源请求带 `compactionAttempted`、
/// 它冻结的摘要请求形状自洽,且它仍是**自己那条 conversation** 最新的 answer 请求。
/// 两个读取方共享这个事实——恢复据此续做那次摘要,触发门据此拒绝再花一次仍开放的
/// 机会。`conversation` 给出时只看那条 conversation 的位置:同一输入的其它
/// conversation(child、调查、父级)各自拥有自己的机会,不互相同一条摘要。
pub(crate) fn unfinished(
    session: &Session,
    request_id: &str,
    conversation: Option<&str>,
) -> Result<Vec<Unfinished>> {
    let state = session.lock();
    let records = state.journal.records();
    let order = state.journal.order();
    let compactions = checked_compactions(records)?;
    let mut found = Vec::new();
    for id in order {
        let Some(source) = id.strip_prefix(COMPACTION_PREFIX) else {
            continue;
        };
        let Some(span) = compactions.get(source) else {
            continue;
        };
        if span.get("replacement").is_some() || span.get("adoptedOp").is_some() {
            continue;
        }
        let Some(request) = records.get(&format!("request:{source}")) else {
            continue;
        };
        if !owned_answer(request, request_id) || request["compactionAttempted"] != true {
            continue;
        }
        let summary = span["summary"].as_str().unwrap_or_default();
        let Some(summary_request) = records.get(&format!("request:{summary}")) else {
            return Err(corrupt());
        };
        if summary_request["purpose"] != "summary"
            || summary_request["summaryFor"].as_str() != Some(source)
        {
            return Err(corrupt());
        }
        if conversation.is_some_and(|key| request["owner"]["conversationKey"].as_str() != Some(key))
        {
            continue;
        }
        if superseded(records, order, source, request) {
            continue;
        }
        found.push(Unfinished {
            source: source.to_owned(),
            source_request: request.clone(),
            summary: summary.to_owned(),
            summary_request: summary_request.clone(),
            span: span.clone(),
        });
    }
    Ok(found)
}

/// 恢复前找出仍可能派发的摘要。已有候选和耗尽次数的摘要只需本地收尾。
pub(crate) fn pending_summary_references(
    session: &Session,
    request_id: &str,
) -> Result<Vec<String>> {
    let mut references = Vec::new();
    for found in unfinished(session, request_id, None)? {
        if saved_candidate(session, &found.summary, &found.summary_request)?.is_none()
            && next_summary_attempt(session, &found.summary).is_some()
        {
            references.push(found.summary);
        }
    }
    Ok(references)
}

/// 续做一次被打断的压缩,再交回调用方的收尾。
///
/// 已提交事实已经点名了位置:同一个摘要请求、它覆盖的区间与它服务的源请求。
/// 恢复采用崩溃前已保存的候选;否则按同一请求的下一次 attempt 序号、在输入
/// 的原期限下重发。第二个摘要请求与第二条压缩记录永远不会出现。重发与采用
/// 沿用本轮自己的检查:同一两次上限、最后一次宿主回调与发送之间的来源复核、
/// 采用前的候选校验、来源复核与预算测试——因此这里撤权或到期都不会留下采用。
pub(crate) async fn resume_interrupted(
    session: &Arc<Session>,
    submission: &Submission,
    request_id: &str,
    deadline: Option<&str>,
) -> Result<Option<Resumed>> {
    let mut verdict = None;
    for found in unfinished(session, request_id, None)? {
        match finish(session, submission, request_id, deadline, found).await? {
            Some(Resumed::Budget) => verdict = Some(Resumed::Budget),
            Some(Resumed::Adopted) if verdict.is_none() => verdict = Some(Resumed::Adopted),
            _ => {}
        }
    }
    Ok(verdict)
}

/// 续做一个未完成的压缩:采用它的块,或结束这次机会。
async fn finish(
    session: &Arc<Session>,
    submission: &Submission,
    request_id: &str,
    deadline: Option<&str>,
    found: Unfinished,
) -> Result<Option<Resumed>> {
    if expired(deadline) || stopped(session, request_id) {
        return Ok(None);
    }
    let Unfinished {
        source,
        source_request,
        summary,
        summary_request,
        span,
    } = found;
    let carrier = carrier(session, &source_request)?;
    let target = carrier.target();
    let prepared = session.history_context(target)?;
    let references = summary_references(
        &prepared.original,
        span["historyId"].as_str().unwrap_or_default(),
        &span,
    )?;
    let candidate = match saved_candidate(session, &summary, &summary_request)? {
        Some(candidate) => candidate,
        None => {
            settle_abandoned(session, request_id, &summary)?;
            let Some(number) = next_summary_attempt(session, &summary) else {
                return Ok(Some(Resumed::Budget));
            };
            if stopped(session, request_id) {
                return Ok(None);
            }
            if expired(deadline) {
                return Err(Error::deadline());
            }
            let route = selection::resolve_frozen(session, &summary_request, &carrier.provider)?;
            let sampling = route.sampling();
            if !can_execute(session, request_id, sampling.model, deadline, None)? {
                return Ok(None);
            }
            let secret = session.resolve_secret_for(sampling.provider)?;
            let sampled = sample_summary(
                session,
                submission,
                sampling,
                &summary,
                &summary_request,
                &secret,
                deadline,
                None,
                &prepared,
                target,
                number,
            )
            .await;
            match sampled? {
                Some(candidate) => candidate,
                None => return Ok(Some(Resumed::Budget)),
            }
        }
    };
    let Verdict::Accepted(text) = check_summary(Some(&candidate), &references) else {
        return Ok(Some(Resumed::Budget));
    };
    let model = source_request["model"].as_str().ok_or_else(corrupt)?;
    session.check_model_execute(model)?;
    if !can_execute(session, request_id, model, deadline, None)? {
        return Ok(None);
    }
    prepared.authorize(session, target)?;
    let budget = frozen_budget(&source_request)?;
    adopt(
        session,
        request_id,
        &source,
        &source_request,
        &span,
        &prepared.original,
        &text,
        budget,
        deadline,
    )
}

/// 续做所在的 conversation:它自己的采样绑定与固定历史目标。
struct Carrier {
    kind: CarrierKind,
    provider: Value,
}

enum CarrierKind {
    Main,
    Investigation(String),
    Child(String),
}

impl Carrier {
    fn target(&self) -> Target<'_> {
        match &self.kind {
            CarrierKind::Main => Target::Main,
            CarrierKind::Investigation(key) => Target::Investigation(key),
            CarrierKind::Child(key) => Target::Child(key),
        }
    }
}

/// 源请求回答的那条 conversation,连同它的 provider 绑定。
///
/// 续发需要那次对话自己的 provider:调查或委派配置可能使用与 session 主
/// channel 不同的模型绑定。
fn carrier(session: &Session, source: &Value) -> Result<Carrier> {
    let key = source["owner"]["conversationKey"]
        .as_str()
        .filter(|key| !key.is_empty())
        .ok_or_else(corrupt)?;
    if key == RECORD_KEY {
        return Ok(Carrier {
            kind: CarrierKind::Main,
            provider: session.provider().clone(),
        });
    }
    let (kind, name) = {
        let state = session.lock();
        if let Some(investigation) = state.investigations.get(key) {
            (
                CarrierKind::Investigation(key.to_owned()),
                investigation.conversation["configuration"]
                    .as_str()
                    .map(str::to_owned),
            )
        } else if let Some(child) = state.children.get(key) {
            (
                CarrierKind::Child(key.to_owned()),
                child.conversation["target"].as_str().map(str::to_owned),
            )
        } else {
            return Err(corrupt());
        }
    };
    let name = name.as_deref().ok_or_else(corrupt)?;
    let resolved = match &kind {
        CarrierKind::Investigation(_) => session.resolved_configuration(name),
        CarrierKind::Child(_) => session
            .delegation()
            .and_then(|binding| binding.target(name).cloned()),
        CarrierKind::Main => None,
    };
    let resolved = resolved.ok_or_else(corrupt)?;
    Ok(Carrier {
        kind,
        provider: resolved.provider,
    })
}

/// 一次被打断的摘要已经保存的候选。
///
/// 成功的 attempt 保留完整答案,包括候选校验必须看到的工具调用;写在它旁边
/// 的请求 `result` 只缺这一项,所以在没有 attempt 记录存活时由它顶替。
fn saved_candidate(session: &Session, summary: &str, request: &Value) -> Result<Option<Value>> {
    let state = session.lock();
    saved_candidate_in(
        state.journal.records(),
        state.journal.order(),
        summary,
        request,
    )
}

pub(crate) fn saved_candidate_in(
    records: &BTreeMap<String, Value>,
    order: &[String],
    summary: &str,
    request: &Value,
) -> Result<Option<Value>> {
    let mut attempts = select_attempts(records, order)?
        .into_iter()
        .filter(|attempt| attempt.request_reference == summary)
        .map(|attempt| (attempt.number, attempt.value.clone()))
        .collect::<Vec<_>>();
    attempts.sort_by(|left, right| right.0.cmp(&left.0));
    if let Some((_, mut candidate)) = attempts
        .into_iter()
        .find(|(_, candidate)| candidate["status"] == "succeeded")
    {
        if candidate["summaryHadToolCalls"] == true {
            candidate["stop"] = json!("tools");
        }
        if !candidate["text"].is_string()
            || !matches!(
                candidate["stop"].as_str(),
                Some("stop" | "tools" | "length")
            )
        {
            return Err(corrupt());
        }
        return Ok(Some(candidate));
    }
    Ok(request
        .get("result")
        .filter(|result| result.is_object())
        .cloned())
}

/// 把崩溃丢掉结局的 attempt 按原身份补记为 `stop-unknown`。
///
/// 派发随进程一起死了,终态没有回来:记录保留序号、开始时间、已观测计量与
/// 确认,只把结果改成未知。先结算它,续发才是同一请求的下一个序号,而不是
/// 同一身份下的第二次发送。
fn settle_abandoned(session: &Session, request_id: &str, summary: &str) -> Result<()> {
    let pending = {
        let state = session.lock();
        select_attempts(state.journal.records(), state.journal.order())?
            .into_iter()
            .filter(|attempt| {
                attempt.request_reference == summary && attempt.value["status"] == "pending"
            })
            .map(|attempt| attempt.value.clone())
            .collect::<Vec<_>>()
    };
    for attempt in pending {
        session.record_attempt(request_id, summary, &stopped_unknown_attempt(&attempt))?;
    }
    Ok(())
}

fn next_summary_attempt(session: &Session, reference: &str) -> Option<u64> {
    let number = next_attempt_number(session, reference);
    (number <= SUMMARY_ATTEMPTS).then_some(number)
}

/// 一个冻结请求的下一个 attempt 序号;已有 attempt 原位保留。
fn next_attempt_number(session: &Session, reference: &str) -> u64 {
    let state = session.lock();
    next_attempt_number_in(state.journal.records(), reference)
}

pub(crate) fn next_attempt_number_in(records: &BTreeMap<String, Value>, reference: &str) -> u64 {
    let mut highest = records
        .get(&format!("attempt:{reference}"))
        .and_then(|attempt| attempt["number"].as_u64())
        .unwrap_or_default();
    let prefix = format!("attempt:{reference}:");
    for (key, attempt) in records {
        if key.starts_with(&prefix) {
            highest = highest.max(attempt["number"].as_u64().unwrap_or_default());
        }
    }
    highest + 1
}

/// 源请求随冻结一起保存的输入预算。
///
/// 崩溃会跨过它运行时的绑定,所以替换按源请求自己携带的窗口与输出预留度量,
/// 而不是重开后的部署现在声明什么。
fn frozen_budget(source: &Value) -> Result<u64> {
    frozen_input_budget(source, &Value::Null).ok_or_else(corrupt)
}

/// 优先冻结 `contextBudget` 的窗口、输出预留和 headroom。没有快照时才用目录项。
///
/// headroom 缺省为 0。已写入的余量只缩小可用输入，不在投影时另给额度。
pub(crate) fn frozen_input_budget(request: &Value, entry: &Value) -> Option<u64> {
    let (window, output, headroom) = if let Some(budget) = request.get("contextBudget") {
        (
            budget.get("contextTokens").and_then(Value::as_u64)?,
            budget
                .get("reservedOutputTokens")
                .and_then(Value::as_u64)
                .unwrap_or_else(|| request["maxOutputTokens"].as_u64().unwrap_or_default()),
            budget
                .get("headroomTokens")
                .and_then(Value::as_u64)
                .unwrap_or(0),
        )
    } else {
        (
            entry.get("contextTokens").and_then(Value::as_u64)?,
            request["maxOutputTokens"].as_u64().unwrap_or_default(),
            0,
        )
    };
    window
        .checked_sub(output)?
        .checked_sub(headroom)
        .filter(|budget| *budget > 0)
}

/// 把实际发送投影的估值写入请求，并返回这个数。不改绑定哈希和窗口基准。
///
/// 没有技能来源时，消息和工具已经在请求上，沿用 [`reestimate_budget`]。
/// 有来源时按快照正文投影，不把未附正文的估值留下。
pub(crate) fn save_projected_estimate(session: &Session, request: &mut Value) -> Result<u64> {
    if crate::core::model::skill_text::skill_source_names(request.get("sources")).is_empty() {
        reestimate_budget(request);
        return Ok(request["contextBudget"]["estimatedInputTokens"]
            .as_u64()
            .unwrap_or(0));
    }
    let estimate = crate::core::model::skill_text::estimate_outbound(session, request)?;
    save_estimated_input(request, estimate);
    Ok(estimate)
}

fn build_replacement(
    source_request: &Value,
    source_ref: &str,
    original: &[Value],
    span: &Value,
    text: &str,
    recall_synthesis: bool,
) -> Result<Value> {
    let mut messages = replacement_messages(original, span, text)?;
    let block = messages
        .iter_mut()
        .find(|message| {
            message
                .get("content")
                .and_then(Value::as_str)
                .is_some_and(|content| content.starts_with(NOTE))
        })
        .ok_or_else(corrupt)?;
    let current = block["content"].as_str().ok_or_else(corrupt)?;
    block["content"] = json!(format!("{current}\n\n{RECALL_HINT}"));
    let mut replacement = source_request.clone();
    let mut projected = build_interactive_messages(&messages);
    if let Some(status) = source_request
        .get("messages")
        .and_then(Value::as_array)
        .and_then(|messages| crate::core::tool::discovery::discovery_status_text(messages))
    {
        projected.push(json!({"role": "system", "content": status}));
    }
    // 压缩腾出的窗口不重新展开大目录:替换请求沿用源 answer 冻结的技能目录模式、元数据与可加载 ID。
    if let Some(disclosure) = source_request.get("skillDisclosure") {
        let prompt = crate::core::model::skill_catalog::disclosure_prompt(disclosure)?;
        projected.push(json!({"role": "system", "content": prompt}));
    }
    replacement["messages"] = json!(projected);
    let existing = source_request
        .get("tools")
        .and_then(Value::as_array)
        .map(Vec::as_slice);
    replacement["tools"] = Value::Array(with_recall_tools(existing));
    if recall_synthesis && crate::core::recall::declares_system_recall(&replacement) {
        replacement["recallSynthesis"] = json!(true);
    } else if let Some(object) = replacement.as_object_mut() {
        object.remove("recallSynthesis");
    }
    replacement["replaces"] = json!(source_ref);
    replacement["compactionAttempted"] = json!(true);
    replacement["frozenAt"] = json!(now());
    Ok(replacement)
}

/// 提交采用的区间与派发其投影的替换请求。
///
/// 只有替换请求仍严格 fit 原预算才采用;否则丢弃候选,原上下文继续为调用方
/// 自己的预算失败服务。替换是新引用并带标记,因此它再也不会压缩。
#[allow(clippy::too_many_arguments)]
fn adopt(
    session: &Session,
    request_id: &str,
    source: &str,
    source_request: &Value,
    span: &Value,
    messages: &[Value],
    text: &str,
    budget: u64,
    deadline: Option<&str>,
) -> Result<Option<Resumed>> {
    let mut replacement = build_replacement(
        source_request,
        source,
        messages,
        span,
        text,
        session.channel().recall().synthesis,
    )?;
    let replacement_estimate = save_projected_estimate(session, &mut replacement)?;
    if !fits(replacement_estimate, budget) {
        if fits(estimate_input_tokens(&replacement) as u64, budget)
            && !authorize_budget_sources(session, request_id, &replacement, deadline)?
        {
            return Ok(None);
        }
        return Ok(Some(Resumed::Budget));
    }
    let reference = new_ref();
    // 采用的仍是原来那条压缩事实:只挂上替换引用,不改区间、摘要与滚动起点。
    let changes = [
        change(compaction_key(source), adopted(span, &reference)?),
        change(format!("request:{reference}"), replacement),
    ];
    let verdict = if tree_quota::commit_model_changes(session, request_id, &changes, None)?
        == ModelFreeze::Committed
    {
        Resumed::Adopted
    } else {
        Resumed::Budget
    };
    Ok(Some(verdict))
}

/// 一条已提交请求是不是本输入的 conversation answer。
fn owned_answer(request: &Value, request_id: &str) -> bool {
    request["purpose"] == "answer" && request["owner"]["submissionId"].as_str() == Some(request_id)
}

/// 同一 conversation 的后续 answer 是否取代了这个源请求。
///
/// 一条摘要只服务一条请求,所以只有那条请求**自己的 conversation** 能把这个位置
/// 往下推:同一输入的另一条 conversation(child、调查、父级)各自冻结自己的 answer,
/// 不在这里取代任何位置,摘要与 ask 也不是。日志按首插序保存提交顺序,所以"之后"
/// 就是源引用之后的每一条请求;没有 conversation 身份的请求(直接采样)不进入压缩,
/// 也就没有可取代的位置。
fn superseded(
    records: &BTreeMap<String, Value>,
    order: &[String],
    source: &str,
    source_request: &Value,
) -> bool {
    let Some(conversation) = source_request["owner"]["conversationKey"].as_str() else {
        return false;
    };
    answered_later(records, order, &format!("request:{source}"), conversation)
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}

#[cfg(test)]
mod answered_later_tests {
    use super::answered_later;
    use serde_json::json;
    use std::collections::BTreeMap;

    #[test]
    fn committed_assistant_message_or_recall_request_supersedes_source_answer() {
        let conv = "conversation:main";
        let base_records = || {
            BTreeMap::from([(
                "request:rep-1".to_owned(),
                json!({"purpose": "answer", "owner": {"submissionId": "r1", "conversationKey": conv}}),
            )])
        };
        assert!(!answered_later(
            &base_records(),
            &["request:rep-1".to_owned()],
            "request:rep-1",
            conv,
        ));

        let mut with_assistant = base_records();
        with_assistant.insert(
            "message:cid:5".to_owned(),
            json!({"role": "assistant", "responseRef": "rep-1", "content": "hi"}),
        );
        assert!(answered_later(
            &with_assistant,
            &["request:rep-1".to_owned(), "message:cid:5".to_owned()],
            "request:rep-1",
            conv,
        ));

        let mut with_recall = base_records();
        with_recall.insert(
            "request:rc-1".to_owned(),
            json!({"purpose": "recall", "recallFor": {"answerRef": "rep-1"}}),
        );
        assert!(answered_later(
            &with_recall,
            &["request:rep-1".to_owned(), "request:rc-1".to_owned()],
            "request:rep-1",
            conv,
        ));
    }
}
