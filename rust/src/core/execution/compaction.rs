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
    COMPACTION_PREFIX, FIXED_END, RangeInput, Verdict, adopted, check_summary, checked_compactions,
    closed_range, compaction_key, fits, new_compaction, replacement_messages,
    summary_input_for_range, summary_references,
};
use crate::core::conversation::RECORD_KEY;
use crate::core::model::{
    Attribution, Purpose, Sampling, build_request, failed_attempt, pending_attempt,
    reestimate_budget, started_at, stopped_unknown_attempt, succeeded_attempt,
};
use crate::errors::{Error, Result};
use crate::llm::chat_completions::estimate_input_tokens;
use crate::records::attempt::select_attempts;
use crate::records::closure::closed_step_ends;
use crate::session::{ContextHistory, Session, Submission, Target, change};
use crate::util::{expired, new_ref, now};

/// 一个准备位置的摘要机会:两次 attempt,轮内与恢复共用同一上限。
const SUMMARY_ATTEMPTS: u64 = 2;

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
    if stopped(session, owner_request_id(request, submission)) {
        return Ok(None);
    }
    let budget = sampling.entry["contextTokens"].as_u64().and_then(|window| {
        window
            .checked_sub(request["maxOutputTokens"].as_u64()?)
            .filter(|budget| *budget > 0)
    });
    let locally_over =
        budget.is_some_and(|budget| !fits(estimate_input_tokens(request) as u64, budget));
    if !locally_over && !overflow {
        return Ok(Some(frozen));
    }
    let Some(budget) = budget else {
        return Ok(Some(frozen));
    };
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
    // 摘要沿用原请求已固定的技能来源,不按当前层重取。
    if let Some(sources) = request.get("sources") {
        summary["sources"] = sources.clone();
    }
    if let Some(history_source) = request.get("historySource") {
        let mut source = history_source.clone();
        source["range"] = json!({"from": span["from"], "to": span["to"]});
        summary["historySource"] = source;
    }
    if !fits(estimate_input_tokens(&summary) as u64, budget) {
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
    let input_id = owner_request_id(request, submission).to_owned();
    let changes = [
        change(format!("request:{reference}"), marker),
        change(compaction_key(reference), fact.clone()),
        change(format!("request:{summary_ref}"), summary.clone()),
    ];
    if tree_quota::commit_model_changes(session, &input_id, &changes, qualification)?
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
    if stopped(session, &input_id) {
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
    let mut replacement = request.clone();
    replacement["messages"] = json!(build_interactive_messages(&replacement_messages(
        &history.original,
        &span,
        &text
    )?));
    replacement["replaces"] = json!(reference);
    replacement["compactionAttempted"] = json!(true);
    replacement["frozenAt"] = json!(now());
    reestimate_budget(&mut replacement);
    if !fits(estimate_input_tokens(&replacement) as u64, budget) {
        return Ok(Some(frozen));
    }
    // 授权仍针对原固定 snapshot,不在摘要等待后重抓 latest 或授权合成块。
    history
        .authorize(session, target)
        .map_err(|error| expiry_first(deadline, error))?;
    if !can_execute(session, &input_id, deadline, qualification)? {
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
    if tree_quota::commit_model_changes(session, &input_id, &changes, qualification)?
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

/// 宿主回调在锁外,先复核已保存停止,期限优先于当前执行授权失败。
fn can_execute(
    session: &Session,
    request_id: &str,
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
        .check("execute")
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
        if !can_execute(session, input_id, deadline, qualification)? {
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

/// 一条请求之后是否还有同一 conversation 的 answer 请求。
fn answered_later(
    records: &BTreeMap<String, Value>,
    order: &[String],
    target: &str,
    conversation: &str,
) -> bool {
    let mut seen = false;
    for id in order {
        if id == target {
            seen = true;
            continue;
        }
        if !seen || !id.starts_with("request:") {
            continue;
        }
        let Some(value) = records.get(id) else {
            continue;
        };
        if value["purpose"] == "answer"
            && value["owner"]["conversationKey"].as_str() == Some(conversation)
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
        if span.get("replacement").is_some() {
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
            let number = next_attempt_number(session, &summary);
            if number > SUMMARY_ATTEMPTS {
                return Ok(Some(Resumed::Budget));
            }
            session.check("execute")?;
            let secret = session.resolve_secret_for(&carrier.provider)?;
            // 续发沿用摘要请求自己冻结的窗口:恢复时的部署可能已换目录,重取
            // 的窗口会改变这次发送的严格预算门。
            let entry = json!({
                "contextTokens": summary_request["contextBudget"]["contextTokens"].clone(),
            });
            let sampling = Sampling {
                model: summary_request["model"].as_str().unwrap_or_default(),
                max_output_tokens: summary_request["maxOutputTokens"].as_u64(),
                entry: &entry,
                provider: &carrier.provider,
            };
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
    session.check("execute")?;
    if !can_execute(session, request_id, deadline, None)? {
        return Ok(None);
    }
    prepared.authorize(session, target)?;
    let budget = frozen_budget(&source_request)?;
    let replacement = adopt(
        session,
        request_id,
        &source,
        &source_request,
        &span,
        &prepared.original,
        &text,
        budget,
    )?;
    Ok(Some(match replacement {
        Some(replacement) if replacement != source => Resumed::Adopted,
        _ => Resumed::Budget,
    }))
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
    let mut attempts = {
        let state = session.lock();
        select_attempts(state.journal.records(), state.journal.order())?
            .into_iter()
            .filter(|attempt| attempt.request_reference == summary)
            .map(|attempt| (attempt.number, attempt.value.clone()))
            .collect::<Vec<_>>()
    };
    attempts.sort_by(|left, right| right.0.cmp(&left.0));
    if let Some((_, candidate)) = attempts
        .into_iter()
        .find(|(_, candidate)| candidate["status"] == "succeeded")
    {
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

/// 一个冻结请求的下一个 attempt 序号;已有 attempt 原位保留。
fn next_attempt_number(session: &Session, reference: &str) -> u64 {
    let state = session.lock();
    let records = state.journal.records();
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
    let window = source["contextBudget"]["contextTokens"]
        .as_u64()
        .ok_or_else(corrupt)?;
    let output = source["maxOutputTokens"].as_u64().unwrap_or_default();
    window
        .checked_sub(output)
        .filter(|budget| *budget > 0)
        .ok_or_else(corrupt)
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
) -> Result<Option<String>> {
    let mut replacement = source_request.clone();
    replacement["messages"] = json!(build_interactive_messages(&replacement_messages(
        messages, span, text
    )?));
    replacement["replaces"] = json!(source);
    replacement["compactionAttempted"] = json!(true);
    replacement["frozenAt"] = json!(now());
    reestimate_budget(&mut replacement);
    if !fits(estimate_input_tokens(&replacement) as u64, budget) {
        return Ok(None);
    }
    let reference = new_ref();
    // 采用的仍是原来那条压缩事实:只挂上替换引用,不改区间、摘要与滚动起点。
    let changes = [
        change(compaction_key(source), adopted(span, &reference)?),
        change(format!("request:{reference}"), replacement),
    ];
    if tree_quota::commit_model_changes(session, request_id, &changes, None)?
        != ModelFreeze::Committed
    {
        return Ok(None);
    }
    Ok(Some(reference))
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
