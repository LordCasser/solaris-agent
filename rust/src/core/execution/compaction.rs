//! 在 answer 派发前阻塞摘要并原子采用,只消费本轮已经授权的固定 History。
//!
//! 本地预算与 endpoint `context-overflow` 共用这个准备位置的一次机会。
//! 主轮、调查、loop 与委派 child 走同一入口;摘要请求不递归压缩。

use std::sync::Arc;

use serde_json::{Value, json};

use super::qualification::{self, Qualification};
use super::{Dispatch, dispatch_qualified as dispatch, expiry_first};
use crate::core::context::build_interactive_messages;
use crate::core::context::compaction::{
    FIXED_END, RangeInput, Verdict, adopted, check_summary, closed_range, compaction_key, fits,
    new_compaction, replacement_messages, summary_input_for_range, summary_references,
};
use crate::core::model::{
    Attribution, Purpose, Sampling, build_request, failed_attempt, pending_attempt,
    reestimate_budget, started_at, succeeded_attempt,
};
use crate::errors::{Error, Result};
use crate::llm::chat_completions::estimate_input_tokens;
use crate::records::closure::closed_step_ends;
use crate::session::{ContextHistory, Session, Submission, Target, change};
use crate::util::{expired, new_ref, now};

/// 每个准备位置最多摘要一次;停止时返回 None,其它放弃路径保留原冻结请求。
///
/// `overflow` 是 endpoint 已经以 `context-overflow` 拒绝这次派发。本地
/// `P >= B` 与这次溢出花掉同一机会;请求已带 `compactionAttempted` 时直接
/// 交回原请求,由调用方收成 `context-budget`。原请求先由 prepare 冻结,
/// answer 的 pending 在本函数返回后才登记。摘要沿原采样绑定与期限,独立登记
/// 最多两次 attempt。预算 H=0,保留至少 B/4 原文;不新增 headroom、`keepRecent`
/// 或中断后续做。所有提交锁都局限在同步作用域。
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
    let previous = history
        .compaction
        .as_ref()
        .and_then(|record| record["source"].as_str());
    let fact = new_compaction(reference, &summary_ref, &span, previous, None);
    let mut marker = request.clone();
    marker["compactionAttempted"] = json!(true);
    let input_id = owner_request_id(request, submission).to_owned();
    if !qualification::qualified(session, qualification, |state| {
        if session.closing() || state.settled_for(&input_id) {
            return Ok(false);
        }
        let changes = [
            change(format!("request:{reference}"), marker),
            change(compaction_key(reference), fact.clone()),
            change(format!("request:{summary_ref}"), summary.clone()),
        ];
        state.append(&changes)?;
        state.apply(&changes);
        Ok(true)
    })? {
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
    if !qualification::qualified(session, qualification, |state| {
        if session.closing() || state.settled_for(&input_id) {
            return Ok(false);
        }
        let changes = [
            change(compaction_key(reference), adopted(&fact, &replacement_ref)?),
            change(format!("request:{replacement_ref}"), replacement.clone()),
        ];
        state.append(&changes)?;
        state.apply(&changes);
        Ok(true)
    })? {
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
) -> Result<Option<Value>> {
    let input_id = owner_request_id(request, submission);
    for number in 1..=2 {
        if !can_execute(session, input_id, deadline, qualification)? {
            return Ok(None);
        }
        // 摘要 attempt 的派发前窗口(design-f12 D4):execute 授权之后、发送
        // 之前,对同一冻结 History 复核一次材料当前读取权——摘要正文来自
        // 这份原文,业务可在任何宿主回调里撤它的权,先发后查会让被撤材料
        // 进 provider。拒绝沿既有失败路径(deny→failed,不明→经驱动器映射
        // blocked)收束本轮,provider 零调用;采用前复查保持。
        if let Err(error) = history.authorize(session, target) {
            let error = expiry_first(deadline, error);
            let mut terminal = failed_attempt(&error.code, None);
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
            Err(error) => failed_attempt(&error.code, started.as_deref()),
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
