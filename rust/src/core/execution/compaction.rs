//! 在 answer 派发前阻塞摘要并原子采用,只消费本轮已经授权的固定 History。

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
/// 原请求先由 prepare 冻结,answer 的 pending 在本函数返回后才登记。摘要沿
/// 原采样绑定与期限,独立登记最多两次 attempt。预算 H=0,保留至少 B/4 原文;
/// 不新增配置、持久 step 或执行状态。所有提交锁都局限在同步作用域。
pub(crate) async fn compact_before_dispatch(
    session: &Arc<Session>,
    submission: &Submission,
    target: Target<'_>,
    sampling: Sampling<'_>,
    history: &ContextHistory,
    frozen: (String, Value, String),
    deadline: Option<&'_ str>,
    qualification: Option<&dyn Qualification>,
) -> Result<Option<(String, Value, String)>> {
    qualification::check(session, qualification)?;
    if stopped(session, submission) {
        return Ok(None);
    }
    let (reference, request, secret) = &frozen;
    let Some(budget) = sampling.entry["contextTokens"]
        .as_u64()
        .and_then(|window| window.checked_sub(request["maxOutputTokens"].as_u64()?))
        .filter(|budget| *budget > 0)
    else {
        return Ok(Some(frozen));
    };
    if fits(estimate_input_tokens(request) as u64, budget)
        || request["compactionAttempted"] == true
        || !matches!(
            request["origin"].as_str(),
            Some("interactive-turn" | "investigation" | "loop-round")
        )
    {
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
    if !qualification::qualified(session, qualification, |state| {
        if session.closing() || state.settled_for(&submission.request_id) {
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
    if stopped(session, submission) {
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
    if !can_execute(session, submission, deadline, qualification)? {
        return Ok(None);
    }
    let replacement_ref = new_ref();
    if expired(deadline) {
        return Err(Error::deadline());
    }
    if !qualification::qualified(session, qualification, |state| {
        if session.closing() || state.settled_for(&submission.request_id) {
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

fn stopped(session: &Session, submission: &Submission) -> bool {
    let state = session.lock();
    session.closing() || state.settled_for(&submission.request_id)
}

/// 宿主回调在锁外,先复核已保存停止,期限优先于当前执行授权失败。
fn can_execute(
    session: &Session,
    submission: &Submission,
    deadline: Option<&str>,
    qualification: Option<&dyn Qualification>,
) -> Result<bool> {
    qualification::check(session, qualification)?;
    if stopped(session, submission) {
        return Ok(false);
    }
    if expired(deadline) {
        return Err(Error::deadline());
    }
    session
        .check("execute")
        .map_err(|error| expiry_first(deadline, error))?;
    qualification::check(session, qualification)?;
    if stopped(session, submission) {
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
    for number in 1..=2 {
        if !can_execute(session, submission, deadline, qualification)? {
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
            qualification::record_attempt(
                session,
                qualification,
                &submission.request_id,
                reference,
                &terminal,
            )?;
            return Err(error);
        }
        let mut pending = pending_attempt();
        pending["number"] = json!(number);
        if !qualification::record_attempt(
            session,
            qualification,
            &submission.request_id,
            reference,
            &pending,
        )? {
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
        if stopped(session, submission) {
            return Ok(None);
        }
        let mut terminal = match &outcome {
            Ok(Dispatch::Cancelled) => return Ok(None),
            Ok(Dispatch::Result(result)) => succeeded_attempt(result, started.as_deref()),
            Err(error) => failed_attempt(&error.code, started.as_deref()),
        };
        terminal["number"] = json!(number);
        if !qualification::record_attempt(
            session,
            qualification,
            &submission.request_id,
            reference,
            &terminal,
        )? {
            return Ok(None);
        }
        if let Ok(Dispatch::Result(result)) = outcome {
            return Ok(Some(result));
        }
    }
    Ok(None)
}
