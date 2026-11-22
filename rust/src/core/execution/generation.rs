//! generation 执行策略:围栏基线 + 单次采样 + 输出校验。
//!
//! 不创建 conversation/turn:一次提交就是一次独立采样,终态交回 session。

use std::sync::Arc;

use serde_json::Value;

use super::{
    Carrier, Dispatch, Sampling, attribution, channel_sampling, dispatch, expiry_first, prepare,
    stop_text,
};
use crate::core::context::build_generation_messages;
use crate::core::model::selection::{self, apply};
use crate::core::model::{
    Purpose, failed_attempt, pending_attempt, started_at, succeeded_attempt, with_number,
};
use crate::errors::{Error, Result};
use crate::session::{Session, Submission, deadline_of};
use crate::util::expired;

/// 把一条已接纳 generation 输入推进到已持久化终态。
///
/// 无论成功、失败还是意外 panic,等待方都必须拿到终态:终态收尾由
/// session 驱动器的护栏负责,这里只上报原因。
pub(crate) async fn run_generation(
    session: &Arc<Session>,
    submission: &Submission,
    record: &Value,
    resume_ref: Option<&str>,
) -> Result<()> {
    let content = record["content"].as_str().unwrap_or_default();
    let deadline = deadline_of(record);
    // 续行重发冻结请求:不重建消息、不追加新的 request 记录。
    if let Some(reference) = resume_ref {
        return resume_generation(session, submission, content, deadline.as_deref(), reference)
            .await;
    }
    let messages = build_generation_messages(session.channel().instructions(), content);
    // 本输入自己的选择:选中的模型、输出额度、`generate` 预设前缀与 `skill:` 来源。
    let base = channel_sampling(session)?;
    let selected = apply(session, record, Some("generate"), base, &messages)?;
    let sampling = selected.sampling();
    let sources = selection::skill_sources(record)?.unwrap_or_default();
    // generation 输入没有 turn 也没有 conversation:归属只记业务输入。
    let attribution = attribution(
        session,
        Carrier::Direct,
        &submission.request_id,
        Purpose::Answer,
    );
    let Some((reference, request, secret)) = prepare(
        session,
        sampling,
        selected.messages(),
        None,
        &[],
        &[],
        &sources,
        attribution,
        deadline.as_deref(),
        None,
    )?
    else {
        return Ok(());
    };
    // 凭证与期限是最后的宿主回调;登记前先按当前 read 检查整份冻结来源。
    // 被拒或不可确认不产生 attempt,provider 也不会看到材料。
    authorize(session, &request, deadline.as_deref())?;
    sample(
        session,
        submission,
        sampling,
        &reference,
        &request,
        &secret,
        content,
        deadline.as_deref(),
        1,
    )
    .await
}

/// 重发一条 blocked 之前已经冻结的请求。
///
/// payload 与 requestRef 不变,只递增 attempt 序号。冻结记录缺失是会话损坏。
async fn resume_generation(
    session: &Arc<Session>,
    submission: &Submission,
    content: &str,
    deadline: Option<&str>,
    reference: &str,
) -> Result<()> {
    let bounded = |error| expiry_first(deadline, error);
    let request = session
        .lock()
        .journal
        .records()
        .get(&format!("request:{reference}"))
        .cloned()
        .ok_or_else(|| Error::new("corrupt-session", 503))?;
    if expired(deadline) {
        return Err(Error::deadline());
    }
    let frozen_model =
        selection::resolve_frozen(session, &request, session.provider()).map_err(bounded)?;
    let sampling = frozen_model.sampling();
    session
        .check_model_execute(sampling.model)
        .map_err(bounded)?;
    let secret = session
        .resolve_secret_for(sampling.provider)
        .map_err(bounded)?;
    if expired(deadline) {
        return Err(Error::deadline());
    }
    // 续行重发同一冻结请求:来源集合不重建,但当前 read 仍要在本次登记前成立。
    authorize(session, &request, deadline)?;
    let number = next_attempt_number(session, reference)?;
    sample(
        session, submission, sampling, reference, &request, &secret, content, deadline, number,
    )
    .await
}

/// 登记下一次 attempt 并发送冻结请求。
///
/// 首次发送序号是 1,记录保持缺省形状;续行带上递增序号,终态记录沿用同一序号。
async fn sample(
    session: &Arc<Session>,
    submission: &Submission,
    sampling: Sampling<'_>,
    reference: &str,
    request: &Value,
    secret: &str,
    content: &str,
    deadline: Option<&str>,
    number: u64,
) -> Result<()> {
    let bounded = |error| expiry_first(deadline, error);
    let pending = with_number(pending_attempt(), number);
    if !session.record_attempt(&submission.request_id, reference, &pending)? {
        return Ok(());
    }
    let started = started_at(&pending);
    // 登记不是发送许可。发送前再查一次当前 execute 授权:拒绝不调用 provider,
    // 已登记的 attempt 按同一 id 收成 failed。写入被拒说明停止或关闭已经胜出。
    if let Err(error) = session.check_model_execute(sampling.model) {
        let error = bounded(error);
        if !session.record_attempt(
            &submission.request_id,
            reference,
            &with_number(
                failed_attempt(&error.code, started.as_deref(), error.details.as_ref()),
                number,
            ),
        )? {
            return Ok(());
        }
        return Err(error);
    }
    // execute 回调是发送前最后一个宿主回调:它可能撤掉来源读取权却仍允许
    // 执行。登记后的 attempt 必须在实际 stream 之前按当前 read 复核整份冻结
    // 来源;拒绝按原身份收成 failed,provider 零调用,不遗留 pending。
    if let Err(error) = crate::core::model::skill_text::authorize_request_read(session, request) {
        let error = bounded(error);
        if !session.record_attempt(
            &submission.request_id,
            reference,
            &with_number(
                failed_attempt(&error.code, started.as_deref(), error.details.as_ref()),
                number,
            ),
        )? {
            return Ok(());
        }
        return Err(error);
    }
    match dispatch(
        session, sampling, submission, reference, number, request, secret, deadline,
    )
    .await
    {
        Ok(Dispatch::Cancelled) => Ok(()),
        Ok(Dispatch::Result(result)) => {
            if !session.record_attempt(
                &submission.request_id,
                reference,
                &with_number(succeeded_attempt(&result, started.as_deref()), number),
            )? {
                return Ok(());
            }
            let output = validated_output(session, &result, content).map_err(bounded)?;
            session.complete_input(submission, &submission.request_id, output)
        }
        Err(error) => {
            let error = bounded(error);
            session.record_attempt(
                &submission.request_id,
                reference,
                &with_number(
                    failed_attempt(&error.code, started.as_deref(), error.details.as_ref()),
                    number,
                ),
            )?;
            Err(error)
        }
    }
}

/// 登记前的整份来源复核;已到期仍按期限结算,不把撤权报成失败。
fn authorize(session: &Session, request: &Value, deadline: Option<&str>) -> Result<()> {
    crate::core::model::skill_text::authorize_request_read(session, request)
        .map_err(|error| expiry_first(deadline, error))
}

/// 同一冻结请求下一次 attempt 的序号:已有最大序号加一。
fn next_attempt_number(session: &Session, reference: &str) -> Result<u64> {
    let state = session.lock();
    let highest =
        crate::records::attempt::select_attempts(state.journal.records(), state.journal.order())?
            .into_iter()
            .filter(|attempt| attempt.request_reference == reference)
            .map(|attempt| attempt.number)
            .max()
            .unwrap_or(0);
    Ok(highest + 1)
}

/// 施加完成合同与声明的输出校验;失败按原 code 上抛。
fn validated_output(session: &Session, result: &Value, content: &str) -> Result<Value> {
    let text = stop_text(result)?;
    let Some(read_output) = session.channel().read_output() else {
        return Ok(Value::String(text.to_owned()));
    };
    read_output(&text, &Value::String(content.to_owned()))
}
