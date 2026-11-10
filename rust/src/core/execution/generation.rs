//! generation 执行策略:围栏基线 + 单次采样 + 输出校验。
//!
//! 不创建 conversation/turn:一次提交就是一次独立采样,终态交回 session。

use std::sync::Arc;

use serde_json::Value;

use super::{
    Carrier, Dispatch, attribution, channel_sampling, dispatch, expiry_first, prepare, stop_text,
};
use crate::core::context::build_generation_messages;
use crate::core::model::selection::{self, apply};
use crate::core::model::{Purpose, failed_attempt, pending_attempt, started_at, succeeded_attempt};
use crate::errors::Result;
use crate::session::{Session, Submission, deadline_of};

/// 把一条已接纳 generation 输入推进到已持久化终态。
///
/// 无论成功、失败还是意外 panic,等待方都必须拿到终态:终态收尾由
/// session 驱动器的护栏负责,这里只上报原因。
pub(crate) async fn run_generation(
    session: &Arc<Session>,
    submission: &Submission,
    record: &Value,
) -> Result<()> {
    let content = record["content"].as_str().unwrap_or_default();
    let deadline = deadline_of(record);
    let messages = build_generation_messages(session.channel().instructions(), content);
    let bounded = |error| expiry_first(deadline.as_deref(), error);
    // 本输入自己的选择:选中的模型、输出额度、`generate` 预设前缀与 `skill:` 来源。
    let base = channel_sampling(session)?;
    let selected = apply(session, record, Some("generate"), base, &messages)?;
    let sampling = selected.sampling(base.provider);
    let sources = selection::skill_sources(record)?.unwrap_or_default();
    // generation 输入没有 turn 也没有 conversation:归属只记业务输入。
    let attribution = attribution(
        session,
        Carrier::Direct,
        &submission.request_id,
        Purpose::Answer,
    );
    let (reference, request, secret) = prepare(
        session,
        sampling,
        selected.messages(),
        None,
        &[],
        &sources,
        attribution,
        deadline.as_deref(),
    )?;
    // 派发前先登记 pending attempt:同一日志 id 稍后被终态记录补全。
    let pending = pending_attempt();
    if !session.record_attempt(&submission.request_id, &reference, &pending)? {
        return Ok(());
    }
    let started = started_at(&pending);
    // 登记不是发送许可。凭证与期限回调已经跑过;停止或关闭让上面的登记
    // 返回 false。发送前再查一次当前 execute 授权:拒绝不调用 provider,
    // 已登记的 attempt 按同一 id 收成 failed(无 usage)。写入被拒说明
    // 停止或关闭已经胜出,直接返回,不覆盖那个决定。
    if let Err(error) = session.check("execute") {
        let error = bounded(error);
        if !session.record_attempt(
            &submission.request_id,
            &reference,
            &failed_attempt(&error.code, started.as_deref()),
        )? {
            return Ok(());
        }
        return Err(error);
    }
    match dispatch(
        session,
        sampling,
        submission,
        &reference,
        1,
        &request,
        &secret,
        deadline.as_deref(),
    )
    .await
    {
        Ok(Dispatch::Cancelled) => Ok(()),
        Ok(Dispatch::Result(result)) => {
            if !session.record_attempt(
                &submission.request_id,
                &reference,
                &succeeded_attempt(&result, started.as_deref()),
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
                &reference,
                &failed_attempt(&error.code, started.as_deref()),
            )?;
            Err(error)
        }
    }
}

/// 施加完成合同与声明的输出校验;失败按原 code 上抛。
fn validated_output(session: &Session, result: &Value, content: &str) -> Result<Value> {
    let text = stop_text(result)?;
    let Some(read_output) = session.channel().read_output() else {
        return Ok(Value::String(text.to_owned()));
    };
    read_output(&text, &Value::String(content.to_owned()))
}
