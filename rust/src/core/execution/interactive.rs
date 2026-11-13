//! interactive turn 推进:历史组装、模型轮次与工具批次的循环。
//!
//! 一个主 turn 沿用最初输入身份，后续 steer 在安全边界纳入同一 turn：每轮先恢复挂起的委派等待并消费内部
//! 消息,再从一次固定 History 取得原始来源与已采用摘要的模型投影(0 号前缀
//! 恰好一次)。上一个 turn 已取消且工具回执配齐时,冻结消息在该间隙多一条
//! 停止说明,不写回历史。随后与当时有效工具 schema 冻结请求,必要时先阻塞
//! 摘要再派发 answer。
//! 纯文本完成即收束 turn;工具批
//! 按模型顺序串行执行、回执配对入史后继续下一轮;单独成批的 `end` 以其
//! 校验后的参数作为 turn output 完成。完成提交前先消费已接纳消息并 join
//! 本 turn 的全部委派 child。循环起点先扫清已收束 turn 下残留的未配对
//! 调用;输入已收尾后到达的模型结果被丢弃,其批次已提交进历史的调用按
//! 收束原因闭合。

use std::sync::Arc;

use futures_util::FutureExt;
use serde_json::Value;

use super::{
    Carrier, Dispatch, Overflow, attribution, channel_sampling, compact_before_dispatch, dispatch,
    expiry_first, prepare, recover_overflow, stop_text,
};
use crate::core::context::project_interactive_messages;
use crate::core::conversation::delegation;
use crate::core::model::selection::{self, apply};
use crate::core::model::{Purpose, failed_attempt, pending_attempt, started_at, succeeded_attempt};
use crate::core::tool::{
    self, Batch, Flow, adopted_calls, default_parameters, request_specs, run_batch,
};
use crate::errors::{Error, Result};
use crate::session::{Finalize, Session, Submission, Target, deadline_of};

/// 把一个已接纳的 interactive turn 推进到已持久化终态。
pub(crate) async fn run_turn(
    session: &Arc<Session>,
    submission: &Arc<Submission>,
    record: &Value,
) -> Result<()> {
    let turn = record["turnId"].as_str().unwrap_or_default().to_owned();
    // 主 conversation 的普通工具面由本输入自己的冻结选择固定;系统工具不受影响。
    let tools = selection::narrow(&session.tools(), record, "main")?;
    let system = delegation::specs_for(session, 0);
    let specs = request_specs(&tools, None, &system);
    let end = default_parameters();
    let complete = {
        let session = Arc::clone(session);
        let submission = Arc::clone(submission);
        let record = record.clone();
        let turn = turn.clone();
        move |output: Value, changes: Vec<Value>, messages: Vec<Value>| {
            let session = Arc::clone(&session);
            let submission = Arc::clone(&submission);
            let record = record.clone();
            let turn = turn.clone();
            async move {
                let record = session.main_turn_record(&record);
                if !main_ready_to_finish(&session, &submission, &record, &turn).await? {
                    session.defer_main_end(&record, &changes, &messages)?;
                    return Ok(true);
                }
                session.complete_turn_with(&submission, &record, output, &changes, &messages)
            }
            .boxed()
        }
    };
    let batch = Batch {
        target: Target::Main,
        turn: &turn,
        tools: &tools,
        end: &end,
        complete: &complete,
        qualification: None,
    };
    // 上一个 turn 的残留形态先扫清:已收束 turn 下的未配对调用在复用对话前闭合。
    tool::close_stranded_closures(session, Target::Main)?;
    while !session.input_settled(&submission.request_id) {
        let effective = session.main_turn_record(record);
        delegation::before_round(session, submission, &effective, Target::Main, &turn, None)
            .await?;
        if session.input_settled(&submission.request_id) || session.closing() {
            return Ok(());
        }
        session.claim_steer(&submission.request_id)?;
        let effective = session.main_turn_record(record);
        let deadline = deadline_of(&effective);
        match round(
            session,
            submission,
            &effective,
            &specs,
            &batch,
            deadline.as_deref(),
        )
        .await?
        {
            Flow::Continue => continue,
            _ => return Ok(()),
        }
    }
    Ok(())
}

/// 主完成门可在 child join 中被新 steer 唤醒；不改变 child/调查的共享就绪逻辑。
/// 此处只发现 pending，end 回执由原同步完成/推迟批先配齐再 claim。
async fn main_ready_to_finish(
    session: &Session,
    submission: &Submission,
    record: &Value,
    turn: &str,
) -> Result<bool> {
    let mut wake = session.wake_watch();
    loop {
        if session.closing() || session.input_settled(&submission.request_id) {
            return Ok(true);
        }
        if session.has_main_steer(&submission.request_id)? {
            return Ok(false);
        }
        let effective = session.main_turn_record(record);
        tokio::select! {
            ready = delegation::ready_to_finish(session, submission, &effective, Target::Main, turn, None) => {
                return Ok(ready? && !session.has_main_steer(&submission.request_id)?);
            }
            changed = wake.changed() => {
                if changed.is_err() { return Ok(true); }
            }
        }
    }
}

/// 驱动一轮模型请求;turn 在本轮收束时返回非 `Continue`。
async fn round(
    session: &Arc<Session>,
    submission: &Arc<Submission>,
    record: &Value,
    specs: &[Value],
    batch: &Batch<'_>,
    deadline: Option<&str>,
) -> Result<Flow> {
    let history = session.history_context(Target::Main)?;
    // 停止说明只读当前 turn/call 记录;历史投影本身不改,说明也不落盘。
    let (turns, calls) = {
        let state = session.lock();
        (state.turns.clone(), state.calls.clone())
    };
    let messages = project_interactive_messages(&history.messages, Some(&turns), Some(&calls));
    let bounded = |error| expiry_first(deadline, error);
    // 本输入自己的选择:模型、输出额度、`main` 预设前缀与 `skill:` 来源。
    let base = channel_sampling(session)?;
    let selected = apply(session, record, Some("main"), base, &messages)?;
    let sampling = selected.sampling(base.provider);
    let sources = selection::skill_sources(record)?.unwrap_or_default();
    let attribution = attribution(
        session,
        Carrier::Conversation(Target::Main, record["turnId"].as_str()),
        &submission.request_id,
        Purpose::Answer,
    );
    let Some(frozen) = prepare(
        session,
        sampling,
        selected.messages(),
        Some(&history.history_source),
        specs,
        &sources,
        attribution,
        deadline,
    )?
    else {
        return Ok(Flow::Stopped);
    };
    let Some(mut frozen) = compact_before_dispatch(
        session,
        submission,
        Target::Main,
        sampling,
        &history,
        frozen,
        deadline,
        None,
        false,
    )
    .await?
    else {
        return Ok(Flow::Stopped);
    };
    loop {
        let (reference, request, secret) = frozen;
        // 派发前窗口(design-f12 D4):History 授权之后还有 execute 授权、凭证解析
        // 与(适用时的)压缩,这些宿主回调可重入业务并撤销来源的当前读取权。在最后
        // 一次宿主回调之后、attempt 登记之前,对同一冻结 History 复核一次材料当前
        // 读取权——复用压缩采用前的同一授权闭包,不建第二套。拒绝沿既有失败路径
        // (撤权→failed/有限收尾,不明→经驱动器映射 blocked),provider 零调用。
        // 溢出后的替换请求是一次新派发,重复该窗口。期限先于撤权与授权不明。
        if let Err(error) = history.authorize(session, Target::Main) {
            let error = bounded(error);
            session.record_attempt(
                &submission.request_id,
                &reference,
                &failed_attempt(&error.code, None, error.details.as_ref()),
            )?;
            return Err(error);
        }
        // History 只是请求的依据;选中的 skill 与已消费内部消息转述的材料
        // 在冻结请求自己的 `sources` 上。同一窗口检查整份请求来源:被拒时
        // 不登记 pending,provider 零调用。
        if let Err(error) =
            crate::core::model::skill_text::authorize_request_read(session, &request)
        {
            let error = bounded(error);
            session.record_attempt(
                &submission.request_id,
                &reference,
                &failed_attempt(&error.code, None, error.details.as_ref()),
            )?;
            return Err(error);
        }
        // 派发前先登记 pending attempt:同一日志 id 稍后被终态记录补全。
        let pending = pending_attempt();
        if !session.record_attempt(&submission.request_id, &reference, &pending)? {
            return Ok(Flow::Stopped);
        }
        let started = started_at(&pending);
        match dispatch(
            session, sampling, submission, &reference, 1, &request, &secret, deadline,
        )
        .await
        {
            Ok(Dispatch::Cancelled) => return Ok(Flow::Stopped),
            Ok(Dispatch::Result(result)) => {
                if !session.record_attempt(
                    &submission.request_id,
                    &reference,
                    &succeeded_attempt(&result, started.as_deref()),
                )? {
                    return Ok(Flow::Stopped);
                }
                return after_result(
                    session, submission, record, specs, batch, &result, deadline, &reference,
                )
                .await;
            }
            Err(error) => {
                let error = bounded(error);
                if !session.record_attempt(
                    &submission.request_id,
                    &reference,
                    &failed_attempt(&error.code, started.as_deref(), error.details.as_ref()),
                )? {
                    return Ok(Flow::Stopped);
                }
                // 失败 attempt 保留 provider code。已压缩或无法采用时输入是
                // context-budget,不第二次摘要,也不重发同一 payload。
                match recover_overflow(
                    session,
                    submission,
                    Target::Main,
                    sampling,
                    &history,
                    (reference, request, secret),
                    deadline,
                    None,
                    &error,
                )
                .await?
                {
                    Overflow::Stopped => return Ok(Flow::Stopped),
                    Overflow::Unchanged => return Err(error),
                    Overflow::Budget => return Err(Error::new("context-budget", 400)),
                    Overflow::Retry(next) => frozen = next,
                }
            }
        }
    }
}

/// 处理一次 result:纯文本完成收束;工具批先采纳再串行执行。
///
/// 输入已收尾后到达的结果被丢弃:已保存的决定已经赢了,不派发任何东西,
/// 该批次已提交进历史的调用按收束原因闭合,配对不变式在迟到后仍成立。
async fn after_result(
    session: &Arc<Session>,
    submission: &Arc<Submission>,
    record: &Value,
    specs: &[Value],
    batch: &Batch<'_>,
    result: &Value,
    deadline: Option<&str>,
    reference: &str,
) -> Result<Flow> {
    let bounded = |error| expiry_first(deadline, error);
    let turn = record["turnId"].as_str().unwrap_or_default().to_owned();
    if session.input_settled(&submission.request_id) {
        tool::close_late_result(session, Target::Main, &turn, &submission.request_id)?;
        return Ok(Flow::Settled);
    }
    let has_calls = result["toolCalls"]
        .as_array()
        .is_some_and(|calls| !calls.is_empty());
    if !has_calls {
        let text = stop_text(result).map_err(bounded)?;
        if !main_ready_to_finish(session, submission, record, &turn).await? {
            session.claim_steer(&submission.request_id)?;
            return Ok(Flow::Continue);
        }
        let deferred = session.complete_turn(
            submission,
            &submission.request_id,
            &text,
            Some((result, reference)),
        )?;
        return Ok(if deferred {
            Flow::Continue
        } else {
            Flow::Settled
        });
    }
    if specs.is_empty() {
        // 未声明工具却是工具批:这是执行链自己的判定,不是崩溃丢掉的结局,
        // 所以排队输入照旧按缺省丢弃。
        session.fail_input(
            submission,
            &submission.request_id,
            "unexpected-tool-call",
            Finalize::Judged,
            None,
        )?;
        return Ok(Flow::Settled);
    }
    let calls = adopted_calls(result).map_err(bounded)?;
    run_batch(
        session,
        submission,
        record,
        batch,
        &calls,
        Some((result, reference)),
    )
    .await
}
