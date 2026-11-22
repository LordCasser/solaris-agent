//! interactive turn 推进:历史组装、模型轮次与工具批次的循环。
//!
//! 一个主 turn 沿用最初输入身份，后续 steer 在安全边界纳入同一 turn：每轮先恢复挂起的委派等待并消费内部
//! 消息,再从一次固定 History 取得原始来源与已采用摘要的模型投影(0 号前缀
//! 恰好一次)。上一个 turn 已取消且工具回执配齐时,冻结消息在该间隙多一条
//! 停止说明,不写回历史。随后与当时有效工具 schema 冻结请求,必要时先阻塞
//! 摘要再派发 answer。
//! 纯文本完成即收束 turn;工具批
//! 按模型顺序串行执行、回执配对入史后继续下一轮。主轮不启用 `end`,
//! 完成只采用无工具的正常助手回复。完成提交前先消费已接纳消息并 join
//! 本 turn 的全部委派 child。循环起点先扫清已收束 turn 下残留的未配对
//! 调用;输入已收尾后到达的模型结果被丢弃,其批次已提交进历史的调用按
//! 收束原因闭合。

use std::path::Path;
use std::sync::Arc;

use serde_json::{Value, json};

use super::{
    Carrier, Dispatch, Overflow, attribution, channel_sampling, compact_before_dispatch, dispatch,
    expiry_first, frozen_input_budget, prepare, recover_overflow, stop_text,
};
use crate::core::context::project_interactive_messages;
use crate::core::conversation::delegation;
use crate::core::model::selection::{self, apply};
use crate::core::model::{
    Purpose, failed_attempt, pending_attempt, public_diagnostics, started_at,
    stopped_unknown_attempt, succeeded_attempt, with_number,
};
use crate::core::tool::{self, Batch, Flow, adopted_calls, request_specs, run_batch};
use crate::errors::{Error, Result};
use crate::records::attempt::select_attempts;
use crate::session::{Finalize, MessageQuery, Session, Submission, Target, deadline_of};
use crate::util::expired;

/// 把一个已接纳的 interactive turn 推进到已持久化终态。
pub(crate) async fn run_turn(
    session: &Arc<Session>,
    submission: &Arc<Submission>,
    record: &Value,
    resume: Option<(String, Value)>,
    mut claimed: bool,
) -> Result<()> {
    let turn = record["turnId"].as_str().unwrap_or_default().to_owned();
    // 主 conversation 的普通工具面由本输入自己的冻结选择固定;系统工具不受影响。
    let tools = selection::narrow(&session.tools(), record, "main")?;
    let system = delegation::specs_for(session, 0);
    let specs = request_specs(&tools, None, &system);
    let batch = Batch {
        target: Target::Main,
        turn: &turn,
        tools: &tools,
        end: None,
        qualification: None,
        answer: None,
    };
    let mut resumed = resume;
    // 上一个 turn 的残留形态先扫清:已收束 turn 下的未配对调用在复用对话前闭合。
    tool::close_stranded_closures(session, Target::Main)?;
    while !session.input_settled(&submission.request_id) {
        if !claimed {
            let effective = session.main_turn_record(record);
            delegation::before_round(session, submission, &effective, Target::Main, &turn, None)
                .await?;
            if session.input_settled(&submission.request_id) || session.closing() {
                return Ok(());
            }
            session.claim_steer(&submission.request_id)?;
        }
        claimed = false;
        let effective = session.main_turn_record(record);
        let deadline = deadline_of(&effective);
        let outcome = match resumed.take() {
            Some(frozen) => {
                resume_round(
                    session,
                    submission,
                    &effective,
                    &batch,
                    deadline.as_deref(),
                    frozen,
                )
                .await?
            }
            None => {
                round(
                    session,
                    submission,
                    &effective,
                    &specs,
                    &batch,
                    deadline.as_deref(),
                )
                .await?
            }
        };
        match outcome {
            Flow::Continue => continue,
            _ => return Ok(()),
        }
    }
    Ok(())
}

/// 主完成门可在 child join 中被新 steer 唤醒；不改变 child/调查的共享就绪逻辑。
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
    batch: &Batch<'_, '_>,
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
    let sampling = selected.sampling();
    let sources = selection::skill_sources(record)?.unwrap_or_default();
    let attribution = attribution(
        session,
        Carrier::Conversation(Target::Main, record["turnId"].as_str()),
        &submission.request_id,
        Purpose::Answer,
    );
    // 冻结快照已经固定。主输入没有提交者时这里不扫描其他输入。
    let submitter_input = crate::core::model::submitter_input_id(
        &history.records,
        record["turnId"].as_str().unwrap_or_default(),
        &submission.request_id,
    );
    let round_specs =
        crate::core::recall::adopted_answer_tools(specs, history.compaction.is_some());
    let presented =
        crate::core::tool::present_deferred(&round_specs, session.channel().deferred_tools());
    let Some(frozen) = prepare(
        session,
        sampling,
        selected.messages(),
        Some(&history),
        &presented.specs,
        &presented.discoverable,
        &sources,
        attribution,
        deadline,
        submitter_input.as_deref(),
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
        let turn_id = record["turnId"].as_str().unwrap_or_default().to_owned();
        if let Err(error) =
            qualify_continuation(session, &submission.request_id, &turn_id, &request)
        {
            let error = bounded(error);
            if !session.record_attempt(
                &submission.request_id,
                &reference,
                &failed_attempt(&error.code, started.as_deref(), error.details.as_ref()),
            )? {
                return Ok(after_interrupt_flow(
                    session,
                    &submission.request_id,
                    &reference,
                )?);
            }
            return Err(error);
        }
        match dispatch(
            session, sampling, submission, &reference, 1, &request, &secret, deadline,
        )
        .await
        {
            Ok(Dispatch::Cancelled) => {
                return Ok(after_interrupt_flow(
                    session,
                    &submission.request_id,
                    &reference,
                )?);
            }
            Ok(Dispatch::Result(result)) => {
                if session.attempt_interrupted(&reference, 1) {
                    return Ok(after_interrupt_flow(
                        session,
                        &submission.request_id,
                        &reference,
                    )?);
                }
                if let Err(error) =
                    qualify_continuation(session, &submission.request_id, &turn_id, &request)
                {
                    if session.attempt_interrupted(&reference, 1) {
                        return Ok(after_interrupt_flow(
                            session,
                            &submission.request_id,
                            &reference,
                        )?);
                    }
                    return Err(bounded(error));
                }
                let mut succeeded = succeeded_attempt(&result, started.as_deref());
                if let Some(candidates) = encode_candidates(&result, &session.artifacts_dir())? {
                    succeeded["candidates"] = candidates;
                }
                if !session.record_attempt(&submission.request_id, &reference, &succeeded)? {
                    return Ok(after_interrupt_flow(
                        session,
                        &submission.request_id,
                        &reference,
                    )?);
                }
                return after_result(
                    session, submission, record, batch, &request, &result, deadline, &reference,
                )
                .await;
            }
            Err(error) => {
                if session.attempt_interrupted(&reference, 1) {
                    return Ok(after_interrupt_flow(
                        session,
                        &submission.request_id,
                        &reference,
                    )?);
                }
                let error = bounded(error);
                if !session.record_attempt(
                    &submission.request_id,
                    &reference,
                    &failed_attempt(&error.code, started.as_deref(), error.details.as_ref()),
                )? {
                    return Ok(after_interrupt_flow(
                        session,
                        &submission.request_id,
                        &reference,
                    )?);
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

/// 沿打断续采已持久冻结的请求恢复:零 attempt 时按原 requestRef 首发,已存候选时零重采样声明。
async fn resume_round(
    session: &Arc<Session>,
    submission: &Arc<Submission>,
    record: &Value,
    batch: &Batch<'_, '_>,
    deadline: Option<&str>,
    frozen_answer: (String, Value),
) -> Result<Flow> {
    if session.closing() || session.input_settled(&submission.request_id) {
        return Ok(Flow::Stopped);
    }
    if expired(deadline) {
        return Err(Error::deadline());
    }
    let bounded = |error| expiry_first(deadline, error);
    let turn_id = record["turnId"].as_str().unwrap_or_default().to_owned();
    let history = session.history_context(Target::Main).map_err(bounded)?;
    if session.closing() || session.input_settled(&submission.request_id) {
        return Ok(Flow::Stopped);
    }

    let (reference, request) = frozen_answer;
    let attempts = select_attempts(&history.records, &history.order)?;
    let latest = attempts
        .into_iter()
        .filter(|item| item.request_reference == reference)
        .max_by_key(|item| item.number);
    let mut number = latest.as_ref().map_or(1, |item| item.number + 1);

    if let Some(selected) = latest {
        match selected.value["status"].as_str() {
            Some("succeeded") => {
                let saved = saved_answer(selected.value, &session.artifacts_dir())?;
                qualify_continuation(session, &submission.request_id, &turn_id, &request)
                    .map_err(bounded)?;
                return after_result(
                    session, submission, record, batch, &request, &saved, deadline, &reference,
                )
                .await;
            }
            Some("failed") => {
                let code = selected.value["error"]["code"]
                    .as_str()
                    .unwrap_or("internal-error")
                    .to_owned();
                if code != "stop-unknown" && code != "authorization-unavailable" {
                    let details = public_diagnostics(selected.value["error"].get("details"));
                    let mut error = Error::new(&code, 502);
                    if let Some(details) = details {
                        error = error.with_details(details);
                    }
                    return Err(error);
                }
            }
            Some("pending") => {
                if !session.record_attempt(
                    &submission.request_id,
                    &reference,
                    &stopped_unknown_attempt(selected.value),
                )? {
                    return Ok(Flow::Stopped);
                }
            }
            _ => {}
        }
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

    let mut current = (reference, request, secret);
    loop {
        let (reference, request, secret) = current;
        if let Err(error) = history.authorize(session, Target::Main) {
            return Err(bounded(error));
        }
        if let Err(error) =
            crate::core::model::skill_text::authorize_request_read(session, &request)
        {
            return Err(bounded(error));
        }
        if let Some(allowance) = frozen_input_budget(&request, sampling.entry) {
            let estimate = crate::core::model::skill_text::estimate_outbound(session, &request)
                .map_err(bounded)?;
            if estimate >= allowance {
                return Err(bounded(Error::new("context-budget", 400)));
            }
        }
        let pending = with_number(pending_attempt(), number);
        if !session.record_attempt(&submission.request_id, &reference, &pending)? {
            return Ok(Flow::Stopped);
        }
        let started = started_at(&pending);
        if let Err(error) =
            qualify_continuation(session, &submission.request_id, &turn_id, &request)
        {
            let error = bounded(error);
            if !session.record_attempt(
                &submission.request_id,
                &reference,
                &with_number(
                    failed_attempt(&error.code, started.as_deref(), error.details.as_ref()),
                    number,
                ),
            )? {
                return Ok(after_interrupt_flow(
                    session,
                    &submission.request_id,
                    &reference,
                )?);
            }
            return Err(error);
        }
        match dispatch(
            session, sampling, submission, &reference, number, &request, &secret, deadline,
        )
        .await
        {
            Ok(Dispatch::Cancelled) => {
                return Ok(after_interrupt_flow(
                    session,
                    &submission.request_id,
                    &reference,
                )?);
            }
            Ok(Dispatch::Result(result)) => {
                if session.attempt_interrupted(&reference, number) {
                    return Ok(after_interrupt_flow(
                        session,
                        &submission.request_id,
                        &reference,
                    )?);
                }
                if let Err(error) =
                    qualify_continuation(session, &submission.request_id, &turn_id, &request)
                {
                    if session.attempt_interrupted(&reference, number) {
                        return Ok(after_interrupt_flow(
                            session,
                            &submission.request_id,
                            &reference,
                        )?);
                    }
                    return Err(bounded(error));
                }
                let mut succeeded =
                    with_number(succeeded_attempt(&result, started.as_deref()), number);
                if let Some(candidates) = encode_candidates(&result, &session.artifacts_dir())? {
                    succeeded["candidates"] = candidates;
                }
                if !session.record_attempt(&submission.request_id, &reference, &succeeded)? {
                    return Ok(after_interrupt_flow(
                        session,
                        &submission.request_id,
                        &reference,
                    )?);
                }
                return after_result(
                    session, submission, record, batch, &request, &result, deadline, &reference,
                )
                .await;
            }
            Err(error) => {
                if session.attempt_interrupted(&reference, number) {
                    return Ok(after_interrupt_flow(
                        session,
                        &submission.request_id,
                        &reference,
                    )?);
                }
                let error = bounded(error);
                if !session.record_attempt(
                    &submission.request_id,
                    &reference,
                    &with_number(
                        failed_attempt(&error.code, started.as_deref(), error.details.as_ref()),
                        number,
                    ),
                )? {
                    return Ok(after_interrupt_flow(
                        session,
                        &submission.request_id,
                        &reference,
                    )?);
                }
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
                    Overflow::Retry(next) => {
                        current = next;
                        number = 1;
                    }
                }
            }
        }
    }
}

fn after_interrupt_flow(session: &Session, request_id: &str, reference: &str) -> Result<Flow> {
    if session.settle_interrupted_attempt(reference)? {
        if session.closing() || session.input_settled(request_id) {
            return Ok(Flow::Stopped);
        }
        return Ok(Flow::Continue);
    }
    Ok(Flow::Stopped)
}

fn qualify_continuation(
    session: &Session,
    request_id: &str,
    turn_id: &str,
    request: &Value,
) -> Result<()> {
    let is_resumed = session
        .lock()
        .turns
        .get(turn_id)
        .is_some_and(|turn| turn.get("resumeAfterInterrupt").is_some());
    if !is_resumed {
        return Ok(());
    }
    let corrupt = || Error::new("corrupt-session", 503);
    let source = request
        .get("historySource")
        .and_then(Value::as_object)
        .ok_or_else(corrupt)?;
    let query = MessageQuery {
        branch_id: source
            .get("branchId")
            .and_then(Value::as_str)
            .map(str::to_owned),
        head: source
            .get("head")
            .and_then(Value::as_str)
            .map(str::to_owned),
        cursor: None,
        limit: None,
        until_commit: Some(
            source
                .get("untilCommit")
                .and_then(Value::as_u64)
                .ok_or_else(corrupt)?,
        ),
    };
    session.authorize_history_source(&query, Target::Main)?;
    crate::core::model::skill_text::authorize_request_read(session, request)?;
    let model = request["model"].as_str().ok_or_else(corrupt)?;
    session.check_model_execute(model)?;
    if expired(session.effective_tree_deadline(request_id).as_deref()) {
        return Err(Error::deadline());
    }
    Ok(())
}

fn encode_candidates(result: &Value, artifacts_dir: &Path) -> Result<Option<Value>> {
    let Some(entries) = result.get("toolCalls").and_then(Value::as_array) else {
        return Ok(None);
    };
    if entries.is_empty() {
        return Ok(None);
    }
    let mut candidates = Vec::with_capacity(entries.len());
    for entry in entries {
        let (Some(id), Some(name), Some(args)) = (
            entry.get("id").and_then(Value::as_str),
            entry.get("name").and_then(Value::as_str),
            entry.get("arguments").and_then(Value::as_str),
        ) else {
            return Ok(None);
        };
        let stored = tool::receipt::reference_arguments(args, artifacts_dir)?;
        let stored_str = stored.as_str().unwrap_or_default();
        if stored_str == args {
            candidates.push(json!({"id": id, "name": name, "arguments": args}));
        } else {
            candidates.push(json!({"id": id, "name": name, "argumentsMarker": stored_str}));
        }
    }
    Ok(Some(Value::Array(candidates)))
}

fn restore_candidates(attempt: &Value, artifacts_dir: &Path) -> Result<Option<Vec<Value>>> {
    let corrupt = || Error::new("corrupt-session", 503);
    let Some(raw) = attempt.get("candidates") else {
        return Ok(None);
    };
    let entries = raw.as_array().ok_or_else(corrupt)?;
    let mut restored = Vec::with_capacity(entries.len());
    for entry in entries {
        let id = entry
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(corrupt)?;
        let name = entry
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(corrupt)?;
        let args = if let Some(marker) = entry.get("argumentsMarker").and_then(Value::as_str) {
            tool::evidence::restore_arguments(artifacts_dir, marker)?
        } else {
            entry
                .get("arguments")
                .and_then(Value::as_str)
                .ok_or_else(corrupt)?
                .to_owned()
        };
        restored.push(json!({"id": id, "name": name, "arguments": args}));
    }
    Ok(Some(restored))
}

fn saved_answer(attempt: &Value, artifacts_dir: &Path) -> Result<Value> {
    let corrupt = || Error::new("corrupt-session", 503);
    let text = attempt["text"].as_str().ok_or_else(corrupt)?;
    let blocks = attempt["blocks"].as_array().ok_or_else(corrupt)?;
    let stop = attempt["stop"].as_str().ok_or_else(corrupt)?;
    let candidates = restore_candidates(attempt, artifacts_dir)?;
    if stop != "stop" && stop != "length" && !(stop == "tools" && candidates.is_some()) {
        return Err(corrupt());
    }
    let mut saved = json!({
        "text": text,
        "blocks": blocks,
        "stop": stop,
    });
    if let Some(calls) = candidates {
        saved["toolCalls"] = Value::Array(calls);
    }
    Ok(saved)
}

/// 处理一次 result:纯文本完成收束;工具批先采纳再串行执行。
///
/// 输入已收尾后到达的结果被丢弃:已保存的决定已经赢了,不派发任何东西,
/// 该批次已提交进历史的调用按收束原因闭合,配对不变式在迟到后仍成立。
async fn after_result(
    session: &Arc<Session>,
    submission: &Arc<Submission>,
    record: &Value,
    batch: &Batch<'_, '_>,
    request: &Value,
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
    let declared_tools = request
        .get("tools")
        .and_then(Value::as_array)
        .is_some_and(|tools| !tools.is_empty());
    if !declared_tools {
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
    let registry = session.registration().registry;
    let dispatch_tools = tool::deferred_dispatch_face(batch.tools, &registry, reference, request);
    let round_batch = Batch {
        target: batch.target,
        turn: batch.turn,
        tools: &dispatch_tools,
        end: None,
        qualification: batch.qualification.clone(),
        answer: Some((reference, request)),
    };
    run_batch(
        session,
        submission,
        record,
        &round_batch,
        &calls,
        Some((result, reference)),
    )
    .await
}
