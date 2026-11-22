//! 隔离调查:创建、复用与工具循环。
//!
//! 一条调查是一条独立 conversation:系统前缀是围栏、配置指令与自动声明的
//! 完成义务,开口是材料消息;之后按 [tool::run_batch](../tool/batch.rs) 串行
//! 执行工具批,`end` 的候选才是完成。普通文本停止不构成成功:原正文与运行时
//! 反馈同批入史后沿原调查继续,消耗原模型调用预算。
//!
//! 调查按自己的 conversation 记录 id 寻址；显式续行的新调查使用 UUID scope，
//! loop 轮使用 r<轮序>。继承条目保持祖先 conversationKey，轮间不共享缓存。

use std::sync::Arc;

use futures_util::FutureExt;
use serde_json::{Value, json};

use super::context::invalid;
use super::invocation::Invocation;
use crate::core::context::{build_interactive_messages, init_message};
use crate::core::conversation::{append_messages, closed_turn, delegation, message_id, new_turn};
use crate::core::execution::qualification::{self, Qualification};
use crate::core::execution::{
    Carrier, Dispatch, Overflow, attribution, compact_before_dispatch,
    dispatch_qualified as dispatch, prepare_qualified as prepare, recover_overflow, stop_text,
    tree_quota,
};
use crate::core::model::selection::{self, apply};
use crate::core::model::{
    Purpose, Sampling, failed_attempt, pending_attempt, started_at, succeeded_attempt,
};
use crate::core::tool::{self, Batch, End, Flow, adopted_calls, request_specs, run_batch};
use crate::definitions::{ToolDefinition, WorkflowConfiguration};
use crate::errors::{Error, Result};
use crate::records::checkpoint;
use crate::session::{
    ResolvedConfiguration, Session, Submission, Target, change, deadline_of, turn_id,
};
use crate::util::new_ref;

/// 一次调查驱动的结果:完成候选,或停止信号已生效。
pub(crate) enum Driven {
    Candidate(Value),
    Stopped,
}

/// 一条隔离调查的运行时绑定。
///
/// 对话记录与消息历史由 session 状态持有,这里只带它自己的记录 id、配置与
/// 目录绑定。
pub(crate) struct Investigation {
    /// 稳定 key:在检查点条目里寻址本调查。
    pub(crate) key: String,
    /// 本调查对话的日志记录 id(含轮命名空间):一切写入按它路由。
    pub(crate) record: String,
    pub(crate) turn: String,
    pub(crate) configuration: WorkflowConfiguration,
    pub(crate) provider: Value,
    pub(crate) entry: Value,
    pub(crate) tools: Vec<Arc<ToolDefinition>>,
}

impl Investigation {
    /// 本调查的提交目标:它自己的对话。
    fn target(&self) -> Target<'_> {
        Target::Investigation(&self.record)
    }

    /// 本调查的采样身份:它自己的模型与输出上限。
    fn sampling(&self) -> Sampling<'_> {
        Sampling {
            model: &self.configuration.model,
            max_output_tokens: self.configuration.max_output_tokens,
            entry: &self.entry,
            provider: &self.provider,
        }
    }

    /// 本调查锁定的完成候选 schema。
    fn end(&self) -> Result<&Value> {
        self.configuration
            .end
            .as_ref()
            .ok_or_else(|| Error::new("missing-end-schema", 400))
    }
}

/// 创建一条调查 conversation 并登记为 active。
///
/// 批次顺序固定:turn、对话记录、0/1 号消息、检查点条目——消息因此总能归入
/// 已登记的对话。缺结束候选 schema 的配置在创建前被拒绝。
pub(crate) fn create(
    session: &Session,
    record: &Value,
    key: &str,
    resolved: ResolvedConfiguration,
    material: &str,
    invocation: &Invocation,
) -> Result<Investigation> {
    if resolved.configuration.end.is_none() {
        return Err(Error::new("missing-end-schema", 400));
    }
    let (turn, turn_value) = new_turn(record["requestId"].as_str().unwrap_or_default());
    let conversation_id = new_ref();
    let record_key = investigation_record(session, key);
    let conversation = json!({
        "conversationId": conversation_id,
        "messageCount": 2,
        "key": record_key,
        "turnId": turn,
        "configuration": resolved.configuration.name,
    });
    let entry = json!({"conversationKey": record_key, "status": "active"});
    qualification::qualified(session, Some(invocation), |state| {
        let workflow = state.checkpoint.clone().ok_or_else(corrupt)?;
        let changes = vec![
            change(turn_id(&turn), turn_value),
            change(record_key.clone(), conversation),
            change(
                message_id(&conversation_id, 0),
                json!({"index": 0, "role": "system", "content": prefix(&resolved.configuration)}),
            ),
            change(
                message_id(&conversation_id, 1),
                json!({"index": 1, "role": "user", "content": material, "turnId": turn}),
            ),
            change(
                checkpoint::WORKFLOW_KEY.to_owned(),
                checkpoint::with_investigation(&workflow, key, entry),
            ),
        ];
        state.append(&changes)?;
        state.apply(&changes);
        Ok(())
    })?;
    Ok(Investigation {
        key: key.to_owned(),
        record: record_key,
        turn,
        configuration: resolved.configuration,
        provider: resolved.provider,
        entry: resolved.model_entry,
        tools: resolved.tools,
    })
}

/// 复用一条仍为 active 且已有对话的既有调查。
///
/// 条目里的 `conversationKey` 就是本轮命名空间下的记录 id,因此同名稳定 key
/// 在另一轮的条目里指向另一条对话:轮与轮之间永不复用。
pub(crate) fn restore(
    session: &Session,
    key: &str,
    resolved: ResolvedConfiguration,
) -> Result<Option<Investigation>> {
    let state = session.lock();
    let Some(entry) = state
        .checkpoint
        .as_ref()
        .and_then(|workflow| checkpoint::entry(workflow, key))
        .cloned()
    else {
        return Ok(None);
    };
    let record_key = entry["conversationKey"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    let active = entry["status"] == "active";
    let Some(conversation) = state
        .investigation(&record_key)
        .map(|held| held.conversation.clone())
        .filter(|_| active)
    else {
        return Ok(None);
    };
    let turn = conversation["turnId"]
        .as_str()
        .filter(|turn| !turn.is_empty())
        .ok_or_else(corrupt)?
        .to_owned();
    drop(state);
    Ok(Some(Investigation {
        key: key.to_owned(),
        record: record_key,
        turn,
        configuration: resolved.configuration,
        provider: resolved.provider,
        entry: resolved.model_entry,
        tools: resolved.tools,
    }))
}

/// 本调查的记录 id:显式 continuation scope 优先，其次使用 loop 轮序。
///
/// 新调查按当前 scope 创建；继承条目的 conversationKey 仍指向祖先原身份。
pub(crate) fn investigation_record(session: &Session, key: &str) -> String {
    checkpoint::investigation_key(key, &session.round_scope())
}

/// 驱动调查的工具循环直到取得已校验的 `end` 候选。
///
/// channel 声明的模型轮次上限约束本循环:缺失 `end` 的纠正循环、以及 `end`
/// 始终不被允许的循环,都以失败的调查收束,而不是永远运行。
///
/// 声明了委派的 channel 让调查成为委派树的第 0 代父级:每轮开始前续行挂起
/// 的等待并消费内部消息,`end` 候选在 child 全部收尾前不提交(已接纳消息
/// 让候选推迟到下一轮)。执行者事实是本调查自己的 turn——嵌套创建、取消与
/// join 都锚在调查上,不借用发起流程输入的 turn。
pub(crate) async fn drive(
    session: &Arc<Session>,
    submission: &Arc<Submission>,
    record: &Value,
    carrier: &Investigation,
    invocation: Arc<Invocation>,
) -> Result<Driven> {
    let end = carrier.end()?;
    let system = delegation::specs_for(session, 0);
    // 本输入在该命名配置上固定的普通工具面收窄本次请求的 schema;执行仍按原
    // 工具面解析,未提供的工具不会被模型看到也就无法被调用。
    let tools = selection::narrow(&carrier.tools, record, &carrier.configuration.name)?;
    let specs = request_specs(&tools, Some(end), &system);
    let owner = owner_record(record, &carrier.turn);
    let target = carrier.target();
    // 协调钩子只在 channel 声明了委派时启用:未声明时调查循环与 F6 逐项相同。
    let settlement = Settlement::new(
        session,
        submission,
        carrier,
        record,
        Arc::clone(&invocation),
    );
    let coordinating = settlement.coordinating;
    let complete = move |output: Value, changes: Vec<Value>, messages: Vec<Value>| {
        settlement.clone().commit(output, changes, messages).boxed()
    };
    let batch = Batch {
        target,
        turn: &carrier.turn,
        tools: &carrier.tools,
        end: Some(End {
            schema: end,
            complete: &complete,
        }),
        qualification: Some(Arc::clone(&invocation) as Arc<dyn Qualification>),
        answer: None,
    };
    let deadline = deadline_of(record);
    while !session.input_settled(&submission.request_id) {
        if coordinating {
            delegation::before_round(
                session,
                submission,
                &owner,
                target,
                &carrier.turn,
                Some(invocation.as_ref()),
            )
            .await?;
            if session.input_settled(&submission.request_id) {
                return Ok(Driven::Stopped);
            }
        }
        tree_quota::take_model_call(
            session,
            &submission.request_id,
            &carrier.record,
            &carrier.turn,
        )?;
        let flow = tokio::select! {
            biased;
            () = invocation.cancelled() => return Ok(Driven::Stopped),
            result = round(session, submission, &owner, carrier, &specs, &batch, deadline.as_deref()) => result?,
        };
        match flow {
            Flow::Continue => continue,
            Flow::Stopped => return Ok(Driven::Stopped),
            Flow::Settled => break,
        }
    }
    if session.input_settled(&submission.request_id) {
        return Ok(Driven::Stopped);
    }
    let candidate = session
        .completed_investigation(&carrier.key)
        .ok_or_else(invalid)?;
    Ok(Driven::Candidate(candidate))
}

/// `end` 成功后的终态提交所需的事实:全部 owned,闭包按批克隆后提交。
#[derive(Clone)]
struct Settlement {
    session: Arc<Session>,
    submission: Arc<Submission>,
    key: String,
    record: String,
    turn: String,
    request_id: String,
    owner: Value,
    invocation: Arc<Invocation>,
    coordinating: bool,
}

impl Settlement {
    fn new(
        session: &Arc<Session>,
        submission: &Arc<Submission>,
        carrier: &Investigation,
        record: &Value,
        invocation: Arc<Invocation>,
    ) -> Self {
        Self {
            session: Arc::clone(session),
            submission: Arc::clone(submission),
            key: carrier.key.clone(),
            record: carrier.record.clone(),
            turn: carrier.turn.clone(),
            request_id: submission.request_id.clone(),
            owner: owner_record(record, &carrier.turn),
            invocation,
            coordinating: session.delegation().is_some(),
        }
    }

    /// 提交一次已校验的候选;`true` 表示完成被推迟,循环继续。
    ///
    /// 输入已收尾后到达的 end 只闭合它已提交的调用,候选丢弃。委派父级还要
    /// 先消费已接纳消息并 join 本调查 turn 的全部 child:有消息或 child 未
    /// 收尾时 `end` 回执先配对入史,完成由下一轮(或 child 收尾后)重判。
    async fn commit(
        self,
        output: Value,
        changes: Vec<Value>,
        messages: Vec<Value>,
    ) -> Result<bool> {
        let target = Target::Investigation(&self.record);
        if self.session.input_settled(&self.request_id) {
            tool::close_late_result(&self.session, target, &self.turn, &self.request_id)?;
            return Ok(false);
        }
        if self.coordinating {
            let ready = delegation::ready_to_finish(
                &self.session,
                &self.submission,
                &self.owner,
                target,
                &self.turn,
                Some(self.invocation.as_ref()),
            )
            .await?;
            // 来源检查重入宿主:回调之后重读关闭闸门与这条调查自己的条目。任一
            // 在回调期间先移动,这次候选就不再是它的完成——终态由那一批拥有。
            if self.session.closing() || own_close_code(&self.session, &self.key)?.is_some() {
                return Ok(false);
            }
            if !ready {
                delegation::commit_deferred(
                    &self.session,
                    target,
                    &self.turn,
                    &changes,
                    &messages,
                    Some(self.invocation.as_ref()),
                )?;
                return Ok(true);
            }
        }
        commit_candidate(
            &self.session,
            &self.key,
            &self.record,
            &self.turn,
            output,
            &changes,
            &messages,
            self.invocation.as_ref(),
        )?;
        if self.coordinating {
            delegation::notify(&self.session);
        }
        Ok(false)
    }
}

/// 调查批次面对的"执行者"记录:本调查自己的 turn 加原输入的 requestId。
///
/// 协调调用按执行方 turn 归属直接 child、判定取消目标与 join 范围,所以它必须
/// 是调查的 turn 而不是发起流程输入的那一个。workflow 输入没有自己的执行期限,
/// 因此这里不带 `deadlineAt`:等待只受 session 关闭与等待图约束。
fn owner_record(record: &Value, turn: &str) -> Value {
    json!({"turnId": turn, "requestId": record["requestId"]})
}

/// 一轮调查请求:冻结历史与工具 schema,派发,再分流工具批或普通文本停止。
async fn round(
    session: &Arc<Session>,
    submission: &Arc<Submission>,
    record: &Value,
    carrier: &Investigation,
    specs: &[Value],
    batch: &Batch<'_, '_>,
    deadline: Option<&str>,
) -> Result<Flow> {
    let history = session.history_context(carrier.target())?;
    let messages = build_interactive_messages(&history.messages);
    let base = carrier.sampling();
    // 调查的选择器是它锁定的命名配置;模型、输出额度与 `skill:` 来源都取输入副本。
    let selected = apply(
        session,
        record,
        Some(&carrier.configuration.name),
        base,
        &messages,
    )?;
    let sampling = selected.sampling();
    let sources = selection::skill_sources(record)?.unwrap_or_default();
    let attribution = attribution(
        session,
        Carrier::Conversation(carrier.target(), Some(&carrier.turn)),
        &submission.request_id,
        Purpose::Answer,
    );
    let round_specs =
        crate::core::recall::adopted_answer_tools(specs, history.compaction.is_some());
    let presented = crate::core::tool::present_deferred(
        &round_specs,
        carrier.configuration.deferred_tools.as_deref(),
    );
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
        batch.qualification.as_deref(),
        None,
    )?
    else {
        return Ok(Flow::Stopped);
    };
    let Some(mut frozen) = compact_before_dispatch(
        session,
        submission,
        carrier.target(),
        sampling,
        &history,
        frozen,
        deadline,
        batch.qualification.as_deref(),
        false,
    )
    .await?
    else {
        return Ok(Flow::Stopped);
    };
    loop {
        let (reference, request, secret) = frozen;
        // 轮开始已经扣过一次新 answer;采用后的 replacement 与溢出重试是这条
        // conversation 的又一次发送,在它自己的派发前重读同一本额度——压缩与
        // 恢复都不能把调查送出 channel 上限。
        tree_quota::take_model_call(
            session,
            &submission.request_id,
            &carrier.record,
            &carrier.turn,
        )?;
        // 派发前窗口(design-f12 D4):History 授权之后还有 execute 授权、凭证解析
        // 与(适用时的)压缩,这些宿主回调可重入业务并撤销来源的当前读取权。在最后
        // 一次宿主回调之后、attempt 登记之前,对同一冻结 History 复核一次材料当前
        // 读取权——复用压缩采用前的同一授权闭包,不建第二套。拒绝沿既有失败路径
        // (撤权→failed/有限收尾,不明→经驱动器映射 blocked),provider 零调用。
        // 溢出后的替换请求是一次新派发,重复该窗口。
        if let Err(error) = history.authorize(session, carrier.target()) {
            qualification::record_attempt(
                session,
                batch.qualification.as_deref(),
                &submission.request_id,
                &reference,
                &failed_attempt(&error.code, None, error.details.as_ref()),
            )?;
            return Err(error);
        }
        // 冻结请求自己的来源同样进入这个窗口:选中的 skill 与已消费内部
        // 消息转述的材料不在 History 依据里。被拒不登记 pending。
        if let Err(error) =
            crate::core::model::skill_text::authorize_request_read(session, &request)
        {
            qualification::record_attempt(
                session,
                batch.qualification.as_deref(),
                &submission.request_id,
                &reference,
                &failed_attempt(&error.code, None, error.details.as_ref()),
            )?;
            return Err(error);
        }
        // 派发前先登记 pending attempt:同一日志 id 稍后被终态记录补全。
        let pending = pending_attempt();
        if !qualification::record_attempt(
            session,
            batch.qualification.as_deref(),
            &submission.request_id,
            &reference,
            &pending,
        )? {
            return Ok(Flow::Stopped);
        }
        let started = started_at(&pending);
        match dispatch(
            session,
            sampling,
            submission,
            &reference,
            1,
            &request,
            &secret,
            deadline,
            batch.qualification.as_deref(),
        )
        .await
        {
            Ok(Dispatch::Cancelled) => return Ok(Flow::Stopped),
            Ok(Dispatch::Result(result)) => {
                // 已收尾后到达的结果被丢弃:已保存的决定已经赢了。调查在同一个
                // 批次里被关闭时,输入仍是 running,所以这条对话自己的检查点
                // 条目才是迟到结果必须先通过的门。
                if session.input_settled(&submission.request_id) {
                    tool::close_late_result(
                        session,
                        carrier.target(),
                        &carrier.turn,
                        &submission.request_id,
                    )?;
                    return Ok(Flow::Stopped);
                }
                if let Some(code) = own_close_code(session, &carrier.key)? {
                    discard_late(
                        session,
                        carrier,
                        &submission.request_id,
                        &result,
                        batch.qualification.as_deref(),
                        &code,
                    )?;
                    return Ok(Flow::Stopped);
                }
                let adopted = qualification::record_attempt(
                    session,
                    batch.qualification.as_deref(),
                    &submission.request_id,
                    &reference,
                    &succeeded_attempt(&result, started.as_deref()),
                )?;
                if result["toolCalls"]
                    .as_array()
                    .is_none_or(|calls| calls.is_empty())
                {
                    remember_plain_text(
                        session,
                        carrier,
                        &result,
                        batch.qualification.as_deref(),
                        adopted.then_some(reference.as_str()),
                    )?;
                    return Ok(Flow::Continue);
                }
                let registry = session.registration().registry;
                let dispatch_tools = tool::deferred_dispatch_face(
                    batch.tools,
                    &registry,
                    reference.as_str(),
                    &request,
                );
                let round_batch = Batch {
                    target: batch.target,
                    turn: batch.turn,
                    tools: &dispatch_tools,
                    end: batch.end.as_ref().map(|end| End {
                        schema: end.schema,
                        complete: end.complete,
                    }),
                    qualification: batch.qualification.clone(),
                    answer: Some((reference.as_str(), &request)),
                };
                return run_batch(
                    session,
                    submission,
                    record,
                    &round_batch,
                    &adopted_calls(&result)?,
                    adopted.then_some((&result, reference.as_str())),
                )
                .await;
            }
            Err(error) => {
                if !qualification::record_attempt(
                    session,
                    batch.qualification.as_deref(),
                    &submission.request_id,
                    &reference,
                    &failed_attempt(&error.code, started.as_deref(), error.details.as_ref()),
                )? {
                    return Ok(Flow::Stopped);
                }
                match recover_overflow(
                    session,
                    submission,
                    carrier.target(),
                    sampling,
                    &history,
                    (reference, request, secret),
                    deadline,
                    batch.qualification.as_deref(),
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

/// 本调查自己的终态原因;检查点条目仍 `active`(或还没有条目)时是 None。
///
/// 停止批可以把一条调查和接纳它的输入同一批关闭,所以输入的收束态看不见它;
/// 迟到结果必须先通过的门是这条对话在检查点条目里已经保存的状态,原因取那份
/// 终态自己的 `code`。
fn own_close_code(session: &Session, key: &str) -> Result<Option<String>> {
    let (status, code) = {
        let state = session.lock();
        let entry = state
            .checkpoint
            .as_ref()
            .and_then(|workflow| checkpoint::entry(workflow, key))
            .cloned();
        let Some(entry) = entry else {
            return Ok(None);
        };
        (
            entry["status"].as_str().unwrap_or_default().to_owned(),
            entry["code"].as_str().map(str::to_owned),
        )
    };
    if status.is_empty() || status == "active" {
        return Ok(None);
    }
    Ok(Some(code.unwrap_or(status)))
}

/// 一次落在调查已终态之后的模型结果:只做有限收尾,不开新的工作。
///
/// 候选不发布、条目与 turn 都不改写。带 toolCalls 的批次先把声明入史,再由这条
/// 调查自己的收束原因把调用闭合(未派发的调用按 `not-executed` 闭合),声明与
/// 回执因此都恰一条并互相配对;纯文本只闭合既有批次留下的未配对调用。
fn discard_late(
    session: &Session,
    carrier: &Investigation,
    request_id: &str,
    result: &Value,
    qualification: Option<&dyn Qualification>,
    code: &str,
) -> Result<()> {
    let declared = result["toolCalls"]
        .as_array()
        .is_some_and(|calls| !calls.is_empty());
    let calls = if declared {
        adopted_calls(result)?
    } else {
        Vec::new()
    };
    let target = carrier.target();
    qualification::qualified(session, qualification, |state| {
        if declared {
            tool::receipt::stage_declaration(state, target, &carrier.turn, &calls, None, None)?;
        }
        let conversation = state.conversation_of(target).cloned().ok_or_else(corrupt)?;
        let mut changes = Vec::new();
        let mut messages = Vec::new();
        tool::stage_open_closures(
            state,
            target,
            &mut changes,
            &mut messages,
            &carrier.turn,
            request_id,
            code,
        );
        if changes.is_empty() {
            return Ok(());
        }
        append_messages(
            &mut changes,
            &carrier.record,
            &conversation,
            messages,
            &carrier.turn,
        );
        state.append(&changes)?;
        state.apply(&changes);
        Ok(())
    })
}

/// 保存一次普通文本停顿,再把缺失 end 的完成协议反馈注入同一调查。
///
/// `response_ref` 只由调用方在本次结果已被原 attempt 采用时给出:assistant 消息
/// 因此带完整有序 blocks 与该引用,后续冻结 payload 和响应读取共用同一份
/// canonical result,而不是再存一份正文。未被采用(None)时保持原来的纯文本
/// 消息形状——运行时反馈两种情况下都不带引用,它不是模型响应。
fn remember_plain_text(
    session: &Session,
    carrier: &Investigation,
    result: &Value,
    qualification: Option<&dyn Qualification>,
    response_ref: Option<&str>,
) -> Result<()> {
    let text = stop_text(result)?;
    qualification::qualified(session, qualification, |state| {
        let conversation = state
            .conversation_of(carrier.target())
            .cloned()
            .ok_or_else(corrupt)?;
        let mut assistant = json!({"role": "assistant", "content": text});
        if let Some(reference) = response_ref {
            assistant["blocks"] = result["blocks"].clone();
            assistant["responseRef"] = json!(reference);
        }
        let mut changes = Vec::new();
        append_messages(
            &mut changes,
            &carrier.record,
            &conversation,
            vec![
                assistant,
                json!({"role": "user", "content": tool::FEEDBACK}),
            ],
            &carrier.turn,
        );
        state.append(&changes)?;
        state.apply(&changes);
        Ok(())
    })
}

/// 提交完成候选、它的 `end` 回执、turn 关闭与检查点条目。
///
/// 已不是 active 的调查保持自己的状态:停止或失败已收尾的调查不会被迟到的
/// end 改写成 completed;调用方以收束结束,不发布候选。
pub(crate) fn commit_candidate(
    session: &Session,
    key: &str,
    record_key: &str,
    turn: &str,
    candidate: Value,
    changes: &[Value],
    messages: &[Value],
    invocation: &Invocation,
) -> Result<()> {
    // closed_turn reads the host clock before either submission lock is taken.
    let previous = session.turn(turn).ok_or_else(corrupt)?;
    // 终态时钟重入宿主:候选提交之前按当前时刻复核这条输入的期限。到期先于
    // 这次成功候选,沿用执行链既有的 `deadline` 失败。
    let deadline = previous["requestId"]
        .as_str()
        .and_then(|request_id| session.record(request_id))
        .and_then(|record| deadline_of(&record));
    if crate::util::expired(deadline.as_deref()) {
        return Err(Error::deadline());
    }
    let closed = closed_turn(&previous, "completed", None, None);
    qualification::qualified(session, Some(invocation), |state| {
        let active = state
            .checkpoint
            .as_ref()
            .and_then(|workflow| checkpoint::entry(workflow, key))
            .is_some_and(|entry| {
                entry["status"] == "active" && entry["conversationKey"] == record_key
            });
        if !active || state.turns.get(turn) != Some(&previous) {
            return Err(invalid());
        }
        let entry =
            json!({"conversationKey": record_key, "status": "completed", "candidate": candidate});
        let workflow = state.checkpoint.clone().ok_or_else(corrupt)?;
        let conversation = state
            .conversation_of(Target::Investigation(record_key))
            .cloned()
            .ok_or_else(corrupt)?;
        let mut batch = changes.to_vec();
        append_messages(
            &mut batch,
            record_key,
            &conversation,
            messages.to_vec(),
            turn,
        );
        batch.push(change(turn_id(turn), closed));
        batch.push(change(
            checkpoint::WORKFLOW_KEY.to_owned(),
            checkpoint::with_investigation(&workflow, key, entry),
        ));
        state.append(&batch)?;
        state.apply(&batch);
        Ok(())
    })
}

/// 系统前缀:围栏、配置指令与自动声明的完成义务。
fn prefix(configuration: &WorkflowConfiguration) -> String {
    format!(
        "{}\n\n{}",
        init_message(&configuration.instructions),
        tool::OBLIGATION
    )
}

pub(crate) fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}
