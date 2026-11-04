//! 工具批次语义:end 独占、串行执行与工具预算。
//!
//! 一个批次把变更提交进 [`Batch::target`]:interactive turn 进主 conversation,
//! workflow 调查进它自己的对话,委派 child 进它自己的对话;`end` 成功后的终态
//! 提交由 [`Batch::complete`] 交出,因此同一执行链既完成 turn 也完成调查候选。
//!
//! 每个调用的链路固定:parse/schema 先行(prepared 快照随原始事实持久),授权
//! 看到的正是这份 prepared 值,执行派发同一份值——授权的就是执行的,解析失败
//! 停在授权之前(未派发)。派发前还有两道参数预算:序列化 >1MiB 的原文或快照
//! 以 `tool-arguments-too-large` 拒绝;授权通过后再复查一次停止决定,已落盘的
//! 停止让调用按收束原因闭合,不再执行。

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use serde_json::{Value, json};

use super::{arguments, dispatch, evidence, projection, read_artifact, receipt};
use crate::definitions::ToolDefinition;
use crate::errors::{Error, Result};
use crate::session::{Session, Submission, Target};
use crate::util::new_ref;

/// 一批的执行结果:继续下一轮 / 已收束 / 停止信号已生效(不做收尾写入)。
pub(crate) enum Flow {
    Continue,
    Settled,
    Stopped,
}

/// end 成功后的终态提交:输出、额外调用变更与回执消息。
///
/// 返回 `true` 表示完成被推迟(例如已接纳消息待下一轮判定),调用方继续
/// 循环;`false` 表示已按终态提交。future 可借用批次的生存期。
pub(crate) type Complete<'a> = dyn Fn(Value, Vec<Value>, Vec<Value>) -> futures_util::future::BoxFuture<'a, Result<bool>>
    + Send
    + Sync;

/// 一个工具批次的提交目标与完成动作。
pub(crate) struct Batch<'a> {
    /// 变更提交进哪条对话。
    pub target: Target<'a>,
    /// 本批调用所属 turn:interactive 用输入自己的 turn,调查用它的隔离 turn。
    pub turn: &'a str,
    /// 本场景的有效用户工具:调查用它自己配置的工具。
    pub tools: &'a [Arc<ToolDefinition>],
    /// end 的参数 schema:调查用其声明候选,interactive turn 用系统默认。
    pub end: &'a Value,
    /// end 成功后的终态提交。
    pub complete: &'a Complete<'a>,
}

/// 执行一批模型 toolCalls。
///
/// 模型的 toolCalls 事实先入史,再按模型顺序串行执行。`end` 独占:与其他
/// 调用同批即整批拒绝为 not-executed/`invalid-batch`(不派发);单独成批时
/// 按锁定 schema 校验其参数并交回终态提交。每个调用的终态记录与 tool
/// 消息同批提交;异常收束由停止/失败/恢复批闭合未配对调用。
pub(crate) async fn run_batch(
    session: &Arc<Session>,
    submission: &Submission,
    record: &Value,
    batch: &Batch<'_>,
    calls: &[Value],
) -> Result<Flow> {
    if over_limit(session, batch.turn, calls.len()) {
        return Err(Error::new("tool-limit", 400));
    }
    receipt::commit_assistant(session, batch.target, batch.turn, calls)?;
    if calls.iter().any(|call| call["name"] == "end") {
        if calls.len() > 1 {
            for call in calls {
                reject(session, record, batch, call, "invalid-batch")?;
            }
            return Ok(Flow::Continue);
        }
        let call = &calls[0];
        if oversized(call) {
            reject(session, record, batch, call, "tool-arguments-too-large")?;
            return Ok(Flow::Continue);
        }
        return run_end(session, submission, record, batch, call).await;
    }
    for call in calls {
        if oversized(call) {
            reject(session, record, batch, call, "tool-arguments-too-large")?;
            continue;
        }
        match run_one(session, submission, record, batch, call).await? {
            Flow::Continue => {}
            flow => return Ok(flow),
        }
    }
    Ok(Flow::Continue)
}

/// 本批是否将超出 turn 声明的 maxToolCalls:在提交任何新事实前判定。
fn over_limit(session: &Session, turn_id: &str, incoming: usize) -> bool {
    let Some(limit) = session.channel().max_tool_calls() else {
        return false;
    };
    let used = session
        .calls()
        .iter()
        .filter(|call| call["turnId"] == turn_id)
        .count() as u64;
    used + incoming as u64 > limit
}

/// 采纳模型的 toolCalls:逐条分配新的 callRef 并校验 provider 事实形状。
pub(crate) fn adopted_calls(result: &Value) -> Result<Vec<Value>> {
    let invalid = || Error::model("invalid-stream", false);
    let entries = result["toolCalls"].as_array().ok_or_else(invalid)?;
    let mut calls = Vec::with_capacity(entries.len());
    for entry in entries {
        let text = |key: &str| entry[key].as_str().map(str::to_owned);
        calls.push(json!({
            "callRef": new_ref(),
            "id": text("id").ok_or_else(invalid)?,
            "name": text("name").ok_or_else(invalid)?,
            "arguments": text("arguments").ok_or_else(invalid)?,
        }));
    }
    if calls.is_empty() {
        return Err(invalid());
    }
    Ok(calls)
}

/// 一个原始参数字符串是否超过派发前的字节上限。
fn oversized(call: &Value) -> bool {
    call["arguments"]
        .as_str()
        .is_some_and(|raw| raw.len() > receipt::ARGUMENTS_MAX_BYTES)
}

/// 一个 prepared 快照(序列化形态)是否超过同一上限。
fn over_stored_limit(prepared: &Value) -> bool {
    evidence::serialize(prepared).len() > receipt::ARGUMENTS_MAX_BYTES
}

/// 提交一个未派发调用的 not-executed 终态与配对回执。
fn reject(
    session: &Session,
    record: &Value,
    batch: &Batch<'_>,
    call: &Value,
    code: &str,
) -> Result<()> {
    let directory = session.artifacts_dir();
    let terminal = receipt::rejected(call, record, batch.turn, code, &directory)?;
    let message = receipt::tool_value(call, &receipt::error_text(code), true);
    receipt::commit(session, batch.target, terminal, message, batch.turn)
}

/// 提交一个已处理但没有可用结果的调用失败终态。
fn fail(
    session: &Session,
    record: &Value,
    batch: &Batch<'_>,
    call: &Value,
    code: &str,
    evidence_record: Option<Value>,
) -> Result<()> {
    let directory = session.artifacts_dir();
    let mut terminal = match session.call(call["callRef"].as_str().unwrap_or_default()) {
        Some(existing) => existing,
        None => receipt::new_call(call, record, batch.turn, &directory)?,
    };
    terminal["status"] = json!("failed");
    terminal["error"] = receipt::failure(code);
    if let Some(evidence_record) = evidence_record {
        terminal["evidence"] = evidence_record;
    }
    let message = receipt::tool_value(call, &receipt::error_text(code), true);
    receipt::commit(session, batch.target, terminal, message, batch.turn)
}

/// 授权一次派发:宿主看到的是 prepared 值;拒绝保持未派发,授权不明原样上抛。
fn authorize_or_reject(
    session: &Session,
    record: &Value,
    batch: &Batch<'_>,
    call: &Value,
    action: &str,
    sources: &[String],
    prepared: &Value,
) -> Result<bool> {
    let tool = json!({"name": call["name"], "arguments": prepared});
    match dispatch::authorize(session, action, tool, sources) {
        Ok(()) => Ok(true),
        Err(error) if error.code == "forbidden" => {
            reject(session, record, batch, call, "forbidden")?;
            Ok(false)
        }
        Err(error) if error.code == "authorization-unavailable" => {
            reject(session, record, batch, call, "authorization-unavailable")?;
            Err(error)
        }
        Err(error) => Err(error),
    }
}

/// 派发前的收尾复查:停止已落盘时调用按收束原因闭合,不再执行。
fn dispatch_allowed(
    session: &Session,
    submission: &Submission,
    record: &Value,
    batch: &Batch<'_>,
    call: &Value,
) -> Result<bool> {
    if !session.input_settled(&submission.request_id) {
        return Ok(true);
    }
    let code = {
        let state = session.lock();
        receipt::settled_close_code(&state, &submission.request_id)
    };
    reject(session, record, batch, call, &code)?;
    Ok(false)
}

/// 串行执行一个调用:系统工具按名字分派,其余走本批次的有效用户工具。
async fn run_one(
    session: &Arc<Session>,
    submission: &Submission,
    record: &Value,
    batch: &Batch<'_>,
    call: &Value,
) -> Result<Flow> {
    let name = call["name"].as_str().unwrap_or_default();
    if name == "read_artifact" {
        return run_read_artifact(session, submission, record, batch, call);
    }
    if session.delegation().is_some() && crate::core::conversation::delegation::is_system_tool(name)
    {
        return crate::core::conversation::delegation::run_tool(
            session,
            submission,
            record,
            batch.target,
            batch.turn,
            call,
        )
        .await;
    }
    match batch.tools.iter().find(|tool| tool.name == name).cloned() {
        Some(definition) => {
            run_user_call(session, submission, record, batch, call, &definition).await
        }
        None => {
            reject(session, record, batch, call, "tool-not-allowed")?;
            Ok(Flow::Continue)
        }
    }
}

/// 一次用户工具调用:parse 校验 → 快照与原文持久 → 授权(prepared)→
/// 收尾复查 → 派发 → 证据 → 投影 → 回执。
async fn run_user_call(
    session: &Arc<Session>,
    submission: &Submission,
    record: &Value,
    batch: &Batch<'_>,
    call: &Value,
    definition: &Arc<ToolDefinition>,
) -> Result<Flow> {
    let prepared = match arguments::prepare(
        call["arguments"].as_str().unwrap_or_default(),
        &definition.parameters,
        definition.parse.as_ref(),
    ) {
        Ok(prepared) => prepared,
        Err(error) => {
            fail(session, record, batch, call, &error.code, None)?;
            return Ok(Flow::Continue);
        }
    };
    if over_stored_limit(&prepared) {
        reject(session, record, batch, call, "tool-arguments-too-large")?;
        return Ok(Flow::Continue);
    }
    receipt::open_running(session, call, record, batch.turn, Some(&prepared))?;
    if !authorize_or_reject(
        session,
        record,
        batch,
        call,
        "execute",
        &definition.sources,
        &prepared,
    )? {
        return Ok(Flow::Continue);
    }
    if !dispatch_allowed(session, submission, record, batch, call)? {
        return Ok(Flow::Continue);
    }
    let context =
        dispatch::tool_context(session, batch.target, batch.turn, record, call, &prepared);
    let outcome = tokio::select! {
        outcome = (definition.execute)(context) => outcome,
        () = submission.cancelled() => return Ok(Flow::Stopped),
    };
    let value = match outcome {
        Ok(value) => value,
        Err(error) => {
            fail(session, record, batch, call, &error.code, None)?;
            return Ok(Flow::Continue);
        }
    };
    settle(session, record, batch, call, Some(definition), value)?;
    Ok(Flow::Continue)
}

/// 本对话自己产出的 artifact 引用,映射到产出它们的调用。
///
/// 读取有界于本对话自己产出的材料:已提交调用记录是引用的唯一来源,另一条
/// 对话的引用——或没有任何调用写过的引用——永不解析。
pub(crate) fn conversation_refs(session: &Session, target: Target<'_>) -> HashMap<String, String> {
    let state = session.lock();
    let turn_ids: HashSet<&str> = state
        .messages_of(target)
        .iter()
        .filter_map(|message| message["turnId"].as_str())
        .collect();
    let mut owned = HashMap::new();
    for (reference, record) in &state.calls {
        let Some(turn) = record["turnId"].as_str() else {
            continue;
        };
        if !turn_ids.contains(turn) {
            continue;
        }
        for artifact_ref in evidence::owned_refs(record) {
            owned.insert(artifact_ref, reference.clone());
        }
    }
    owned
}

/// 本对话已用工具声明的材料来源:读取授权跟随材料而不是读取者的名字。
pub(crate) fn conversation_sources(
    session: &Session,
    owned: &HashMap<String, String>,
) -> Vec<String> {
    let names: HashSet<String> = {
        let state = session.lock();
        owned
            .values()
            .filter_map(|reference| {
                state
                    .calls
                    .get(reference)
                    .and_then(|call| call["name"].as_str().map(str::to_owned))
            })
            .collect()
    };
    let mut sources = Vec::new();
    for tool in session.tools() {
        if names.contains(&tool.name) {
            for source in &tool.sources {
                if !sources.contains(source) {
                    sources.push(source.clone());
                }
            }
        }
    }
    sources
}

/// 一次系统 read_artifact 调用:一次 read 授权,有界读取。
///
/// 授权带本对话已用工具声明的 sources;读取本身把引用解析限制在本对话
/// 自己调用的产出内,授权与资源各查一次,不为一次调用查两次。
fn run_read_artifact(
    session: &Arc<Session>,
    submission: &Submission,
    record: &Value,
    batch: &Batch<'_>,
    call: &Value,
) -> Result<Flow> {
    let spec = read_artifact::spec();
    let prepared = match arguments::prepare(
        call["arguments"].as_str().unwrap_or_default(),
        &spec["parameters"],
        None,
    ) {
        Ok(prepared) => prepared,
        Err(error) => {
            fail(session, record, batch, call, &error.code, None)?;
            return Ok(Flow::Continue);
        }
    };
    if over_stored_limit(&prepared) {
        reject(session, record, batch, call, "tool-arguments-too-large")?;
        return Ok(Flow::Continue);
    }
    receipt::open_running(session, call, record, batch.turn, Some(&prepared))?;
    let owned = conversation_refs(session, batch.target);
    if !authorize_or_reject(
        session,
        record,
        batch,
        call,
        "read",
        &conversation_sources(session, &owned),
        &prepared,
    )? {
        return Ok(Flow::Continue);
    }
    if !dispatch_allowed(session, submission, record, batch, call)? {
        return Ok(Flow::Continue);
    }
    let value = match read_artifact::run(session, &prepared, &owned) {
        Ok(value) => value,
        Err(error) => {
            fail(session, record, batch, call, &error.code, None)?;
            return Ok(Flow::Continue);
        }
    };
    settle(session, record, batch, call, None, value)?;
    Ok(Flow::Continue)
}

/// 单独成批的 end 调用:按锁定候选 schema 校验,再交回终态提交。
///
/// 完成可被推迟(已接纳消息待下一轮判定):complete 返回 true 时本批按
/// 继续处理,end 回执已在推迟批里配对。
async fn run_end(
    session: &Arc<Session>,
    submission: &Submission,
    record: &Value,
    batch: &Batch<'_>,
    call: &Value,
) -> Result<Flow> {
    let validated = arguments::prepare(
        call["arguments"].as_str().unwrap_or_default(),
        batch.end,
        None,
    )
    .and_then(|prepared| super::end::output(&prepared).map(|output| (prepared, output)));
    let (prepared, output) = match validated {
        Ok(validated) => validated,
        Err(error) => {
            fail(session, record, batch, call, &error.code, None)?;
            return Ok(Flow::Continue);
        }
    };
    if over_stored_limit(&prepared) {
        reject(session, record, batch, call, "tool-arguments-too-large")?;
        return Ok(Flow::Continue);
    }
    receipt::open_running(session, call, record, batch.turn, Some(&prepared))?;
    if !authorize_or_reject(session, record, batch, call, "execute", &[], &prepared)? {
        return Ok(Flow::Continue);
    }
    if !dispatch_allowed(session, submission, record, batch, call)? {
        return Ok(Flow::Continue);
    }
    let (changes, messages) = super::end::stage(session, record, batch.turn, call, &prepared)?;
    let proceeds = (batch.complete)(output, changes, messages).await?;
    Ok(if proceeds {
        Flow::Continue
    } else {
        Flow::Settled
    })
}

/// 成形证据、派生模型可见投影,并与回执同批配对提交。
///
/// prepared 快照已由 open_running 随原始事实持久,这里不再改写它。
fn settle(
    session: &Session,
    record: &Value,
    batch: &Batch<'_>,
    call: &Value,
    definition: Option<&Arc<ToolDefinition>>,
    value: Value,
) -> Result<()> {
    let directory = session.artifacts_dir();
    let evidence_record = match evidence::shape(&value, &directory) {
        Ok(evidence_record) => evidence_record,
        Err(error) => return fail(session, record, batch, call, &error.code, None),
    };
    let content = match projection::project(
        &evidence_record,
        definition.map(|tool| tool.as_ref()),
        &directory,
    ) {
        Ok(content) => content,
        Err(error) => {
            return fail(
                session,
                record,
                batch,
                call,
                &error.code,
                Some(evidence_record),
            );
        }
    };
    let mut terminal = match session.call(call["callRef"].as_str().unwrap_or_default()) {
        Some(existing) => existing,
        None => receipt::new_call(call, record, batch.turn, &directory)?,
    };
    terminal["status"] = json!("succeeded");
    terminal["evidence"] = evidence_record;
    let message = receipt::tool_value(call, &content, false);
    receipt::commit(session, batch.target, terminal, message, batch.turn)
}
