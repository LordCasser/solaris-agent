//! 工具批次语义:end 独占、缺省串行、显式有界分组与工具预算。
//!
//! 一个批次把变更提交进 [`Batch::target`]:interactive turn 进主 conversation,
//! workflow 调查进它自己的对话,委派 child 进它自己的对话;`end` 成功后的终态
//! 提交由 [`Batch::complete`] 交出,因此同一执行链既完成 turn 也完成调查候选。
//!
//! 每个调用的链路固定:parse/schema 先行(prepared 快照随原始事实持久),授权
//! 看到的正是这份 prepared 值,执行派发同一份值——授权的就是执行的,解析失败
//! 停在授权之前(未派发)。派发前还有两道参数预算:序列化 >1MiB 的原文或快照
//! 以 `tool-arguments-too-large` 拒绝;授权通过后再复查一次停止决定,已落盘的
//! 停止让调用按收束原因闭合,不再执行。登记本身若看到记录已不是 running,
//! 同样不再进入宿主 `execute`。

use std::collections::HashMap;
use std::sync::Arc;

use serde_json::{Value, json};

use super::{arguments, dispatch, evidence, projection, read_artifact, receipt};
use crate::core::execution::qualification::{self, Qualification};
use crate::core::execution::tree_quota::{self, ToolAdmission};
use crate::definitions::{Replay, ToolDefinition};
use crate::errors::{Error, Result};
use crate::records::read_sources;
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
    pub qualification: Option<Arc<dyn Qualification>>,
}

/// 执行一批模型 toolCalls。
///
/// 模型的 toolCalls 事实先入史,再按缺省串行或显式固定组执行。`end` 独占:与其他
/// 调用同批即整批拒绝为 not-executed/`invalid-batch`(不派发);单独成批时
/// 按锁定 schema 校验其参数并交回终态提交。每个调用的终态记录与 tool
/// 消息同批提交;异常收束由停止/失败/恢复批闭合未配对调用。
pub(crate) async fn run_batch(
    session: &Arc<Session>,
    submission: &Submission,
    record: &Value,
    batch: &Batch<'_>,
    calls: &[Value],
    response: Option<(&Value, &str)>,
) -> Result<Flow> {
    let parallel = session.channel().max_concurrent_tools().unwrap_or(1) > 1;
    let host_limit = session.channel().max_tool_calls();
    let request_id = record["requestId"].as_str().unwrap_or_default().to_owned();
    let mixed_end = calls.iter().any(|call| call["name"] == "end");
    let admission = qualification::qualified(session, batch.qualification.as_deref(), |state| {
        if session.closing() || state.settled_for(&request_id) {
            return Ok(ToolAdmission::Settled);
        }
        match tree_quota::admit_tool_batch(state, &request_id, calls) {
            ToolAdmission::Settled => Ok(ToolAdmission::Settled),
            ToolAdmission::Over => {
                receipt::stage_unexecuted(
                    state,
                    batch.target,
                    batch.turn,
                    record,
                    calls,
                    tree_quota::TOOL_CODE,
                    response,
                )?;
                Ok(ToolAdmission::Over)
            }
            ToolAdmission::Execute => {
                if host_over(state, host_limit, &request_id, batch, calls.len())? {
                    return Err(Error::new("tool-limit", 400));
                }
                let reserve = tree_quota::stored_limit(
                    state
                        .input(&request_id)
                        .and_then(|input| input.get("selection")),
                    "maxToolCalls",
                )
                .is_some();
                let placeholder = if reserve {
                    (parallel && !mixed_end) || !(mixed_end && calls.len() > 1)
                } else {
                    parallel
                };
                receipt::stage_declaration(
                    state,
                    batch.target,
                    batch.turn,
                    calls,
                    placeholder.then_some(record),
                    response,
                )?;
                Ok(ToolAdmission::Execute)
            }
        }
    })?;
    match admission {
        ToolAdmission::Settled => return Ok(Flow::Settled),
        ToolAdmission::Over => {
            tree_quota::fail_tree(session, &request_id, tree_quota::TOOL_CODE)?;
            return Ok(Flow::Settled);
        }
        ToolAdmission::Execute => {}
    }
    if calls.iter().any(|call| call["name"] == "end") {
        if calls.len() > 1 {
            for call in calls {
                reject(session, record, batch, call, "invalid-batch", None)?;
            }
            return Ok(Flow::Continue);
        }
        let call = &calls[0];
        if oversized(call) {
            reject(
                session,
                record,
                batch,
                call,
                "tool-arguments-too-large",
                None,
            )?;
            return Ok(Flow::Continue);
        }
        return run_end(session, submission, record, batch, call).await;
    }
    if parallel {
        return super::parallel::run(session, submission, record, batch, calls).await;
    }
    for call in calls {
        if oversized(call) {
            reject(
                session,
                record,
                batch,
                call,
                "tool-arguments-too-large",
                None,
            )?;
            continue;
        }
        match run_one(session, submission, record, batch, call).await? {
            Flow::Continue => {}
            flow => return Ok(flow),
        }
    }
    Ok(Flow::Continue)
}

/// 本批是否超出 channel 的 maxToolCalls。调查按同输入同 scoped 稳定 key 的历次 turn 计数。
/// 调用方已持有状态锁。树额度先于这条宿主上限判定。
fn host_over(
    state: &crate::session::SessionState,
    limit: Option<u64>,
    request_id: &str,
    batch: &Batch<'_>,
    incoming: usize,
) -> Result<bool> {
    let Some(limit) = limit else {
        return Ok(false);
    };
    let used = match batch.target {
        Target::Investigation(key) => {
            crate::session::investigation_usage_of(state, request_id, key, batch.turn)?.1
        }
        _ => state
            .calls
            .values()
            .filter(|call| call["turnId"] == batch.turn)
            .count() as u64,
    };
    Ok(used.saturating_add(incoming as u64) > limit)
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
pub(super) fn oversized(call: &Value) -> bool {
    call["arguments"]
        .as_str()
        .is_some_and(|raw| raw.len() > receipt::ARGUMENTS_MAX_BYTES)
}

/// 一个 prepared 快照(序列化形态)是否超过同一上限。
pub(super) fn over_stored_limit(prepared: &Value) -> bool {
    evidence::serialize(prepared).len() > receipt::ARGUMENTS_MAX_BYTES
}

fn conversation_id(session: &Session, target: Target<'_>) -> Option<String> {
    let id = session.conversation_id_of(target);
    (!id.is_empty()).then_some(id)
}

fn with_conversation(mut details: Value, session: &Session, target: Target<'_>) -> Value {
    if let Some(id) = conversation_id(session, target) {
        details["conversationId"] = json!(id);
    }
    details
}

/// 名字不在这次冻结的工具面上。不含参数。
pub(super) fn conversation_tools(session: &Session, target: Target<'_>, call: &Value) -> Value {
    with_conversation(
        json!({
            "constraint": "conversation-tools",
            "tool": call["name"],
            "callRef": call["callRef"],
        }),
        session,
        target,
    )
}

/// 来源读取被拒。只点名产出调用，不含正文或引用。
pub(super) fn material_read(session: &Session, target: Target<'_>, producer: &Value) -> Value {
    with_conversation(
        json!({
            "constraint": "material-read",
            "sourceTool": producer["name"],
            "sourceCallRef": producer["callRef"],
        }),
        session,
        target,
    )
}

/// 提交一个未派发调用的 not-executed 终态与配对回执。
pub(super) fn reject(
    session: &Session,
    record: &Value,
    batch: &Batch<'_>,
    call: &Value,
    code: &str,
    details: Option<&Value>,
) -> Result<()> {
    reject_prepared(session, record, batch, call, code, None, details)
}

/// 内存准备阶段的拒绝保留已知快照，回执原序提交时才落盘。
pub(super) fn reject_prepared(
    session: &Session,
    record: &Value,
    batch: &Batch<'_>,
    call: &Value,
    code: &str,
    prepared: Option<&Value>,
    details: Option<&Value>,
) -> Result<()> {
    qualification::check(session, batch.qualification.as_deref())?;
    let directory = session.artifacts_dir();
    let error = receipt::failure(code, details);
    let mut terminal = receipt::rejected(
        call,
        record,
        batch.turn,
        code,
        error.get("details"),
        &directory,
    )?;
    if let Some(prepared) = prepared {
        terminal["prepared"] = receipt::reference_prepared(prepared, &directory)?;
    }
    let message = receipt::tool_value(call, &receipt::error_text(code, error.get("details")), true);
    receipt::commit(
        session,
        batch.target,
        terminal,
        message,
        batch.turn,
        batch.qualification.as_deref(),
    )
}

/// 普通调用一次派发生效的材料:prepared 快照与随调用冻结的 sources。
///
/// 它和调用记录一起落盘,与 replay 档位无关:后来刷新或删除定义不能改写这次
/// 派发已经读过的材料。两档只在 `execute` 之前谁先写下它上不同。
struct Material<'a> {
    prepared: &'a Value,
    sources: &'a [String],
}

/// 一次失败的终态内容:稳定码、诊断、可选证据与这次派发的材料。
struct Failure<'a> {
    code: &'a str,
    details: Option<&'a Value>,
    evidence: Option<Value>,
    material: Option<&'a Material<'a>>,
}

/// 一个调用的终态基底:已有记录,或带模型原始事实的新记录;另补本次派发
/// 生效的材料。
///
/// 已由 `open_running` 写下材料的调用原样保留那份记录;执行前没有登记过的
/// `safe` 调用由这里补上 prepared 与 sources,两档的终态因此同形。
fn terminal_base(
    session: &Session,
    record: &Value,
    batch: &Batch<'_>,
    call: &Value,
    material: Option<&Material<'_>>,
) -> Result<Value> {
    let directory = session.artifacts_dir();
    let mut base = match session.call(call["callRef"].as_str().unwrap_or_default()) {
        Some(existing) => existing,
        None => receipt::new_call(call, record, batch.turn, &directory)?,
    };
    if let Some(material) = material {
        receipt::freeze(
            &mut base,
            Some(material.prepared),
            Some(material.sources),
            &directory,
        )?;
    }
    Ok(base)
}

/// 提交一个已处理但没有可用结果的调用失败终态。
pub(super) fn fail(
    session: &Session,
    record: &Value,
    batch: &Batch<'_>,
    call: &Value,
    code: &str,
    evidence_record: Option<Value>,
    details: Option<&Value>,
) -> Result<()> {
    write_failure(
        session,
        record,
        batch,
        call,
        Failure {
            code,
            details,
            evidence: evidence_record,
            material: None,
        },
    )
}

/// 失败终态的唯一写入点;`material` 来自这次派发本身。
fn write_failure(
    session: &Session,
    record: &Value,
    batch: &Batch<'_>,
    call: &Value,
    failure: Failure<'_>,
) -> Result<()> {
    qualification::check(session, batch.qualification.as_deref())?;
    let error = receipt::failure(failure.code, failure.details);
    let mut terminal = terminal_base(session, record, batch, call, failure.material)?;
    terminal["status"] = json!("failed");
    terminal["error"] = error.clone();
    if let Some(evidence) = failure.evidence {
        terminal["evidence"] = evidence;
    }
    let message = receipt::tool_value(
        call,
        &receipt::error_text(failure.code, error.get("details")),
        true,
    );
    receipt::commit(
        session,
        batch.target,
        terminal,
        message,
        batch.turn,
        batch.qualification.as_deref(),
    )
}

/// 授权一次派发:宿主看到的是 prepared 值;拒绝保持未派发,授权不明原样上抛。
fn authorize_or_reject(
    session: &Session,
    record: &Value,
    batch: &Batch<'_>,
    call: &Value,
    name: &str,
    action: &str,
    sources: &[String],
    prepared: &Value,
    denial: Option<&Value>,
) -> Result<bool> {
    let tool = json!({"name": name, "arguments": prepared});
    let authorized = dispatch::authorize(session, action, tool, sources);
    qualification::check(session, batch.qualification.as_deref())?;
    match authorized {
        Ok(()) => Ok(true),
        Err(error) if error.code == "forbidden" => {
            reject(session, record, batch, call, "forbidden", denial)?;
            Ok(false)
        }
        Err(error) if error.code == "authorization-unavailable" => {
            reject(
                session,
                record,
                batch,
                call,
                "authorization-unavailable",
                None,
            )?;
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
    qualification::check(session, batch.qualification.as_deref())?;
    if !session.input_settled(&submission.request_id) {
        return Ok(true);
    }
    let code = {
        let state = session.lock();
        receipt::settled_close_code(&state, &submission.request_id)
    };
    reject(session, record, batch, call, &code, None)?;
    Ok(false)
}

/// 串行执行一个调用:系统工具按名字分派,其余走本批次的有效用户工具。
pub(super) async fn run_one(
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
            batch.qualification.clone(),
        )
        .await;
    }
    match batch.tools.iter().find(|tool| tool.name == name).cloned() {
        Some(definition) => {
            run_user_call(session, submission, record, batch, call, &definition).await
        }
        None => {
            let details = conversation_tools(session, batch.target, call);
            reject(
                session,
                record,
                batch,
                call,
                "tool-not-allowed",
                Some(&details),
            )?;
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
            fail(
                session,
                record,
                batch,
                call,
                &error.code,
                None,
                error.details.as_ref(),
            )?;
            return Ok(Flow::Continue);
        }
    };
    if over_stored_limit(&prepared) {
        reject(
            session,
            record,
            batch,
            call,
            "tool-arguments-too-large",
            None,
        )?;
        return Ok(Flow::Continue);
    }
    // 派发前登记时机由 replay 声明决定:unsafe 先把调用连同声明与批次草稿
    // 提交为 running,崩溃留下的是"已发出、结果未知";safe 在进入 execute 之前
    // 什么都不写,崩溃后它保持未执行。两档都不触发恢复时的自动重派发,也不改变
    // 并行资格或额度。
    let material = Material {
        prepared: &prepared,
        sources: &definition.sources,
    };
    if definition.replay == Replay::Unsafe
        && !receipt::open_running(
            session,
            call,
            record,
            batch.turn,
            Some(&prepared),
            Some(&definition.sources),
            batch.qualification.as_deref(),
        )?
    {
        // 提前登记与停止批争同一把锁:记录已经是终态时不得再授权后执行。
        return Ok(Flow::Stopped);
    }
    if !authorize_or_reject(
        session,
        record,
        batch,
        call,
        call["name"].as_str().unwrap_or_default(),
        "execute",
        &definition.sources,
        &prepared,
        None,
    )? {
        return Ok(Flow::Continue);
    }
    if !dispatch_allowed(session, submission, record, batch, call)? {
        return Ok(Flow::Continue);
    }
    let context =
        dispatch::tool_context(session, batch.target, batch.turn, record, call, &prepared);
    // 进入 execute 的那一刻写下这次派发的事实。`safe` 在派发前不登记,收尾
    // 因此不能靠"有没有 running 记录"判断调用是否已经开始;这一笔让停止、取消、
    // 期限与崩溃在 execute 之后读到同一个形状——已派发、结果未知、材料保留。
    // 先让停止的两路判定,再落事实:还没进入 execute 的调用仍然什么都不写。
    // `unsafe` 提前登记的就是这份内容,已在盘上时它不再追加。
    // 登记若发现记录已非 running,停止/失败/恢复批已经闭合它:这次 poll 在宿主
    // 第一次 await 之前不会回到 select,所以必须在调用 execute 之前停下来,
    // 按已落盘的终态返回,不覆盖。
    let dispatched = async {
        if !receipt::open_running(
            session,
            call,
            record,
            batch.turn,
            Some(&prepared),
            Some(&definition.sources),
            batch.qualification.as_deref(),
        )? {
            return Ok(None);
        }
        let _activity = session.track_tool(call["callRef"].as_str().unwrap_or_default());
        Ok::<_, Error>(Some((definition.execute)(context).await))
    };
    let outcome = tokio::select! {
        biased;
        () = qualification::cancelled(batch.qualification.as_deref()) => return Ok(Flow::Stopped),
        () = submission.cancelled() => return Ok(Flow::Stopped),
        outcome = dispatched => outcome?,
    };
    let Some(outcome) = outcome else {
        return Ok(Flow::Stopped);
    };
    qualification::check(session, batch.qualification.as_deref())?;
    let value = match outcome {
        Ok(value) => value,
        Err(error) => {
            write_failure(
                session,
                record,
                batch,
                call,
                Failure {
                    code: &error.code,
                    details: error.details.as_ref(),
                    evidence: None,
                    material: Some(&material),
                },
            )?;
            return Ok(Flow::Continue);
        }
    };
    settle_terminal(
        session,
        record,
        batch,
        call,
        Some(definition),
        Some(&material),
        value,
    )?;
    Ok(Flow::Continue)
}

/// 当前路径本对话可见调用写下的 artifact 引用,映射到最早写下的调用。
///
/// 引用只来自所选路径消息实际引用到的调用记录;兄弟分支或物理调用表里的
/// 引用不参与认领。
fn artifact_claims(calls: &[Value]) -> HashMap<String, String> {
    let mut owned = HashMap::new();
    for record in calls {
        let Some(reference) = record["callRef"].as_str() else {
            continue;
        };
        for artifact_ref in evidence::owned_refs(record) {
            owned
                .entry(artifact_ref)
                .or_insert_with(|| reference.to_owned());
        }
    }
    owned
}

/// 一个产出调用的原 prepared 参数;快照引用化时读回原值。
///
/// 没有 prepared 的调用没有可复核的资源,按不可寻址处理。
fn producer_prepared(session: &Session, call: &Value) -> Result<Value> {
    let missing = || Error::new("artifact-not-found", 503);
    let prepared = call
        .get("prepared")
        .filter(|value| value.is_object())
        .ok_or_else(missing)?;
    let referenced = prepared.as_object().is_some_and(|fields| {
        fields.len() == 2 && fields.contains_key("preparedRef") && fields.contains_key("bytes")
    });
    if !referenced {
        return Ok(prepared.clone());
    }
    let reference = prepared["preparedRef"].as_str().ok_or_else(missing)?;
    let data = evidence::read(&session.artifacts_dir(), reference)?;
    serde_json::from_slice(&data).map_err(|_| Error::new("corrupt-session", 503))
}

/// 一次系统 read_artifact 调用:定位原产出,两项 read 授权,有界读取。
///
/// 先在当前路径该对话实际引用的调用里定位请求引用的原产出;找不到即
/// `artifact-not-found`,不发起授权也不读取证据。找到时先以原读取参数授权
/// `read_artifact` 操作,再以产出调用的原 prepared 参数授权该具体材料;两项
/// 只带产出工具声明的 sources。任一拒绝或不明原地收束,随后复查停止。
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
            fail(
                session,
                record,
                batch,
                call,
                &error.code,
                None,
                error.details.as_ref(),
            )?;
            return Ok(Flow::Continue);
        }
    };
    if over_stored_limit(&prepared) {
        reject(
            session,
            record,
            batch,
            call,
            "tool-arguments-too-large",
            None,
        )?;
        return Ok(Flow::Continue);
    }
    let calls = session.artifact_calls(batch.target)?;
    let owned = artifact_claims(&calls);
    let reference = prepared["artifactRef"].as_str().unwrap_or_default();
    let producer = owned.get(reference).and_then(|call_ref| {
        calls
            .iter()
            .find(|record| record["callRef"].as_str() == Some(call_ref.as_str()))
    });
    // 这次读取的材料属于原产出:回执按产出调用自己的来源冻结。没有产出时没有
    // 可读材料,来源为空;旧产出缺 `sources` 才回退它声明的名字。
    let sources = match producer {
        Some(producer) => match read_sources::call_sources(producer)? {
            Some(frozen) => frozen,
            None => session.declared_sources(producer["name"].as_str().unwrap_or_default()),
        },
        None => Vec::new(),
    };
    if !receipt::open_running(
        session,
        call,
        record,
        batch.turn,
        Some(&prepared),
        Some(&sources),
        batch.qualification.as_deref(),
    )? {
        return Ok(Flow::Stopped);
    }
    let Some(producer) = producer else {
        fail(
            session,
            record,
            batch,
            call,
            "artifact-not-found",
            None,
            None,
        )?;
        return Ok(Flow::Continue);
    };
    if !producer["prepared"].is_object() {
        fail(
            session,
            record,
            batch,
            call,
            "artifact-not-found",
            None,
            None,
        )?;
        return Ok(Flow::Continue);
    }
    let name = producer["name"].as_str().unwrap_or_default();
    let denial = material_read(session, batch.target, producer);
    if !authorize_or_reject(
        session,
        record,
        batch,
        call,
        "read_artifact",
        "read",
        &sources,
        &prepared,
        Some(&denial),
    )? {
        return Ok(Flow::Continue);
    }
    let producer_prepared = match producer_prepared(session, producer) {
        Ok(prepared) => prepared,
        Err(error) => {
            fail(
                session,
                record,
                batch,
                call,
                &error.code,
                None,
                error.details.as_ref(),
            )?;
            return Ok(Flow::Continue);
        }
    };
    if !authorize_or_reject(
        session,
        record,
        batch,
        call,
        name,
        "read",
        &sources,
        &producer_prepared,
        Some(&denial),
    )? {
        return Ok(Flow::Continue);
    }
    if !dispatch_allowed(session, submission, record, batch, call)? {
        return Ok(Flow::Continue);
    }
    let value = match {
        let _activity = session.track_tool(call["callRef"].as_str().unwrap_or_default());
        read_artifact::run(session, &prepared, &owned)
    } {
        Ok(value) => value,
        Err(error) => {
            fail(
                session,
                record,
                batch,
                call,
                &error.code,
                None,
                error.details.as_ref(),
            )?;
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
            fail(
                session,
                record,
                batch,
                call,
                &error.code,
                None,
                error.details.as_ref(),
            )?;
            return Ok(Flow::Continue);
        }
    };
    if over_stored_limit(&prepared) {
        reject(
            session,
            record,
            batch,
            call,
            "tool-arguments-too-large",
            None,
        )?;
        return Ok(Flow::Continue);
    }
    if !receipt::open_running(
        session,
        call,
        record,
        batch.turn,
        Some(&prepared),
        None,
        batch.qualification.as_deref(),
    )? {
        return Ok(Flow::Stopped);
    }
    if !authorize_or_reject(
        session,
        record,
        batch,
        call,
        "end",
        "execute",
        &[],
        &prepared,
        None,
    )? {
        return Ok(Flow::Continue);
    }
    if !dispatch_allowed(session, submission, record, batch, call)? {
        return Ok(Flow::Continue);
    }
    let (changes, messages) = super::end::stage(
        session,
        record,
        batch.turn,
        call,
        &prepared,
        batch.qualification.as_deref(),
    )?;
    let proceeds = {
        let _activity = session.track_tool(call["callRef"].as_str().unwrap_or_default());
        (batch.complete)(output, changes, messages).await?
    };
    Ok(if proceeds {
        Flow::Continue
    } else {
        Flow::Settled
    })
}

/// 成形证据、派生模型可见投影,并与回执同批配对提交。
///
/// 调用记录上的材料由 [`terminal_base`] 补齐:`unsafe` 的调用已由
/// `open_running` 写下它,未预登记的 `safe` 调用在这里随终态一起落盘。
pub(super) fn settle(
    session: &Session,
    record: &Value,
    batch: &Batch<'_>,
    call: &Value,
    definition: Option<&Arc<ToolDefinition>>,
    value: Value,
) -> Result<()> {
    settle_terminal(session, record, batch, call, definition, None, value)
}

/// 已派发调用成功终态的唯一写入点;`material` 来自这次派发本身。
fn settle_terminal(
    session: &Session,
    record: &Value,
    batch: &Batch<'_>,
    call: &Value,
    definition: Option<&Arc<ToolDefinition>>,
    material: Option<&Material<'_>>,
    value: Value,
) -> Result<()> {
    qualification::check(session, batch.qualification.as_deref())?;
    let directory = session.artifacts_dir();
    let evidence_record =
        match qualification::qualified(session, batch.qualification.as_deref(), |_| {
            evidence::shape(&value, &directory)
        }) {
            Ok(evidence_record) => evidence_record,
            Err(error) => {
                return write_failure(
                    session,
                    record,
                    batch,
                    call,
                    Failure {
                        code: &error.code,
                        details: error.details.as_ref(),
                        evidence: None,
                        material,
                    },
                );
            }
        };
    let content = match projection::project_qualified(
        session,
        batch.qualification.as_deref(),
        &evidence_record,
        definition.map(|tool| tool.as_ref()),
        &directory,
    ) {
        Ok(content) => content,
        Err(error) => {
            return write_failure(
                session,
                record,
                batch,
                call,
                Failure {
                    code: &error.code,
                    details: error.details.as_ref(),
                    evidence: Some(evidence_record),
                    material,
                },
            );
        }
    };
    let mut terminal = terminal_base(session, record, batch, call, material)?;
    terminal["status"] = json!("succeeded");
    terminal["evidence"] = evidence_record;
    let message = receipt::tool_value(call, &content, false);
    receipt::commit(
        session,
        batch.target,
        terminal,
        message,
        batch.turn,
        batch.qualification.as_deref(),
    )
}
