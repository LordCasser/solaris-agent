//! 工具批次语义:启用时的 end 独占、缺省串行、显式有界分组与工具预算。
//!
//! 一个批次把变更提交进 [`Batch::target`]:interactive turn 进主 conversation,
//! workflow 调查进它自己的对话,委派 child 进它自己的对话。只有 [`Batch::end`]
//! 给出 schema 与完成回调时,`end` 才独占成批并在成功后交回终态;未启用时
//! 模型自发的 `end` 按未启用工具拒绝,同批合法工具继续。
//!
//! 每个调用的链路固定:parse/schema 先行(prepared 快照随原始事实持久),授权
//! 看到的正是这份 prepared 值,执行派发同一份值——授权的就是执行的,解析失败
//! 停在授权之前(未派发)。派发前还有两道参数预算:序列化 >1MiB 的原文或快照
//! 以 `tool-arguments-too-large` 拒绝;授权通过后再复查一次停止决定,已落盘的
//! 停止让调用按收束原因闭合,不再执行。登记本身若看到记录已不是 running,
//! 同样不再进入宿主 `execute`。

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use serde_json::{Value, json};

use super::{
    Registry, arguments, discovery, dispatch, evidence, projection, read_artifact, receipt,
    skill_tools,
};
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

/// 启用 `end` 时的完成合同:锁定 schema 与成功后的终态提交。
pub(crate) struct End<'a> {
    pub schema: &'a Value,
    pub complete: &'a Complete<'a>,
}

/// 一个工具批次的提交目标与完成动作。
pub(crate) struct Batch<'a, 'b> {
    /// 变更提交进哪条对话。
    pub target: Target<'a>,
    /// 本批调用所属 turn:interactive 用输入自己的 turn,调查用它的隔离 turn。
    pub turn: &'a str,
    /// 本轮冻结回答允许派发的有效用户工具面。
    pub tools: &'b [Arc<ToolDefinition>],
    /// `Some` 才启用 end 独占与完成提交;主轮为 `None`。
    pub end: Option<End<'a>>,
    pub qualification: Option<Arc<dyn Qualification>>,
    /// 发起本批调用的冻结 answer(`requestRef`, `request`);仅当其冻结声明含系统
    /// `recall` 或系统 `search_tools` schema 时才启用对应系统身份与串行边界。
    pub answer: Option<(&'b str, &'b Value)>,
}

impl Batch<'_, '_> {
    pub(super) fn declares_system_recall(&self) -> bool {
        self.answer
            .is_some_and(|(_, request)| crate::core::recall::declares_system_recall(request))
    }

    pub(super) fn declares_system_search(&self) -> bool {
        self.answer
            .is_some_and(|(_, request)| discovery::declares_system_search(request))
    }

    pub(super) fn declares_system_skill_search(&self) -> bool {
        self.answer
            .is_some_and(|(_, request)| skill_tools::declares_system_skill_search(request))
    }

    pub(super) fn declares_system_skill_load(&self) -> bool {
        self.answer
            .is_some_and(|(_, request)| skill_tools::declares_system_skill_load(request))
    }
}

/// 普通业务调用一次派发生效的来源:声明来源加上发起它的 answer 已披露的技能目录来源。
pub(super) fn frozen_call_material(
    batch: &Batch<'_, '_>,
    definition: &ToolDefinition,
) -> Vec<String> {
    let mut merged = definition.sources.clone();
    if let Some((_, request)) = batch.answer
        && let Some(catalog) = request.get("catalogSkills").and_then(Value::as_array)
    {
        for item in catalog {
            if let Some(source) = item.as_str()
                && !source.is_empty()
                && !merged.iter().any(|existing| existing == source)
            {
                merged.push(source.to_owned());
            }
        }
    }
    merged
}

/// 一条已冻结回答允许派发的普通工具面。
///
/// 直接工具沿用轮首捕获的定义;延迟工具只在本次冻结的 `admittedTools` 中存在且
/// 进程内钉或当前发布注册表仍保持相同定义指纹时才进入派发表。猜名、漂移定义或
/// 未准入的隐藏工具绝不进入此表。
pub(crate) fn deferred_dispatch_face(
    captured: &[Arc<ToolDefinition>],
    registry: &Registry,
    answer_ref: &str,
    answer_request: &Value,
) -> Vec<Arc<ToolDefinition>> {
    let hidden: HashSet<&str> = answer_request
        .get("discoverableTools")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    let admitted: HashMap<&str, &str> = answer_request
        .get("admittedTools")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|item| {
            Some((
                item.get("name")?.as_str()?,
                item.get("fingerprint")?.as_str()?,
            ))
        })
        .collect();
    let replaces = answer_request.get("replaces").and_then(Value::as_str);
    let mut face = Vec::new();
    for spec in answer_request
        .get("tools")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let Some(name) = spec.get("name").and_then(Value::as_str) else {
            continue;
        };
        if let Some(&fingerprint) = admitted.get(name) {
            let current = discovery::pinned_tool(Some(answer_ref), replaces, name, fingerprint)
                .or_else(|| registry.get(name).cloned());
            if let Some(current) = current
                && discovery::definition_fingerprint(&current) == fingerprint
            {
                face.push(current);
            }
            continue;
        }
        if hidden.contains(name) {
            continue;
        }
        if let Some(defined) = captured.iter().find(|tool| tool.name == name) {
            face.push(Arc::clone(defined));
        }
    }
    face
}

/// 执行一批模型 toolCalls。
///
/// 模型的 toolCalls 事实先入史,再按缺省串行或显式固定组执行。启用 `end` 时它独占:
/// 与其他调用同批即整批拒绝为 not-executed/`invalid-batch`(不派发);单独成批时
/// 按锁定 schema 校验其参数并交回终态提交。未启用时 `end` 与其他未声明名字一样
/// 配对为 `tool-not-allowed`,同批合法工具继续。每个调用的终态记录与 tool
/// 消息同批提交;异常收束由停止/失败/恢复批闭合未配对调用。
pub(crate) async fn run_batch(
    session: &Arc<Session>,
    submission: &Submission,
    record: &Value,
    batch: &Batch<'_, '_>,
    calls: &[Value],
    response: Option<(&Value, &str)>,
) -> Result<Flow> {
    let parallel = session.channel().max_concurrent_tools().unwrap_or(1) > 1;
    let host_limit = session.channel().max_tool_calls();
    let request_id = record["requestId"].as_str().unwrap_or_default().to_owned();
    let end_enabled = batch.end.is_some();
    let mixed_end = end_enabled && calls.iter().any(|call| call["name"] == "end");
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
    if end_enabled && calls.iter().any(|call| call["name"] == "end") {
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
    let submitter = main_submitter(session, batch, response);
    if parallel {
        return super::parallel::run(
            session,
            submission,
            record,
            batch,
            calls,
            submitter.as_ref(),
        )
        .await;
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
        match run_one(session, submission, record, batch, call, submitter.as_ref()).await? {
            Flow::Continue => {}
            flow => return Ok(flow),
        }
    }
    Ok(Flow::Continue)
}

fn main_submitter(
    session: &Session,
    batch: &Batch<'_, '_>,
    response: Option<(&Value, &str)>,
) -> Option<Value> {
    if !matches!(batch.target, Target::Main) {
        return None;
    }
    let reference = response
        .map(|(_, reference)| reference)
        .or_else(|| batch.answer.map(|(reference, _)| reference))?;
    dispatch::frozen_submitter(session, reference)
}

/// 本批是否超出 channel 的 maxToolCalls。调查按同输入同 scoped 稳定 key 的历次 turn 计数。
/// 调用方已持有状态锁。树额度先于这条宿主上限判定。
fn host_over(
    state: &crate::session::SessionState,
    limit: Option<u64>,
    request_id: &str,
    batch: &Batch<'_, '_>,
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
    batch: &Batch<'_, '_>,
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
    batch: &Batch<'_, '_>,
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
    batch: &Batch<'_, '_>,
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
    batch: &Batch<'_, '_>,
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
    batch: &Batch<'_, '_>,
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
    batch: &Batch<'_, '_>,
    call: &Value,
    name: &str,
    action: &str,
    sources: &[String],
    prepared: &Value,
    denial: Option<&Value>,
    submitter: Option<&Value>,
) -> Result<bool> {
    let tool = json!({"name": name, "arguments": prepared});
    let authorized = if action == "execute" && submitter.is_some() {
        dispatch::authorize_execute(session, tool, sources, submitter)
    } else {
        dispatch::authorize(session, action, tool, sources)
    };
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

/// 进入宿主 execute 前、以及同步回调返回之后、轮询其 future 之前的当前资格。
///
/// 并行组只在本批带有提交者时,于 future 内构造 execute future 的前后各查一次。
/// 串行同样只在这次调用带有提交者时查:一次在 `open_running` 之后、`execute`
/// 之前,一次在签发等同步回调返回之后、轮询之前。回调期间停止或期限移过时
/// 丢掉尚未轮询的 future,不发出外部调用。没有提交者的路径不经过这里。
pub(super) fn execution_window(
    session: &Session,
    submission: &Submission,
    record: &Value,
    qualification: Option<&dyn Qualification>,
) -> Result<bool> {
    qualification::check(session, qualification)?;
    if session.closing() || session.input_settled(&submission.request_id) {
        return Ok(false);
    }
    if crate::util::expired(record["deadlineAt"].as_str()) {
        return Err(Error::deadline());
    }
    Ok(true)
}

/// 派发前的收尾复查:停止已落盘时调用按收束原因闭合,不再执行。
fn dispatch_allowed(
    session: &Session,
    submission: &Submission,
    record: &Value,
    batch: &Batch<'_, '_>,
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
    batch: &Batch<'_, '_>,
    call: &Value,
    submitter: Option<&Value>,
) -> Result<Flow> {
    let name = call["name"].as_str().unwrap_or_default();
    if name == "read_artifact" {
        return run_read_artifact(session, submission, record, batch, call);
    }
    if name == "recall" && batch.declares_system_recall() {
        return run_recall(session, submission, record, batch, call).await;
    }
    if name == discovery::SEARCH_TOOL_NAME && batch.declares_system_search() {
        return run_search_tools(session, submission, record, batch, call);
    }
    if name == skill_tools::SEARCH_SKILLS_NAME && batch.declares_system_skill_search() {
        return run_skill_search(session, submission, record, batch, call);
    }
    if name == skill_tools::LOAD_SKILL_NAME && batch.declares_system_skill_load() {
        return run_skill_load(session, submission, record, batch, call);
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
            run_user_call(
                session,
                submission,
                record,
                batch,
                call,
                &definition,
                submitter,
            )
            .await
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
    batch: &Batch<'_, '_>,
    call: &Value,
    definition: &Arc<ToolDefinition>,
    submitter: Option<&Value>,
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
    let sources = frozen_call_material(batch, definition);
    let material = Material {
        prepared: &prepared,
        sources: &sources,
    };
    if definition.replay == Replay::Unsafe
        && !receipt::open_running(
            session,
            call,
            record,
            batch.turn,
            Some(&prepared),
            Some(&sources),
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
        &sources,
        &prepared,
        None,
        submitter,
    )? {
        return Ok(Flow::Continue);
    }
    if !dispatch_allowed(session, submission, record, batch, call)? {
        return Ok(Flow::Continue);
    }
    let context = dispatch::tool_context(
        session,
        batch.target,
        batch.turn,
        record,
        call,
        &prepared,
        submitter,
    );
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
            Some(&sources),
            batch.qualification.as_deref(),
        )? {
            return Ok(None);
        }
        // 提交者路径在构造 execute future 之前复查关闭、停止与原期限。无提交者时不经过这里。
        if submitter.is_some()
            && !execution_window(session, submission, record, batch.qualification.as_deref())?
        {
            return Ok(None);
        }
        let _activity = session.track_tool(call["callRef"].as_str().unwrap_or_default());
        let execution = (definition.execute)(context);
        // 提交者路径的签发发生在上面的同步回调里。轮询前再查一次,回调期间
        // 的停止或期限不触发出站调用。
        if submitter.is_some()
            && !execution_window(session, submission, record, batch.qualification.as_deref())?
        {
            return Ok(None);
        }
        Ok::<_, Error>(Some(execution.await))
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

/// 当前路径本对话上已解析到的一个附件生产者。
#[derive(Debug)]
pub(crate) struct ArtifactOwner {
    pub(crate) call_ref: String,
    pub(crate) record: Value,
    pub(crate) continuation: Option<evidence::Continuation>,
}

/// 按所选路径本对话的已提交调用解析 `read_artifact` 引用。
///
/// `p1.` 引用只认 `continuation.p1` 精确匹配:形状非法直接按不可寻址返回
/// `Ok(None)`;同路径任一已提交调用的 `continuation` 畸形、与 `evidence` 矛盾
/// 或重复 `p1` 均返回 `corrupt-session`(503)。裸 64 位内容地址保持最早拥有者
/// 规则,忽略 `p1.` 条目。
pub(crate) fn resolve_artifact_owner(
    calls: &[Value],
    reference: &str,
    current_call_ref: &str,
) -> Result<Option<ArtifactOwner>> {
    if reference.starts_with("p1.") {
        if !evidence::is_continuation_ref(reference) {
            return Ok(None);
        }
        return Ok(continuation_owners(calls, current_call_ref)?.remove(reference));
    }
    Ok(bare_artifact_owner(calls, reference, current_call_ref))
}

/// 所选路径上的全部 `p1.` 生产者映射;畸形、矛盾或重复链接按 `corrupt-session` 拒绝。
pub(crate) fn continuation_owners(
    calls: &[Value],
    current_call_ref: &str,
) -> Result<HashMap<String, ArtifactOwner>> {
    let corrupt = || Error::new("corrupt-session", 503);
    let mut owners = HashMap::new();
    for record in calls {
        let call_ref = record["callRef"].as_str().unwrap_or_default();
        if call_ref == current_call_ref {
            continue;
        }
        if record.get("continuation").is_none() {
            continue;
        }
        if call_ref.is_empty()
            || record["status"].as_str() != Some("succeeded")
            || record["name"].as_str().is_none_or(str::is_empty)
        {
            return Err(corrupt());
        }
        let continuation = receipt::parse_continuation(&record["continuation"])?;
        if continuation.kind == evidence::ContinuationKind::Evidence {
            let Some(ev) = record.get("evidence").and_then(Value::as_object) else {
                return Err(corrupt());
            };
            let ev_ref = ev.get("artifactRef").and_then(Value::as_str);
            let ev_bytes = ev.get("bytes").and_then(receipt::safe_integer);
            if ev_ref != Some(continuation.digest.as_str()) || ev_bytes != Some(continuation.bytes)
            {
                return Err(corrupt());
            }
        }
        if owners.contains_key(&continuation.p1) {
            return Err(corrupt());
        }
        owners.insert(
            continuation.p1.clone(),
            ArtifactOwner {
                call_ref: call_ref.to_owned(),
                record: record.clone(),
                continuation: Some(continuation),
            },
        );
    }
    Ok(owners)
}

/// 当前路径本对话可见调用写下的裸 artifact 引用,映射到最早写下的调用。
///
/// 引用只来自所选路径消息实际引用到的调用记录;兄弟分支、物理调用表与
/// `p1.` 定位符不参与裸引用认领。
fn bare_artifact_owner(
    calls: &[Value],
    reference: &str,
    current_call_ref: &str,
) -> Option<ArtifactOwner> {
    for record in calls {
        let Some(call_ref) = record["callRef"].as_str() else {
            continue;
        };
        if call_ref == current_call_ref {
            continue;
        }
        if evidence::owned_refs(record)
            .iter()
            .any(|owned| !owned.starts_with("p1.") && owned == reference)
        {
            return Some(ArtifactOwner {
                call_ref: call_ref.to_owned(),
                record: record.clone(),
                continuation: None,
            });
        }
    }
    None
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

/// 一次系统 read_artifact 调用:定位原产出,两项 read 授权,有界读取与专用页落盘。
///
/// 先在当前路径该对话实际引用的调用里定位请求引用的原产出;找不到即
/// `artifact-not-found`,不发起授权也不读取证据。找到时先以原读取参数授权
/// `read_artifact` 操作,再以产出调用的原 prepared 参数授权该具体材料;两项
/// 只带产出工具声明的 sources。任一拒绝或不明原地收束,随后复查停止。
fn run_read_artifact(
    session: &Arc<Session>,
    submission: &Submission,
    record: &Value,
    batch: &Batch<'_, '_>,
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
    let current_call_ref = call["callRef"].as_str().unwrap_or_default();
    let reference = prepared["artifactRef"].as_str().unwrap_or_default();
    let mut owner = resolve_artifact_owner(&calls, reference, current_call_ref)?;
    if evidence::is_continuation_ref(reference) && session.delegation().is_some() {
        let view = crate::session::history::HistorySnapshot::capture(
            &session.lock(),
            &Default::default(),
        )?;
        let messages = view.messages(batch.target)?;
        let cid = view
            .records
            .get(&batch.target.record_id())
            .and_then(|v| v["conversationId"].as_str())
            .ok_or_else(|| Error::new("corrupt-session", 503))?;
        if let Some(loc) = crate::core::conversation::delegation::handoff::received(
            &view.records,
            &messages,
            cid,
            record["requestId"].as_str().unwrap_or_default(),
            reference,
        )? {
            let reference_id = loc["callRef"]
                .as_str()
                .ok_or_else(|| Error::new("corrupt-session", 503))?;
            if owner
                .as_ref()
                .is_some_and(|owner| owner.call_ref != reference_id)
            {
                return Err(Error::new("corrupt-session", 503));
            }
            let original = &view.records[&format!("call:{reference_id}")];
            owner = Some(ArtifactOwner {
                call_ref: reference_id.to_owned(),
                record: original.clone(),
                continuation: Some(receipt::parse_continuation(&original["continuation"])?),
            });
        }
    }
    // 这次读取的材料属于原产出:回执按产出调用自己的来源冻结。没有产出时没有
    // 可读材料,来源为空;旧产出缺 `sources` 才回退它声明的名字。
    let sources = match &owner {
        Some(owner) => match read_sources::call_sources(&owner.record)? {
            Some(frozen) => frozen,
            None => session.declared_sources(owner.record["name"].as_str().unwrap_or_default()),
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
    let Some(owner) = owner else {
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
    if !owner.record["prepared"].is_object() {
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
    let name = owner.record["name"].as_str().unwrap_or_default();
    let denial = material_read(session, batch.target, &owner.record);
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
        None,
    )? {
        return Ok(Flow::Continue);
    }
    let producer_prepared = match producer_prepared(session, &owner.record) {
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
        None,
    )? {
        return Ok(Flow::Continue);
    }
    if !dispatch_allowed(session, submission, record, batch, call)? {
        return Ok(Flow::Continue);
    }
    let encoded = match {
        let _activity = session.track_tool(current_call_ref);
        read_artifact::run(session, &prepared, owner.continuation.as_ref())
    } {
        Ok(encoded) => encoded,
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
    settle_read_artifact(session, record, batch, call, &owner.call_ref, encoded)?;
    Ok(Flow::Continue)
}

/// 一次系统 `search_tools` 调用:参数校验 → 操作 `read` 授权 → 单次已发布快照内
/// 逐条目录 `read` 授权、匹配、排序与有界 JSON 打包 → 提交前复核 → 保存带冻结来源的回执。
///
/// 不派发目标、不刷新目录、不采样模型。目录项明确拒绝时排除在匹配与计数之外;
/// 任一授权不可确认时整次检索零交付并阻塞本输入。
fn run_search_tools(
    session: &Arc<Session>,
    submission: &Submission,
    record: &Value,
    batch: &Batch<'_, '_>,
    call: &Value,
) -> Result<Flow> {
    let spec = discovery::spec();
    let parse: crate::definitions::Parse = Arc::new(discovery::parse_query);
    let prepared = match arguments::prepare(
        call["arguments"].as_str().unwrap_or_default(),
        &spec["parameters"],
        Some(&parse),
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
    let operation_tool = json!({"name": discovery::SEARCH_TOOL_NAME, "arguments": prepared});
    let authorized = dispatch::authorize(session, "read", operation_tool.clone(), &[]);
    qualification::check(session, batch.qualification.as_deref())?;
    match authorized {
        Ok(()) => {}
        Err(error) if error.code == "forbidden" => {
            reject_prepared(
                session,
                record,
                batch,
                call,
                "forbidden",
                Some(&prepared),
                None,
            )?;
            return Ok(Flow::Continue);
        }
        Err(error) if error.code == "authorization-unavailable" => {
            reject_prepared(
                session,
                record,
                batch,
                call,
                "authorization-unavailable",
                Some(&prepared),
                None,
            )?;
            return Err(error);
        }
        Err(error) => return Err(error),
    }
    if !dispatch_allowed(session, submission, record, batch, call)? {
        return Ok(Flow::Continue);
    }
    if !receipt::open_running(
        session,
        call,
        record,
        batch.turn,
        Some(&prepared),
        Some(&[]),
        batch.qualification.as_deref(),
    )? {
        return Ok(Flow::Stopped);
    }
    let Some((answer_ref, answer_request)) = batch.answer else {
        fail(session, record, batch, call, "internal-error", None, None)?;
        return Ok(Flow::Continue);
    };
    if !discovery::declares_system_search(answer_request) {
        fail(session, record, batch, call, "internal-error", None, None)?;
        return Ok(Flow::Continue);
    }
    let ceiling: Vec<String> = answer_request
        .get("discoverableTools")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    let published = session.registration().registry;
    let mut catalog = Vec::with_capacity(ceiling.len());
    for name in &ceiling {
        let Some(tool) = published.get(name) else {
            continue;
        };
        catalog.push(discovery::DirectoryEntry {
            name: tool.name.clone(),
            description: tool.description.clone(),
            sources: discovery::directory_sources(tool),
        });
    }
    let mut visible = Vec::with_capacity(catalog.len());
    for entry in catalog {
        let decision = dispatch::authorize(
            session,
            "read",
            json!({"name": entry.name, "arguments": {"name": entry.name}}),
            &entry.sources,
        );
        qualification::check(session, batch.qualification.as_deref())?;
        match decision {
            Ok(()) => visible.push(entry),
            Err(error) if error.code == "forbidden" => continue,
            Err(error) if error.code == "authorization-unavailable" => {
                fail(
                    session,
                    record,
                    batch,
                    call,
                    "authorization-unavailable",
                    None,
                    error.details.as_ref(),
                )?;
                return Err(error);
            }
            Err(error) => return Err(error),
        }
    }
    let query = prepared["query"]
        .as_str()
        .ok_or_else(|| Error::new("internal-error", 500))?;
    let ranked = discovery::rank_directory(query, &visible);
    let receipt = discovery::directory_receipt(&ranked)?;
    // 提交与交付边界复核:任一必读来源或操作权失效即失败整次搜索,不缩减已闭环命中。
    let operation = dispatch::authorize(session, "read", operation_tool, &[]);
    qualification::check(session, batch.qualification.as_deref())?;
    match operation {
        Ok(()) => {}
        Err(error) if error.code == "forbidden" => {
            fail(
                session,
                record,
                batch,
                call,
                "forbidden",
                None,
                error.details.as_ref(),
            )?;
            return Ok(Flow::Continue);
        }
        Err(error) if error.code == "authorization-unavailable" => {
            fail(
                session,
                record,
                batch,
                call,
                "authorization-unavailable",
                None,
                error.details.as_ref(),
            )?;
            return Err(error);
        }
        Err(error) => return Err(error),
    }
    let mut delivered_sources = Vec::new();
    for entry in &receipt.delivered {
        let decision = dispatch::authorize(
            session,
            "read",
            json!({"name": entry.name, "arguments": {"name": entry.name}}),
            &entry.sources,
        );
        qualification::check(session, batch.qualification.as_deref())?;
        match decision {
            Ok(()) => {
                for source in &entry.sources {
                    if !delivered_sources.contains(source) {
                        delivered_sources.push(source.clone());
                    }
                }
            }
            Err(error) if error.code == "forbidden" => {
                fail(
                    session,
                    record,
                    batch,
                    call,
                    "forbidden",
                    None,
                    error.details.as_ref(),
                )?;
                return Ok(Flow::Continue);
            }
            Err(error) if error.code == "authorization-unavailable" => {
                fail(
                    session,
                    record,
                    batch,
                    call,
                    "authorization-unavailable",
                    None,
                    error.details.as_ref(),
                )?;
                return Err(error);
            }
            Err(error) => return Err(error),
        }
    }
    if receipt.content.len() > discovery::SEARCH_RECEIPT_BYTES {
        return Err(Error::new("internal-error", 500));
    }
    let value: Value =
        serde_json::from_str(&receipt.content).map_err(|_| Error::new("internal-error", 500))?;
    qualification::check(session, batch.qualification.as_deref())?;
    if session.closing() {
        return Ok(Flow::Stopped);
    }
    if session.input_settled(&submission.request_id) {
        let code = {
            let state = session.lock();
            receipt::settled_close_code(&state, &submission.request_id)
        };
        reject_prepared(session, record, batch, call, &code, Some(&prepared), None)?;
        return Ok(Flow::Stopped);
    }
    let discovery = discovery::search_discovery(answer_ref, &receipt.content, &published)?;
    let material = Material {
        prepared: &prepared,
        sources: &delivered_sources,
    };
    let mut terminal = terminal_base(session, record, batch, call, Some(&material))?;
    terminal["status"] = json!("succeeded");
    terminal["evidence"] = json!({"value": value});
    terminal["discovery"] = discovery.to_value();
    let message = receipt::tool_value(call, &receipt.content, false);
    receipt::commit(
        session,
        batch.target,
        terminal,
        message,
        batch.turn,
        batch.qualification.as_deref(),
    )?;
    Ok(Flow::Continue)
}

/// 一次系统 `search_skills` 调用:参数校验 → 操作 `read` 授权 → `open_running` →
/// 在冻结目录内按当前 `read` 筛选、排序与双预算打包 → 保存带 `skillHits` 与冻结来源的回执。
fn run_skill_search(
    session: &Arc<Session>,
    submission: &Submission,
    record: &Value,
    batch: &Batch<'_, '_>,
    call: &Value,
) -> Result<Flow> {
    let spec = skill_tools::search_skills_spec();
    let parse: crate::definitions::Parse = Arc::new(skill_tools::parse_query);
    let prepared = match arguments::prepare(
        call["arguments"].as_str().unwrap_or_default(),
        &spec["parameters"],
        Some(&parse),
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
    let operation_tool = json!({"name": skill_tools::SEARCH_SKILLS_NAME, "arguments": prepared});
    let authorized = dispatch::authorize(session, "read", operation_tool, &[]);
    qualification::check(session, batch.qualification.as_deref())?;
    if session.closing() || session.input_settled(&submission.request_id) {
        return Ok(Flow::Stopped);
    }
    match authorized {
        Ok(()) => {}
        Err(error) if error.code == "forbidden" => {
            reject_prepared(
                session,
                record,
                batch,
                call,
                "forbidden",
                Some(&prepared),
                None,
            )?;
            return Ok(Flow::Continue);
        }
        Err(error) if error.code == "authorization-unavailable" => {
            reject_prepared(
                session,
                record,
                batch,
                call,
                "authorization-unavailable",
                Some(&prepared),
                None,
            )?;
            return Err(error);
        }
        Err(error) => return Err(error),
    }
    if !dispatch_allowed(session, submission, record, batch, call)? {
        return Ok(Flow::Stopped);
    }
    if crate::util::expired(record["deadlineAt"].as_str()) {
        return Err(Error::deadline());
    }
    if !receipt::open_running(
        session,
        call,
        record,
        batch.turn,
        Some(&prepared),
        Some(&[]),
        batch.qualification.as_deref(),
    )? {
        return Ok(Flow::Stopped);
    }
    let Some((_, answer_request)) = batch.answer else {
        fail(session, record, batch, call, "internal-error", None, None)?;
        return Ok(Flow::Continue);
    };
    let Some(raw_disclosure) = answer_request.get("skillDisclosure") else {
        fail(session, record, batch, call, "internal-error", None, None)?;
        return Ok(Flow::Continue);
    };
    let disclosure = skill_tools::SkillDisclosure::from_value(raw_disclosure)?;
    if disclosure.mode != skill_tools::SkillDisclosureMode::Search {
        fail(session, record, batch, call, "internal-error", None, None)?;
        return Ok(Flow::Continue);
    }
    let outcome = skill_tools::skill_search(&disclosure, &prepared, |id| {
        let decision = session.source_decision(&[format!("skill:{id}")]);
        qualification::check(session, batch.qualification.as_deref())?;
        Ok(decision)
    });
    let receipt = match outcome {
        Ok(receipt) => receipt,
        Err(error) if error.code == "authorization-unavailable" => {
            fail(
                session,
                record,
                batch,
                call,
                "authorization-unavailable",
                None,
                error.details.as_ref(),
            )?;
            return Err(error);
        }
        Err(error)
            if matches!(
                error.code.as_str(),
                "forbidden" | "invalid-arguments" | "skill-catalog-budget"
            ) =>
        {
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
        Err(error) => return Err(error),
    };
    if receipt.content.len() > projection::PROJECTION_LIMIT {
        return Err(Error::new("internal-error", 500));
    }
    let value: Value =
        serde_json::from_str(&receipt.content).map_err(|_| Error::new("internal-error", 500))?;
    qualification::check(session, batch.qualification.as_deref())?;
    if session.closing() {
        return Ok(Flow::Stopped);
    }
    if session.input_settled(&submission.request_id) {
        let code = {
            let state = session.lock();
            receipt::settled_close_code(&state, &submission.request_id)
        };
        fail(session, record, batch, call, &code, None, None)?;
        return Ok(Flow::Stopped);
    }
    if crate::util::expired(record["deadlineAt"].as_str()) {
        return Err(Error::deadline());
    }
    let material = Material {
        prepared: &prepared,
        sources: &receipt.sources,
    };
    let mut terminal = terminal_base(session, record, batch, call, Some(&material))?;
    terminal["status"] = json!("succeeded");
    terminal["evidence"] = json!({"value": value});
    terminal["skillHits"] = Value::Array(
        receipt
            .hits
            .iter()
            .map(skill_tools::SkillMeta::to_value)
            .collect(),
    );
    let message = receipt::tool_value(call, &receipt.content, false);
    receipt::commit(
        session,
        batch.target,
        terminal,
        message,
        batch.turn,
        batch.qualification.as_deref(),
    )?;
    Ok(Flow::Continue)
}

/// 一次系统 `load_skill` 调用:参数校验 → 操作 `read` 授权 → `open_running` →
/// 冻结可加载集与当前 `read(skill:<id>)` 检查 → 从会话快照读完整正文与 8192 字节门控。
///
/// 超过 8192 字节失败为 `skill-too-large` 且不交付正文,但保留该项 `skill:<id>` 来源。
fn run_skill_load(
    session: &Arc<Session>,
    submission: &Submission,
    record: &Value,
    batch: &Batch<'_, '_>,
    call: &Value,
) -> Result<Flow> {
    let spec = skill_tools::load_skill_spec();
    let parse: crate::definitions::Parse = Arc::new(skill_tools::parse_load);
    let prepared = match arguments::prepare(
        call["arguments"].as_str().unwrap_or_default(),
        &spec["parameters"],
        Some(&parse),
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
    let operation_tool = json!({"name": skill_tools::LOAD_SKILL_NAME, "arguments": prepared});
    let authorized = dispatch::authorize(session, "read", operation_tool, &[]);
    qualification::check(session, batch.qualification.as_deref())?;
    if session.closing() || session.input_settled(&submission.request_id) {
        return Ok(Flow::Stopped);
    }
    match authorized {
        Ok(()) => {}
        Err(error) if error.code == "forbidden" => {
            reject_prepared(
                session,
                record,
                batch,
                call,
                "forbidden",
                Some(&prepared),
                None,
            )?;
            return Ok(Flow::Continue);
        }
        Err(error) if error.code == "authorization-unavailable" => {
            reject_prepared(
                session,
                record,
                batch,
                call,
                "authorization-unavailable",
                Some(&prepared),
                None,
            )?;
            return Err(error);
        }
        Err(error) => return Err(error),
    }
    if !dispatch_allowed(session, submission, record, batch, call)? {
        return Ok(Flow::Stopped);
    }
    if crate::util::expired(record["deadlineAt"].as_str()) {
        return Err(Error::deadline());
    }
    if !receipt::open_running(
        session,
        call,
        record,
        batch.turn,
        Some(&prepared),
        Some(&[]),
        batch.qualification.as_deref(),
    )? {
        return Ok(Flow::Stopped);
    }
    let Some((_, answer_request)) = batch.answer else {
        fail(session, record, batch, call, "internal-error", None, None)?;
        return Ok(Flow::Continue);
    };
    let Some(raw_disclosure) = answer_request.get("skillDisclosure") else {
        fail(session, record, batch, call, "internal-error", None, None)?;
        return Ok(Flow::Continue);
    };
    let disclosure = skill_tools::SkillDisclosure::from_value(raw_disclosure)?;
    let snapshot = session.skill_snapshot();
    let outcome = skill_tools::skill_load(
        &disclosure,
        &prepared,
        |id| snapshot.get(id).map(String::as_str),
        |id| {
            let decision = session.source_decision(&[format!("skill:{id}")]);
            qualification::check(session, batch.qualification.as_deref())?;
            Ok(decision)
        },
    );
    let receipt = match outcome {
        Ok(receipt) => receipt,
        Err(error) if error.code == "authorization-unavailable" => {
            fail(
                session,
                record,
                batch,
                call,
                "authorization-unavailable",
                None,
                error.details.as_ref(),
            )?;
            return Err(error);
        }
        Err(error) if error.code == "skill-too-large" => {
            let delivered: Vec<String> = prepared
                .get("id")
                .and_then(Value::as_str)
                .map(|id| vec![format!("skill:{id}")])
                .unwrap_or_default();
            let material = Material {
                prepared: &prepared,
                sources: &delivered,
            };
            write_failure(
                session,
                record,
                batch,
                call,
                Failure {
                    code: "skill-too-large",
                    details: error.details.as_ref(),
                    evidence: None,
                    material: Some(&material),
                },
            )?;
            return Ok(Flow::Continue);
        }
        Err(error) if matches!(error.code.as_str(), "forbidden" | "invalid-arguments") => {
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
        Err(error) => return Err(error),
    };
    if receipt.content.len() > projection::PROJECTION_LIMIT {
        return Err(Error::new("internal-error", 500));
    }
    let value: Value =
        serde_json::from_str(&receipt.content).map_err(|_| Error::new("internal-error", 500))?;
    qualification::check(session, batch.qualification.as_deref())?;
    if session.closing() {
        return Ok(Flow::Stopped);
    }
    if session.input_settled(&submission.request_id) {
        let code = {
            let state = session.lock();
            receipt::settled_close_code(&state, &submission.request_id)
        };
        fail(session, record, batch, call, &code, None, None)?;
        return Ok(Flow::Stopped);
    }
    if crate::util::expired(record["deadlineAt"].as_str()) {
        return Err(Error::deadline());
    }
    let material = Material {
        prepared: &prepared,
        sources: &receipt.sources,
    };
    let mut terminal = terminal_base(session, record, batch, call, Some(&material))?;
    terminal["status"] = json!("succeeded");
    terminal["evidence"] = json!({"value": value});
    let message = receipt::tool_value(call, &receipt.content, false);
    receipt::commit(
        session,
        batch.target,
        terminal,
        message,
        batch.turn,
        batch.qualification.as_deref(),
    )?;
    Ok(Flow::Continue)
}

/// 一次系统 `recall` 调用:校验参数形状、检查 execute 授权与停止、按冻结 answer
/// 绑定范围执行检索、精读或可选的一次无工具辅助合成,并内联提交不超过 4096 字节的完整 JSON 回执。
async fn run_recall(
    session: &Arc<Session>,
    submission: &Submission,
    record: &Value,
    batch: &Batch<'_, '_>,
    call: &Value,
) -> Result<Flow> {
    let spec = crate::core::recall::spec();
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
    if !authorize_or_reject(
        session,
        record,
        batch,
        call,
        "recall",
        "execute",
        &[],
        &prepared,
        None,
        None,
    )? {
        return Ok(Flow::Continue);
    }
    if !dispatch_allowed(session, submission, record, batch, call)? {
        return Ok(Flow::Continue);
    }
    let current_call_ref = call["callRef"].as_str().unwrap_or_default();
    if !receipt::open_running(
        session,
        call,
        record,
        batch.turn,
        Some(&prepared),
        Some(&[]),
        batch.qualification.as_deref(),
    )? {
        return Ok(Flow::Stopped);
    }
    let Some((answer_ref, answer_request)) = batch.answer else {
        fail(session, record, batch, call, "internal-error", None, None)?;
        return Ok(Flow::Continue);
    };
    let outcome = {
        let _activity = session.track_tool(current_call_ref);
        crate::session::recall::run(
            session,
            submission,
            record,
            batch.target,
            batch.turn,
            current_call_ref,
            &prepared,
            answer_ref,
            answer_request,
            batch.qualification.as_deref(),
        )
        .await
    };
    match outcome {
        Ok(crate::session::recall::RecallOutcome::Stopped) => Ok(Flow::Stopped),
        Ok(crate::session::recall::RecallOutcome::Delivered {
            content,
            recall_request_ref,
        }) => {
            if content.len() > crate::core::recall::RECALL_RECEIPT_BYTES {
                fail(session, record, batch, call, "context-budget", None, None)?;
                return Ok(Flow::Continue);
            }
            let Ok(value) = serde_json::from_str::<Value>(&content) else {
                fail(session, record, batch, call, "internal-error", None, None)?;
                return Ok(Flow::Continue);
            };
            qualification::check(session, batch.qualification.as_deref())?;
            if session.input_settled(&submission.request_id) {
                fail(session, record, batch, call, "result-unknown", None, None)?;
                return Ok(Flow::Stopped);
            }
            let mut terminal = terminal_base(session, record, batch, call, None)?;
            terminal["status"] = json!("succeeded");
            terminal["evidence"] = json!({"value": value});
            if let Some(recall_ref) = recall_request_ref {
                terminal["recallRequestRef"] = json!(recall_ref);
            }
            let message = receipt::tool_value(call, &content, false);
            receipt::commit(
                session,
                batch.target,
                terminal,
                message,
                batch.turn,
                batch.qualification.as_deref(),
            )?;
            Ok(Flow::Continue)
        }
        Err(error) if error.code == "cancelled" => Ok(Flow::Stopped),
        Err(error) if error.code == "deadline" => Err(error),
        Err(error) if error.code == "authorization-unavailable" => {
            fail(
                session,
                record,
                batch,
                call,
                "authorization-unavailable",
                None,
                error.details.as_ref(),
            )?;
            Err(error)
        }
        Err(error)
            if matches!(
                error.code.as_str(),
                "corrupt-session"
                    | "storage-failed"
                    | "session-closed"
                    | "invalid-change"
                    | "invalid-json"
                    | "record-too-large"
                    | "model-call-limit"
                    | "tool-call-limit"
                    | "model-limit"
                    | "implementation-incompatible"
                    | "invalid-workflow-call"
            ) =>
        {
            if session.closing() || session.input_settled(&submission.request_id) {
                return Ok(Flow::Stopped);
            }
            fail(
                session,
                record,
                batch,
                call,
                &error.code,
                None,
                error.details.as_ref(),
            )?;
            Err(error)
        }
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
            Ok(Flow::Continue)
        }
    }
}

/// 单独成批的 end 调用:按锁定候选 schema 校验,再交回终态提交。
///
/// 完成可被推迟(已接纳消息待下一轮判定):complete 返回 true 时本批按
/// 继续处理,end 回执已在推迟批里配对。
async fn run_end(
    session: &Arc<Session>,
    submission: &Submission,
    record: &Value,
    batch: &Batch<'_, '_>,
    call: &Value,
) -> Result<Flow> {
    let Some(End { schema, complete }) = batch.end else {
        reject(session, record, batch, call, "tool-not-allowed", None)?;
        return Ok(Flow::Continue);
    };
    let validated =
        arguments::prepare(call["arguments"].as_str().unwrap_or_default(), schema, None)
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
        (complete)(output, changes, messages).await?
    };
    Ok(if proceeds {
        Flow::Continue
    } else {
        Flow::Settled
    })
}

/// 成功读页的专用落盘:最终完整 JSON 直接作为 tool 回执,内联 `{value:页对象}`,
/// 不走通用投影、不截断、不产新附件、不写 `continuation`,并记录 `producerCallRef`。
fn settle_read_artifact(
    session: &Session,
    record: &Value,
    batch: &Batch<'_, '_>,
    call: &Value,
    producer_call_ref: &str,
    encoded: evidence::EncodedArtifactPage,
) -> Result<()> {
    qualification::check(session, batch.qualification.as_deref())?;
    let page_value = encoded.page.value();
    let mut terminal = terminal_base(session, record, batch, call, None)?;
    terminal["status"] = json!("succeeded");
    terminal["evidence"] = json!({"value": page_value});
    terminal["producerCallRef"] = json!(producer_call_ref);
    let message = receipt::tool_value(call, &encoded.content, false);
    receipt::commit(
        session,
        batch.target,
        terminal,
        message,
        batch.turn,
        batch.qualification.as_deref(),
    )
}

/// 成形证据、派生模型可见投影,并与回执同批配对提交。
///
/// 调用记录上的材料由 [`terminal_base`] 补齐:`unsafe` 的调用已由
/// `open_running` 写下它,未预登记的 `safe` 调用在这里随终态一起落盘。
pub(super) fn settle(
    session: &Session,
    record: &Value,
    batch: &Batch<'_, '_>,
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
    batch: &Batch<'_, '_>,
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
    let call_ref = call["callRef"].as_str().unwrap_or_default().to_owned();
    let projected = match projection::project_qualified(
        session,
        batch.qualification.as_deref(),
        &evidence_record,
        definition.map(|tool| tool.as_ref()),
        &directory,
        projection::ContinuationProducer {
            call_ref: &call_ref,
            session_id: &|| projection::committed_session_id(session),
        },
    ) {
        Ok(projected) => projected,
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
    if let Some(continuation) = projected.continuation {
        terminal["continuation"] = continuation.record();
    }
    let message = receipt::tool_value(call, &projected.content, false);
    receipt::commit(
        session,
        batch.target,
        terminal,
        message,
        batch.turn,
        batch.qualification.as_deref(),
    )
}

#[cfg(test)]
mod tests {
    use super::resolve_artifact_owner;
    use crate::core::tool::evidence::{ContinuationKind, producer_ref};
    use serde_json::json;

    #[test]
    fn resolve_artifact_owner_enforces_p1_integrity_and_bare_earliest_owner() {
        let session_id = "11111111-1111-4111-8111-111111111111";
        let digest = "ab".repeat(32);
        let p1 = producer_ref(session_id, "c1", ContinuationKind::Evidence);
        let p1_proj = producer_ref(session_id, "c2", ContinuationKind::Projection);

        let calls = vec![
            json!({
                "callRef": "c1",
                "name": "produce",
                "status": "succeeded",
                "prepared": {"tag": "first"},
                "evidence": {"artifactRef": digest, "bytes": 9000},
                "continuation": {"p1": p1, "kind": "evidence", "bytes": 9000, "digest": digest},
            }),
            json!({
                "callRef": "c2",
                "name": "produce",
                "status": "succeeded",
                "prepared": {"tag": "second"},
                "evidence": {"artifactRef": digest, "bytes": 9000},
                "continuation": {"p1": p1_proj, "kind": "projection", "bytes": 9001, "digest": "cd".repeat(32)},
            }),
        ];

        // Valid p1 resolves strictly by continuation.p1.
        let owner1 = resolve_artifact_owner(&calls, &p1, "r1").unwrap().unwrap();
        assert_eq!(owner1.call_ref, "c1");
        assert_eq!(
            owner1.continuation.as_ref().unwrap().kind,
            ContinuationKind::Evidence
        );
        let owner2 = resolve_artifact_owner(&calls, &p1_proj, "r1")
            .unwrap()
            .unwrap();
        assert_eq!(owner2.call_ref, "c2");
        assert_eq!(
            owner2.continuation.as_ref().unwrap().kind,
            ContinuationKind::Projection
        );

        // Bare 64-hex still resolves to earliest owner (c1), with continuation=None.
        let bare = resolve_artifact_owner(&calls, &digest, "r1")
            .unwrap()
            .unwrap();
        assert_eq!(bare.call_ref, "c1");
        assert!(bare.continuation.is_none());

        // Malformed p1 or unknown p1 -> Ok(None) (unaddressable artifact-not-found).
        assert!(
            resolve_artifact_owner(&calls, "p1.bad", "r1")
                .unwrap()
                .is_none()
        );
        assert!(
            resolve_artifact_owner(&calls, &format!("p1.{}", "ff".repeat(32)), "r1")
                .unwrap()
                .is_none()
        );

        // Current call is skipped even if it appears in calls.
        assert!(resolve_artifact_owner(&calls, &p1, "c1").unwrap().is_none());

        // Duplicate p1 on same path -> corrupt-session.
        let dup = vec![
            calls[0].clone(),
            json!({
                "callRef": "c3",
                "name": "produce",
                "status": "succeeded",
                "prepared": {"tag": "dup"},
                "evidence": {"artifactRef": digest, "bytes": 9000},
                "continuation": {"p1": p1, "kind": "evidence", "bytes": 9000, "digest": digest},
            }),
        ];
        assert_eq!(
            resolve_artifact_owner(&dup, &p1, "r1").unwrap_err().code,
            "corrupt-session"
        );

        // Evidence kind contradicting evidence.bytes or artifactRef -> corrupt-session.
        let bad_ev = vec![json!({
            "callRef": "c1",
            "name": "produce",
            "status": "succeeded",
            "prepared": {},
            "evidence": {"artifactRef": digest, "bytes": 8999},
            "continuation": {"p1": p1, "kind": "evidence", "bytes": 9000, "digest": digest},
        })];
        assert_eq!(
            resolve_artifact_owner(&bad_ev, &p1, "r1").unwrap_err().code,
            "corrupt-session"
        );

        // Continuation on non-succeeded call -> corrupt-session.
        let bad_status = vec![json!({
            "callRef": "c1",
            "name": "produce",
            "status": "failed",
            "prepared": {},
            "continuation": {"p1": p1_proj, "kind": "projection", "bytes": 9000, "digest": "cd".repeat(32)},
        })];
        assert_eq!(
            resolve_artifact_owner(&bad_status, &p1_proj, "r1")
                .unwrap_err()
                .code,
            "corrupt-session"
        );
    }

    #[tokio::test]
    async fn same_batch_earlier_draft_p1_is_readable_in_the_same_batch() {
        use crate::definitions::{
            InteractiveChannel, Replay, ToolDefinition, define_interactive_channel, define_tool,
        };
        use crate::server::{AgentServer, ServerOptions};
        use crate::session::{Decision, Session, Submission, Target};
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        let report = format!("DRAFT_P1_{}", "q".repeat(9000));
        let report_for_model = report.clone();
        let produce = define_tool(ToolDefinition {
            name: "produce".into(),
            description: "Amplified report.".into(),
            parameters: json!({"type": "object", "properties": {"tag": {"type": "string"}}}),
            parse: None,
            execute: Arc::new(|_| Box::pin(async { Ok(json!({"n": 1})) })),
            to_model: Some(Arc::new(move |_| Ok(report_for_model.clone()))),
            sources: vec!["vault".into()],
            replay: Replay::Safe,
        })
        .unwrap();
        let channel = define_interactive_channel(InteractiveChannel {
            name: "chat".into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "Hi.".into(),
            tools: Some(vec!["produce".into()]),
            ..Default::default()
        })
        .unwrap();
        let server = AgentServer::create(ServerOptions {
            data_dir: dir.path().to_path_buf(),
            channels: vec![channel.into()],
            providers: vec![json!({
                "id": "prov",
                "type": "chat-completions",
                "baseUrl": "https://example.invalid/v1",
                "auth": {"scheme": "bearer", "credentialRef": "key"},
                "models": [{"id": "text", "contextTokens": 32768, "maxOutputTokens": 512}],
            })],
            authorize: Arc::new(|_| Decision::Allow),
            resolve_credential: Arc::new(|_, _| Ok("secret".into())),
            protocol: None,
            mcp_sources: Vec::new(),
            registered_tools: vec![produce.clone()],
        })
        .unwrap();
        let session_id = uuid::Uuid::new_v4().to_string();
        let session: Arc<Session> = server
            .create_session(
                "chat",
                &session_id,
                json!({"namespace": "t", "id": "u"}),
                None,
            )
            .await
            .unwrap();
        let known_call_ref = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
        let expected_p1 = producer_ref(&session_id, known_call_ref, ContinuationKind::Projection);
        let calls = vec![
            json!({
                "callRef": known_call_ref,
                "id": "c-prod",
                "name": "produce",
                "arguments": r#"{"tag":"draft"}"#,
            }),
            json!({
                "callRef": "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
                "id": "c-read",
                "name": "read_artifact",
                "arguments": json!({"artifactRef": expected_p1, "offset": 0, "limit": 64}).to_string(),
            }),
        ];
        let tools = vec![Arc::new(produce)];
        let batch = super::Batch {
            target: Target::Main,
            turn: "t1",
            tools: &tools,
            end: None,
            qualification: None,
            answer: None,
        };
        let submission = Submission::new("r1".into());
        let record = json!({"requestId": "r1"});
        let flow = super::run_batch(&session, &submission, &record, &batch, &calls, None)
            .await
            .unwrap();
        assert!(matches!(flow, super::Flow::Continue));
        let prod_record = session.call(known_call_ref).unwrap();
        assert_eq!(prod_record["status"], "succeeded");
        assert_eq!(prod_record["continuation"]["p1"], expected_p1);
        let read_record = session
            .call("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb")
            .unwrap();
        assert_eq!(read_record["status"], "succeeded");
        assert_eq!(read_record["producerCallRef"], known_call_ref);
        assert_eq!(read_record["evidence"]["value"]["artifactRef"], expected_p1);
        assert_eq!(read_record["evidence"]["value"]["text"], &report[..64]);
        assert!(read_record.get("continuation").is_none());
        server.close().await;
    }
}
