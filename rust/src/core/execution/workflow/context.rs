//! WorkflowContext:宿主 `advance` 驱动的公开句柄。
//!
//! 一个句柄只属于它那一次 `advance` 调用:上下文关闭或输入已收尾后,任何
//! 方法都以 `invalid-workflow-call` 拒绝。稳定 key 在整个 workflow 内寻址
//! 直接请求与调查:已完成的条目按 key 找回而不是重新创建,未终态的调查被
//! 复用。阶段进度与最终结果只经 [`WorkflowContext::save`] 与
//! [`WorkflowContext::finish`] 提交。

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use serde_json::{Value, json};

use super::investigation::{self, Driven, Investigation};
use crate::core::context::build_generation_messages;
use crate::core::execution::{
    Carrier, Dispatch, attribution, dispatch_qualified as dispatch, prepare_qualified as prepare,
    stop_text,
};
use crate::core::model::selection::{self, apply};
use crate::core::model::{
    Purpose, build_request, failed_attempt, pending_attempt, started_at, stopped_unknown_attempt,
    succeeded_attempt,
};
use crate::errors::{Error, Result};
use crate::records::checkpoint;
use crate::session::{ResolvedConfiguration, Session, SessionState, Submission, deadline_of};
use crate::util::{clone, expired, now};

use super::invocation::{Gate, Invocation};
use crate::core::execution::qualification::{self, Qualification};

/// 一次 `advance` 调用面对的受限上下文。
#[derive(Clone)]
pub struct WorkflowContext {
    session: Arc<Session>,
    submission: Arc<Submission>,
    record: Value,
    pub(super) invocation: Arc<Invocation>,
    changed: Arc<AtomicBool>,
    stopped: Arc<AtomicBool>,
}

impl WorkflowContext {
    pub(crate) fn new(
        session: &Arc<Session>,
        submission: &Arc<Submission>,
        record: &Value,
    ) -> Self {
        Self {
            session: Arc::clone(session),
            submission: Arc::clone(submission),
            record: clone(record),
            invocation: Invocation::new(session, record),
            changed: Arc::new(AtomicBool::new(false)),
            stopped: Arc::new(AtomicBool::new(false)),
        }
    }

    /// 一次调用结束:之后这个句柄不再可用。
    pub(crate) fn close(&self) -> bool {
        self.invocation.close()
    }

    /// 本次调用是否提交了进度。
    pub(crate) fn changed(&self) -> bool {
        self.changed.load(Ordering::SeqCst)
    }

    /// 停止信号(取消或关闭)是否已在本次调用中生效:生效后不做收尾写入。
    pub(crate) fn stopped(&self) -> bool {
        self.stopped.load(Ordering::SeqCst)
    }

    /// 一次直接的无工具采样;正文按稳定 key 缓存进检查点。
    ///
    /// 同一 key 的已完成请求直接返回原正文,不再采样。不同 key 可由原生
    /// future 组合重叠等待;本次 advance 内同 key 只允许一个在途请求,重复
    /// 调用在配置解析与缓存查找之前拒绝。在途请求集合独立于调查,不阻塞
    /// `save`/`finish`。
    pub async fn request(
        &self,
        key: &str,
        configuration: &str,
        material: Option<&str>,
    ) -> Result<String> {
        self.check()?;
        stable_key(key)?;
        let _active = self.invocation.register_request(key)?;
        let resolved = self.session.workflow_configuration(configuration)?;
        if let Some(text) = self.session.cached_request(key) {
            return Ok(text);
        }
        self.sample(key, &resolved, material.unwrap_or_default())
            .await
    }

    /// 创建或复用稳定 key 命名的隔离调查,返回它的完成候选。
    ///
    /// 不同 key 可由原生 future 组合重叠等待；本次 advance 内同 key 只允许
    /// 一个在途驱动，重复请求在缓存与宿主回调之前拒绝。
    pub async fn investigate(
        &self,
        key: &str,
        configuration: &str,
        material: Option<&str>,
    ) -> Result<Value> {
        stable_key(key)?;
        let _active = self.invocation.register(key)?;
        let resolved = self.session.workflow_configuration(configuration)?;
        if let Some(candidate) = self.session.completed_investigation(key) {
            self.session.authorize_investigation(key)?;
            self.check()?;
            return Ok(candidate);
        }
        let carrier = self.carrier(key, resolved, material.unwrap_or_default())?;
        let outcome = tokio::select! {
            biased;
            () = self.invocation.cancelled() => return Err(invalid()),
            outcome = investigation::drive(&self.session, &self.submission, &self.record, &carrier, Arc::clone(&self.invocation)) => outcome,
        };
        match outcome {
            Ok(Driven::Candidate(candidate)) => Ok(candidate),
            Ok(Driven::Stopped) => {
                self.stopped.store(
                    self.session.closing() || self.session.input_settled(&self.request_id()),
                    Ordering::SeqCst,
                );
                Err(invalid())
            }
            Err(error) => Err(error),
        }
    }

    /// 把一次阶段结果保存为下一个检查点 revision。
    ///
    /// 追加为 `saved` 的下一个编号条目(`"1"`、`"2"`…),不更新 `state`;
    /// `state` 只由 initial 写入。提交前复查停止、期限与执行授权:宿主
    /// 停止、期限已过或撤权之后,本地成功不能再推进流程。
    pub fn save(&self, value: Value) -> Result<()> {
        self.admissible()?;
        if self
            .session
            .flow()
            .is_some_and(|flow| flow.progress.is_some())
        {
            let at = now();
            let (version, prospective) = {
                let _gate = self.phase_gate()?;
                self.session
                    .prepare_checkpoint(value, |state| self.qualify_phase(state, &at))?
            };
            // progress 可重入 save/investigate/停止;两把锁均不跨越宿主回调。
            let projected = self.session.evaluate_progress(prospective)?;
            let at = now();
            let _gate = self.phase_gate()?;
            self.session
                .commit_projected_checkpoint(version, projected, |state| {
                    self.qualify_phase(state, &at)
                })?;
            self.changed.store(true, Ordering::SeqCst);
            return Ok(());
        }
        // 未声明 progress 保持原单门 latest 合并路径与回调次数。
        let at = now();
        let gate = self.phase_gate()?;
        self.session.commit_checkpoint(
            |workflow| checkpoint::with_saved(workflow, value),
            |state| self.qualify_phase(state, &at),
        )?;
        self.changed.store(true, Ordering::SeqCst);
        drop(gate);
        Ok(())
    }

    /// 用流程状态校验最终输出,然后完成本 workflow 输入。
    ///
    /// 提交前复查与 [`WorkflowContext::save`] 相同:撤权之后的最终提交同样
    /// 不发生。授权不明的 code 经驱动器映射为 blocked 而不是失败。
    pub fn finish(&self, output: Value) -> Result<()> {
        self.admissible()?;
        let final_output = match self
            .session
            .flow()
            .and_then(|channel| channel.read_output.clone())
        {
            Some(read_output) => {
                let workflow = self
                    .session
                    .checkpoint()
                    .ok_or_else(|| Error::new("corrupt-session", 503))?;
                read_output(&output, &clone(&workflow["state"]))?
            }
            None => output,
        };
        let at = now();
        let gate = self.phase_gate()?;
        self.session.complete_input_qualified(
            &self.submission,
            &self.request_id(),
            final_output,
            &at,
            |state| self.qualify_phase(state, &at),
            || {
                self.changed.store(true, Ordering::SeqCst);
                drop(gate);
            },
        )
    }

    /// 初门先拒绝在途调查，不为无效提交触发宿主授权。
    fn admissible(&self) -> Result<()> {
        drop(self.phase_gate()?);
        self.check()?;
        if expired(deadline_of(&self.record).as_deref()) {
            return Err(Error::deadline());
        }
        self.session.check("execute")
    }

    /// 与 investigate 登记竞争同一 gate；持锁后只进入无宿主回调的提交片段。
    fn phase_gate(&self) -> Result<std::sync::MutexGuard<'_, Gate>> {
        let gate = self
            .invocation
            .gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if gate.closed || !gate.active_keys.is_empty() {
            return Err(invalid());
        }
        Ok(gate)
    }

    /// gate→SessionState 内的最终纯资格检查；时间由最后一次锁外 Clock 读取提供。
    fn qualify_phase(&self, state: &SessionState, at: &str) -> Result<()> {
        if self.stopped() {
            return Err(invalid());
        }
        self.invocation.check_state(state, at)
    }

    /// 按 callRef 投影一条已提交的调查工具调用。
    ///
    /// 读取先绑定本 submission 工作树或明确继承的固定前缀(`owned_call`)，再向
    /// 宿主发起带原产出工具、prepared 参数与声明来源的 read 授权。
    pub fn tool_facts(&self, call_ref: &str) -> Result<Value> {
        self.check()?;
        let call = self.owned_call(call_ref)?;
        self.authorize_read(&call)?;
        let mut facts = serde_json::json!({
            "callRef": call["callRef"],
            "name": call["name"],
            "status": call["status"],
            "prepared": clone(&call["prepared"]),
        });
        if call.get("error").is_some_and(|error| !error.is_null()) {
            facts["error"] = clone(&call["error"]);
        }
        Ok(facts)
    }

    /// 按 callRef 读回一条已提交调用的完整证据值(内联或 artifact)。
    ///
    /// 归属核对与证据形状先于授权:不属于本树或缺少证据的 callRef 都是
    /// `invalid-workflow-call`,宿主不会被问到一个它无从裁决的读取。
    pub fn read_tool_value(&self, call_ref: &str) -> Result<Value> {
        self.check()?;
        let call = self.owned_call(call_ref)?;
        let evidence = call.get("evidence").ok_or_else(invalid)?;
        self.authorize_read(&call)?;
        crate::core::tool::evidence_value(evidence, &self.session.artifacts_dir())
    }

    /// 当前输入工作树或 continuation 固定祖先前缀内的一条已提交调用。
    ///
    /// session 端口核对原 call 与 turn 的输入身份，继承事实另取固定 head 的
    /// 历史版本。归属先于授权，兄弟分支的引用统一 invalid-workflow-call。
    /// 原 submission、turn 与 callRef 保持原身份，不转移到续行输入名下。
    fn owned_call(&self, call_ref: &str) -> Result<Value> {
        self.session.workflow_call(&self.record, call_ref)
    }

    /// 一次事实读取的授权描述:产出工具本身与它声明的材料来源。
    ///
    /// 复用派发授权那一个入口([`crate::core::tool::dispatch::authorize`]),
    /// 因此宿主看到的是与逐次派发同形的 `tool`+`sources`:主体是该调用自己的
    /// `name` 与已持久化的 prepared 快照,来源按本 session 的**全部可派发工具面**
    /// 解析(调查与 child 用的配置工具可能不在主 channel 的声明里)。拒绝是
    /// `forbidden` 403,当前无法确认是 `authorization-unavailable` 503。
    fn authorize_read(&self, call: &Value) -> Result<()> {
        let name = call["name"].as_str().unwrap_or_default();
        let prepared = &call["prepared"];
        let prepared = if prepared.as_object().is_some_and(|fields| {
            fields.len() == 2 && fields.contains_key("preparedRef") && fields.contains_key("bytes")
        }) {
            let reference = prepared["preparedRef"].as_str().ok_or_else(invalid)?;
            let bytes =
                crate::core::tool::evidence::read(&self.session.artifacts_dir(), reference)?;
            serde_json::from_slice(&bytes).map_err(|_| Error::new("corrupt-session", 503))?
        } else {
            clone(prepared)
        };
        let tool = serde_json::json!({"name": call["name"], "arguments": prepared});
        let sources = if matches!(name, "search_tools" | "search_skills" | "load_skill")
            && call.get("sources").is_some()
        {
            crate::records::read_sources::call_sources(call)?.unwrap_or_default()
        } else {
            let mut declared = self.session.declared_sources(name);
            if let Some(frozen) = crate::records::read_sources::call_sources(call)? {
                for source in frozen {
                    if source.starts_with("skill:") && !declared.contains(&source) {
                        declared.push(source);
                    }
                }
            }
            declared
        };
        crate::core::tool::dispatch::authorize(&self.session, "read", tool, &sources)
    }

    /// 拒绝句柄关闭后或输入已收尾后的使用。
    fn check(&self) -> Result<()> {
        qualification::check(&self.session, Some(self.invocation.as_ref()))
    }

    fn request_id(&self) -> String {
        self.record["requestId"]
            .as_str()
            .unwrap_or_default()
            .to_owned()
    }

    /// 复用活动调查,否则按配置创建一条新的。
    fn carrier(
        &self,
        key: &str,
        resolved: ResolvedConfiguration,
        material: &str,
    ) -> Result<Investigation> {
        match investigation::restore(&self.session, key, resolved.clone())? {
            Some(carrier) => Ok(carrier),
            None => investigation::create(
                &self.session,
                &self.record,
                key,
                resolved,
                material,
                self.invocation.as_ref(),
            ),
        }
    }

    /// 一次直接请求的采样与缓存提交。
    ///
    /// attempt 沿 generation 链登记:派发前先记 `pending`,终态在同一个日志
    /// id 下补全;成功 attempt 与稳定 key 缓存同批提交,崩溃不能留下"日志已
    /// 回答、下一阶段又重采样"的状态。
    async fn sample(
        &self,
        key: &str,
        resolved: &ResolvedConfiguration,
        material: &str,
    ) -> Result<String> {
        let messages = build_generation_messages(&resolved.configuration.instructions, material);
        let base = resolved.sampling();
        // 本输入自己的选择按该命名配置的选择器取:模型、输出额度与 `skill:` 来源。
        let selected = apply(
            &self.session,
            &self.record,
            Some(&resolved.configuration.name),
            base,
            &messages,
        )?;
        let sampling = selected.sampling();
        let sources = selection::skill_sources(&self.record)?.unwrap_or_default();
        let deadline = deadline_of(&self.record);
        // 直接请求不属于任何 conversation:归属只记业务输入。
        let attribution = attribution(
            &self.session,
            Carrier::Direct,
            &self.request_id(),
            Purpose::Answer,
        );
        // 停止与期限先判:只有仍可执行的这次续行才读已保存的判定。
        self.check()?;
        // 崩溃可能正落在这条直接请求的失败已落盘、检查点没有该 key 的缓存之间:
        // 稳定 key 的缓存条目只在采样完成之后才出现,失败则什么都不留,冻结请求与
        // 结束它的 attempt 就是盘上仅有的身份。重入 `advance` 会重建同一份请求,
        // 命中判定就重放它——不冻结新请求、不登记 attempt、不再派发。
        let mut identity = build_request(sampling, selected.messages(), &[], attribution.clone()).1;
        if !sources.is_empty() {
            identity["sources"] = json!(sources);
        }
        if let Some(verdict) = judged_sample(&self.session, &identity)? {
            return Err(replayed(verdict));
        }
        let Some((reference, request, secret)) = prepare(
            &self.session,
            sampling,
            selected.messages(),
            None,
            &[],
            &[],
            &sources,
            attribution,
            deadline.as_deref(),
            Some(self.invocation.as_ref()),
            None,
        )?
        else {
            self.stopped.store(
                self.session.closing() || self.session.input_settled(&self.request_id()),
                Ordering::SeqCst,
            );
            return Err(invalid());
        };
        // 凭证解析是最后一个宿主回调;登记前按当前 read 复核直接请求自己的
        // 整份来源。被拒或不可确认不登记任何 attempt,provider 零调用。
        if let Err(error) =
            crate::core::model::skill_text::authorize_request_read(&self.session, &request)
        {
            return Err(crate::core::execution::expiry_first(
                deadline.as_deref(),
                error,
            ));
        }
        let pending = pending_attempt();
        if !qualification::record_attempt(
            &self.session,
            Some(self.invocation.as_ref()),
            &self.request_id(),
            &reference,
            &pending,
        )? {
            self.stopped.store(
                self.session.closing() || self.session.input_settled(&self.request_id()),
                Ordering::SeqCst,
            );
            return Err(invalid());
        }
        let started = started_at(&pending);
        match dispatch(
            &self.session,
            sampling,
            &self.submission,
            &reference,
            1,
            &request,
            &secret,
            deadline.as_deref(),
            Some(self.invocation.as_ref()),
        )
        .await
        {
            Ok(Dispatch::Cancelled) => {
                // 登记不是发送许可:停止/关闭赢在 stream 之前时,先把这条
                // attempt 按原身份收成 stop-unknown,再传播。
                self.settle(&reference, &stopped_unknown_attempt(&pending))?;
                self.stopped.store(
                    self.session.closing() || self.session.input_settled(&self.request_id()),
                    Ordering::SeqCst,
                );
                Err(invalid())
            }
            Ok(Dispatch::Result(result)) => {
                let attempt = succeeded_attempt(&result, started.as_deref());
                let text = match stop_text(&result) {
                    Ok(text) => text,
                    Err(error) => {
                        qualification::record_attempt(
                            &self.session,
                            Some(self.invocation.as_ref()),
                            &self.request_id(),
                            &reference,
                            &attempt,
                        )?;
                        return Err(error);
                    }
                };
                self.session.commit_sample(
                    &self.request_id(),
                    &reference,
                    attempt,
                    key,
                    &text,
                    self.invocation.as_ref(),
                )?;
                Ok(text)
            }
            Err(error) => {
                // 期限、拒权或协议失败都已落在登记之后:先用 session 自己的
                // 收尾守卫写 terminated,不能让 invocation 的资格复核(期限
                // 已过、句柄已关)挡住这次结算而留下 pending。
                self.settle(
                    &reference,
                    &failed_attempt(&error.code, started.as_deref(), error.details.as_ref()),
                )?;
                Err(error)
            }
        }
    }

    /// 登记之后的本地终态:按原 attempt 身份先落盘再传播。
    ///
    /// 只写已登记的 attempt;停止或已收尾由 session 自己的闸门拒绝,那说明
    /// 另一个决定已经胜出,不再补写。
    fn settle(&self, reference: &str, terminal: &Value) -> Result<()> {
        self.session
            .record_attempt(&self.request_id(), reference, terminal)?;
        Ok(())
    }
}

/// 已提交日志里同一份直接请求已经判定的失败。
///
/// 身份是请求自身除 `frozenAt`、`modelBindingHash` 与
/// `contextBudget.estimatedInputTokens` 外的全部字段（见 [`semantics`]）。
/// 后两者会随投影估值或当前目录绑定变化，不把一次已判定失败变成新请求。
/// 命中即按记录里的 `code` 与它允许保留的诊断失败——重发是宿主的新输入，不是这次重驱。
fn judged_sample(
    session: &Session,
    request: &Value,
) -> Result<Option<crate::core::surface::Verdict>> {
    let identity = semantics(request);
    let state = session.lock();
    let records = state.journal.records();
    let order = state.journal.order();
    let attempts = crate::records::attempt::select_attempts(records, order)?;
    for (id, frozen) in records {
        let Some(reference) = id.strip_prefix("request:") else {
            continue;
        };
        let mut matched: Vec<_> = attempts
            .iter()
            .filter(|attempt| attempt.request_reference == reference)
            .collect();
        if matched.is_empty() || semantics(frozen) != identity {
            continue;
        }
        matched.sort_by_key(|attempt| attempt.number);
        // 同一条请求重试过多次:第一个已判定的 attempt 就是这一轮的失败。
        if let Some(verdict) = matched
            .into_iter()
            .find_map(|attempt| crate::core::surface::verdict_of(attempt.value))
        {
            return Ok(Some(verdict));
        }
    }
    Ok(None)
}

/// 一次重驱能重建的请求身份。
///
/// `frozenAt` 是上一进程的时钟读数。`modelBindingHash` 随目录绑定重算，
/// `estimatedInputTokens` 在技能正文投影之后才写入；二者都不参与匹配。
/// 其余字段仍冻结自已接纳的输入与它的配置。
fn semantics(request: &Value) -> Value {
    let mut value = request.clone();
    if let Some(object) = value.as_object_mut() {
        object.remove("frozenAt");
        object.remove("modelBindingHash");
        if let Some(budget) = object
            .get_mut("contextBudget")
            .and_then(Value::as_object_mut)
        {
            budget.remove("estimatedInputTokens");
        }
    }
    value
}

/// 把重放的判定变成这次采样的失败,形状与一轮真实的失败相同。
fn replayed(verdict: crate::core::surface::Verdict) -> Error {
    let error = Error::model(
        &verdict.code,
        crate::core::surface::model_retryable(&verdict.code).unwrap_or(false),
    );
    match verdict.details {
        Some(details) => error.with_details(details),
        None => error,
    }
}

impl std::fmt::Debug for WorkflowContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let closed = self
            .invocation
            .gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .closed;
        f.debug_struct("WorkflowContext")
            .field("requestId", &self.record["requestId"])
            .field("closed", &closed)
            .field("changed", &self.changed.load(Ordering::SeqCst))
            .finish_non_exhaustive()
    }
}

/// 稳定 key 形状检查;它直接构成日志记录 id 的后半段。
fn stable_key(key: &str) -> Result<()> {
    if checkpoint::valid_key(key) {
        Ok(())
    } else {
        Err(invalid())
    }
}

pub(crate) fn invalid() -> Error {
    Error::new("invalid-workflow-call", 400)
}
