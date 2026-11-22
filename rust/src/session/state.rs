//! session 的可变状态:input 记录、对话投影、检查点、loop 调度与停止决定。
//!
//! 持久字段都是已提交日志的镜像:写入先经 journal 提交、再由 [`SessionState::apply`]
//! 镜像。`attempt_observations` 仅保留本进程待终结调用的观测和 dispatch 状态，
//! 在原终态批落盘后移除，不是持久计量账本。读取方(执行策略、视图)只消费已提交事实。接纳顺序(`order`)是 interactive
//! 的 FIFO 依据,冷重放按记录里的 `admittedSeq` 重建。
//!
//! 对话投影按物理身份分派:一条主 conversation 加若干条隔离调查与委派 child 对话,
//! 消息变更按 `message:<conversationId>:<index>` 归入所属对话。调查与 child 都以
//! **自己的日志记录 id** 寻址——记录的 id 已带上轮 scope 或父 turn,所以状态层不另造
//! 一层身份。loop 的调度记录同样镜像在这里,并且是那一个定时器的唯一来源(派生规则
//! 归 [loop](r#loop.rs))。

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Weak};

use serde_json::{Value, json};

use crate::core::conversation::RECORD_KEY;
use crate::records::checkpoint;
use crate::records::r#loop as schedule;
use crate::session::SessionKind;
use crate::session::submission::Submission;
use crate::storage::Journal;
use crate::util::Timer;

// 以下常量都是日志变更 id 的前缀与已提交记录的状态词汇(重放按词表校验)。
/// 完整 id:`message:<conversationId>:<index>`、`conversation:child:<父turn>:<稳定key>`、
/// `inbox:<messageId>`。
pub(crate) const INPUT_PREFIX: &str = "input:";
pub(crate) const TURN_PREFIX: &str = "turn:";
pub(crate) const CALL_PREFIX: &str = "call:";
pub(crate) const MESSAGE_PREFIX: &str = "message:";
pub(crate) const CHILD_PREFIX: &str = "conversation:child:";
pub(crate) const INBOX_PREFIX: &str = "inbox:";
pub(crate) const COMPACTION_OP_PREFIX: &str = "compaction-op:";
/// 已结束:不再属于可继续的排队或活动项。重复取消只返回原结果的是 `TERMINAL`。
pub(crate) const FINISHED: [&str; 4] = ["completed", "failed", "cancelled", "discarded"];
pub(crate) const TERMINAL: [&str; 3] = ["completed", "failed", "cancelled"];
/// turn 的开放状态:running 为进行中,blocked 是仍占住本轮槽位的检查点。
/// turn 拥有终态(completed/failed/cancelled),input 只留投递态。
pub(crate) const OPEN_TURNS: [&str; 2] = ["running", "blocked"];
pub(crate) const CALL_STATUSES: [&str; 4] = ["running", "succeeded", "failed", "not-executed"];
/// 已收尾(含 blocked 检查点):该输入不再接受执行写入。
///
/// 这是 input 自己的词汇:turnless 输入(generation/workflow/loop)以它收尾;
/// interactive 的输入被纳入后由它的 turn 持有终态,见 [`SessionState::settled_view`]。
const SETTLED: [&str; 5] = ["completed", "failed", "cancelled", "discarded", "blocked"];

/// 一个工具批次提交进哪条对话:两者都按自己的对话记录 id 寻址。
#[derive(Clone, Copy)]
pub(crate) enum Target<'a> {
    /// 主 conversation(interactive)。
    Main,
    /// 一条隔离调查:它自己的对话记录 id(含所属轮的 scope)。
    Investigation(&'a str),
    /// 一条委派 child:它自己的对话记录 id(含父 turn)。
    Child(&'a str),
}

impl Target<'_> {
    pub(crate) fn record_id(self) -> String {
        match self {
            Target::Main => RECORD_KEY.to_owned(),
            Target::Investigation(id) | Target::Child(id) => id.to_owned(),
        }
    }
}

/// 一条隔离调查的对话投影:记录加物理消息历史。
pub(crate) struct InvestigationState {
    pub(crate) conversation: Value,
    pub(crate) messages: Vec<Value>,
}

/// 一条委派 child 的对话投影:记录、物理消息与驱动任务。
///
/// child 没有独立业务输入,驱动任务与等待点借 `submission` 接收停止/取消信号。
pub(crate) struct ChildState {
    pub(crate) conversation: Value,
    pub(crate) messages: Vec<Value>,
    pub(crate) submission: Arc<Submission>,
    pub(crate) task: Option<tokio::task::JoinHandle<()>>,
}

/// session 在锁内可见的全部可变状态。
pub(crate) struct SessionState {
    pub(crate) journal: Journal,
    /// 本 session 的 channel kind。
    pub(crate) kind: SessionKind,
    /// 按接纳顺序保存的 requestId:interactive 是 FIFO 队列,loop 每轮一条。
    pub(crate) order: Vec<String>,
    pub(crate) inputs: HashMap<String, Value>,
    pub(crate) turns: HashMap<String, Value>,
    /// 工具调用记录:callRef → 当前记录。
    pub(crate) calls: HashMap<String, Value>,
    /// Process-local actual tool dispatches; never replayed or used as execution permission.
    pub(crate) active_tool_calls: BTreeSet<String>,
    pub(crate) conversation: Option<Value>,
    pub(crate) messages: Vec<Value>,
    /// 隔离调查的对话投影:对话记录 id → 记录与消息。
    pub(crate) investigations: HashMap<String, InvestigationState>,
    /// 委派 child 的对话投影:完整记录 id → 记录、消息与驱动任务。
    pub(crate) children: HashMap<String, ChildState>,
    /// 内部消息收件箱:messageId(callRef)→ 记录。
    pub(crate) inbox: HashMap<String, Value>,
    /// workflow/loop 检查点的最后一个 revision。
    pub(crate) checkpoint: Option<Value>,
    /// loop 调度的最后一个 revision(镜像 `loop` 记录)。
    pub(crate) schedule: Option<Value>,
    /// 由调度派生的那一个进程内定时器;调度是它的唯一来源。
    pub(crate) timer: Option<Timer>,
    /// session 的绑定指纹:最近一次被接受的实现绑定哈希。创建即绑定为当时
    /// 的部署标识;restore 换成持久 `binding` 记录的最新 revision(写入
    /// binding 之前的旧日志保持 None,不虚构绑定);rebind 追加后镜像新值。
    pub(crate) bound_hash: Option<String>,
    /// session 自己的弱引用,由 `Session::attach` 在 `Arc` 建立后填上;唤醒回调据此
    /// 回到 session 而不形成所有权环(派生规则见 [loop](r#loop.rs))。
    pub(crate) session: Weak<super::handle::Session>,
    /// 正在执行的主 turn;忙时新输入排队。
    pub(crate) active: Option<String>,
    /// 已保存的停止决定;只作用于它点名的输入。
    pub(crate) stop: Option<Value>,
    pub(crate) submissions: HashMap<String, Arc<Submission>>,
    pub(crate) recovering: Option<Arc<Submission>>,
    /// 在途空闲手动压缩的协作取消与停稳等待句柄。
    pub(crate) manual_driver: Option<Arc<Submission>>,
    /// Only process-local dispatch observations, keyed by the exact frozen request and attempt.
    pub(crate) attempt_observations:
        HashMap<(String, u64), crate::core::model::observation::Observations>,
    /// 本 session 的活动观察注册表:弱引用队列,不形成所有权环。
    pub(crate) observers: Vec<Weak<super::watch::Observer>>,
}

impl SessionState {
    pub(crate) fn new(journal: Journal, kind: SessionKind) -> Self {
        Self {
            journal,
            kind,
            order: Vec::new(),
            inputs: HashMap::new(),
            turns: HashMap::new(),
            calls: HashMap::new(),
            active_tool_calls: BTreeSet::new(),
            conversation: None,
            messages: Vec::new(),
            investigations: HashMap::new(),
            children: HashMap::new(),
            inbox: HashMap::new(),
            checkpoint: None,
            schedule: None,
            timer: None,
            bound_hash: None,
            session: Weak::new(),
            active: None,
            stop: None,
            submissions: HashMap::new(),
            recovering: None,
            manual_driver: None,
            attempt_observations: HashMap::new(),
            observers: Vec::new(),
        }
    }

    /// 关闭开始:让已有观察失效并唤醒等待方(不追加记录);保留窗口中的
    /// 草稿随关闭一并丢弃,失效的候选不再可读。
    pub(crate) fn end_observers(&mut self) {
        super::watch::close(self);
        self.drop_previews(None, None, &mut []);
    }

    /// Register an observation handle only for an existing pending attempt. The model
    /// marks it active on its first poll; a cancelled, unpolled send stays inactive.
    /// 句柄同时绑定预览身份与本 session 的本地唤醒:唤醒由模型流线程在释放
    /// observation 锁之后触发,拿不到 state 锁就静默丢弃该次唤醒,模型流永不阻塞。
    pub(crate) fn observe_attempt(
        &mut self,
        reference: &str,
        number: u64,
    ) -> crate::errors::Result<crate::core::model::observation::Observations> {
        let pending =
            crate::records::attempt::select_attempts(self.journal.records(), self.journal.order())?
                .into_iter()
                .any(|attempt| {
                    attempt.request_reference == reference
                        && attempt.number == number
                        && attempt.value["status"] == "pending"
                });
        if !pending {
            return Err(crate::errors::Error::new("invalid-workflow-call", 400));
        }
        let session = self.session.clone();
        let bound = reference.to_owned();
        Ok(self
            .attempt_observations
            .entry((reference.to_owned(), number))
            .or_insert_with(|| {
                let mut observation = crate::core::model::observation::Observation::default();
                observation.bind_preview(
                    reference,
                    number,
                    Some(std::sync::Arc::new(move || {
                        // 非阻塞唤醒:state 锁被占用时丢弃该次唤醒;序列号暴露
                        // 丢失的 chunk,已提交 partials 仍携带内容。
                        if let Some(session) = session.upgrade() {
                            if let Some(mut state) = session.try_lock() {
                                super::watch::notify_preview(&mut state, &bound, number);
                            }
                        }
                    })),
                );
                std::sync::Arc::new(std::sync::Mutex::new(observation))
            })
            .clone())
    }

    /// The original attempt writer, shared by qualified and ordinary callers.
    pub(crate) fn record_attempt(
        &mut self,
        request_id: &str,
        reference: &str,
        attempt: &Value,
    ) -> crate::errors::Result<bool> {
        let number = attempt["number"]
            .as_u64()
            .ok_or_else(|| crate::errors::Error::new("corrupt-session", 503))?;
        let invalidated = self
            .journal
            .records()
            .contains_key(&format!("interrupt:{reference}:{number}"));
        if invalidated && attempt["status"] != "cancelled" {
            return Ok(false);
        }
        if !(invalidated && attempt["status"] == "cancelled") && self.settled_for(request_id) {
            return Ok(false);
        }
        let existing =
            crate::records::attempt::select_attempts(self.journal.records(), self.journal.order())?
                .into_iter()
                .find(|selected| {
                    selected.request_reference == reference && selected.number == number
                });
        if existing
            .as_ref()
            .is_some_and(|selected| selected.value["status"] != "pending")
        {
            return Ok(false);
        }
        let id = existing
            .map(|selected| selected.id.to_owned())
            .unwrap_or_else(|| format!("attempt:{reference}:{number}"));
        self.append_attempt_result(request_id, reference, &id, attempt, Vec::new())?;
        Ok(true)
    }

    /// 同轮原位打断生效批的原子提交:在 state→observation 锁序下把已观测计量写入
    /// pending attempt,落盘成功才经 settle_previews 失效预览;失败不改观测也不改投影。
    pub(crate) fn commit_interrupt_batch(
        &mut self,
        reference: &str,
        number: u64,
        changes: &mut [Value],
    ) -> crate::errors::Result<crate::core::model::observation::Observations> {
        let identity = (reference.to_owned(), number);
        let handle = self
            .attempt_observations
            .get(&identity)
            .cloned()
            .ok_or_else(|| crate::errors::Error::new("no-interruptible-answer", 409))?;
        let attempt_index = changes
            .iter()
            .position(|change| {
                change["id"]
                    .as_str()
                    .is_some_and(|id| id.starts_with("attempt:"))
            })
            .ok_or_else(|| crate::errors::Error::new("corrupt-session", 503))?;
        let mut guard = crate::core::model::observation::lock(&handle);
        guard.merge_into(&mut changes[attempt_index]["value"]);
        let mut held = [(reference.to_owned(), number, &mut *guard)];
        self.commit_held(changes, &mut held, true)?;
        drop(guard);
        self.apply(changes);
        Ok(handle)
    }

    /// Adopt only this successful candidate on its exact frozen request, in the
    /// original attempt batch (including the direct request's stable cache).
    pub(crate) fn append_attempt_result(
        &mut self,
        request_id: &str,
        reference: &str,
        attempt_id: &str,
        attempt: &Value,
        mut accompanying: Vec<Value>,
    ) -> crate::errors::Result<Vec<Value>> {
        let mut terminal = attempt.clone();
        let mut changes = Vec::new();
        if terminal["status"] == "succeeded" {
            let id = format!("request:{reference}");
            let mut request = self
                .journal
                .records()
                .get(&id)
                .filter(|request| {
                    request["owner"]["submissionId"].as_str() == Some(request_id)
                        && request
                            .get("requestRef")
                            .is_none_or(|value| value.as_str() == Some(reference))
                })
                .cloned()
                .ok_or_else(|| crate::errors::Error::new("corrupt-session", 503))?;
            request["result"] = json!({
                "text": terminal["text"],
                "blocks": terminal["blocks"],
                "stop": terminal["stop"],
            });
            terminal["responseRef"] = json!(reference);
            changes.push(change(id, request));
        }
        changes.push(change(attempt_id.to_owned(), terminal));
        changes.append(&mut accompanying);
        if let Err(error) = self.append_observed_attempts(&changes) {
            if attempt["status"] == "succeeded" && error.code == "storage-failed" {
                // append_observed_attempts has released its guards. Reconsume the
                // original observations once, without another clock or host call.
                let mut failed = attempt.clone();
                let object = failed.as_object_mut().expect("attempt object");
                for field in ["text", "blocks", "stop", "responseRef"] {
                    object.remove(field);
                }
                failed["status"] = json!("failed");
                failed["error"] = json!({"code": "storage-failed"});
                let _ = self.append_observed_attempts(&[change(attempt_id.to_owned(), failed)]);
            }
            return Err(error);
        }
        Ok(changes)
    }

    /// Freeze observations and append the original terminal batch with state→observation
    /// lock order. On rejection neither observations nor pending Journal facts are lost.
    /// The guards span append, so a late event cannot change a committed terminal.
    /// settle 用这把已持 guard 完成(writer 持有的句柄不重复加锁),publish 改用
    /// writer 提供的普通预览副本;之后 seal——未保留的句柄移出注册表,保留窗口
    /// 中的句柄留在注册表里,直到失效批丢弃它。
    pub(crate) fn append_observed_attempts(
        &mut self,
        changes: &[Value],
    ) -> crate::errors::Result<u64> {
        self.append_observed_attempts_inner(changes, true)
    }

    pub(crate) fn append_manual_batch(&mut self, changes: &[Value]) -> crate::errors::Result<u64> {
        let seq = self.append_observed_attempts_inner(changes, false)?;
        self.apply(changes);
        Ok(seq)
    }

    pub(crate) fn record_manual_attempt(
        &mut self,
        operation_id: &str,
        reference: &str,
        attempt: &Value,
        op_change: Value,
    ) -> crate::errors::Result<bool> {
        let number = attempt["number"]
            .as_u64()
            .ok_or_else(|| crate::errors::Error::new("corrupt-session", 503))?;
        let existing =
            crate::records::attempt::select_attempts(self.journal.records(), self.journal.order())?
                .into_iter()
                .find(|selected| {
                    selected.request_reference == reference && selected.number == number
                });
        if existing
            .as_ref()
            .is_some_and(|selected| selected.value["status"] != "pending")
        {
            return Ok(false);
        }
        let id = existing
            .map(|selected| selected.id.to_owned())
            .unwrap_or_else(|| format!("attempt:{reference}:{number}"));
        let mut terminal = attempt.clone();
        let mut changes = Vec::new();
        if terminal["status"] == "succeeded" {
            let req_id = format!("request:{reference}");
            let mut request = self
                .journal
                .records()
                .get(&req_id)
                .filter(|request| {
                    request["origin"] == "manual-compaction"
                        && request["owner"]["operationId"].as_str() == Some(operation_id)
                        && request
                            .get("requestRef")
                            .is_none_or(|value| value.as_str() == Some(reference))
                })
                .cloned()
                .ok_or_else(|| crate::errors::Error::new("corrupt-session", 503))?;
            request["result"] = json!({
                "text": terminal["text"],
                "blocks": terminal["blocks"],
                "stop": terminal["stop"],
            });
            terminal["responseRef"] = json!(reference);
            changes.push(change(req_id, request));
        }
        changes.push(change(id.clone(), terminal));
        changes.push(op_change.clone());
        if let Err(error) = self.append_observed_attempts_inner(&changes, false) {
            if attempt["status"] == "succeeded" && error.code == "storage-failed" {
                let mut failed = attempt.clone();
                let object = failed.as_object_mut().expect("attempt object");
                for field in [
                    "text",
                    "blocks",
                    "stop",
                    "responseRef",
                    "summaryHadToolCalls",
                ] {
                    object.remove(field);
                }
                failed["status"] = json!("failed");
                failed["error"] = json!({"code": "storage-failed"});
                let fallback = [change(id, failed), op_change];
                if self
                    .append_observed_attempts_inner(&fallback, false)
                    .is_ok()
                {
                    self.apply(&fallback);
                }
            }
            return Err(error);
        }
        self.apply(&changes);
        Ok(true)
    }

    fn append_observed_attempts_inner(
        &mut self,
        changes: &[Value],
        decorate: bool,
    ) -> crate::errors::Result<u64> {
        let selected =
            crate::records::attempt::select_attempts(self.journal.records(), self.journal.order())?;
        let mut handles = Vec::new();
        for (identity, handle) in &self.attempt_observations {
            let id = selected
                .iter()
                .find(|attempt| {
                    attempt.request_reference == identity.0 && attempt.number == identity.1
                })
                .map(|attempt| attempt.id.to_owned())
                .unwrap_or_else(|| format!("attempt:{}:{}", identity.0, identity.1));
            if let Some(index) = changes
                .iter()
                .position(|change| change["id"] == id && change["value"]["status"] != "pending")
            {
                handles.push((identity.clone(), handle.clone(), index));
            }
        }
        let mut frozen = changes.to_vec();
        let mut guards: Vec<_> = handles
            .iter()
            .map(|(_, handle, _)| crate::core::model::observation::lock(handle))
            .collect();
        for ((_, _, index), observation) in handles.iter().zip(&guards) {
            observation.merge_into(&mut frozen[*index]["value"]);
        }
        let mut held: Vec<(
            String,
            u64,
            &mut crate::core::model::observation::Observation,
        )> = handles
            .iter()
            .zip(guards.iter_mut())
            .map(|((identity, _, _), guard)| (identity.0.clone(), identity.1, &mut **guard))
            .collect();
        let seq = self.commit_held(&frozen, &mut held, decorate)?;
        drop(held);
        for observation in guards.iter_mut() {
            observation.draining = false;
            observation.frozen = true;
            observation.active = false;
        }
        let stale: Vec<_> = handles
            .iter()
            .zip(guards.iter())
            .filter(|(_, observation)| !observation.retained)
            .map(|((identity, _, _), _)| identity.clone())
            .collect();
        drop(guards);
        for identity in stale {
            self.attempt_observations.remove(&identity);
        }
        Ok(seq)
    }

    /// 提交业务批:在同一锁内补齐 timeline 后只做物理追加,不隐式 apply。
    pub(crate) fn append(&mut self, changes: &[Value]) -> crate::errors::Result<u64> {
        self.append_with_point(changes, None)
    }

    /// point 意图只由首个 workflow 接纳、显式 save 或主 turn 终态边界给出。
    ///
    /// 装饰保持原候选，再走同一个 raw 追加/成功通知边界。分支自己的显式配置层
    /// 若与祖先链上生效的那一层不同(rebind 的清空不是节点),就抄进这一批,
    /// 使之后从本节点分叉的分支继承它。
    pub(crate) fn append_with_point(
        &mut self,
        changes: &[Value],
        point_kind: Option<&str>,
    ) -> crate::errors::Result<u64> {
        let carried = self.carry_explicit_layer(changes)?;
        let decorated = super::timeline_commit::decorate(
            self.kind,
            self.journal.records(),
            self.journal.seq() + 1,
            &carried,
            point_kind,
        )?;
        self.commit(&decorated)
    }

    /// 已定形控制批(generation/loop 的调度修订与 rewind)的物理追加。
    ///
    /// 不造 timeline 节点、不改批粒度，但与业务批共用同一个成功通知边界：
    /// 已提交的观察者同样要知道这一批。
    pub(crate) fn append_raw(&mut self, changes: &[Value]) -> crate::errors::Result<u64> {
        self.commit(changes)
    }

    /// 唯一的物理追加出口:落盘成功之后才结算预览并入队内部通知。
    ///
    /// 提交栈里不调用消费者、宿主授权或业务函数；通知失败只结束受影响观察。
    /// 写入失败(拒写、超限、正文持久化失败或 faulted Journal)不发布成功通知。
    /// settle 等价扫描在成功 append 内、发布通知之前执行:通知所见即已结算状态。
    fn commit(&mut self, changes: &[Value]) -> crate::errors::Result<u64> {
        let seq = self.journal.append(changes)?;
        self.settle_previews(changes, &mut []);
        super::watch::publish(self, seq, changes, &[]);
        Ok(seq)
    }

    /// 原终态 writer 的提交出口:writer 已持有的 observation guard 经 `held`
    /// 复用,禁止重复取得同一不可重入锁;publish 对这些句柄改用 writer 在
    /// settle 之后提供的普通预览副本,不再加锁读取。装饰保持原候选,再走
    /// 同一个 raw 追加/settle/成功通知边界。
    fn commit_held(
        &mut self,
        changes: &[Value],
        held: &mut [(
            String,
            u64,
            &mut crate::core::model::observation::Observation,
        )],
        decorate: bool,
    ) -> crate::errors::Result<u64> {
        let decorated;
        let committed = if decorate {
            decorated = super::timeline_commit::decorate(
                self.kind,
                self.journal.records(),
                self.journal.seq() + 1,
                changes,
                None,
            )?;
            decorated.as_slice()
        } else {
            changes
        };
        let seq = self.journal.append(committed)?;
        self.settle_previews(committed, held);
        let previews: Vec<super::watch::HeldPreview> = held
            .iter()
            .map(
                |(reference, number, observation)| super::watch::HeldPreview {
                    identity: (reference.clone(), *number),
                    retained: observation.retained,
                    blocks: observation.preview().map(<[Value]>::to_vec),
                },
            )
            .collect();
        super::watch::publish(self, seq, committed, &previews);
        Ok(seq)
    }

    /// Resolve the preview drafts this committed batch decides about.
    ///
    /// 终态 attempt 记录冻结其候选:conversation answer 的草稿保留到同 ref
    /// assistant 消息提交,其余路径(direct/generation/summary/ask)与所有失败
    /// 终态在此丢弃;已提交的 assistant 消息按 responseRef 清除草稿;有效的
    /// steer claim 与 failed/cancelled turn 同批丢弃其轮上的候选。writer 已
    /// 持锁的句柄经 `held` 复用,其余按 state→observation 次序加锁。这里不
    /// 运行宿主回调,也不把任何东西写进本批排队的通知。
    fn settle_previews(
        &mut self,
        changes: &[Value],
        held: &mut [(
            String,
            u64,
            &mut crate::core::model::observation::Observation,
        )],
    ) {
        for change in changes {
            let key = change["id"].as_str().unwrap_or_default();
            let value = &change["value"];
            if key.starts_with("interrupt:") && value.is_object() {
                if let (Some(reference), Some(number)) =
                    (value["requestRef"].as_str(), value["attempt"].as_u64())
                {
                    if let Some(slot) = held.iter_mut().find(|(held_ref, held_number, _)| {
                        held_ref.as_str() == reference && *held_number == number
                    }) {
                        slot.2.invalidate();
                    } else if let Some(handle) = self
                        .attempt_observations
                        .get(&(reference.to_owned(), number))
                    {
                        crate::core::model::observation::lock(handle).invalidate();
                    }
                }
                continue;
            }
            if let Some(rest) = key.strip_prefix("attempt:") {
                if !value.is_object() || value["status"] == "pending" {
                    continue;
                }
                let Some((reference, number)) = settle_attempt_identity(rest, value) else {
                    continue;
                };
                let request = self.journal.records().get(&format!("request:{reference}"));
                if let Some(slot) = held.iter_mut().find(|(held_ref, held_number, _)| {
                    held_ref.as_str() == reference && *held_number == number
                }) {
                    settle_attempt(slot.2, value, request);
                } else if let Some(handle) = self.attempt_observations.get(&(reference, number)) {
                    let mut observation = crate::core::model::observation::lock(handle);
                    settle_attempt(&mut observation, value, request);
                }
            } else if key.starts_with(MESSAGE_PREFIX)
                && value["responseRef"].as_str().is_some_and(|r| !r.is_empty())
            {
                self.drop_previews(value["responseRef"].as_str(), None, held);
            } else if key.starts_with(INPUT_PREFIX) && value["delivery"].as_str() == Some("claimed")
            {
                // 有效 steer 接纳使原 plain/end 完成候选失效:同批丢弃其草稿。
                self.drop_previews(None, value["turnId"].as_str(), held);
            } else if key.starts_with(TURN_PREFIX)
                && matches!(value["status"].as_str(), Some("failed" | "cancelled"))
            {
                self.drop_previews(None, key.get(TURN_PREFIX.len()..), held);
            }
        }
    }

    /// Discard retained drafts whose candidate this commit invalidated.
    ///
    /// 只丢弃已保留的草稿;按 responseRef 或原 request owner 的 turnId 匹配,
    /// 丢弃即移出注册表。同批里 writer 持锁的句柄经 `held` 复用(例如同一批
    /// 先保留后由消息清除的候选),不得重复加锁。
    fn drop_previews(
        &mut self,
        reference: Option<&str>,
        turn: Option<&str>,
        held: &mut [(
            String,
            u64,
            &mut crate::core::model::observation::Observation,
        )],
    ) {
        let mut stale = Vec::new();
        for (identity, handle) in &self.attempt_observations {
            if reference.is_some_and(|reference| identity.0 != reference) {
                continue;
            }
            if let Some(turn) = turn {
                let owner_turn = self
                    .journal
                    .records()
                    .get(&format!("request:{}", identity.0))
                    .filter(|request| request["owner"].is_object())
                    .and_then(|request| request["owner"]["turnId"].as_str());
                if owner_turn != Some(turn) {
                    continue;
                }
            }
            let retained = match held_mut(held, identity) {
                Some(observation) => observation.retained,
                None => crate::core::model::observation::lock(handle).retained,
            };
            if retained {
                stale.push(identity.clone());
            }
        }
        for identity in stale {
            match held_mut(held, &identity) {
                Some(observation) => observation.discard(),
                None => {
                    if let Some(handle) = self.attempt_observations.get(&identity) {
                        crate::core::model::observation::lock(handle).discard();
                    }
                }
            }
            self.attempt_observations.remove(&identity);
        }
    }

    /// 本 session 持一条主 conversation(interactive)。
    pub(crate) fn interactive(&self) -> bool {
        self.kind == SessionKind::Interactive
    }

    /// 把一批已提交变更镜像进投影;调用前该批必须已经落盘。
    ///
    /// 批次里带调度记录时,镜像之后立刻按最新调度重新派生那一个定时器。
    pub(crate) fn apply(&mut self, changes: &[Value]) {
        self.apply_records(changes);
        if changes
            .iter()
            .any(|change| change["id"] == schedule::LOOP_KEY)
        {
            self.rearm();
        }
    }

    /// 只镜像已经落盘的记录，不派生 timer 或调用宿主时间来源。
    ///
    /// 阶段成功提交用它先完成投影，再释放 invocation gate，最后沿原调度 rearm。
    pub(crate) fn apply_records(&mut self, changes: &[Value]) {
        for change in changes {
            self.apply_one(change);
        }
    }

    /// 按最新调度重新派生那一个唤醒。
    pub(crate) fn rearm(&mut self) {
        super::r#loop::rearm(self);
    }

    /// 撤销唤醒(`close` 与调度写入失败时使用)。
    pub(crate) fn cancel_timer(&mut self) {
        super::r#loop::cancel_timer(self);
    }

    fn apply_one(&mut self, change: &Value) {
        let id = change["id"].as_str().unwrap_or_default();
        let value = &change["value"];
        if let Some(request_id) = id.strip_prefix(INPUT_PREFIX) {
            if !self.inputs.contains_key(request_id) {
                self.order.push(request_id.to_owned());
            }
            self.inputs.insert(request_id.to_owned(), value.clone());
        } else if let Some(turn_id) = id.strip_prefix(TURN_PREFIX) {
            self.turns.insert(turn_id.to_owned(), value.clone());
        } else if let Some(call_ref) = id.strip_prefix(CALL_PREFIX) {
            self.calls.insert(call_ref.to_owned(), value.clone());
        } else if id == RECORD_KEY {
            self.conversation = Some(value.clone());
        } else if id.starts_with(checkpoint::INVESTIGATION_PREFIX) {
            self.set_investigation_conversation(id, value.clone());
        } else if let Some(key) = id.strip_prefix(CHILD_PREFIX) {
            self.set_child_conversation(key, value.clone());
        } else if let Some(key) = id.strip_prefix(INBOX_PREFIX) {
            self.inbox.insert(key.to_owned(), value.clone());
        } else if id == checkpoint::WORKFLOW_KEY {
            self.checkpoint = Some(value.clone());
        } else if id == schedule::LOOP_KEY {
            self.schedule = Some(value.clone());
        } else if id == "stop" {
            self.stop = Some(value.clone());
        } else if let Some(rest) = id.strip_prefix(MESSAGE_PREFIX) {
            let conversation_id = rest.split(':').next().unwrap_or_default();
            self.push_message(conversation_id, value.clone());
        }
    }

    /// 登记或更新一条调查对话;换了对话身份即从头重建消息列表。
    fn set_investigation_conversation(&mut self, record_id: &str, conversation: Value) {
        match self.investigations.get_mut(record_id) {
            Some(entry)
                if entry.conversation["conversationId"] == conversation["conversationId"] =>
            {
                entry.conversation = conversation;
            }
            Some(entry) => {
                entry.conversation = conversation;
                entry.messages.clear();
            }
            None => {
                self.investigations.insert(
                    record_id.to_owned(),
                    InvestigationState {
                        conversation,
                        messages: Vec::new(),
                    },
                );
            }
        }
    }

    /// 登记或更新一条 child 对话;换了对话身份即从头重建消息列表,新登记时建立
    /// 它自己的协作取消句柄。`key` 是去掉前缀后的剩余部分(`父turn:稳定key`)。
    fn set_child_conversation(&mut self, key: &str, conversation: Value) {
        let full = format!("{CHILD_PREFIX}{key}");
        match self.children.get_mut(&full) {
            Some(entry)
                if entry.conversation["conversationId"] == conversation["conversationId"] =>
            {
                entry.conversation = conversation;
            }
            Some(entry) => {
                entry.conversation = conversation;
                entry.messages.clear();
            }
            None => {
                self.children.insert(
                    full,
                    ChildState {
                        conversation,
                        messages: Vec::new(),
                        submission: Arc::new(Submission::new(key.to_owned())),
                        task: None,
                    },
                );
            }
        }
    }

    /// 把一条已提交消息归入它所属的对话:主 conversation、调查或委派 child。
    fn push_message(&mut self, conversation_id: &str, message: Value) {
        if self
            .conversation
            .as_ref()
            .is_some_and(|conversation| conversation["conversationId"] == conversation_id)
        {
            self.messages.push(message);
            return;
        }
        for entry in self.investigations.values_mut() {
            if entry.conversation["conversationId"] == conversation_id {
                entry.messages.push(message);
                return;
            }
        }
        for entry in self.children.values_mut() {
            if entry.conversation["conversationId"] == conversation_id {
                entry.messages.push(message);
                return;
            }
        }
        debug_assert!(false, "message for an unregistered conversation");
    }

    pub(crate) fn input(&self, request_id: &str) -> Option<&Value> {
        self.inputs.get(request_id)
    }

    pub(crate) fn call(&self, call_ref: &str) -> Option<&Value> {
        self.calls.get(call_ref)
    }

    pub(crate) fn last_input(&self) -> Option<&Value> {
        self.order
            .last()
            .and_then(|request_id| self.inputs.get(request_id))
    }

    pub(crate) fn conversation_of(&self, target: Target<'_>) -> Option<&Value> {
        match target {
            Target::Main => self.conversation.as_ref(),
            Target::Investigation(id) => {
                self.investigations.get(id).map(|entry| &entry.conversation)
            }
            Target::Child(id) => self.children.get(id).map(|entry| &entry.conversation),
        }
    }

    pub(crate) fn messages_of(&self, target: Target<'_>) -> &[Value] {
        match target {
            Target::Main => &self.messages,
            Target::Investigation(id) => self
                .investigations
                .get(id)
                .map_or(&[], |entry| entry.messages.as_slice()),
            Target::Child(id) => self
                .children
                .get(id)
                .map_or(&[], |entry| entry.messages.as_slice()),
        }
    }

    /// 按对话记录 id 登记的隔离调查对话。
    pub(crate) fn investigation(&self, record_id: &str) -> Option<&InvestigationState> {
        self.investigations.get(record_id)
    }

    /// 按完整记录 id 登记的委派 child 对话。
    pub(crate) fn child(&self, key: &str) -> Option<&ChildState> {
        self.children.get(key)
    }

    /// 停止决定或已收尾的工作使该输入的后续写入成为空操作。
    ///
    /// interactive 的输入由它的 turn 收尾,所以已收尾判定先看 turn:turn
    /// 仍在 running 就没有终态,其余按输入自己的投递态词汇收尾。
    pub(crate) fn settled_for(&self, request_id: &str) -> bool {
        if self
            .stop
            .as_ref()
            .is_some_and(|stop| addresses(stop, request_id))
        {
            return true;
        }
        self.input(request_id)
            .is_some_and(|record| self.settled_view(record).is_some())
    }

    /// 一条输入的已收尾结果,工作仍开放时是 None。
    ///
    /// 绑定了 turn 的输入以 turn 为终态源(turn 拥有终态,输入只报投递态);
    /// 没有 turn 的输入按自己的状态词汇收尾(generation/workflow/loop 的
    /// 终态与被丢弃的排队投递)。
    pub(crate) fn settled_view(&self, record: &Value) -> Option<Value> {
        if record["status"] == "pending" {
            return None;
        }
        if record["status"] == "discarded" {
            return Some(crate::core::surface::submission_view(record, None));
        }
        if let Some(turn) = record["turnId"]
            .as_str()
            .and_then(|turn| self.turns.get(turn))
        {
            if turn["status"] == "running" {
                return None;
            }
            return Some(crate::core::surface::submission_view(record, Some(turn)));
        }
        settled_record(record).then(|| crate::core::surface::submission_view(record, None))
    }

    /// 一条输入的工作是否被打断、需要显式恢复。
    ///
    /// 绑定了 turn 的输入只在原根输入且 turn 仍 running 时待恢复;没有 turn 的输入
    /// 是 generation/loop/workflow 已接纳但未收尾的那一条(interactive 的
    /// 排队投递与 pending 打断输入等其所属入口或原轮处置)。
    pub(crate) fn awaits_recovery(&self, record: &Value) -> bool {
        if matches!(record["status"].as_str(), Some("pending" | "discarded")) {
            return false;
        }
        match record["turnId"]
            .as_str()
            .and_then(|turn| self.turns.get(turn))
        {
            Some(turn) => turn["status"] == "running" && turn["requestId"] == record["requestId"],
            None => !self.interactive() && record["status"] == "accepted",
        }
    }

    /// generation/loop 的 session view 状态;interactive/workflow 由 branch_view
    /// 按 committed current 分支派生,不在这里合并跨分支状态。
    pub(crate) fn view_status(&self) -> Option<&str> {
        self.view_record()
            .and_then(|record| record["status"].as_str())
    }

    /// 非 interactive 的视图输入:第一个未结束的输入,否则最近的非级联终态。
    pub(crate) fn view_record(&self) -> Option<&Value> {
        for request_id in &self.order {
            let record = &self.inputs[request_id];
            if !FINISHED.contains(&record["status"].as_str().unwrap_or_default()) {
                return Some(record);
            }
        }
        for request_id in self.order.iter().rev() {
            let record = &self.inputs[request_id];
            if record["status"] != "discarded" {
                return Some(record);
            }
        }
        self.last_input()
    }
}

/// 已保存的停止决定作为某条输入的终态,仅当它点名这条输入;没有 `requestId`
/// 的旧形状覆盖整个 session。已是 cancelled 的记录不再改写。
///
/// 这是 turnless 输入(generation/workflow/loop)的收尾;绑定了 turn 的输入
/// 由 [`stopped_turn`] 在 turn 上收尾。
pub(crate) fn stopped_terminal(stop: Option<&Value>, record: &Value) -> Option<Value> {
    let stop = stop?;
    if record["status"] == "cancelled"
        || !addresses(stop, record["requestId"].as_str().unwrap_or_default())
    {
        return None;
    }
    let mut stopped = record.clone();
    if let Some(object) = stopped.as_object_mut() {
        // 诊断与 code 一起被决定替换:取消终态不经营上一次原因,只报决定本身。
        for key in ["code", "details", "blockedAt", "failedAt", "completedAt"] {
            object.remove(key);
        }
    }
    stopped["status"] = json!("cancelled");
    stopped["cancelledAt"] = stop
        .get("requestedAt")
        .cloned()
        .filter(Value::is_string)
        .unwrap_or_else(|| json!(crate::util::now()));
    Some(stopped)
}

/// 已保存的停止决定作为一条仍开放 turn 的终态,仅当它点名这条 turn。
///
/// 停止之后才抵达的迟到终态不得改写它:turn 以停止决定自己的时刻收尾为
/// cancelled。没有 `requestId` 的旧形状覆盖所有开放 turn。blocked 检查点与
/// running 一样仍开放,停止决定收尾它而不是把它留在检查点。
pub(crate) fn stopped_turn(stop: Option<&Value>, turn: &Value) -> Option<Value> {
    let stop = stop?;
    let open = turn["status"] == "running" || turn["status"] == "blocked";
    if !open || !addresses(stop, turn["requestId"].as_str().unwrap_or_default()) {
        return None;
    }
    let mut stopped = turn.clone();
    stopped["status"] = json!("cancelled");
    stopped["endedAt"] = stop
        .get("requestedAt")
        .cloned()
        .filter(Value::is_string)
        .unwrap_or_else(|| json!(crate::util::now()));
    Some(stopped)
}

/// input 记录是否已收尾(含 blocked 检查点)。
pub(crate) fn settled_record(record: &Value) -> bool {
    SETTLED.contains(&record["status"].as_str().unwrap_or_default())
}

/// 停止决定里"保留排队"的字面值:唯一写作停止记录的 queue 取值。
///
/// 缺省(`discard`)不写字段——参数出现之前的每条记录都以省略表达它,这个
/// 字面值因此是写侧([`stage_cancel`])与读侧([`stop_preserves_queue`])的同一
/// 份依据。
///
/// [`stage_cancel`]: super::interactive::batch::stage_cancel
pub(crate) const PRESERVE: &str = "preserve";

/// 已保存的停止决定是否要求保留排队输入。
///
/// 选择随决定一起持久化,所以由该决定引起的收尾读它,而不是重新套用缺省:
/// 没有该字段的记录——参数出现之前写下的每一条——按 `discard` 读,业务失败
/// 也一样继续丢弃。
///
/// 这只是"决定里写着什么",不是"这次收尾该不该读它":后者由 [`keeps_queue`]
/// 结合收尾来源判定,否则一条早已用过的决定会永久豁免之后的所有失败。
pub(crate) fn stop_preserves_queue(stop: Option<&Value>) -> bool {
    stop.is_some_and(|stop| {
        stop.get("operationId").is_none_or(Value::is_null)
            && stop["queue"].as_str() == Some(PRESERVE)
    })
}

/// 一次 turn 收尾的来源:结局是被判定的,还是被崩溃丢掉的。
///
/// 两者的区别不在状态字符串上(`failed` 相同),而在"谁判过这个 turn":
/// 业务失败、取消与成功都是服务自己作出的判定;重启后的崩溃收尾只是把
/// 丢失的结局写成 `result-unknown`,没有任何一步判过这个 turn。停止决定里
/// 的 `queue` 选择对后者的适用范围因此不同(见 [`keeps_queue`]),所以来源
/// 必须由调用方显式给出,不从状态或记录里再猜一遍。
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Finalize {
    /// 服务自己作出的终态:成功、业务失败或取消。
    Judged,
    /// 重启后的崩溃收尾:结局丢失,没人判过这个 turn。
    Interrupted,
}

/// 这次终态是否必须让排队输入原地留下。三分支:
///
/// - 停止决定**点名本 turn**(`by_stop`):按决定自己的 `queue` 选择处置队列。
/// - **崩溃收尾**(`Finalize::Interrupted`):结局是被丢掉的、没人判过这个
///   turn,所以仍有效的那份 `preserve` 决定继续管辖它——即使决定点名的是崩溃
///   前已经收尾的另一条输入。崩溃点可能落在"队首已被提升成新 turn、但尚未
///   派发"之时,那时收尾的是这条新 turn 而决定仍点名前一条。
/// - **纯业务失败**(既无点名、也非中断):按缺省丢弃。业务失败是这个 turn
///   自己的判定,它接着丢弃同批排队输入;没有谁要求保留它,读旧决定会让一次
///   早已用尽的 `preserve` 永久豁免之后的所有失败。
///
/// 判据是**收尾来源**,不是放宽 [`stopped_turn`] 的点名匹配:点名匹配同时承担
/// "停止之后抵达的迟到终态不得改写决定"与正常 `cancel` 收尾的选择,放宽它会让
/// 每一个 `running` turn 都被当成停止目标——迟到成功于是改写 cancelled,而任意
/// 业务失败也开始读一份与它无关的决定。来源只在这一个判据上开口。
pub(crate) fn keeps_queue(stop: Option<&Value>, by_stop: bool, finalize: Finalize) -> bool {
    if !stop_preserves_queue(stop) {
        return false;
    }
    by_stop || finalize == Finalize::Interrupted
}

/// 一条输入自己的持久期限;未声明 timeout 时没有期限。
pub(crate) fn deadline_of(record: &Value) -> Option<String> {
    record["deadlineAt"].as_str().map(str::to_owned)
}

/// 停止决定是否点名该输入;旧形状没有 `requestId`,视为覆盖整个 session;
/// 带 `operationId` 的决定仅针对空闲手动压缩,不作用于任何业务输入。
pub(crate) fn addresses(stop: &Value, request_id: &str) -> bool {
    stop.get("operationId").is_none_or(Value::is_null)
        && stop["requestId"]
            .as_str()
            .is_none_or(|target| target == request_id)
}

/// input 记录在日志里的变更 id。
pub(crate) fn input_id(request_id: &str) -> String {
    format!("{INPUT_PREFIX}{request_id}")
}

/// turn 记录在日志里的变更 id。
pub(crate) fn turn_id(turn: &str) -> String {
    format!("{TURN_PREFIX}{turn}")
}

/// 构造一条日志变更。
pub(crate) fn change(id: String, value: Value) -> Value {
    json!({"id": id, "value": value})
}

/// 终态批里 attempt 变更的身份:与已提交记录选择同一解析——带序号的 id 以
/// 最后一个冒号拆分,序号归 id 自己;旧式无序号 id 的序号由记录供给。
fn settle_attempt_identity(rest: &str, value: &Value) -> Option<(String, u64)> {
    if let Some((reference, suffix)) = rest.rsplit_once(':') {
        if let Ok(number) = suffix.parse::<u64>() {
            return Some((reference.to_owned(), number));
        }
    }
    value["number"]
        .as_u64()
        .map(|number| (rest.to_owned(), number))
}

/// 一条终态 attempt 记录对其预览句柄的裁决:succeeded 的 conversation answer
/// 保留到同 ref 消息提交;其余路径(direct/generation/summary/ask)与所有失败
/// 终态在此丢弃。已裁决(保留或已丢弃)的句柄跳过。
fn settle_attempt(
    observation: &mut crate::core::model::observation::Observation,
    value: &Value,
    request: Option<&Value>,
) {
    if observation.retained || observation.discarded {
        return;
    }
    if value["status"] == "succeeded"
        && request.is_some_and(|request| {
            request["purpose"] == "answer"
                && request["owner"].is_object()
                && request["owner"]["conversationKey"].is_string()
        })
    {
        // 保留资格:conversation answer 留到同 ref 消息提交。
        observation.retained = true;
        return;
    }
    observation.discard();
}

/// writer 已持锁句柄的查找:身份匹配返回它已持有的 guard,其余返回 None。
///
/// 切片借用(`'a`)与 guard 内部借用(`'b`)解耦:返回值只随切片借用存活,
/// 同一次 settle 里可以先查保留状态、再裁决丢弃。
fn held_mut<'a, 'b>(
    held: &'a mut [(
        String,
        u64,
        &'b mut crate::core::model::observation::Observation,
    )],
    identity: &(String, u64),
) -> Option<&'a mut crate::core::model::observation::Observation> {
    held.iter_mut()
        .find(|(reference, number, _)| reference.as_str() == identity.0 && *number == identity.1)
        .map(|(_, _, observation)| &mut **observation)
}

/// 把一条 input 记录收尾:沿用原事实,只改状态并加盖时间。
pub(crate) fn settled_as(record: &Value, status: &str, code: Option<&str>) -> Value {
    settled_as_at(record, status, code, &crate::util::now())
}

/// 同一收尾形状,使用调用方已在锁外读取的时间戳。
pub(crate) fn settled_as_at(record: &Value, status: &str, code: Option<&str>, at: &str) -> Value {
    let mut settled = record.clone();
    settled["status"] = json!(status);
    if let Some(code) = code {
        settled["code"] = json!(code);
    }
    settled[format!("{status}At")] = json!(at);
    settled
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{SessionState, Target, settled_as, settled_record};
    use crate::records::checkpoint;
    use crate::session::SessionKind;

    fn state(kind: SessionKind, directory: &std::path::Path) -> SessionState {
        SessionState::new(
            crate::storage::Journal::open(directory.join("session.jsonl")).unwrap(),
            kind,
        )
    }

    fn response_state(directory: &std::path::Path, id: &str) -> SessionState {
        let mut state = state(SessionKind::Generation, directory);
        state.journal.append(&[
            json!({"id":"request:ref", "value":{"requestRef":"ref","owner":{"submissionId":"input"},"model":"prov/model","messages":[{"role":"user","content":"frozen"}],"contextBudget":{"input":7}}}),
            json!({"id":id, "value":{"number":2,"status":"pending","startedAt":"original-start"}}),
        ]).unwrap();
        state
    }

    fn candidate(text: &str) -> serde_json::Value {
        json!({"number":2,"status":"succeeded","startedAt":"original-start","finishedAt":"original-finish",
            "text":text,"blocks":[{"type":"reasoning","text":"private"},{"type":"text","text":text}],"stop":"stop"})
    }

    #[test]
    fn response_adoption_keeps_legacy_or_suffixed_key_frozen_metadata_and_logical_versions() {
        for id in ["attempt:ref", "attempt:ref:2"] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("session.jsonl");
            let mut state = response_state(directory.path(), id);
            let original = state.journal.records()["request:ref"].clone();
            let terminal = candidate("答\"\\\n🙂");
            assert!(state.record_attempt("input", "ref", &terminal).unwrap());
            assert_eq!(state.journal.versions(id, None).len(), 2);
            let mut request = state.journal.records()["request:ref"].clone();
            let adopted = request.as_object_mut().unwrap().remove("result").unwrap();
            assert_eq!(request, original);
            assert_eq!(
                adopted,
                json!({"text":terminal["text"],"blocks":terminal["blocks"],"stop":"stop"})
            );
            assert_eq!(state.journal.records()[id]["text"], terminal["text"]);
            assert_eq!(state.journal.records()[id]["responseRef"], "ref");
            assert_eq!(
                state.journal.versions(id, None).last().unwrap().0,
                state
                    .journal
                    .versions("request:ref", None)
                    .last()
                    .unwrap()
                    .0
            );
            assert!(
                !state
                    .record_attempt("input", "ref", &candidate("late"))
                    .unwrap()
            );
            let snapshot = state.journal.snapshot(None, None);
            state.journal.close();
            let cold = crate::storage::Journal::open(&path).unwrap();
            assert_eq!(cold.records(), &snapshot);
        }
    }

    #[test]
    fn response_adoption_checks_exact_request_owner_and_optional_reference_before_append() {
        for invalid in ["owner", "reference", "missing"] {
            let directory = tempfile::tempdir().unwrap();
            let mut state = response_state(directory.path(), "attempt:ref:2");
            let mut request = state.journal.records()["request:ref"].clone();
            match invalid {
                "owner" => request["owner"]["submissionId"] = json!("other"),
                "reference" => request["requestRef"] = json!("other"),
                _ => request = serde_json::Value::Null,
            }
            state
                .journal
                .append(&[json!({"id":"request:ref","value":request})])
                .unwrap();
            let seq = state.journal.seq();
            assert_eq!(
                state
                    .record_attempt("input", "ref", &candidate("answer"))
                    .unwrap_err()
                    .code,
                "corrupt-session"
            );
            assert_eq!(state.journal.seq(), seq);
            assert_eq!(
                state.journal.records()["attempt:ref:2"]["status"],
                "pending"
            );
        }
    }

    #[test]
    fn response_body_failure_reuses_candidate_times_and_observations_without_a_second_failure_attempt()
     {
        for sync in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let mut state = response_state(directory.path(), "attempt:ref:2");
            let observation = state.observe_attempt("ref", 2).unwrap();
            crate::core::model::observation::lock(&observation)
                .observe(&json!({"usage":{"input":29,"output":0},"finalFields":["output"]}))
                .unwrap();
            let terminal = candidate(&"large".repeat(3000));
            let _failure = crate::storage::Journal::fail_response_body(sync);
            assert_eq!(
                state
                    .record_attempt("input", "ref", &terminal)
                    .unwrap_err()
                    .code,
                "storage-failed"
            );
            let failed = &state.journal.records()["attempt:ref:2"];
            assert_eq!(failed["number"], terminal["number"]);
            assert_eq!(failed["startedAt"], terminal["startedAt"]);
            assert_eq!(failed["finishedAt"], terminal["finishedAt"]);
            assert_eq!(failed["error"]["code"], "storage-failed");
            assert_eq!(failed["usage"], json!({"input":29,"output":0}));
            assert_eq!(failed["finalFields"], json!(["output"]));
            assert!(
                state.journal.records()["request:ref"]
                    .get("result")
                    .is_none()
            );
            assert_eq!(state.journal.versions("attempt:ref:2", None).len(), 2);
            assert!(state.attempt_observations.is_empty());
            assert!(crate::core::model::observation::lock(&observation).frozen);
        }
    }

    #[test]
    fn response_unrelated_oversize_field_retains_pending_and_observations_for_original_guard_retry()
    {
        let directory = tempfile::tempdir().unwrap();
        let mut state = response_state(directory.path(), "attempt:ref:2");
        let observation = state.observe_attempt("ref", 2).unwrap();
        crate::core::model::observation::lock(&observation)
            .observe(&json!({"usage":{"input":31},"finalFields":["input"]}))
            .unwrap();
        let seq = state.journal.seq();
        let terminal = candidate("answer");
        assert_eq!(
            state
                .append_attempt_result(
                    "input",
                    "ref",
                    "attempt:ref:2",
                    &terminal,
                    vec![json!({"id":"business","value":{"other":"x".repeat(1_048_576)}})]
                )
                .unwrap_err()
                .code,
            "record-too-large"
        );
        assert_eq!(state.journal.seq(), seq);
        assert_eq!(
            state.journal.records()["attempt:ref:2"]["status"],
            "pending"
        );
        assert!(
            state.journal.records()["request:ref"]
                .get("result")
                .is_none()
        );
        assert_eq!(state.attempt_observations.len(), 1);
        assert!(!crate::core::model::observation::lock(&observation).frozen);
        assert!(state.record_attempt("input", "ref", &terminal).unwrap());
        assert_eq!(
            state.journal.records()["attempt:ref:2"]["usage"],
            json!({"input":31})
        );
        assert!(state.attempt_observations.is_empty());
        assert_eq!(state.journal.seq(), seq + 1);
    }

    #[test]
    fn applied_changes_rebuild_the_queue_and_the_history() {
        let directory = tempfile::tempdir().unwrap();
        let mut state = state(SessionKind::Interactive, directory.path());
        let changes = vec![
            json!({"id": "input:r1", "value": {"requestId": "r1", "status": "accepted"}}),
            json!({"id": "input:r2", "value": {"requestId": "r2", "status": "queued"}}),
            json!({"id": "turn:t1", "value": {"turnId": "t1", "requestId": "r1", "status": "running", "startedAt": "2026-01-01T00:00:00.000Z"}}),
            json!({"id": "conversation:main", "value": {"conversationId": "c1", "messageCount": 2}}),
            json!({"id": "message:c1:1", "value": {"index": 1, "role": "user", "content": "hi"}}),
            json!({"id": "call:x1", "value": {"callRef": "x1", "name": "echo", "status": "running"}}),
        ];
        state.apply(&changes);
        assert_eq!(state.order, ["r1", "r2"]);
        assert_eq!(state.turns["t1"]["status"], "running");
        assert_eq!(state.calls["x1"]["status"], "running");
        assert_eq!(state.conversation.as_ref().unwrap()["messageCount"], 2);
        assert_eq!(state.messages.len(), 1);
    }

    #[test]
    fn messages_route_to_the_conversation_that_owns_them() {
        let directory = tempfile::tempdir().unwrap();
        let mut state = state(SessionKind::Workflow, directory.path());
        state.apply(&[
            json!({"id": "conversation:investigation:k",
                   "value": {"conversationId": "i1", "messageCount": 2}}),
            json!({"id": "message:i1:0", "value": {"index": 0, "role": "system"}}),
            json!({"id": "message:i1:1", "value": {"index": 1, "role": "user"}}),
        ]);
        assert_eq!(
            state
                .messages_of(Target::Investigation("conversation:investigation:k"))
                .len(),
            2
        );
        assert!(state.messages.is_empty(), "调查消息不进入主 conversation");
        assert_eq!(
            state
                .conversation_of(Target::Investigation("conversation:investigation:k"))
                .unwrap()["conversationId"],
            "i1"
        );
        assert!(
            state
                .conversation_of(Target::Investigation("conversation:investigation:nope"))
                .is_none()
        );
        // 同一条记录换了对话身份:消息列表随新对话重建,旧消息不再属于它。
        state.apply(&[
            json!({"id": "conversation:investigation:k", "value": {"conversationId": "i2", "messageCount": 1}}),
            json!({"id": "message:i2:0", "value": {"index": 0, "role": "system"}}),
        ]);
        assert_eq!(
            state
                .messages_of(Target::Investigation("conversation:investigation:k"))
                .len(),
            1
        );
    }

    /// 轮 scope 构成记录 id 的一部分,因此不同轮的同名稳定 key 是两条对话。
    #[test]
    fn scoped_investigations_address_one_record_per_round() {
        let directory = tempfile::tempdir().unwrap();
        let mut state = state(SessionKind::Loop, directory.path());
        let first = checkpoint::investigation_key("k", "r1");
        let second = checkpoint::investigation_key("k", "r2");
        assert_eq!(
            (first.as_str(), second.as_str()),
            (
                "conversation:investigation:r1:k",
                "conversation:investigation:r2:k"
            )
        );
        state.apply(&[
            json!({"id": first, "value": {"conversationId": "a", "messageCount": 1}}),
            json!({"id": second, "value": {"conversationId": "b", "messageCount": 1}}),
            json!({"id": "message:a:0", "value": {"index": 0, "role": "system"}}),
            json!({"id": "message:b:0", "value": {"index": 0, "role": "system"}}),
        ]);
        assert_eq!(
            state
                .conversation_of(Target::Investigation(&first))
                .unwrap()["conversationId"],
            "a"
        );
        assert_eq!(
            state
                .conversation_of(Target::Investigation(&second))
                .unwrap()["conversationId"],
            "b"
        );
        assert!(
            state
                .investigation(&checkpoint::investigation_key("k", ""))
                .is_none(),
            "本轮没有自己的对话时不借用别的轮"
        );
    }

    #[test]
    fn the_checkpoint_keeps_its_last_revision() {
        let directory = tempfile::tempdir().unwrap();
        let mut state = state(SessionKind::Workflow, directory.path());
        state.apply(&[
            json!({"id": "workflow", "value": {"state": {}, "saved": {}, "investigations": {}, "requests": {}, "revision": 1}}),
            json!({"id": "workflow", "value": {"state": {}, "saved": {"1": 1}, "investigations": {}, "requests": {}, "revision": 2}}),
        ]);
        assert_eq!(state.checkpoint.as_ref().unwrap()["revision"], 2);
    }

    /// 调度记录镜像在同一份状态里;没有 session 弱引用时不派生唤醒。
    #[test]
    fn the_schedule_mirrors_its_last_revision() {
        let directory = tempfile::tempdir().unwrap();
        let mut state = state(SessionKind::Loop, directory.path());
        let record = json!({"anchorAt": "2026-01-01T10:00:00.000Z", "intervalMs": 3_600_000,
                           "nextAt": "2026-01-01T11:00:00.000Z", "active": null,
                           "rounds": 1, "first": "r1"});
        state.apply(&[json!({"id": checkpoint::WORKFLOW_KEY, "value": record})]);
        assert!(state.schedule.is_none(), "别的日志 id 不是调度");
        state.apply(&[json!({"id": "loop", "value": record})]);
        assert_eq!(
            state.schedule.as_ref().unwrap()["nextAt"],
            "2026-01-01T11:00:00.000Z"
        );
        assert!(state.timer.is_none(), "没有 session 弱引用就不装定时器");
    }

    /// 非 loop session 即使收到调度变更也不装定时器:调度只属于 loop。
    #[test]
    fn another_kind_never_arms_a_schedule_timer() {
        let directory = tempfile::tempdir().unwrap();
        let mut state = state(SessionKind::Workflow, directory.path());
        state.apply(&[json!({"id": "loop", "value": {"anchorAt": "2026-01-01T10:00:00.000Z",
                                                     "intervalMs": 1, "nextAt": "2026-01-01T11:00:00.000Z",
                                                     "active": null, "rounds": 1, "first": "r1"}})]);
        assert!(state.timer.is_none());
    }

    #[test]
    fn a_stop_decision_only_settles_the_input_it_names() {
        let directory = tempfile::tempdir().unwrap();
        let mut state = state(SessionKind::Interactive, directory.path());
        state.apply(&[
            json!({"id": "input:r1", "value": {"requestId": "r1", "status": "cancelled"}}),
            json!({"id": "input:r2", "value": {"requestId": "r2", "status": "accepted"}}),
        ]);
        state.stop = Some(json!({"status": "cancelled", "requestId": "r1"}));
        assert!(state.settled_for("r1"));
        assert!(!state.settled_for("r2"), "之后接纳的输入不受旧停止决定影响");
        state.stop = Some(json!({"status": "cancelled"}));
        assert!(
            state.settled_for("r2"),
            "没有 requestId 的旧形状覆盖整个 session"
        );
        // 旧形状停止决定只属于它自己的现场:撤销后单独验证 turn 绑定的收尾。
        state.stop = None;
        // 绑定了 turn 的输入由 turn 收尾:running 未收尾,turn 终态后已收尾。
        state.apply(&[
            json!({"id": "turn:t1", "value": {"turnId": "t1", "requestId": "r3",
                   "status": "running", "startedAt": "2026-01-01T00:00:00.000Z"}}),
            json!({"id": "input:r3", "value": {"requestId": "r3", "status": "accepted", "turnId": "t1"}}),
        ]);
        assert!(!state.settled_for("r3"), "running turn 上的工作仍开放");
        state.apply(&[json!({"id": "turn:t1", "value": {"turnId": "t1", "requestId": "r3",
                        "status": "completed", "output": "answer",
                        "startedAt": "2026-01-01T00:00:00.000Z", "endedAt": "2026-01-01T00:00:01.000Z"}})]);
        assert!(state.settled_for("r3"), "终态归 turn,输入随之收尾");
    }

    /// 非 branch-kind 的状态由首个未终结输入、或最近非级联终态决定。
    #[test]
    fn non_branch_view_status_uses_the_current_input_then_latest_terminal() {
        let directory = tempfile::tempdir().unwrap();
        let mut state = state(SessionKind::Generation, directory.path());
        state.apply(&[
            json!({"id": "input:r1", "value": {"requestId": "r1", "status": "accepted"}}),
            json!({"id": "input:r2", "value": {"requestId": "r2", "status": "queued"}}),
        ]);
        assert_eq!(state.view_status(), Some("accepted"));
        state.apply(&[
            json!({"id": "input:r1", "value": {"requestId": "r1", "status": "completed"}}),
        ]);
        assert_eq!(state.view_status(), Some("queued"));
        state.apply(&[
            json!({"id": "input:r2", "value": {"requestId": "r2", "status": "discarded"}}),
        ]);
        assert_eq!(state.view_status(), Some("completed"));
    }

    #[test]
    fn view_record_skips_the_discarded_cascade() {
        let directory = tempfile::tempdir().unwrap();
        let mut state = state(SessionKind::Interactive, directory.path());
        state.apply(&[
            json!({"id": "input:r1", "value": {"requestId": "r1", "status": "failed"}}),
            json!({"id": "input:r2", "value": {"requestId": "r2", "status": "discarded"}}),
        ]);
        assert_eq!(state.view_record().unwrap()["requestId"], "r1");
        assert!(settled_record(&json!({"status": "blocked"})));
        assert!(!settled_record(&json!({"status": "queued"})));
    }

    #[test]
    fn closing_a_record_keeps_its_facts_and_stamps_the_status_time() {
        let record = json!({"requestId": "r1", "content": "hi", "status": "queued"});
        let discarded = settled_as(&record, "discarded", Some("cancelled"));
        assert_eq!(discarded["status"], "discarded");
        assert_eq!(discarded["code"], "cancelled");
        assert_eq!(discarded["content"], "hi");
        assert!(discarded["discardedAt"].is_string());
    }
}
