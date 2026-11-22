//! Session 句柄:持久接纳、恢复收尾与输入生命周期。
//!
//! 停止决定、取消、blocked 检查点与关闭收尾在 [stop](stop.rs)。公开的
//! `Session::close` 只关闭这一个 session：不写停止决定（那是 `cancel`），
//! 不删除日志（那是 `AgentServer::delete_session`），也不消耗服务（那是
//! `AgentServer::close`）。interactive 的队列与 turn 协调在
//! [interactive](interactive.rs);流程 kind 的检查点输入与调查闭合在
//! [workflow](workflow.rs),loop 的调度接纳与唤醒在 [loop](r#loop.rs);
//! 执行策略在 [driver](driver.rs)。

use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use serde_json::{Value, json};
use tokio::sync::watch;

use super::driver::{drive, drive_with_turn};
use super::r#loop as loop_session;
use super::recall_resume::{
    InterruptedRecallStage, PendingRecall, RecallResumeOutcome, interrupted_recall,
    resume_interrupted_recall,
};
use super::state::{
    Finalize, INBOX_PREFIX, INPUT_PREFIX, SessionState, Target, change, deadline_of, input_id,
    settled_record, stopped_terminal, stopped_turn, turn_id,
};
use super::submission::Submission;
use super::workflow;
use super::{SessionKind, Submitter};
use crate::core::artifacts_dir;
use crate::core::execution::{Resumed, continuations, resume_interrupted, unfinished};
use crate::core::model::Sampling;
use crate::core::surface::{judged_failure, loop_view, session_view, submission_view};
use crate::definitions::{Channel, ToolDefinition, WorkflowChannel, WorkflowConfiguration};
use crate::errors::{Error, Result};
use crate::llm::Protocol;
use crate::records::attempt::select_attempts;
use crate::records::checkpoint;
use crate::records::r#loop as schedule;
use crate::storage::Journal;
use crate::util::{clone, expired, now};

/// 宿主授权裁决:放行、当前主体明确无权、或当前无法确认。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    Allow,
    Deny,
    Unknown,
}

/// 宿主授权回调:收到一次访问描述,返回一次裁决。
pub type Authorize = Arc<dyn Fn(&Value) -> Decision + Send + Sync>;
/// 宿主凭证回调:按主体与凭证引用返回密钥。
pub type ResolveCredential = Arc<dyn Fn(&Value, &str) -> Result<String> + Send + Sync>;

/// 一个 workflow 命名配置的运行时绑定:冻结声明、目录条目与有效用户工具。
#[derive(Clone)]
pub(crate) struct ResolvedConfiguration {
    pub configuration: WorkflowConfiguration,
    pub provider: Value,
    pub model_entry: Value,
    pub tools: Vec<Arc<ToolDefinition>>,
}

impl ResolvedConfiguration {
    /// 本配置的采样身份:请求冻结用它自己的模型与输出上限。
    pub(crate) fn sampling(&self) -> Sampling<'_> {
        Sampling {
            model: &self.configuration.model,
            max_output_tokens: self.configuration.max_output_tokens,
            entry: &self.model_entry,
            provider: &self.provider,
        }
    }
}

/// 一个 interactive channel 的委派绑定:冻结上限与已解析的目标配置。
///
/// 目标与 workflow 命名配置同形:各自解析 provider、模型条目与有效用户
/// 工具;child 的采样身份取自其目标配置,不沿用 channel 级。
#[derive(Clone)]
pub(crate) struct DelegationBinding {
    pub(crate) max_generation: u64,
    pub(crate) max_children: u64,
    pub(crate) targets: Vec<ResolvedConfiguration>,
}

impl DelegationBinding {
    /// 按目标名取一个已解析配置。
    pub(crate) fn target(&self, name: &str) -> Option<&ResolvedConfiguration> {
        self.targets
            .iter()
            .find(|target| target.configuration.name == name)
    }
}

/// 可被 MCP 刷新整体替换的注册面。
///
/// `pub(crate)` 只让同 crate 的配置视图按同一份绑定读模型目录,不是公开面。
#[derive(Clone)]
pub(crate) struct Registration {
    pub(crate) registry: Arc<crate::core::tool::Registry>,
    pub(crate) tools: Vec<Arc<ToolDefinition>>,
    pub(crate) configurations: Vec<ResolvedConfiguration>,
    pub(crate) delegation: Option<DelegationBinding>,
    pub(crate) available_hash: String,
}

/// 建立一个 session 所需的固定输入:channel 绑定、日志与宿主回调。
pub(crate) struct SessionParts {
    pub session_id: String,
    pub channel: Channel,
    pub provider: Value,
    pub model_entry: Value,
    /// 本 channel 部署面的实现标识;新 session 创建即绑定它(初始批首存快照),
    /// restore 换成持久 `binding` 记录的绑定哈希(无记录的旧日志不虚构)。
    pub available_hash: String,
    pub journal: Journal,
    /// 注入协议。`None` 表示这次会话使用内置 Chat。
    pub protocol: Option<Arc<dyn Protocol>>,
    pub authorize: Authorize,
    pub resolve_credential: ResolveCredential,
    pub principal: Value,
    /// server 级已发布工具注册表快照(供延迟目录搜索按冻结上限单快照读取)。
    pub registry: Arc<crate::core::tool::Registry>,
    /// 本 channel 的有效用户工具(装配时与 server 注册求交后的上限)。
    pub tools: Vec<Arc<ToolDefinition>>,
    /// workflow channel 的命名配置绑定;其他 kind 为空。
    pub configurations: Vec<ResolvedConfiguration>,
    /// interactive channel 的委派绑定;流程 kind 经投影共用同一绑定,未声明为空。
    pub delegation: Option<DelegationBinding>,
}

/// 一个 session 及其输入、主 conversation 与停止决定的写入协调。
///
/// 宿主关闭这一个 session 用 [`Session::close`](Self::close)。它保留已提交
/// 检查点，服务与其他 session 继续运行；业务取消走 `cancel`，删除持久文件走
/// `AgentServer::delete_session`，关掉整个服务走 `AgentServer::close`。
pub struct Session {
    session_id: String,
    channel: Channel,
    provider: Value,
    model_entry: Value,
    protocol: Option<Arc<dyn Protocol>>,
    authorize: Authorize,
    resolve_credential: ResolveCredential,
    principal: Value,
    created_at: String,
    /// 注册面:用户工具、命名配置、委派目标与部署标识。
    ///
    /// 刷新整体替换这份面。进行中的轮次在开始时复制自己的 `Arc`,因此不借用
    /// 这把锁跨 await,已冻结请求也不会在中途换成新 schema。
    registration: std::sync::RwLock<Registration>,
    /// 检查点驱动 kind 的执行声明:workflow 用自己的,loop 用它的投影。
    ///
    /// 一轮 loop 就是一条 workflow 输入,所以执行链只读这一份声明;非流程 kind
    /// 为空。间隔与轮次归属仍只在 session/loop 的调度里。
    flow: Option<WorkflowChannel>,
    /// 关闭已开始:在途执行只做有限收尾、不再写入收尾事实。
    ///
    /// 关闭不是业务取消:它保留可恢复的检查点,所以调查候选与 workflow 终态在
    /// 关闭之后都不提交(等价于 TS 的 `closing` 闸门),否则会留下"父调查已
    /// completed 而 child 仍 working"的重放形态,把一次关闭变成不可恢复的损坏。
    closing: AtomicBool,
    /// 同一次 child 驱动清理。
    ///
    /// future 归 session 所有,由每个关闭者轮询。丢掉其中一个关闭 future
    /// 不会丢掉句柄;后来的关闭者接着轮询同一次清理。
    child_cleanup: Arc<ChildCleanup>,
    /// 等待方唤醒信号:每次终态提交后递增,等待点重新读取已提交事实。
    wake: watch::Sender<u64>,
    state: Mutex<SessionState>,
    /// 初始化时写下的 skill 正文。之后只读这份快照,不再看目录。
    skill_snapshot: std::collections::BTreeMap<String, String>,
    /// 初始化时写下的私有可发现技能目录。空表表示关闭发现。
    skill_catalog: super::skills::SkillCatalog,
}

/// Local lifetime of one actual tool dispatch. Drop must occur outside the state lock.
pub(crate) struct ToolActivityGuard {
    session: Arc<Session>,
    call_ref: String,
}

impl Drop for ToolActivityGuard {
    fn drop(&mut self) {
        self.session.lock().active_tool_calls.remove(&self.call_ref);
    }
}

impl Session {
    /// Track execution only; callers retain the original authorization and stop checks.
    /// No state lock is held while the host callback or future runs.
    pub(crate) fn track_tool(self: &Arc<Self>, call_ref: &str) -> ToolActivityGuard {
        self.lock().active_tool_calls.insert(call_ref.to_owned());
        ToolActivityGuard {
            session: Arc::clone(self),
            call_ref: call_ref.to_owned(),
        }
    }

    pub(crate) fn new(parts: SessionParts, created_at: String) -> Result<Self> {
        let kind = SessionKind::of(&parts.channel);
        // 流程 kind 的执行声明在建立时定形一次:loop 的投影因此不再每轮重做。
        let flow = parts.channel.flow();
        let loaded_skills = super::skills::load_snapshot(parts.journal.path())?;
        let session = Self {
            session_id: parts.session_id,
            channel: parts.channel,
            provider: parts.provider,
            model_entry: parts.model_entry,
            protocol: parts.protocol,
            authorize: parts.authorize,
            resolve_credential: parts.resolve_credential,
            principal: parts.principal,
            created_at,
            registration: std::sync::RwLock::new(Registration {
                available_hash: parts.available_hash,
                registry: parts.registry,
                tools: parts.tools,
                configurations: parts.configurations,
                delegation: parts.delegation,
            }),
            flow,
            closing: AtomicBool::new(false),
            child_cleanup: Arc::new(ChildCleanup::new()),
            wake: watch::Sender::new(0),
            state: Mutex::new(SessionState::new(parts.journal, kind)),
            skill_snapshot: loaded_skills.bodies,
            skill_catalog: loaded_skills.catalog,
        };
        // 创建即绑定:初始批持久首存快照,活投影镜像同一绑定哈希(restore
        // 随后按持久记录覆盖)。
        session.lock().bound_hash = Some(session.available_hash().to_owned());
        if kind == SessionKind::Interactive {
            session.adopt_conversation()?;
        }
        Ok(session)
    }

    /// 把 session 自己的弱引用交给状态投影:调度镜像后据此派生唤醒。
    ///
    /// 必须在 `Arc` 建立之后立刻调用,否则 loop 的定时器无处可派生。
    pub(crate) fn attach(session: &Arc<Self>) {
        session.lock().session = Arc::downgrade(session);
    }

    /// 从已重放的日志恢复:保留原初始化时间与已收尾 input 的原结果。
    ///
    /// 没有有效初始化记录说明这份日志不属于任何 session,按损坏拒绝;
    /// 已保存的停止决定一并收养,重启后仍按停止优先守卫收尾。流程 kind 收养它
    /// 的检查点,loop 另收养它的调度记录——收养不装定时器,唤醒只在宿主显式
    /// `recover` 或下一次提交之后派生。收件箱只按 journal 当前 `inbox:` 值重建内存投影，
    /// 不在恢复时追加记录或驱动材料消费。
    pub(crate) fn restore(mut parts: SessionParts) -> Result<Self> {
        // loop/generation 的 hydrate 前缀仍是物理值。records() 会整份解码,
        // 打开就把已闭合历史正文读进来。这里只按 id 取恢复必需的记录。
        // interactive 与 workflow 不装快速路径,继续走整份投影:workflow 的
        // 恢复要检查点以外的历史(对应 TS captureHistory),保持 dense。
        let lazy = parts.journal.prefix_lazy();
        let created_at = Self::restored_record(&mut parts.journal, lazy, "session")?
            .and_then(|value| value["createdAt"].as_str().map(str::to_owned));
        let Some(created_at) = created_at else {
            return Err(Error::new("corrupt-session", 503));
        };
        // 绑定指纹取持久 `binding` 记录的最新 revision;写入 binding 之前的旧
        // 日志没有它,保持原行为:无 implementation 视图段、无恢复门、不虚构
        // 绑定。形状偏离是会话损坏。
        let bound_hash = match Self::restored_record(
            &mut parts.journal,
            lazy,
            crate::records::binding::BINDING_KEY,
        )? {
            None => None,
            Some(record) => Some(crate::records::binding::checked_bound(&record)?),
        };
        let record = Self::restored_record(&mut parts.journal, lazy, schedule::LOOP_KEY)?;
        let kind = SessionKind::of(&parts.channel);
        let session = Self::new(parts, created_at)?;
        session.lock().bound_hash = bound_hash;
        session.adopt_stop()?;
        session.adopt_inputs()?;
        if kind == SessionKind::Interactive {
            session.validate_interrupts()?;
        }
        session.adopt_inbox()?;
        if session.channel.is_flow() {
            workflow::adopt(&session)?;
        }
        if kind == SessionKind::Loop {
            loop_session::adopt(&session, record.as_ref())?;
        }
        if session.channel.is_interactive() || session.channel.is_flow() {
            // 没有 child 键时不要为了确认空集去解码整份前缀。有 child 时
            // 收养仍走原整份投影(对话消息在闭包里)。
            let skip_children = session.lock().journal.prefix_lazy()
                && !session
                    .lock()
                    .journal
                    .record_keys()
                    .iter()
                    .any(|id| id.starts_with(super::state::CHILD_PREFIX));
            if !skip_children {
                crate::core::conversation::delegation::adopt_children(&session)?;
            }
        }
        Ok(session)
    }

    /// 恢复时取一条记录。hydrate 前缀按 id 解码;dense 走整份投影。
    fn restored_record(journal: &mut Journal, lazy: bool, id: &str) -> Result<Option<Value>> {
        if lazy {
            journal.materialize(id)
        } else {
            Ok(journal.records().get(id).cloned())
        }
    }

    /// 收养重放出的停止决定;形状不对是会话损坏。
    fn adopt_stop(&self) -> Result<()> {
        let stop = {
            let mut state = self.lock();
            if state.journal.prefix_lazy() {
                state.journal.materialize("stop")?
            } else {
                Some(state.journal.records().get("stop").cloned()).flatten()
            }
        };
        let stop = match stop {
            Some(stop) if !stop.is_object() => return Err(Error::new("corrupt-session", 503)),
            Some(stop)
                if (stop["requestId"].is_string() || stop["requestId"].is_null())
                    && (stop["operationId"].is_string() || stop["operationId"].is_null()) =>
            {
                stop
            }
            Some(_) => return Err(Error::new("corrupt-session", 503)),
            None => return Ok(()),
        };
        self.lock().stop = Some(stop);
        Ok(())
    }

    /// 收养重放出的 input、turn 与工具调用记录:已收尾的直接发布,被打断的
    /// 等待恢复,排队投递等待自己的提升。
    ///
    /// 接纳次序由记录里的 `admittedSeq` 重建,因此 FIFO 不依赖日志键的字典序。
    /// 已收尾由 turn 感知的 `settled_view` 判定:interactive 的输入绑定 turn,
    /// 终态归 turn;排队投递没有 turn,也不是待恢复工作。
    fn adopt_inputs(&self) -> Result<()> {
        let (mut adopted, turns, calls) = {
            let mut state = self.lock();
            if state.journal.prefix_lazy() {
                // 键序不解码。只把 input: 收成逻辑值;turn/call 抄物理值,
                // 不顺着 responseRef 去读已闭合正文。活动调查要的那几条由
                // workflow::adopt 按 id 另取。
                let keys = state.journal.record_keys().to_vec();
                let mut adopted = Vec::new();
                let mut turns = Vec::new();
                let mut calls = Vec::new();
                for id in keys {
                    if let Some(request_id) = id.strip_prefix(INPUT_PREFIX) {
                        let record = state
                            .journal
                            .materialize(&id)?
                            .ok_or_else(|| Error::new("corrupt-session", 503))?;
                        adopted.push((request_id.to_owned(), record));
                    } else if id.starts_with(super::state::TURN_PREFIX) {
                        let turn = state
                            .journal
                            .peek_record(&id)
                            .cloned()
                            .ok_or_else(|| Error::new("corrupt-session", 503))?;
                        turns.push(turn);
                    } else if let Some(call_ref) = id.strip_prefix(super::state::CALL_PREFIX) {
                        let record = state
                            .journal
                            .peek_record(&id)
                            .cloned()
                            .ok_or_else(|| Error::new("corrupt-session", 503))?;
                        calls.push((call_ref.to_owned(), record));
                    }
                }
                (adopted, turns, calls)
            } else {
                let records = state.journal.records();
                let adopted: Vec<(String, Value)> = records
                    .iter()
                    .filter_map(|(id, record)| {
                        Some((id.strip_prefix(INPUT_PREFIX)?.to_owned(), record.clone()))
                    })
                    .collect();
                let turns: Vec<Value> = records
                    .iter()
                    .filter(|(id, _)| id.starts_with(super::state::TURN_PREFIX))
                    .map(|(_, turn)| turn.clone())
                    .collect();
                let calls: Vec<(String, Value)> = records
                    .iter()
                    .filter_map(|(id, record)| {
                        Some((
                            id.strip_prefix(super::state::CALL_PREFIX)?.to_owned(),
                            record.clone(),
                        ))
                    })
                    .collect();
                (adopted, turns, calls)
            }
        };
        adopted.sort_by_key(|(_, record)| record["admittedSeq"].as_u64().unwrap_or_default());
        let mut state = self.lock();
        for turn in turns {
            let Some(turn_id) = turn["turnId"].as_str() else {
                return Err(Error::new("corrupt-session", 503));
            };
            if !turn.is_object() {
                return Err(Error::new("corrupt-session", 503));
            }
            state.turns.insert(turn_id.to_owned(), turn);
        }
        for (call_ref, record) in calls {
            if record["callRef"].as_str() != Some(call_ref.as_str())
                || !super::state::CALL_STATUSES
                    .contains(&record["status"].as_str().unwrap_or_default())
                || record["turnId"].as_str().is_none()
                || crate::core::tool::receipt::checked_continuation(&record).is_err()
            {
                return Err(Error::new("corrupt-session", 503));
            }
            state.calls.insert(call_ref, record);
        }
        let current_workflow_branch = if state.kind == SessionKind::Workflow {
            Some(
                crate::records::timeline::checked_timeline(state.journal.records())?
                    .current
                    .ok_or_else(|| Error::new("corrupt-session", 503))?
                    .branch_id,
            )
        } else {
            None
        };
        for (request_id, record) in adopted {
            if !valid_record(&record, &request_id) {
                return Err(Error::new("corrupt-session", 503));
            }
            // 已纳入或 pending 的输入必须绑定已存在的 turn;排队投递没有 turn。
            if state.interactive() {
                match record["turnId"].as_str() {
                    None => {
                        if matches!(
                            record["status"].as_str(),
                            Some("accepted" | "pending" | "included")
                        ) {
                            return Err(Error::new("corrupt-session", 503));
                        }
                    }
                    Some(turn) if !state.turns.contains_key(turn) => {
                        return Err(Error::new("corrupt-session", 503));
                    }
                    _ => {}
                }
                if record["status"] == "pending" && !record["interrupt"].is_object() {
                    return Err(Error::new("corrupt-session", 503));
                }
            } else if record["status"] == "pending" {
                return Err(Error::new("corrupt-session", 503));
            }
            let submission = Arc::new(Submission::new(request_id.clone()));
            if let Some(view) = state.settled_view(&record) {
                submission.finish(view);
            } else if state.recovering.is_none()
                && state.awaits_recovery(&record)
                && current_workflow_branch
                    .as_deref()
                    .is_none_or(|branch| record["branchId"] == branch)
            {
                state.recovering = Some(Arc::clone(&submission));
            }
            state.order.push(request_id.clone());
            state.inputs.insert(request_id.clone(), record);
            state.submissions.insert(request_id, submission);
        }
        if state.kind.is_flow() || state.interactive() {
            for call in state.calls.values() {
                if !state
                    .turns
                    .contains_key(call["turnId"].as_str().unwrap_or_default())
                {
                    return Err(Error::new("corrupt-session", 503));
                }
            }
        }
        Ok(())
    }

    /// 把日志当前保存的收件箱记录原样收养进运行期投影，不提交或消费材料。
    fn adopt_inbox(&self) -> Result<()> {
        let mut state = self.lock();
        let changes: Vec<Value> = if state.journal.prefix_lazy() {
            let keys: Vec<String> = state
                .journal
                .record_keys()
                .iter()
                .filter(|id| id.starts_with(INBOX_PREFIX))
                .cloned()
                .collect();
            let mut changes = Vec::new();
            for id in keys {
                let Some(record) = state.journal.materialize(&id)? else {
                    continue;
                };
                changes.push(change(id, record));
            }
            changes
        } else {
            state
                .journal
                .records()
                .iter()
                .filter(|(id, _)| id.starts_with(INBOX_PREFIX))
                .map(|(id, record)| change(id.clone(), record.clone()))
                .collect()
        };
        state.apply(&changes);
        Ok(())
    }

    /// 主 conversation 记录与它的物理消息历史:interactive 首建即写入。
    fn adopt_conversation(&self) -> Result<()> {
        let mut state = self.lock();
        let conversation = state
            .journal
            .records()
            .get(crate::core::conversation::RECORD_KEY)
            .filter(|record| record.is_object())
            .cloned()
            .ok_or_else(|| Error::new("corrupt-session", 503))?;
        let messages =
            crate::core::conversation::read_messages(state.journal.records(), &conversation)?;
        state.conversation = Some(conversation);
        state.messages = messages;
        Ok(())
    }

    /// 接纳一个业务输入;同 requestId 返回原句柄。
    ///
    /// generation、loop 每 session 只接纳一条外部输入，workflow 每分支一条：
    /// 初始分支用普通正文，rewind 分支用显式 continuation；loop 后续定时轮
    /// 由服务自己接纳，外部提交不得声称保留前缀 `loop-`。interactive 空闲时
    /// 立即开始本输入,忙时把它
    /// 持久接纳为 queued 并绑定当前分支,队列容量已满时返回 `queue-full`。
    /// initial/progress 在锁外处理独立 staging 值;最终复查、持久化与登记
    /// 在同一次接纳锁内完成,宿主回调可同步重入 session。
    pub fn submit(self: &Arc<Self>, request_id: &str, content: &str) -> Result<Arc<Submission>> {
        super::admission::submit(self, request_id, content, None, false, None)
    }

    /// 将普通输入接纳到调用方显式指定的当前分支。
    ///
    /// 同一 requestId 已接纳时仍返回原 Submission；新输入的分支比较和持久接纳
    /// 在同一提交锁内完成。generation 与 loop 不支持此入口。
    pub fn submit_on_branch(
        self: &Arc<Self>,
        request_id: &str,
        content: &str,
        branch_id: &str,
    ) -> Result<Arc<Submission>> {
        super::admission::submit(self, request_id, content, Some(branch_id), false, None)
    }

    /// 接纳一条带可信提交者的 interactive followUp。
    ///
    /// `submitter` 只由宿主传入。新输入先校验 requestId 与正文，再要求
    /// namespace 与 id 皆非空，否则 `invalid-submitter`；其他 channel 返回
    /// `unsupported-capability`。通过后的 `submit` 授权描述在原字段上附加
    /// `submitter`，会话 principal 不变。身份与输入同一批写入记录，不进入
    /// 公开投影。
    ///
    /// 同 requestId 仍先过当前 `read`。本次带了提交者时，原记录缺身份或与
    /// 本次不等返回 `submitter-conflict`，不更新、不重跑。未带提交者的旧
    /// 入口保持原重读。分支、容量与停止规则与 [`Self::submit`] 相同。
    pub fn submit_with_submitter(
        self: &Arc<Self>,
        request_id: &str,
        content: &str,
        branch_id: Option<&str>,
        submitter: Submitter,
    ) -> Result<Arc<Submission>> {
        super::admission::submit(self, request_id, content, branch_id, false, Some(submitter))
    }

    /// 接纳一条 interactive steer 输入；同 requestId 经当前 read 权返回原句柄。
    ///
    /// 开放主 turn 为 running 或 blocked 时只持久接纳 queued/next-step，不绑定
    /// turn、不追加用户消息、不停止在途执行；空闲时沿普通 next-turn 接纳。
    /// 新 ID 与普通 submit 共用格式之后的 `submit` 门（design-f12 D1），
    /// replay 路径保持 read。
    /// 新 ID 的其他 channel kind 返回 `unsupported-capability`。
    pub fn steer(self: &Arc<Self>, request_id: &str, content: &str) -> Result<Arc<Submission>> {
        super::admission::submit(self, request_id, content, None, true, None)
    }

    /// 将 steer 接纳到显式指定的当前分支；旧 ID 优先于本次分支与正文校验。
    ///
    /// 新 ID 的空分支为 `invalid-branch-id`，非 current 为 `stale-branch`。
    /// 接纳容量与持久提交沿普通 submit 的同一状态锁边界。
    pub fn steer_on_branch(
        self: &Arc<Self>,
        request_id: &str,
        content: &str,
        branch_id: &str,
    ) -> Result<Arc<Submission>> {
        super::admission::submit(self, request_id, content, Some(branch_id), true, None)
    }

    /// 统一选项接纳业务输入:按 `options.mode` 分派 followUp、steer 或同轮原位打断。
    pub fn submit_with_options(
        self: &Arc<Self>,
        request_id: &str,
        content: &str,
        options: super::SubmitOptions<'_>,
    ) -> Result<Arc<Submission>> {
        super::admission::submit_with_options(self, request_id, content, options)
    }

    /// 对当前分支上正在采样回答的精确主轮发起同轮原位打断;同 `request_id` 经当前 `read` 幂等重读。
    pub fn interrupt_turn(
        self: &Arc<Self>,
        request_id: &str,
        content: &str,
        turn_id: &str,
    ) -> Result<Arc<Submission>> {
        super::admission::submit_with_options(
            self,
            request_id,
            content,
            super::SubmitOptions {
                branch_id: None,
                turn_id: Some(turn_id),
                mode: Some(super::SubmitMode::Interrupt),
                submitter: None,
            },
        )
    }

    /// 对显式指定的当前分支上的精确主轮发起同轮原位打断。
    pub fn interrupt_turn_on_branch(
        self: &Arc<Self>,
        request_id: &str,
        content: &str,
        turn_id: &str,
        branch_id: &str,
    ) -> Result<Arc<Submission>> {
        super::admission::submit_with_options(
            self,
            request_id,
            content,
            super::SubmitOptions {
                branch_id: Some(branch_id),
                turn_id: Some(turn_id),
                mode: Some(super::SubmitMode::Interrupt),
                submitter: None,
            },
        )
    }

    /// 冷开双向核对打断决定、pending 输入、被失效采样与连续物理控制消息槽。
    fn validate_interrupts(&self) -> Result<()> {
        let corrupt = || Error::new("corrupt-session", 503);
        let state = self.lock();
        let records = state.journal.records();
        let attempts = select_attempts(records, state.journal.order())?;
        let main_cid = state
            .conversation
            .as_ref()
            .and_then(|conv| conv["conversationId"].as_str())
            .filter(|cid| !cid.is_empty())
            .ok_or_else(corrupt)?;
        let mut slots = std::collections::BTreeSet::new();
        let mut interrupt_inputs = std::collections::BTreeSet::new();
        for (id, decision) in records {
            if !id.starts_with("interrupt:") {
                continue;
            }
            if !decision.is_object() {
                return Err(corrupt());
            }
            let (
                Some(req_ref),
                Some(req_id),
                Some(turn_id),
                Some(branch_id),
                Some(attempt_num),
                Some(idx_u64),
            ) = (
                decision["requestRef"].as_str().filter(|s| !s.is_empty()),
                decision["requestId"].as_str().filter(|s| !s.is_empty()),
                decision["turnId"].as_str().filter(|s| !s.is_empty()),
                decision["branchId"].as_str().filter(|s| !s.is_empty()),
                decision["attempt"].as_u64().filter(|n| *n >= 1),
                decision["index"].as_u64(),
            )
            else {
                return Err(corrupt());
            };
            if id != &format!("interrupt:{req_ref}:{attempt_num}") {
                return Err(corrupt());
            }
            let index = usize::try_from(idx_u64).map_err(|_| corrupt())?;
            let input = state.inputs.get(req_id).ok_or_else(corrupt)?;
            let seq = state
                .journal
                .versions(id, None)
                .first()
                .map(|(seq, _)| *seq)
                .ok_or_else(corrupt)?;
            let (birth_seq, birth_val) = state
                .journal
                .versions(&format!("input:{req_id}"), None)
                .into_iter()
                .next()
                .ok_or_else(corrupt)?;
            if birth_seq != seq || birth_val["status"] != "pending" {
                return Err(corrupt());
            }
            let request = records
                .get(&format!("request:{req_ref}"))
                .ok_or_else(corrupt)?;
            let turn_owner = state
                .turns
                .get(turn_id)
                .and_then(|t| t["requestId"].as_str());
            let selected_attempt = attempts
                .iter()
                .find(|a| a.request_reference == req_ref && a.number == attempt_num)
                .ok_or_else(corrupt)?;
            let slot = state.messages.get(index).ok_or_else(corrupt)?;
            let msg_key = crate::core::conversation::message_id(main_cid, index);
            let msg_seq = state
                .journal
                .versions(&msg_key, None)
                .first()
                .map(|(s, _)| *s);
            if input["interrupt"]["requestRef"].as_str() != Some(req_ref)
                || input["interrupt"]["attempt"].as_u64() != Some(attempt_num)
                || input["turnId"].as_str() != Some(turn_id)
                || input["branchId"].as_str() != Some(branch_id)
                || !request.is_object()
                || request.get("result").is_some()
                || request["origin"] != "interactive-turn"
                || request["purpose"] != "answer"
                || request["owner"]["turnId"].as_str() != Some(turn_id)
                || request["owner"]["conversationKey"].as_str()
                    != Some(crate::core::conversation::RECORD_KEY)
                || request["owner"]["submissionId"].as_str() != turn_owner
                || !matches!(
                    selected_attempt.value["status"].as_str(),
                    Some("cancelled" | "pending")
                )
                || slot["index"].as_u64() != Some(idx_u64)
                || slot["role"] != "system"
                || slot["kind"] != "interrupt"
                || slot["turnId"].as_str() != Some(turn_id)
                || slot["requestId"].as_str() != Some(req_id)
                || slot["content"].as_str() != Some(crate::core::conversation::INTERRUPT_NOTE)
                || !slots.insert(index)
                || !interrupt_inputs.insert(req_id.to_owned())
                || msg_seq != Some(seq)
            {
                return Err(corrupt());
            }
        }
        if state.messages.iter().enumerate().any(|(idx, msg)| {
            msg.get("kind").and_then(Value::as_str) == Some("interrupt") && !slots.contains(&idx)
        }) {
            return Err(corrupt());
        }
        let mut pending_count = 0usize;
        for (req_id, inp) in &state.inputs {
            if inp["status"] == "pending" {
                pending_count += 1;
            }
            if (inp["status"] == "pending" || inp.get("interrupt").is_some())
                && !interrupt_inputs.contains(req_id)
            {
                return Err(corrupt());
            }
        }
        if pending_count > 1 {
            return Err(corrupt());
        }
        Ok(())
    }

    pub(crate) fn attempt_interrupted(&self, reference: &str, number: u64) -> bool {
        self.lock()
            .journal
            .records()
            .contains_key(&format!("interrupt:{reference}:{number}"))
    }

    /// 仅将持久失效决定点名的那一次 attempt 结算为 `cancelled`,保留已观测计量。
    pub(crate) fn settle_interrupted_attempt(&self, reference: &str) -> Result<bool> {
        let has_interrupt = {
            let state = self.lock();
            let records = state.journal.records();
            let number = crate::core::execution::next_attempt_number_in(records, reference) - 1;
            number >= 1 && records.contains_key(&format!("interrupt:{reference}:{number}"))
        };
        if !has_interrupt {
            return Ok(false);
        }
        if self.closing() {
            return Ok(true);
        }
        let finished_at = now();
        let mut state = self.lock();
        if self.closing() {
            return Ok(true);
        }
        let number =
            crate::core::execution::next_attempt_number_in(state.journal.records(), reference) - 1;
        if number < 1
            || !state
                .journal
                .records()
                .contains_key(&format!("interrupt:{reference}:{number}"))
        {
            return Ok(false);
        }
        let existing = select_attempts(state.journal.records(), state.journal.order())?
            .into_iter()
            .find(|item| item.request_reference == reference && item.number == number);
        if let Some(selected) = existing
            && selected.value["status"] == "pending"
        {
            let cancelled = crate::core::model::cancelled_attempt_at(selected.value, &finished_at);
            let changes = [change(selected.id.to_owned(), cancelled)];
            state.append_observed_attempts(&changes)?;
            state.apply(&changes);
        }
        Ok(true)
    }

    pub(crate) fn authorize_history_source(
        &self,
        query: &super::MessageQuery,
        target: Target<'_>,
    ) -> Result<()> {
        let (snapshot, messages) = {
            let state = self.lock();
            let snapshot = super::history::HistorySnapshot::capture(&state, query)?;
            let messages = snapshot.messages(target)?;
            (snapshot, messages)
        };
        snapshot.authorize(self, target, &messages)
    }

    /// 从已选中的 rewind 分支原检查点显式续行，不重新解析原正文。
    ///
    /// 同 requestId 按全 session 幂等返回原句柄；新 ID 仅支持 workflow，且
    /// 每个 rewind 分支只接纳一次。新 ID 在格式校验之后、任何宿主回调之前
    /// 过共享 `submit` 门（design-f12 D1）；继承事实的当前 read 授权在提交
    /// 锁外复核。
    pub fn continue_workflow(
        self: &Arc<Self>,
        request_id: &str,
        branch_id: &str,
    ) -> Result<Arc<Submission>> {
        super::continuation::continue_workflow(self, request_id, branch_id)
    }

    /// 对空闲的 interactive 当前分支执行一次显式历史前缀手动压缩。
    ///
    /// 返回含 `created` 交付标志的回执(`adopted`/`noop`/`failed`/`cancelled`/`blocked`);
    /// 同 `operation_id` 同 `expected_head` 经当前 `read` 幂等返回原回执(`created=false`)。
    pub async fn compact(
        self: &Arc<Self>,
        operation_id: &str,
        expected_head: &Value,
    ) -> Result<Value> {
        super::summary_resume::admit_manual(self, operation_id, expected_head).await
    }

    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    /// 最小只读摘要。interactive/workflow 按已提交 current branch 及其输入派生
    /// status/active；generation 沿输入记录派生 status，loop 另投影调度段。
    /// 不流出正文，读取不写日志、不派发或恢复工作。
    pub fn view(&self) -> Result<Value> {
        self.check("read")?;
        self.view_projection()
    }

    /// 视图体投影;调用方拥有 read 裁决。
    ///
    /// `list_sessions` 在自己的逐项授权后复用同一投影,一个已列 session 因此
    /// 恰好只付它自己那次回调。各 kind 的视图都附带已保存的 create metadata
    /// (克隆自 session 初始化记录;未保存 metadata 的 session 不携带该键),
    /// 并带 `capabilities.rewind`(interactive/workflow 为 true,generation/loop
    /// 为 false),由 [`session_view`] 按 kind 给出,与是否已分叉无关。
    pub(crate) fn view_projection(&self) -> Result<Value> {
        let state = self.lock();
        let branch_view = super::branch_view::view(&state)?;
        let status = branch_view
            .as_ref()
            .and_then(|summary| summary["status"].as_str())
            .or_else(|| state.view_status());
        let schedule = loop_view(state.schedule.as_ref());
        let mut view = session_view(
            &self.session_id,
            self.channel.name(),
            self.channel.kind(),
            status,
            &self.created_at,
            schedule,
        );
        if let Some(summary) = branch_view {
            view["branch"] = summary["branch"].clone();
            view["active"] = summary["active"].clone();
        }
        if let Some(metadata) = state
            .journal
            .records()
            .get("session")
            .and_then(|record| record.get("metadata"))
        {
            view["metadata"] = clone(metadata);
        }
        // 绑定三元组恒附于有绑定的 session;写入 binding 之前的旧日志保持
        // 原视图形状,不虚构绑定。
        if let Some(bound_hash) = &state.bound_hash {
            view["implementation"] = json!({
                "boundHash": bound_hash,
                "availableHash": self.available_hash(),
                "compatible": bound_hash == &self.available_hash(),
            });
        }
        Ok(view)
    }

    /// 读取固定分支的一页主 conversation 消息,每页按当前权限复核原来源。
    ///
    /// 返回 messages、字符串 nextCursor 或 null、branchId、head 与 untilCommit。
    /// 0 号 system 前缀不公开;游标始终固定首次读取的版本,不跟随 current。
    pub fn messages(&self, query: super::MessageQuery) -> Result<Value> {
        super::history::messages(self, query)
    }

    /// 显式恢复:收尾重启前未完成的输入,再按需启动队列头部。
    ///
    /// 重启后不可能还有执行在跑,所以被打断的输入以 `result-unknown` 收尾;
    /// interactive 的这次失败同批处置 followUp，并将未 claim next-step 退化
    /// 为 next-turn（只有已保存的失败或停止决定可以处置队列）。已保存的停止决定优先,按 cancelled 收尾
    /// 它点名的输入。中断前挂起在已接纳 observe(wait) 上的 turn 例外:它
    /// 的模型轮已闭合,等待从原 ToolCall 重建——期限已过的等待除外,它先判
    /// 自己的原期限并沿既有 deadline 路径收尾,不可复活;child 子树同规则
    /// 续跑或以 `result-unknown` 闭合,turn 驱动任务重新启动。须在宿主运行时内调用。
    ///
    /// 这次收尾标记为 `Finalize::Interrupted`:结局是被崩溃丢掉的、没人判过
    /// 这个 turn,所以仍有效的 `queue=preserve` 决定继续管辖它——即使决定点名
    /// 的是崩溃前已经收尾的另一条输入(崩溃可能正落在"队首已被提升成新 turn、
    /// 但尚未派发"之时)。这是唯一传 `Interrupted` 的调用点,其余收尾都是服务
    /// 自己作出的判定。
    ///
    /// 恢复三分流(design-f12 D3):入口先跑**收尾段**——已保存决定的必要闭合
    /// (优先序 1-3:result-unknown 收尾、停止决定收尾、调度重派生前的中断闭合)
    /// 是原决定的后延,在任何门裁决下执行——再过一次 `execute` 门。门裁决的
    /// 是**续行资格,不是清理资格**:拒绝时执行完收尾即以 `forbidden`/`authorization-unavailable`
    /// 返回,零重驱动、零复活、零队首提升,可续行的工作保持原状,获准后再次
    /// 调用即恢复信号。
    ///
    /// 阻塞压缩里被打断的输入不是丢失的答案:这次恢复改道去续做那次摘要
    /// ([`unfinished`] 点名的已提交位置)。该输入的收尾留给续做任务——采用的
    /// 块先落地,再按既有收尾收束(采用成功仍落 `result-unknown`,机会用尽落
    /// `context-budget`);已保存停止决定与已到期限保持优先序 1-3 的收尾,
    /// 从不续做摘要。任务携带该 Submission,`close` 取消它,`wait()` 等到它
    /// 发布的终态。
    pub fn recover(self: &Arc<Self>) -> Result<bool> {
        if let Some(resumed) = super::summary_resume::recover_manual(self)? {
            return Ok(resumed);
        }
        let summary = self.interrupted_summary()?;
        let recall = if summary.is_none() {
            self.interrupted_recall()?
        } else {
            None
        };
        let resume = if summary.is_some() || recall.is_some() {
            // 这次输入的压缩或召回合成位置已经提交且仍开放:它的收尾属于那次续做,
            // 不在门前落终态。过期队首的纯丢弃仍是本段的事实处置。
            self.discard_expired_heads()?;
            None
        } else {
            self.settle_recovering()?
        };
        // blocked 检查点的收尾与中断收尾同一段:停止决定与到期先落盘,活着的
        // 检查点原样保留,等下面的门放行后才续行。
        self.settle_blocked()?;
        // 实现门先于 execute 门:按原绑定记录的工作不得在漂移后的部署下续行
        // ——接受已变化部署的是 rebind,不是 recover。收尾段(上方)已按共享
        // 停止顺序完成,session 保持可查询与既有通用取消。
        if self.implementation_drifted()
            || self.recovery_model_binding_drifted(
                summary.as_ref().map(|(submission, _)| submission.as_ref()),
                recall.as_ref(),
                resume.as_ref(),
            )?
        {
            return Err(Error::new("implementation-incompatible", 409));
        }
        self.check("execute")?;
        if let Some((submission, record)) = summary {
            self.resume_summary(submission, record);
            return Ok(true);
        }
        if let Some(pending_recall) = recall {
            self.resume_recall(pending_recall)?;
            return Ok(true);
        }
        let resumed = match resume {
            Some(resume) => resume.run(self)?,
            None => false,
        };
        // 放行之后才续行 blocked:拒绝或无法确认时除到期收尾外零写入。
        if self.resume_blocked()? {
            return Ok(true);
        }
        if !resumed && self.channel.is_interactive() {
            return self.pump();
        }
        Ok(resumed)
    }

    /// 收尾后只核对本次续行仍可使用的冻结请求。目录解析会读 registration，
    /// 因此状态锁内只收集绑定字段，释放后再比对。
    fn recovery_model_binding_drifted(
        &self,
        summary: Option<&Submission>,
        recall: Option<&PendingRecall>,
        resume: Option<&Resume>,
    ) -> Result<bool> {
        if let Some(pending) = recall {
            let deadline = deadline_of(&self.main_turn_record(&pending.record))
                .or_else(|| deadline_of(&pending.record));
            if expired(deadline.as_deref()) {
                return Ok(false);
            }
            for position in &pending.positions {
                if position.stage != InterruptedRecallStage::Frozen {
                    continue;
                }
                let target = super::recall::target_for_key(&position.conversation_key);
                if let Ok(provider) = super::recall::carrier_provider_for(self, target)
                    && crate::core::model::selection::resolve_frozen(
                        self,
                        &position.recall_request,
                        &provider,
                    )
                    .is_err()
                {
                    return Ok(true);
                }
            }
            return Ok(false);
        }
        let continuation_route = match resume {
            Some(Resume::InterruptContinuation { latest, .. }) => Some(latest.1.clone()),
            _ => None,
        };
        let wait_input = match resume {
            Some(Resume::ResumeWait(submission)) => Some(submission.request_id.as_str()),
            _ => None,
        };
        let interrupted = summary.or(match resume {
            Some(
                Resume::ResumeWait(submission)
                | Resume::Drive(submission)
                | Resume::InterruptContinuation { submission, .. },
            ) => Some(submission.as_ref()),
            _ => None,
        });
        let mut inputs = std::collections::HashSet::new();
        let mut blocked_restarts = std::collections::HashSet::new();
        if let Some(submission) = interrupted {
            inputs.insert(submission.request_id.clone());
        }
        if summary.is_none() {
            for (request_id, submission) in self.blocked_inputs() {
                if self.channel.is_loop() && !self.active_round(&request_id) {
                    continue;
                }
                if submission.is_driving() {
                    if !crate::core::conversation::delegation::has_parked_child(self, &request_id) {
                        continue;
                    }
                } else if self.channel.is_interactive() || self.channel.kind() == "generation" {
                    blocked_restarts.insert(request_id.clone());
                }
                inputs.insert(request_id);
            }
        }
        if inputs.is_empty() {
            return Ok(false);
        }
        let summaries = match summary {
            Some(submission) => {
                crate::core::execution::pending_summary_references(self, &submission.request_id)?
            }
            None => Vec::new(),
        };

        let routes = {
            let state = self.lock();
            let records = state.journal.records();
            let current = records.get("current");
            inputs.retain(|id| {
                let Some(input) = state.input(id) else {
                    return false;
                };
                let awaiting = state.awaits_recovery(input)
                    && state
                        .recovering
                        .as_ref()
                        .is_some_and(|pending| pending.request_id == *id);
                if !(awaiting || self.blocked_checkpoint(&state, input, current))
                    || expired(input["deadlineAt"].as_str())
                {
                    return false;
                }
                match input["turnId"].as_str().and_then(|id| state.turns.get(id)) {
                    Some(turn) => {
                        stopped_turn(state.stop.as_ref(), turn).is_none()
                            && !expired(turn["deadlineAt"].as_str())
                    }
                    None => stopped_terminal(state.stop.as_ref(), input).is_none(),
                }
            });
            let mut latest_answers = std::collections::HashSet::new();
            let requests: Vec<_> = state
                .journal
                .order()
                .iter()
                .rev()
                .filter_map(|record_id| {
                    let reference = record_id.strip_prefix("request:")?;
                    let request = records.get(record_id)?;
                    let owner = &request["owner"];
                    let id = owner["submissionId"].as_str()?;
                    if !inputs.contains(id) {
                        return None;
                    }
                    let latest_answer = blocked_restarts.contains(id)
                        && self.recovery_carrier_answer(&state, id, request)
                        && latest_answers.insert(id);
                    if request["result"].is_object()
                        || (request.get("modelBindingHash").is_none()
                            && !(latest_answer && Self::known_legacy_route(request)))
                    {
                        return None;
                    }
                    let turn_open = owner["turnId"].as_str().is_none_or(|id| {
                        state.turns.get(id).is_some_and(|turn| {
                            matches!(turn["status"].as_str(), Some("running" | "blocked"))
                                && !expired(turn["deadlineAt"].as_str())
                        })
                    });
                    let summary_can_resume = request["purpose"] != "summary"
                        || summaries.iter().any(|summary| summary == reference);
                    // ResumeWait 重建 child 的挂起等待或收尾；它从不续发 child 的旧请求。
                    let interrupted_child = wait_input == Some(id)
                        && owner["conversationKey"]
                            .as_str()
                            .is_some_and(|key| key.starts_with(super::state::CHILD_PREFIX));
                    (turn_open
                        && summary_can_resume
                        && !interrupted_child
                        && !(request["compactionAttempted"] == true
                            && records.contains_key(&format!("compaction:{reference}"))))
                    .then_some((reference, request))
                })
                .collect();
            if requests.is_empty() && continuation_route.is_none() {
                return Ok(false);
            }
            let attempts = select_attempts(records, state.journal.order())?;
            let mut routes = requests
                .into_iter()
                .filter(|(reference, request)| {
                    // 摘要的候选采用和剩余重试资格已经由 compaction 判定。
                    if request["purpose"] == "summary" {
                        return true;
                    }
                    attempts
                        .iter()
                        .filter(|attempt| attempt.request_reference == *reference)
                        .max_by_key(|attempt| attempt.number)
                        .is_none_or(|attempt| {
                            if records
                                .contains_key(&format!("interrupt:{reference}:{}", attempt.number))
                            {
                                return false;
                            }
                            match attempt.value["status"].as_str() {
                                Some("pending") => true,
                                Some("failed") => matches!(
                                    attempt.value["error"]["code"].as_str(),
                                    Some("authorization-unavailable" | "stop-unknown")
                                ),
                                _ => false,
                            }
                        })
                })
                .map(|(_, request)| {
                    let mut route =
                        json!({"model": request["model"], "wireModel": request["wireModel"]});
                    if let Some(hash) = request.get("modelBindingHash") {
                        route["modelBindingHash"] = hash.clone();
                    }
                    route
                })
                .collect::<Vec<_>>();
            if let Some(ref request) = continuation_route {
                let mut route =
                    json!({"model": request["model"], "wireModel": request["wireModel"]});
                if let Some(hash) = request.get("modelBindingHash") {
                    route["modelBindingHash"] = hash.clone();
                }
                routes.push(route);
            }
            routes
        };
        Ok(routes.iter().any(|route| {
            let Some(frozen) = route.get("modelBindingHash") else {
                // 旧主轮会重建请求，先用原执行位置的 Provider 核对冻结 key 和 wire。
                return crate::core::model::selection::resolve_frozen(self, route, self.provider())
                    .is_err();
            };
            let model = route["model"].as_str().unwrap_or_default();
            let Ok(bound) = self.resolve_bound_model(model) else {
                return true;
            };
            let current = crate::definitions::provider::model_binding_hash(
                model,
                &bound.provider,
                &bound.entry,
            );
            frozen.as_str() != Some(current.as_str())
        }))
    }

    /// 旧记录只认即将从 blocked 重驱的普通主轮或单次生成。
    fn recovery_carrier_answer(&self, state: &SessionState, id: &str, request: &Value) -> bool {
        if request["origin"] != state.kind.origin()
            || request
                .get("purpose")
                .is_some_and(|purpose| purpose != "answer")
        {
            return false;
        }
        let owner = &request["owner"];
        if self.channel.is_interactive() {
            owner["conversationKey"] == crate::core::conversation::RECORD_KEY
                && owner["turnId"].as_str().is_some_and(|turn_id| {
                    state
                        .input(id)
                        .is_some_and(|input| input["turnId"] == turn_id)
                        && state.turns.get(turn_id).is_some_and(|turn| {
                            turn["requestId"] == id && turn["status"] == "blocked"
                        })
                })
        } else {
            owner.get("turnId").is_none() && owner.get("conversationKey").is_none()
        }
    }

    fn known_legacy_route(request: &Value) -> bool {
        request["model"]
            .as_str()
            .is_some_and(|model| crate::definitions::split_model(model).is_ok())
            && request["wireModel"]
                .as_str()
                .is_some_and(|wire| !wire.is_empty())
    }

    /// 按 channel kind 选择恢复的收尾段。
    fn settle_recovering(self: &Arc<Self>) -> Result<Option<Resume>> {
        if self.channel.is_loop() {
            super::r#loop::settle(self)
        } else if self.channel.is_workflow() {
            workflow::settle(self)
        } else {
            self.settle_interrupted()
        }
    }

    /// 等待恢复的输入是否留下已提交未完成的摘要。
    ///
    /// 已保存的停止决定与已到期限保持既有收尾,已采用或被后续请求取代的位置
    /// 不再开放;命中时这次恢复改道去续做那次摘要,而不是把输入收成丢失的答案。
    fn interrupted_summary(&self) -> Result<Option<(Arc<Submission>, Value)>> {
        let Some(submission) = self.lock().recovering.clone() else {
            return Ok(None);
        };
        let request_id = submission.request_id.clone();
        let record = self
            .record(&request_id)
            .ok_or_else(|| Error::new("corrupt-session", 503))?;
        let stopped = stopped_terminal(self.lock().stop.as_ref(), &record).is_some();
        let deadline = deadline_of(&self.main_turn_record(&record));
        if stopped || expired(deadline.as_deref()) {
            return Ok(None);
        }
        if unfinished(self, &request_id, None)?.is_empty() {
            return Ok(None);
        }
        Ok(Some((submission, record)))
    }

    /// 等待恢复或 blocked 的输入是否留下可续做的召回辅助合成位置(第 2 / 第 4 行)。
    fn interrupted_recall(&self) -> Result<Option<PendingRecall>> {
        let blocked = self.blocked_inputs();
        interrupted_recall(self, &blocked)
    }

    /// 把中断或 blocked 的召回合成位置交给异步恢复任务。
    fn resume_recall(self: &Arc<Self>, pending: PendingRecall) -> Result<()> {
        let request_id = pending.submission.request_id.clone();
        if pending.from_blocked {
            super::selection::authorize_selected(self, &pending.record)?;
            if self.channel.is_interactive() {
                let turn = pending.record["turnId"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned();
                super::interactive::reopen_turn(self, &turn)?;
            } else {
                self.reopen_input(&request_id)?;
            }
            pending.submission.reopen();
        }
        {
            let mut state = self.lock();
            if state
                .recovering
                .as_ref()
                .is_some_and(|rec| rec.request_id == request_id)
            {
                state.recovering.take();
            }
        }
        pending.submission.attach();
        let session = Arc::clone(self);
        tokio::spawn(async move { session.recover_recall(pending).await });
        Ok(())
    }

    /// 完成第 2 行首次派发或第 4 行单次配对,随后继续所属 conversation。
    async fn recover_recall(self: &Arc<Self>, pending: PendingRecall) {
        let request_id = pending.submission.request_id.clone();
        let submission = Arc::clone(&pending.submission);
        match resume_interrupted_recall(self, &pending).await {
            Ok(RecallResumeOutcome::Stopped) => {
                submission.settle();
            }
            Ok(RecallResumeOutcome::Blocked) => {
                let _ = self.block_input(&submission, &request_id, "authorization-unavailable");
                submission.settle();
            }
            Ok(RecallResumeOutcome::Failed(code)) => {
                let _ = self.fail_input(&submission, &request_id, &code, Finalize::Judged, None);
                submission.settle();
            }
            Err(error) => {
                let _ = self.fail_input(
                    &submission,
                    &request_id,
                    &error.code,
                    Finalize::Judged,
                    error.details.as_ref(),
                );
                submission.settle();
            }
            Ok(RecallResumeOutcome::Paired) => {
                let mut seen = std::collections::BTreeSet::new();
                let mut child_keys = Vec::new();
                let mut has_root_carrier = false;
                for pos in &pending.positions {
                    if !seen.insert(pos.conversation_key.clone()) {
                        continue;
                    }
                    if pos.conversation_key.starts_with(super::state::CHILD_PREFIX) {
                        child_keys.push(pos.conversation_key.clone());
                    } else {
                        has_root_carrier = true;
                    }
                }
                for key in child_keys {
                    if self.closing() || self.input_settled(&request_id) {
                        submission.settle();
                        return;
                    }
                    crate::core::conversation::delegation::continue_child_plain(
                        self,
                        &pending.record,
                        &key,
                    )
                    .await;
                }
                if self.closing() || self.input_settled(&request_id) {
                    submission.settle();
                    return;
                }
                if has_root_carrier {
                    drive(self, &submission, &request_id, None).await;
                    return;
                }
                if self
                    .blocked_inputs()
                    .iter()
                    .any(|(blocked, _)| blocked == &request_id)
                {
                    self.lock().recovering = Some(submission);
                    return;
                }
                self.lock().recovering = Some(Arc::clone(&submission));
                let outcome = self.settle_recovering().and_then(|resume| {
                    self.check("execute")?;
                    match resume {
                        Some(resume) => resume.run(self),
                        None => Ok(false),
                    }
                });
                let Ok(resumed) = outcome else {
                    submission.settle();
                    return;
                };
                if matches!(self.resume_blocked(), Ok(true) | Err(_)) {
                    submission.settle();
                    return;
                }
                if !resumed && self.channel.is_interactive() {
                    let _ = self.pump();
                }
                submission.settle();
            }
        }
    }

    /// 把中断输入交给摘要续做任务。
    ///
    /// 任务在本次调用已经通过的 `execute` 门之后运行,续做在发送前复核同一门
    /// 与来源授权;它带着原 Submission,所以 `close` 像对待任何驱动一样取消它,
    /// 它发布的终态就是 `wait()` 返回的结果。运行期间这条输入不再占着待恢复
    /// 槽位——重复调用不会在同一位置上二次收尾。
    fn resume_summary(self: &Arc<Self>, submission: Arc<Submission>, record: Value) {
        self.lock().recovering.take();
        submission.attach();
        let session = Arc::clone(self);
        tokio::spawn(async move { session.recover_summary(submission, record).await });
    }

    /// 续做中断摘要,再按既有收尾收束输入。
    ///
    /// 机会用尽就是这个中断轮本会得到的预算失败;其余情形——采用成功、续做被
    /// 拒绝或位置已被取代——把输入交回没有压缩时它本会走的同一条收尾路径,
    /// 此时采用的块已经存在。
    async fn recover_summary(self: Arc<Self>, submission: Arc<Submission>, record: Value) {
        let request_id = submission.request_id.clone();
        let deadline = deadline_of(&self.main_turn_record(&record));
        let verdict = resume_interrupted(&self, &submission, &request_id, deadline.as_deref())
            .await
            .unwrap_or(None);
        let mut resumed = false;
        if verdict == Some(Resumed::Budget) {
            // 本轮自己会以同一 code 失败:中断收尾标记让队列按判定处置。
            let _ = self.fail_input(
                &submission,
                &request_id,
                "context-budget",
                Finalize::Judged,
                None,
            );
        } else {
            // 采用之后的续行先落在位置自己的 carrier 上:委派 child 的 replacement
            // 在原 conversation/turn 上派发,child 以自己的终态收束并经既有通知唤醒
            // 父 observe。派发之前它先处置自己的子树,所以 child 结束时的 join 不再
            // 等一个无人驱动的后代。
            self.continue_children(&record).await;
            // 续行期间的不可确认可以把这个位置重新交回检查点(child 又一次
            // 不可确认):保留原位置等下次获准恢复,不把它收成终态。
            if self
                .blocked_inputs()
                .iter()
                .any(|(blocked, _)| blocked == &request_id)
            {
                self.lock().recovering = Some(submission);
                return;
            }
            self.lock().recovering = Some(Arc::clone(&submission));
            let outcome = self.settle_recovering().and_then(|resume| {
                self.check("execute")?;
                match resume {
                    Some(resume) => resume.run(&self),
                    None => Ok(false),
                }
            });
            let Ok(value) = outcome else {
                submission.settle();
                return;
            };
            resumed = value;
        }
        if matches!(self.resume_blocked(), Ok(true) | Err(_)) {
            submission.settle();
            return;
        }
        if !resumed && self.channel.is_interactive() {
            let _ = self.pump();
        }
        submission.settle();
    }

    /// 继续本输入已采纳 replacement、仍待派发的委派 child。
    ///
    /// 每个位置都带着自己的 conversation,由那条 conversation 自己的驱动续行:child
    /// 在自己的 conversation/turn 上派发 replacement 并以自己的终态收束。主 turn 与
    /// 调查采用之后仍按各自的既有收尾,不由这里派发;位置读取失败不改变既有收尾,
    /// 输入照旧沿自己的收尾路径结清。
    async fn continue_children(self: &Arc<Self>, record: &Value) {
        let request_id = record["requestId"].as_str().unwrap_or_default().to_owned();
        let Ok(positions) = continuations(self, &request_id) else {
            return;
        };
        for position in positions {
            crate::core::conversation::delegation::continue_child(
                self,
                record,
                &position.conversation,
                &position.reference,
                &position.request,
            )
            .await;
        }
    }

    /// interactive/generation 恢复的收尾段:不可续行的中断现在收尾,无论门
    /// 裁决如何;它欠的队首启动属于续行([`Resume::PumpQueue`]),等门放行。
    /// 挂起在 observe(wait) 的 turn 不收尾:保持原状,获准的 recover 复活它
    /// ——期限先判,已过原期限的等待不可复活,沿既有 deadline 路径收尾。
    ///
    /// 收尾只落纯持久事实(design-f12 D3):已保存停止决定优先;中断输入先判
    /// 自己的原期限——到期沿既有期限路径以 `deadline` 收尾,未到期则先读这一轮
    /// 自己已经判定的失败(失败 attempt 已落盘而终态未提交),命中就带着它的
    /// `code` 与允许的诊断重放,只有真的没人判过才是 `result-unknown`。
    /// interactive 在收尾后只丢弃过期队首,不晋升、不驱动、不重装调度,存活队首
    /// 原地等待获准续行的 pump。
    fn settle_interrupted(self: &Arc<Self>) -> Result<Option<Resume>> {
        // 只读发现中断;清槽发生在收尾或获准的续行内:被拒的 recover 不消耗
        // 中断,原输入保持恢复资格,获准后再次调用恢复同一输入。
        let recovering = self.lock().recovering.clone();
        let Some(submission) = recovering else {
            // 无中断工作的早退(停止终态已存、晋升前崩溃等)同样完成收尾段的
            // 纯事实处置:只丢弃已过期的队首,不晋升、不派发,门语义不变。
            self.discard_expired_heads()?;
            return Ok(None);
        };
        let request_id = submission.request_id.clone();
        let record = self
            .record(&request_id)
            .ok_or_else(|| Error::new("corrupt-session", 503))?;
        let (stopped, turn_id_opt, last_intr_ref) = {
            let state = self.lock();
            let turn_id_opt = record["turnId"].as_str().map(str::to_owned);
            let stopped = match turn_id_opt.as_deref().and_then(|tid| state.turns.get(tid)) {
                Some(turn) => stopped_turn(state.stop.as_ref(), turn).is_some(),
                None => stopped_terminal(state.stop.as_ref(), &record).is_some(),
            };
            let last_intr_ref = turn_id_opt
                .as_deref()
                .and_then(|tid| last_interrupt_of_turn(&state, tid))
                .and_then(|inp| inp["interrupt"]["requestRef"].as_str())
                .map(str::to_owned);
            (stopped, turn_id_opt, last_intr_ref)
        };
        // 期限先于打断续采与等待复活判定:过期的输入不可复活。
        let expired = expired(deadline_of(&self.main_turn_record(&record)).as_deref());
        if !stopped
            && !expired
            && self.channel.is_interactive()
            && let Some(ref turn_id) = turn_id_opt
        {
            let intr_state = {
                let state = self.lock();
                if let Some(intr) = last_interrupt_of_turn(&state, turn_id) {
                    let old_ref = intr["interrupt"]["requestRef"]
                        .as_str()
                        .ok_or_else(|| Error::new("corrupt-session", 503))?
                        .to_owned();
                    let intr_id = intr["requestId"]
                        .as_str()
                        .ok_or_else(|| Error::new("corrupt-session", 503))?
                        .to_owned();
                    let latest = super::admission::latest_main_answer(&state, turn_id)
                        .ok_or_else(|| Error::new("corrupt-session", 503))?;
                    Some((intr_id, old_ref, latest))
                } else {
                    None
                }
            };
            if let Some((interrupt_request_id, old_ref, latest)) = intr_state {
                return Ok(Some(Resume::InterruptContinuation {
                    submission,
                    turn_id: turn_id.clone(),
                    interrupt_request_id,
                    old_ref,
                    latest,
                }));
            }
        }
        if !stopped && !expired && self.resumable(&record)? {
            return Ok(Some(Resume::ResumeWait(submission)));
        }
        // 未到期的中断先读这一轮自己已经判定的失败:失败 attempt 已落盘而终态
        // 未提交时,恢复重放那个判定,而不是把已判过的结局改写成「没人判过」。
        // 诊断与 code 都读自同一条记录,所以既不重新派发也不重新推导原因。
        let judged = if expired {
            None
        } else {
            let state = self.lock();
            judged_failure(
                state.journal.records(),
                state.journal.order(),
                &request_id,
                record["turnId"].as_str(),
                self.channel
                    .is_interactive()
                    .then_some(crate::core::conversation::RECORD_KEY),
            )?
        };
        self.lock().recovering.take();
        if let Some(ref old_ref) = last_intr_ref {
            self.settle_interrupted_attempt(old_ref)?;
        }
        let (code, details) = match judged {
            Some(verdict) => (verdict.code, verdict.details),
            // 已过原期限按既有期限路径收尾:期限是比本轮判定更早成立的决定。
            None if expired => ("deadline".to_owned(), None),
            None => ("result-unknown".to_owned(), None),
        };
        if self.channel.is_interactive() {
            self.settle_interrupted_turn(&submission, &request_id, &code, details.as_ref())?;
        } else {
            self.fail_input(
                &submission,
                &request_id,
                &code,
                Finalize::Interrupted,
                details.as_ref(),
            )?;
        }
        // 已保存的停止决定要求保留队列时,这次收尾没有丢弃它们:获准续行的
        // pump 提升队首,别把保留的输入留在无人推进的状态。丢弃过队列时提升
        // 自然找不到队首,所以这里不按选择分支。
        Ok(Some(Resume::PumpQueue))
    }

    /// blocked 检查点的收尾:停止决定按原因收尾,到期按 deadline 收尾,其余保持。
    ///
    /// 这一段在门裁决之前,和中断收尾一样只落已有决定。活着的检查点不在这里动。
    fn settle_blocked(self: &Arc<Self>) -> Result<()> {
        let blocked = self.blocked_inputs();
        for (request_id, submission) in blocked {
            let record = self
                .record(&request_id)
                .ok_or_else(|| Error::new("corrupt-session", 503))?;
            if self.channel.is_interactive() {
                self.settle_blocked_turn(&submission, &request_id, &record)?;
            } else {
                self.settle_blocked_input(&submission, &request_id, &record)?;
            }
        }
        Ok(())
    }

    /// 一条 interactive blocked turn 的收尾。
    fn settle_blocked_turn(
        self: &Arc<Self>,
        submission: &Submission,
        request_id: &str,
        record: &Value,
    ) -> Result<()> {
        let turn = record["turnId"].as_str().unwrap_or_default().to_owned();
        let current = self.lock().turns.get(&turn).cloned().unwrap_or_default();
        if current["status"] != "blocked" {
            return Ok(());
        }
        if stopped_turn(self.lock().stop.as_ref(), &current).is_some() {
            return self.settle_interrupted_turn(submission, request_id, "cancelled", None);
        }
        if expired(deadline_of(&self.main_turn_record(record)).as_deref()) {
            return self.settle_interrupted_turn(submission, request_id, "deadline", None);
        }
        Ok(())
    }

    /// 一条 generation/workflow/loop blocked 输入的收尾。
    fn settle_blocked_input(
        self: &Arc<Self>,
        submission: &Submission,
        request_id: &str,
        record: &Value,
    ) -> Result<()> {
        if record["status"] != "blocked" {
            return Ok(());
        }
        let stopped = stopped_terminal(self.lock().stop.as_ref(), record);
        if let Some(terminal) = stopped {
            return self.close_blocked_input(submission, request_id, terminal);
        }
        if expired(deadline_of(record).as_deref()) {
            let mut terminal = record.clone();
            terminal["status"] = json!("failed");
            terminal["code"] = json!("deadline");
            terminal["failedAt"] = json!(now());
            terminal.as_object_mut().map(|object| {
                object.remove("blockedAt");
            });
            return self.close_blocked_input(submission, request_id, terminal);
        }
        Ok(())
    }

    /// 替换一条 blocked 输入:workflow/loop 同批闭合调查且不重装定时器。
    fn close_blocked_input(
        &self,
        submission: &Submission,
        request_id: &str,
        terminal: Value,
    ) -> Result<()> {
        if self.channel.is_flow() {
            return workflow::close_blocked(self, submission, request_id, terminal);
        }
        let mut state = self.lock();
        if state
            .input(request_id)
            .is_none_or(|record| record["status"] != "blocked")
        {
            return Ok(());
        }
        let changes = vec![change(input_id(request_id), terminal.clone())];
        state.append(&changes)?;
        state.apply_records(&changes);
        submission.finish(submission_view(&terminal, None));
        Ok(())
    }

    /// 当前分支上仍是 blocked 检查点的输入。
    fn blocked_inputs(&self) -> Vec<(String, Arc<Submission>)> {
        let state = self.lock();
        let current = state.journal.records().get("current").cloned();
        state
            .inputs
            .iter()
            .filter(|(_, record)| self.blocked_checkpoint(&state, record, current.as_ref()))
            .filter_map(|(request_id, _)| {
                state
                    .submissions
                    .get(request_id)
                    .cloned()
                    .map(|submission| (request_id.clone(), submission))
            })
            .collect()
    }

    /// 一条输入是不是可续行的 blocked 检查点。
    ///
    /// workflow 只认当前分支。interactive 的检查点在 turn 上,输入本身保持投递态。
    fn blocked_checkpoint(
        &self,
        state: &SessionState,
        record: &Value,
        current: Option<&Value>,
    ) -> bool {
        if self.channel.is_workflow() {
            let branch = current.and_then(|current| current["branchId"].as_str());
            if record["branchId"].as_str() != branch {
                return false;
            }
        }
        if self.channel.is_interactive() {
            return matches!(record["status"].as_str(), Some("accepted" | "included"))
                && record["turnId"]
                    .as_str()
                    .and_then(|turn| state.turns.get(turn))
                    .is_some_and(|turn| {
                        turn["status"] == "blocked" && turn["requestId"] == record["requestId"]
                    });
        }
        record["status"] == "blocked"
    }

    /// 放行后按 kind 续行 blocked 检查点。
    ///
    /// generation 重发同一冻结请求;interactive 续原 turn;workflow 从原检查点续;
    /// loop 只续活动轮,调度级受阻没有活动轮时保持不动。检查点自己的驱动仍在运行时
    /// 这次 block 不是由它抬起的:那是委派 child 的完成门把不可确认交给创建它的输入,
    /// 续行只重开该位置并重新驱动停车 child([`Self::reopen_parked`]),挂起在等待里
    /// 的原驱动仍由那个 child 的终态唤醒。驱动仍在跑却没有这样的 child 时位置还在
    /// 自己手里:不重开也不另起第二条驱动,那次运行结束时照常发布它自己的终态。
    fn resume_blocked(self: &Arc<Self>) -> Result<bool> {
        let mut resumed = false;
        for (request_id, submission) in self.blocked_inputs() {
            let record = self
                .record(&request_id)
                .ok_or_else(|| Error::new("corrupt-session", 503))?;
            if self.channel.is_loop() && !self.active_round(&request_id) {
                continue;
            }
            if submission.is_driving() {
                if !crate::core::conversation::delegation::has_parked_child(self, &request_id) {
                    continue;
                }
                self.reopen_parked(&submission, &request_id, &record)?;
                resumed = true;
                continue;
            }
            let resume_ref = if self.channel.kind() == "generation" {
                match self.frozen_answer_ref(&request_id)? {
                    Some(reference) => Some(reference),
                    None => continue,
                }
            } else {
                None
            };
            super::selection::authorize_selected(self, &record)?;
            if self.channel.is_interactive() {
                let turn = record["turnId"].as_str().unwrap_or_default().to_owned();
                let (turn_resume, claimed, unknown_after_send) = {
                    let state = self.lock();
                    if let Some(intr) = last_interrupt_of_turn(&state, &turn) {
                        let old_ref = intr["interrupt"]["requestRef"].as_str().unwrap_or_default();
                        let intr_id = intr["requestId"].as_str().unwrap_or_default();
                        let latest = super::admission::latest_main_answer(&state, &turn);
                        let claimed = state
                            .turns
                            .get(&turn)
                            .is_some_and(|t| t["resumeAfterInterrupt"].as_str() == Some(intr_id));
                        let frozen = latest.filter(|(r, _)| r != old_ref);
                        let mut unknown = false;
                        if let Some((ref f_ref, ref f_rec)) = frozen {
                            let records = state.journal.records();
                            let count =
                                crate::core::execution::next_attempt_number_in(records, f_ref) - 1;
                            let declared = state
                                .messages
                                .iter()
                                .any(|m| m["responseRef"].as_str() == Some(f_ref.as_str()));
                            let auth_unknown = select_attempts(records, state.journal.order())?
                                .into_iter()
                                .filter(|a| a.request_reference == f_ref)
                                .max_by_key(|a| a.number)
                                .is_some_and(|a| {
                                    a.value["status"] == "failed"
                                        && a.value["error"]["code"] == "authorization-unavailable"
                                });
                            if count > 0
                                && !auth_unknown
                                && (!f_rec["result"].is_object() || declared)
                            {
                                unknown = true;
                            }
                        }
                        (frozen, claimed && !unknown, unknown)
                    } else {
                        (None, false, false)
                    }
                };
                super::interactive::reopen_turn(self, &turn)?;
                if unknown_after_send && !self.resumable(&record)? {
                    self.fail_turn(
                        &submission,
                        &request_id,
                        "result-unknown",
                        Finalize::Judged,
                        None,
                    )?;
                    resumed = true;
                    continue;
                }
                submission.reopen();
                start_turn(self, &submission, &request_id, turn_resume, claimed);
                resumed = true;
                continue;
            }
            self.reopen_input(&request_id)?;
            submission.reopen();
            start_ref(self, &submission, &request_id, resume_ref.as_deref());
            resumed = true;
        }
        Ok(resumed)
    }

    /// 重开一个由委派 child 的完成门抬起的检查点,并重新驱动那个 child。
    ///
    /// 这条输入自己的驱动挂在等那个 child 的 join 上,所以重开位置并重新驱动 child
    /// 就是整个续行:原驱动从自己的等待里醒来接着跑,不会在它旁边另起第二条输入
    /// 驱动。调用方已经过了 `execute` 门;来源在这里重查一次,其后的每次写入仍各自
    /// 复核授权。
    fn reopen_parked(
        self: &Arc<Self>,
        submission: &Arc<Submission>,
        request_id: &str,
        record: &Value,
    ) -> Result<()> {
        super::selection::authorize_selected(self, record)?;
        if self.channel.is_interactive() {
            let turn = record["turnId"].as_str().unwrap_or_default().to_owned();
            super::interactive::reopen_turn(self, &turn)?;
        } else {
            self.reopen_input(request_id)?;
        }
        submission.reopen();
        crate::core::conversation::delegation::resume_parked(self, record, request_id);
        Ok(())
    }

    /// loop 调度的活动轮是不是这条输入。
    fn active_round(&self, request_id: &str) -> bool {
        self.lock()
            .schedule
            .as_ref()
            .is_some_and(|schedule| schedule["active"].as_str() == Some(request_id))
    }

    /// 把一条 blocked 输入写回 accepted,期限不动,不重装定时器。
    fn reopen_input(&self, request_id: &str) -> Result<()> {
        let mut state = self.lock();
        let Some(mut record) = state.input(request_id).cloned() else {
            return Err(Error::new("corrupt-session", 503));
        };
        if record["status"] != "blocked" || self.closing() {
            return Ok(());
        }
        record["status"] = json!("accepted");
        record.as_object_mut().map(|object| {
            object.remove("code");
            object.remove("blockedAt");
        });
        let changes = vec![change(input_id(request_id), record)];
        state.append(&changes)?;
        state.apply_records(&changes);
        Ok(())
    }

    /// generation 输入那条直接回答的冻结请求引用。
    ///
    /// 同一输入有两条直接回答请求是会话损坏。没有冻结请求时不续行。
    fn frozen_answer_ref(&self, request_id: &str) -> Result<Option<String>> {
        let state = self.lock();
        let mut found = None;
        for (id, request) in state.journal.records() {
            let Some(reference) = id.strip_prefix("request:") else {
                continue;
            };
            let owner = &request["owner"];
            if owner["submissionId"] != request_id || owner.get("conversationKey").is_some() {
                continue;
            }
            let purpose = request["purpose"].as_str();
            if purpose.is_some_and(|purpose| purpose != "answer") {
                continue;
            }
            if found.is_some() {
                return Err(Error::new("corrupt-session", 503));
            }
            found = Some(reference.to_owned());
        }
        Ok(found)
    }

    /// 一个被打断的 interactive turn 是否从它的挂起等待续跑。
    ///
    /// 尾部仍挂起的 observe(wait) 调用就是该 turn 的已提交位置:它的模型轮
    /// 已闭合(工具批存在),等待从原 ToolCall 重建;其余中断点一律
    /// `result-unknown` 收尾。调用方先判原期限:已到期的等待不进本判定,
    /// 沿 deadline 路径收尾。
    fn resumable(&self, record: &Value) -> Result<bool> {
        if !self.channel.is_interactive() {
            return Ok(false);
        }
        let Some(turn) = record["turnId"].as_str() else {
            return Ok(false);
        };
        if crate::core::conversation::delegation::suspended_wait(self, Target::Main, turn).is_some()
        {
            return Ok(true);
        }
        crate::core::conversation::delegation::resumable_handoff(self, Target::Main, turn)
    }

    /// 以成功收尾一条 generation 输入。
    pub(crate) fn complete_input(
        &self,
        submission: &Submission,
        request_id: &str,
        output: Value,
    ) -> Result<()> {
        self.complete_input_qualified(submission, request_id, output, &now(), |_| Ok(()), || {})
    }

    /// workflow 成功沿原终态协议提交；调用方先持 invocation gate，资格回调纯检查。
    ///
    /// `committed` 只在 append 与纯镜像成功后调用，用来设置进度并释放 gate，
    /// 之后才允许 loop 的原 rearm 调用宿主时钟与 timer。
    pub(crate) fn complete_input_qualified(
        &self,
        submission: &Submission,
        request_id: &str,
        output: Value,
        at: &str,
        qualify: impl FnOnce(&SessionState) -> Result<()>,
        committed: impl FnOnce(),
    ) -> Result<()> {
        let Some(record) = self.record(request_id) else {
            return Err(Error::new("corrupt-session", 503));
        };
        let mut terminal = record;
        terminal["status"] = json!("completed");
        terminal["output"] = output;
        terminal["completedAt"] = json!(at);
        self.publish_terminal_qualified(submission, request_id, terminal, at, qualify, committed)
    }

    /// 以失败收尾一条输入:interactive 同批处置 followUp 并退化未 claim steer。
    ///
    /// `finalize` 只对 interactive 有意义,原样交给那条 turn 的收尾:执行链的
    /// 失败是服务自己的判定,`recover` 的 `result-unknown` 是崩溃丢掉的结局,
    /// 两者对已保存 `queue` 选择的适用范围不同(见
    /// [`keeps_queue`](super::state::keeps_queue))。其他 kind 的失败终态写在
    /// 输入上,没有队列级联可判。
    pub(crate) fn fail_input(
        self: &Arc<Self>,
        submission: &Submission,
        request_id: &str,
        code: &str,
        finalize: Finalize,
        details: Option<&Value>,
    ) -> Result<()> {
        if self.channel.is_interactive() {
            return self.fail_turn(submission, request_id, code, finalize, details);
        }
        if self.channel.is_flow() {
            return workflow::fail_input(self, submission, request_id, code, details);
        }
        let Some(record) = self.record(request_id) else {
            return Err(Error::new("corrupt-session", 503));
        };
        let mut terminal = record;
        terminal["status"] = json!("failed");
        terminal["code"] = json!(code);
        terminal["failedAt"] = json!(now());
        // 与失败 attempt 同一道门:只有允许的 upstream token 形状会落盘,调用方
        // 传原始 `error.details`(例如 2xx 非 SSE 的 `{status, code?}`)不扩大记录。
        if let Some(diagnostics) = crate::core::model::public_diagnostics(details) {
            terminal["details"] = diagnostics;
        }
        self.publish_terminal(submission, request_id, terminal)
    }

    /// 提交一个终态 input 记录并发布投影;关闭或已收尾时不再写入或覆盖。
    ///
    /// 只拒绝**已经写过终态**的那条记录:一条已保存的停止决定不让这里变成空操作
    /// ——它点名自己的输入,于是停在"决定已存、终态未写"(崩溃窗口)的输入仍以
    /// 自己的 `cancelled` 收尾,而不是把等待方留在永远不会结算的位置。`cancelled`
    /// 由 [`stopped_terminal`] 在提交前改写产生,所以迟到的成功或失败也不会盖过
    /// 那个决定。
    ///
    /// 最终关闭门与 begin_close 共用 state 锁，且保留 qualify 错误优先；
    /// 关闭先行不调用 committed、不发布投影或 rearm，已采用响应保持原事实。
    ///
    /// 一条 loop 轮在**同一批**里带上它留下的调度 revision,因此重放永远不会
    /// 出现"轮已收尾而调度仍指向它"。
    pub(crate) fn publish_terminal(
        &self,
        submission: &Submission,
        request_id: &str,
        record: Value,
    ) -> Result<()> {
        self.publish_terminal_qualified(submission, request_id, record, &now(), |_| Ok(()), || {})
    }

    fn publish_terminal_qualified(
        &self,
        submission: &Submission,
        request_id: &str,
        record: Value,
        at: &str,
        qualify: impl FnOnce(&SessionState) -> Result<()>,
        committed: impl FnOnce(),
    ) -> Result<()> {
        let mut state = self.lock();
        qualify(&state)?;
        if self.closing() || state.input(request_id).is_none_or(settled_record) {
            return Ok(());
        }
        let record = stopped_terminal(state.stop.as_ref(), &record).unwrap_or(record);
        let mut changes = vec![change(input_id(request_id), record.clone())];
        changes.extend(super::r#loop::terminal_changes_at(&state, &record, at));
        state.append(&changes)?;
        state.apply_records(&changes);
        committed();
        submission.finish(submission_view(&record, None));
        if changes
            .iter()
            .any(|change| change["id"] == schedule::LOOP_KEY)
        {
            state.rearm();
        }
        Ok(())
    }

    /// 把一次访问描述交给宿主授权回调。
    pub(crate) fn check(&self, action: &str) -> Result<()> {
        super::require_authority(
            &self.authorize,
            action,
            self.channel.name(),
            Some(&self.session_id),
            &self.principal,
        )
    }

    /// 新的可信 followUp 的 `submit` 门：原描述上只附加这次的提交者。
    ///
    /// 会话 principal 保持原值。重试的 `read` 与不带提交者的接纳仍走 [`Self::check`]。
    pub(crate) fn check_submit(&self, submitter: &Submitter) -> Result<()> {
        let access = json!({
            "action": "submit",
            "channel": self.channel.name(),
            "sessionId": &self.session_id,
            "principal": &self.principal,
            "submitter": {
                "namespace": &submitter.namespace,
                "id": &submitter.id,
            },
        });
        super::decide(&self.authorize, &access)
    }

    pub(crate) fn channel(&self) -> &Channel {
        &self.channel
    }

    /// 本 session 的 skill 正文。缺失的 id 由发送方当成损坏,不回目录补读。
    pub(crate) fn skill_snapshot(&self) -> &std::collections::BTreeMap<String, String> {
        &self.skill_snapshot
    }

    /// 本 session 的可发现技能目录。空表表示关闭发现。
    pub(crate) fn skill_catalog(&self) -> &super::skills::SkillCatalog {
        &self.skill_catalog
    }

    /// 对给定材料来源做一次三态当前 `read` 裁决(锁外调用)。
    pub(crate) fn source_decision(&self, sources: &[String]) -> Decision {
        if sources.is_empty() {
            return Decision::Allow;
        }
        let access = json!({
            "action": "read",
            "channel": self.channel.name(),
            "sessionId": self.session_id,
            "principal": self.principal,
            "sources": sources,
        });
        (self.authorize)(&access)
    }

    /// 本 session 的 channel kind:执行类取值由它映射(见 `SessionKind::origin`)。
    pub(crate) fn kind(&self) -> SessionKind {
        self.lock().kind
    }

    pub(crate) fn provider(&self) -> &Value {
        &self.provider
    }

    pub(crate) fn model_entry(&self) -> &Value {
        &self.model_entry
    }

    pub(crate) fn protocol(&self) -> Option<&Arc<dyn Protocol>> {
        self.protocol.as_ref()
    }

    /// interactive 主 conversation 与流程 kind 每轮调查共用的委派绑定;
    /// 未声明委派的 channel 没有。
    pub(crate) fn delegation(&self) -> Option<DelegationBinding> {
        self.registration().delegation
    }

    /// 唤醒全部等待方:终态提交后调用,等待点醒来后重读已提交事实。
    pub(crate) fn notify_waiters(&self) {
        self.wake.send_modify(|count| *count += 1);
    }

    /// 订阅等待唤醒信号;`changed()` 在下一次唤醒后返回。
    pub(crate) fn wake_watch(&self) -> watch::Receiver<u64> {
        self.wake.subscribe()
    }

    /// 所选当前路径的目标对话历史:版本捕获后在锁外复核当前读取权。
    pub(crate) fn history_of(&self, target: Target<'_>) -> Result<Vec<Value>> {
        super::history::history(self, target)
    }

    /// 同一次固定版本的已授权原文、记录首插序与模型摘要投影。
    pub(crate) fn history_context(&self, target: Target<'_>) -> Result<super::ContextHistory> {
        super::history::context(self, target)
    }

    /// ask 的最近闭合物理前缀:同一次准备中授权原文并采用该版本的摘要。
    pub(crate) fn history_context_through(
        &self,
        target: Target<'_>,
        through_index: u64,
    ) -> Result<super::ContextHistory> {
        super::history::context_through(self, target, through_index)
    }

    /// 当前路径目标对话实际引用到的已提交调用(只读派生,不授权)。
    pub(crate) fn artifact_calls(&self, target: Target<'_>) -> Result<Vec<Value>> {
        super::history::artifact_calls(self, target)
    }

    /// 委派 child 的协作取消句柄(驱动与等待点共用)。
    pub(crate) fn child_submission(&self, key: &str) -> Option<Arc<Submission>> {
        self.lock()
            .child(key)
            .map(|child| Arc::clone(&child.submission))
    }

    /// 登记一个 child 驱动任务;child 尚未登记说明记录已被移除,忽略。
    pub(crate) fn attach_child_task(&self, key: &str, task: tokio::task::JoinHandle<()>) {
        if let Some(child) = self.lock().children.get_mut(key) {
            child.task = Some(task);
        }
    }

    /// 测试中的主对话原文对照;生产读取使用 history_of 或 history_context。
    #[cfg(test)]
    pub(crate) fn history(&self) -> Result<Vec<Value>> {
        self.history_of(Target::Main)
    }

    /// 本 channel 的有效用户工具;系统工具按场景注入,不在此列。
    ///
    /// 返回副本。进行中的轮次在轮首调用一次并持有到该轮结束。
    pub(crate) fn tools(&self) -> Vec<Arc<ToolDefinition>> {
        self.registration().tools
    }

    /// 一个工具名在本 session 上声明的材料来源。
    ///
    /// 按**全部可派发的工具面**解析:channel 自己的用户工具、每个 workflow
    /// 命名配置与每个委派目标。一条已提交事实可能出自调查或 child 使用主
    /// channel 从未声明的配置工具,只按 channel 面查会让宿主看到空来源,
    /// 于是来源策略被绕过。任何派发面上都找不到这个名字时没有来源。
    pub(crate) fn declared_sources(&self, name: &str) -> Vec<String> {
        let face = self.registration();
        let mut declared: Vec<&Arc<ToolDefinition>> = face.tools.iter().collect();
        for resolved in &face.configurations {
            declared.extend(resolved.tools.iter());
        }
        if let Some(binding) = &face.delegation {
            for target in &binding.targets {
                declared.extend(target.tools.iter());
            }
        }
        declared
            .into_iter()
            .find(|tool| tool.name == name)
            .map(|tool| tool.sources.clone())
            .unwrap_or_default()
    }

    /// 一个工具调用记录的当前值。
    pub(crate) fn call(&self, call_ref: &str) -> Option<Value> {
        self.lock().call(call_ref).cloned()
    }

    /// 一条 turn 记录的当前值。
    ///
    /// 只读投影:调用方据此核对某条调用属于哪次采样,不据此改写任何事实。
    pub(crate) fn turn(&self, turn_id: &str) -> Option<Value> {
        if turn_id.is_empty() {
            return None;
        }
        self.lock().turns.get(turn_id).cloned()
    }

    /// 全部工具调用记录。生产路径在已持有的 [`SessionState`] 上直接读 `calls`；
    /// 这个克隆只留给同 crate 的单元测试。
    #[cfg(test)]
    pub(crate) fn calls(&self) -> Vec<Value> {
        self.lock().calls.values().cloned().collect()
    }

    /// 主 conversation 的 session 级 artifact 目录。
    pub(crate) fn artifacts_dir(&self) -> std::path::PathBuf {
        let journal_path = self.lock().journal.path().to_path_buf();
        artifacts_dir(&journal_path)
    }

    /// 目标对话记录里的会话身份:主 conversation 或一条隔离调查。
    pub(crate) fn conversation_id_of(&self, target: Target<'_>) -> String {
        self.lock()
            .conversation_of(target)
            .and_then(|conversation| conversation["conversationId"].as_str())
            .unwrap_or_default()
            .to_owned()
    }

    /// 固定当前路径的一条隔离调查历史。
    pub(crate) fn investigation_history(&self, key: &str) -> Result<Vec<Value>> {
        self.history_of(Target::Investigation(key))
    }

    /// 采用缓存调查候选之前，按当前路径与原 conversation 身份复核来源读取权。
    pub(crate) fn authorize_investigation(&self, key: &str) -> Result<()> {
        let record = {
            let state = self.lock();
            let entry = state
                .checkpoint
                .as_ref()
                .and_then(|workflow| checkpoint::entry(workflow, key))
                .ok_or_else(|| Error::new("invalid-workflow-call", 400))?;
            entry["conversationKey"]
                .as_str()
                .ok_or_else(|| Error::new("corrupt-session", 503))?
                .to_owned()
        };
        self.investigation_history(&record).map(|_| ())
    }

    /// 当前输入树或 continuation 固定祖先前缀中的原调用；定位不触发授权。
    pub(crate) fn workflow_call(&self, record: &Value, call_ref: &str) -> Result<Value> {
        let invalid = || Error::new("invalid-workflow-call", 400);
        let request_id = record["requestId"].as_str().ok_or_else(invalid)?;
        if let Some(call) = self.call(call_ref) {
            if call["requestId"] == request_id
                && self
                    .turn(call["turnId"].as_str().unwrap_or_default())
                    .is_some_and(|turn| turn["requestId"] == request_id)
            {
                return Ok(call);
            }
        }
        let head = record["continuation"]["head"]
            .as_str()
            .ok_or_else(invalid)?;
        let branch = record["branchId"].as_str().ok_or_else(invalid)?;
        let state = self.lock();
        let snapshot = super::history::HistorySnapshot::capture(
            &state,
            &super::MessageQuery {
                branch_id: Some(branch.to_owned()),
                head: Some(head.to_owned()),
                ..Default::default()
            },
        )?;
        let call = snapshot
            .records
            .get(&format!("call:{call_ref}"))
            .ok_or_else(invalid)?;
        let turn = snapshot
            .records
            .get(&turn_id(call["turnId"].as_str().ok_or_else(invalid)?))
            .ok_or_else(invalid)?;
        if call["requestId"].as_str().is_none() || turn["requestId"] != call["requestId"] {
            return Err(invalid());
        }
        Ok(call.clone())
    }

    /// 同一输入、同一 scoped 稳定调查历次 turn 的模型 attempt 与工具消耗。
    ///
    /// 生产读侧按各自入口读同一份快照计数:conversation 模型上限见
    /// `core::execution::tree_quota::take_model_call`,工具批见 `core/tool/batch`。
    /// 这个带锁包装只留给 session 自己的预算单元测试。
    #[cfg(test)]
    pub(crate) fn investigation_usage(
        &self,
        request_id: &str,
        key: &str,
        current_turn: &str,
    ) -> Result<(u64, u64)> {
        let state = self.lock();
        investigation_usage_of(&state, request_id, key, current_turn)
    }

    /// 本 session 驱动流程用的声明(见字段说明);非流程 kind 没有。
    pub(crate) fn flow(&self) -> Option<&WorkflowChannel> {
        self.flow.as_ref()
    }

    /// 按名字解析一个 workflow 命名配置;未声明的名字是无效调用。
    pub(crate) fn workflow_configuration(&self, name: &str) -> Result<ResolvedConfiguration> {
        self.resolved_configuration(name)
            .ok_or_else(|| Error::new("invalid-workflow-call", 400))
    }

    /// 按名字复制一份 workflow 命名配置的绑定。
    ///
    /// 公开的 `configuration()` 是配置视图(D1),因此绑定解析用这个明确的名字,
    /// 不给同一概念留两个入口。
    pub(crate) fn resolved_configuration(&self, name: &str) -> Option<ResolvedConfiguration> {
        self.registration()
            .configurations
            .into_iter()
            .find(|resolved| resolved.configuration.name == name)
    }

    /// 当前检查点的调查命名空间:续行 UUID scope 优先，其次是 loop 的 r<轮序>。
    ///
    /// 新调查据此分配身份，继承条目的 conversationKey 保留原值。
    pub(crate) fn round_scope(&self) -> String {
        let state = self.lock();
        state
            .checkpoint
            .as_ref()
            .map(checkpoint::scope_of)
            .unwrap_or_default()
    }

    /// 最后一个已提交的检查点 revision。
    pub(crate) fn checkpoint(&self) -> Option<Value> {
        self.lock().checkpoint.clone()
    }

    /// 显式 save 的检查点 revision:同批候选 workflow-checkpoint,finish 不走此入口。
    pub(crate) fn commit_checkpoint(
        &self,
        revise: impl FnOnce(&Value) -> Value,
        qualify: impl FnOnce(&SessionState) -> Result<()>,
    ) -> Result<Value> {
        let mut state = self.lock();
        qualify(&state)?;
        let workflow = state
            .checkpoint
            .clone()
            .ok_or_else(|| Error::new("corrupt-session", 503))?;
        let revised = revise(&workflow);
        let changes = [change(checkpoint::WORKFLOW_KEY.to_owned(), revised.clone())];
        state.append_with_point(&changes, Some("workflow-checkpoint"))?;
        state.apply(&changes);
        Ok(revised)
    }

    /// progress save 的短锁准备;调用方持原 invocation gate,不执行宿主回调。
    pub(crate) fn prepare_checkpoint(
        &self,
        value: Value,
        qualify: impl FnOnce(&SessionState) -> Result<()>,
    ) -> Result<(u64, Value)> {
        let state = self.lock();
        qualify(&state)?;
        let workflow = state
            .checkpoint
            .as_ref()
            .ok_or_else(|| Error::new("corrupt-session", 503))?;
        let version = state
            .journal
            .versions(checkpoint::WORKFLOW_KEY, None)
            .last()
            .map(|(seq, _)| *seq)
            .ok_or_else(|| Error::new("corrupt-session", 503))?;
        Ok((version, checkpoint::with_saved(workflow, value)))
    }

    /// 两把锁都已释放后才调用;initial 与 save 沿同一投影错误策略。
    pub(crate) fn evaluate_progress(&self, prospective: Value) -> Result<Value> {
        let flow = self
            .flow()
            .ok_or_else(|| Error::new("invalid-channel", 500))?;
        workflow::evaluate_progress(flow, prospective)
    }

    /// progress save 的最终原批提交;只比较 workflow record 的版本,不比较全局 seq。
    pub(crate) fn commit_projected_checkpoint(
        &self,
        version: u64,
        prospective: Value,
        qualify: impl FnOnce(&SessionState) -> Result<()>,
    ) -> Result<()> {
        let mut state = self.lock();
        qualify(&state)?;
        let current = state
            .journal
            .versions(checkpoint::WORKFLOW_KEY, None)
            .last()
            .map(|(seq, _)| *seq);
        if current != Some(version) {
            return Err(Error::new("invalid-workflow-call", 400));
        }
        let changes = [change(checkpoint::WORKFLOW_KEY.to_owned(), prospective)];
        state.append_with_point(&changes, Some("workflow-checkpoint"))?;
        state.apply(&changes);
        Ok(())
    }

    /// 一次直接请求的成功 attempt 与它的稳定 key 缓存同批提交。
    ///
    /// 两者是一个事实:分两批落盘时,一次崩溃会让已持久化的原结果被丢弃、
    /// 同一稳定 key 被重新采样。已收尾的输入不再写入。attempt 键同
    /// [`record_attempt`](stop.rs) 的合同:`attempt:<reference>:<number>`,
    /// 序号取记录自身的 `number`,因此与先前的 pending 登记是同一个日志 id。
    pub(crate) fn commit_sample(
        &self,
        request_id: &str,
        reference: &str,
        attempt: Value,
        key: &str,
        text: &str,
        qualification: &dyn crate::core::execution::qualification::Qualification,
    ) -> Result<()> {
        crate::core::execution::qualification::qualified(self, Some(qualification), |state| {
            if state.settled_for(request_id) {
                return Err(Error::new("invalid-workflow-call", 400));
            }
            let workflow = state
                .checkpoint
                .as_ref()
                .ok_or_else(|| Error::new("corrupt-session", 503))?;
            let workflow = checkpoint::bind_input(workflow, request_id, None)?;
            let workflow = checkpoint::with_request(&workflow, key, text, Some(reference));
            let number = attempt["number"]
                .as_u64()
                .ok_or_else(|| Error::new("corrupt-session", 503))?;
            let selected = select_attempts(state.journal.records(), state.journal.order())?;
            let original = selected
                .iter()
                .find(|selected| {
                    selected.request_reference == reference && selected.number == number
                })
                .filter(|selected| selected.value["status"] == "pending")
                .ok_or_else(|| Error::new("invalid-workflow-call", 400))?;
            let original_id = original.id.to_owned();
            let changes = state.append_attempt_result(
                request_id,
                reference,
                &original_id,
                &attempt,
                vec![change(checkpoint::WORKFLOW_KEY.to_owned(), workflow)],
            )?;
            state.apply(&changes);
            Ok(())
        })
    }

    /// 稳定 key 已缓存的直接请求正文。
    pub(crate) fn cached_request(&self, key: &str) -> Option<String> {
        let state = self.lock();
        let workflow = state.checkpoint.as_ref()?;
        checkpoint::cached_request(workflow, key).map(str::to_owned)
    }

    /// 稳定 key 已完成的调查候选。
    pub(crate) fn completed_investigation(&self, key: &str) -> Option<Value> {
        let state = self.lock();
        let entry = checkpoint::entry(state.checkpoint.as_ref()?, key)?;
        (entry["status"] == "completed")
            .then(|| clone(&entry["candidate"]))
            .filter(Value::is_object)
    }

    pub(crate) fn principal(&self) -> &Value {
        &self.principal
    }

    /// 本服务 channel 部署面的实现标识:视图、恢复门与 rebind 的比较基准。
    pub(crate) fn available_hash(&self) -> String {
        self.registration().available_hash
    }

    /// MCP 刷新整体替换注册面。进行中的轮次已持有自己的副本。
    pub(crate) fn adopt_registration(
        &self,
        registry: Arc<crate::core::tool::Registry>,
        tools: Vec<Arc<ToolDefinition>>,
        configurations: Vec<ResolvedConfiguration>,
        delegation: Option<DelegationBinding>,
        available_hash: String,
    ) {
        *self
            .registration
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Registration {
            registry,
            tools,
            configurations,
            delegation,
            available_hash,
        };
    }

    pub(crate) fn registration(&self) -> Registration {
        self.registration
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// 测试替换已发布注册表中的一条工具定义(模拟 MCP 刷新对注册面的原子替换)。
    ///
    /// 不进入宿主公开契约,不改写已冻结请求或进行中轮次的捕获面。
    #[doc(hidden)]
    pub fn replace_registered_tool(&self, tool: ToolDefinition) {
        let mut registration = self.registration();
        let mut registry = (*registration.registry).clone();
        registry.insert(tool.name.clone(), Arc::new(tool));
        registration.registry = Arc::new(registry);
        *self
            .registration
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = registration;
    }

    pub(crate) fn authorize(&self) -> &Authorize {
        &self.authorize
    }

    /// 该输入是否已收尾(含 blocked 检查点):turn 循环每轮复查。
    pub(crate) fn input_settled(&self, request_id: &str) -> bool {
        self.lock().settled_for(request_id)
    }

    /// 关闭是否已开始:收尾期间不再提交新的事实。
    pub(crate) fn closing(&self) -> bool {
        self.closing.load(Ordering::SeqCst)
    }

    /// 立起关闭闸门:之后的终止、候选与创建写入成为空操作。
    pub(crate) fn begin_close(&self) {
        self.closing.store(true, Ordering::SeqCst);
    }

    /// 轮询 session 持有的那一次 child 清理。
    ///
    /// `start` 只在清理尚未开始时调用,用来领取句柄并建立 future。并发调用
    /// 和前一个关闭 future 被 drop 之后的调用都轮询同一个 future。
    pub(crate) fn poll_child_cleanup(
        &self,
        cx: &mut Context<'_>,
        start: impl FnOnce() -> Pin<Box<dyn Future<Output = ()> + Send>>,
    ) -> Poll<()> {
        self.child_cleanup.poll(cx, start)
    }

    /// 向宿主索取给定 provider 在本 session 主体上的凭证。
    ///
    /// 宿主返回的 code 原样上抛:它是宿主声明过的稳定错误,这里不重写。
    /// workflow 的每条调查与直接请求按自己的配置解析,不沿用 channel 级。
    pub(crate) fn resolve_secret_for(&self, provider: &Value) -> Result<String> {
        let reference = provider["auth"]["credentialRef"]
            .as_str()
            .unwrap_or_default();
        (self.resolve_credential)(&self.principal, reference)
    }

    pub(crate) fn record(&self, request_id: &str) -> Option<Value> {
        self.lock().input(request_id).cloned()
    }

    /// 重放出的 `session` 初始化记录:channel、kind、owner 与创建时间。
    ///
    /// 供创建路径核对归属与 channel 后复用内存中的原 session。
    pub(crate) fn session_record(&self) -> Option<Value> {
        self.lock().journal.records().get("session").cloned()
    }

    /// 锁只在同步临界区内持有,任何 await 都不跨锁。
    /// 非阻塞状态借用:模型流线程的预览唤醒专用。拿不到锁(state 正被提交或
    /// 读取占用)就丢弃该次唤醒,模型流永不阻塞;持有方释放后,后续 chunk 的
    /// 唤醒或已提交 partials 仍会携带内容。
    pub(crate) fn try_lock(&self) -> Option<std::sync::MutexGuard<'_, SessionState>> {
        self.state.try_lock().ok()
    }

    pub(crate) fn lock(&self) -> std::sync::MutexGuard<'_, SessionState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// 一次关闭共享的 child 驱动清理。
struct ChildCleanup {
    state: Mutex<ChildCleanupState>,
    fanout: Arc<CleanupFanout>,
}

enum ChildCleanupState {
    Idle,
    Running(Pin<Box<dyn Future<Output = ()> + Send>>),
    Done,
}

struct CleanupFanout {
    wakers: Mutex<Vec<Waker>>,
}

impl ChildCleanup {
    fn new() -> Self {
        Self {
            state: Mutex::new(ChildCleanupState::Idle),
            fanout: Arc::new(CleanupFanout {
                wakers: Mutex::new(Vec::new()),
            }),
        }
    }

    fn poll(
        &self,
        cx: &mut Context<'_>,
        start: impl FnOnce() -> Pin<Box<dyn Future<Output = ()> + Send>>,
    ) -> Poll<()> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if matches!(*state, ChildCleanupState::Idle) {
            *state = ChildCleanupState::Running(start());
        }
        match &mut *state {
            ChildCleanupState::Done => Poll::Ready(()),
            ChildCleanupState::Idle => unreachable!("cleanup leaves idle in this poll"),
            ChildCleanupState::Running(work) => {
                self.fanout
                    .wakers
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .push(cx.waker().clone());
                let waker = Waker::from(Arc::clone(&self.fanout));
                let mut inner = Context::from_waker(&waker);
                match work.as_mut().poll(&mut inner) {
                    Poll::Ready(()) => {
                        *state = ChildCleanupState::Done;
                        drop(state);
                        CleanupFanout::wake_by_ref(&self.fanout);
                        Poll::Ready(())
                    }
                    Poll::Pending => Poll::Pending,
                }
            }
        }
    }
}

impl Wake for CleanupFanout {
    fn wake(self: Arc<Self>) {
        Self::wake_by_ref(&self);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let wakers = std::mem::take(
            &mut *self
                .wakers
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        );
        for waker in wakers {
            waker.wake();
        }
    }
}

/// 启动一条已接纳 input 的驱动任务。
///
/// 先登记驱动任务再 spawn:join 永不漏等已结算的任务。
pub(crate) fn start(session: &Arc<Session>, submission: &Arc<Submission>, request_id: &str) {
    start_ref(session, submission, request_id, None);
}

/// `resume_ref` 只给 generation 的 blocked 续行。
pub(crate) fn start_ref(
    session: &Arc<Session>,
    submission: &Arc<Submission>,
    request_id: &str,
    resume_ref: Option<&str>,
) {
    submission.attach();
    let session = Arc::clone(session);
    let submission = Arc::clone(submission);
    let request_id = request_id.to_owned();
    let resume_ref = resume_ref.map(str::to_owned);
    tokio::spawn(
        async move { drive(&session, &submission, &request_id, resume_ref.as_deref()).await },
    );
}

/// 启动 interactive 同轮续采或恢复的驱动任务。
pub(crate) fn start_turn(
    session: &Arc<Session>,
    submission: &Arc<Submission>,
    request_id: &str,
    turn_resume: Option<(String, Value)>,
    claimed: bool,
) {
    submission.attach();
    let session = Arc::clone(session);
    let submission = Arc::clone(submission);
    let request_id = request_id.to_owned();
    tokio::spawn(async move {
        drive_with_turn(
            &session,
            &submission,
            &request_id,
            None,
            turn_resume,
            claimed,
        )
        .await
    });
}

fn last_interrupt_of_turn<'a>(state: &'a SessionState, turn_id: &str) -> Option<&'a Value> {
    state
        .order
        .iter()
        .rev()
        .filter_map(|id| state.input(id))
        .find(|inp| inp["turnId"].as_str() == Some(turn_id) && inp["interrupt"].is_object())
}

/// 恢复收尾之后、等 `execute` 门裁决的续行动作(design-f12 D3)。
///
/// 收尾段在任何裁决下执行,只有这些动作被门拒绝:重驱动、挂起等待的复活、
/// 队首提升与 loop 的固定点重派生。
pub(crate) enum Resume {
    /// interactive 挂起在 observe(wait) 的 turn:重建等待并重驱动原输入。
    ResumeWait(Arc<Submission>),
    /// interactive 同轮打断后的四断点续行(在 `execute` 门后裁决续冻、首发或未知结果)。
    InterruptContinuation {
        submission: Arc<Submission>,
        turn_id: String,
        interrupt_request_id: String,
        old_ref: String,
        latest: (String, Value),
    },
    /// workflow/loop 输入从最后检查点重驱动。
    Drive(Arc<Submission>),
    /// 收尾已按已处理返回:非 loop 输入,或 loop 调度已停止/受阻——没有
    /// 可重启用的未来触发(仍等待的 loop 调度走 [`Resume::ScheduleWait`])。
    Finished,
    /// interactive 收尾后提升队首(queue=preserve 保留的输入)。
    PumpQueue,
    /// loop 仍等待的调度:跳过离线期间已过时点并重装定时器(空闲恢复与
    /// 收尾已完成轮的门后续行共用)。
    ScheduleWait(Value),
}

impl Resume {
    pub(crate) fn run(self, session: &Arc<Session>) -> Result<bool> {
        match self {
            // 清槽属于获准的续行:被拒的 recover 不消耗中断,原输入保持恢复
            // 资格;槽位已空说明另有收尾赢了这个续行,按未续行返回。
            Resume::ResumeWait(submission) => {
                if session.lock().recovering.take().is_none() {
                    return Ok(false);
                }
                let record = session
                    .record(&submission.request_id)
                    .ok_or_else(|| Error::new("corrupt-session", 503))?;
                let turn = record["turnId"].as_str().unwrap_or_default().to_owned();
                crate::core::conversation::delegation::resume_after_restart(
                    session, &record, &turn,
                )?;
                session.notify_waiters();
                start(session, &submission, &submission.request_id);
                Ok(true)
            }
            Resume::InterruptContinuation {
                submission,
                turn_id,
                interrupt_request_id,
                old_ref,
                latest,
            } => {
                if session.closing() {
                    return Ok(false);
                }
                let record = session
                    .record(&submission.request_id)
                    .ok_or_else(|| Error::new("corrupt-session", 503))?;
                {
                    let state = session.lock();
                    let matches_slot = state
                        .recovering
                        .as_ref()
                        .is_some_and(|r| r.request_id == submission.request_id);
                    let running = state
                        .turns
                        .get(&turn_id)
                        .is_some_and(|t| t["status"] == "running");
                    if !matches_slot || !running {
                        return Ok(false);
                    }
                }
                if expired(deadline_of(&session.main_turn_record(&record)).as_deref()) {
                    if session.lock().recovering.take().is_none() {
                        return Ok(false);
                    }
                    session.settle_interrupted_attempt(&old_ref)?;
                    session.settle_interrupted_turn(
                        &submission,
                        &submission.request_id,
                        "deadline",
                        None,
                    )?;
                    session.pump()?;
                    return Ok(true);
                }
                if latest.0 != old_ref {
                    let (count, declared, has_result, judged) = {
                        let state = session.lock();
                        let records = state.journal.records();
                        let count =
                            crate::core::execution::next_attempt_number_in(records, &latest.0) - 1;
                        let declared = state
                            .messages
                            .iter()
                            .any(|m| m["responseRef"].as_str() == Some(latest.0.as_str()));
                        let attempt_succeeded = select_attempts(records, state.journal.order())?
                            .into_iter()
                            .filter(|item| item.request_reference == latest.0)
                            .max_by_key(|item| item.number)
                            .is_some_and(|item| item.value["status"] == "succeeded");
                        let has_result = latest.1.get("result").is_some_and(Value::is_object)
                            || attempt_succeeded;
                        let judged = judged_failure(
                            records,
                            state.journal.order(),
                            &submission.request_id,
                            Some(turn_id.as_str()),
                            Some(crate::core::conversation::RECORD_KEY),
                        )?;
                        (count, declared, has_result, judged)
                    };
                    if count > 0 && (!has_result || declared) {
                        if declared && session.resumable(&record)? {
                            session.settle_interrupted_attempt(&old_ref)?;
                            return Resume::ResumeWait(submission).run(session);
                        }
                        if session.lock().recovering.take().is_none() {
                            return Ok(false);
                        }
                        session.settle_interrupted_attempt(&old_ref)?;
                        let (code, details) = match judged {
                            Some(verdict) => (verdict.code, verdict.details),
                            None => ("result-unknown".to_owned(), None),
                        };
                        session.settle_interrupted_turn(
                            &submission,
                            &submission.request_id,
                            &code,
                            details.as_ref(),
                        )?;
                        session.pump()?;
                        return Ok(true);
                    }
                }
                let claimed = {
                    let mut state = session.lock();
                    if state
                        .recovering
                        .as_ref()
                        .is_none_or(|r| r.request_id != submission.request_id)
                        || state
                            .turns
                            .get(&turn_id)
                            .is_none_or(|t| t["status"] != "running")
                    {
                        return Ok(false);
                    }
                    state.recovering.take();
                    state.active = Some(submission.request_id.clone());
                    state.turns.get(&turn_id).is_some_and(|t| {
                        t["resumeAfterInterrupt"].as_str() == Some(interrupt_request_id.as_str())
                    })
                };
                session.settle_interrupted_attempt(&old_ref)?;
                crate::core::conversation::delegation::resume_after_restart(
                    session, &record, &turn_id,
                )?;
                session.notify_waiters();
                let turn_resume = (latest.0 != old_ref).then_some(latest);
                start_turn(
                    session,
                    &submission,
                    &submission.request_id,
                    turn_resume,
                    claimed,
                );
                Ok(true)
            }
            Resume::Drive(submission) => {
                if session.lock().recovering.take().is_none() {
                    return Ok(false);
                }
                start(session, &submission, &submission.request_id);
                Ok(true)
            }
            Resume::Finished => Ok(true),
            Resume::PumpQueue => {
                session.pump()?;
                Ok(true)
            }
            Resume::ScheduleWait(record) => super::r#loop::resume_wait(session, &record),
        }
    }
}

/// 重放出的 input 记录形状:身份、状态词汇与可复用的正文。
fn valid_record(record: &Value, request_id: &str) -> bool {
    const STATUSES: [&str; 9] = [
        "accepted",
        "pending",
        "included",
        "queued",
        "blocked",
        "completed",
        "failed",
        "cancelled",
        "discarded",
    ];
    record.is_object()
        && record["requestId"].as_str() == Some(request_id)
        && STATUSES.contains(&record["status"].as_str().unwrap_or_default())
        && record["content"].is_string()
}

/// requestId 形状与正文非空;`./..` 保留给路径语义,不接受。
pub(crate) fn validate_input(request_id: &str, content: &str) -> Result<()> {
    let valid_len = (1..=128).contains(&request_id.chars().count());
    let head_ok = request_id
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_alphanumeric());
    let shape_ok = valid_len
        && head_ok
        && request_id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | ':'));
    if !shape_ok {
        return Err(Error::new("invalid-request-id", 400));
    }
    if content.is_empty() {
        return Err(Error::new("invalid-input", 400));
    }
    Ok(())
}

#[cfg(test)]
mod checkpoint_progress_tests {
    use super::*;
    use crate::definitions::{WorkflowChannel, WorkflowConfiguration};
    use crate::server::{AgentServer, ServerOptions};

    #[tokio::test]
    async fn projected_commit_rejects_a_same_value_workflow_replacement() {
        let directory = tempfile::tempdir().unwrap();
        let server = AgentServer::create(ServerOptions {
            data_dir: directory.path().into(),
            channels: vec![
                WorkflowChannel {
                    recall: None,
                    configuration: None,
                    configuration_declaration: Default::default(),
                    knowledge: Default::default(),
                    name: "flow".into(),
                    version: "1".into(),
                    configurations: vec![WorkflowConfiguration {
                        name: "probe".into(),
                        model: "prov/text".into(),
                        ..Default::default()
                    }],
                    max_model_calls: None,
                    max_tool_calls: None,
                    max_concurrent_tools: None,
                    initial: Arc::new(|_| Ok(json!({}))),
                    progress: Some(Arc::new(|_| Ok(json!(false)))),
                    advance: Arc::new(|_, _| Box::pin(std::future::pending())),
                    read_output: None,
                    delegation: None,
                    timeout_ms: None,
                }
                .into(),
            ],
            providers: vec![
                json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1",
                "auth":{"scheme":"bearer","credentialRef":"key"},
                "models":[{"id":"text","contextTokens":8192,"maxOutputTokens":512}]}),
            ],
            mcp_sources: Vec::new(),
            registered_tools: vec![],
            authorize: Arc::new(|_| Decision::Allow),
            resolve_credential: Arc::new(|_, _| panic!("no model")),
            protocol: None,
        })
        .unwrap();
        let session = server
            .create_session(
                "flow",
                "00000000-0000-4000-8000-000000000017",
                json!({"namespace":"test","id":"owner"}),
                None,
            )
            .await
            .unwrap();
        session.submit("first", "body").unwrap();
        let (basis, prospective) = session
            .prepare_checkpoint(json!("outer"), |_| Ok(()))
            .unwrap();
        let projected = session.evaluate_progress(prospective).unwrap();
        let original = session.checkpoint().unwrap();
        let rewritten = {
            let mut state = session.lock();
            let changes = [change(
                checkpoint::WORKFLOW_KEY.to_owned(),
                original.clone(),
            )];
            state.append(&changes).unwrap();
            state.apply(&changes);
            state.journal.seq()
        };
        assert_eq!(
            session.checkpoint().unwrap(),
            original,
            "contents really are equal"
        );
        assert!(rewritten > basis);
        let error = session
            .commit_projected_checkpoint(basis, projected, |_| Ok(()))
            .unwrap_err();
        assert_eq!(error.code, "invalid-workflow-call");
        assert_eq!(
            session.lock().journal.seq(),
            rewritten,
            "no outer checkpoint, progress or point append"
        );
        assert_eq!(session.checkpoint().unwrap(), original);
        server.close().await;
    }
}

#[cfg(test)]
mod response_adoption_fault_tests {
    use super::*;
    use crate::definitions::{GenerationChannel, WorkflowChannel, WorkflowConfiguration};
    use crate::llm::ModelStream;
    use crate::server::{AgentServer, ServerOptions};
    use std::sync::Weak;
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    struct Script {
        session: Mutex<Weak<Session>>,
        journal_fault: Option<bool>,
        before: Mutex<Option<(u64, Value)>>,
        calls: AtomicUsize,
        text: String,
    }
    #[async_trait::async_trait]
    impl Protocol for Script {
        async fn stream(&self, _: Value) -> Result<ModelStream> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let session = self.session.lock().unwrap().upgrade().unwrap();
            let mut state = session.lock();
            let selected = select_attempts(state.journal.records(), state.journal.order())?;
            let pending = selected
                .iter()
                .find(|attempt| attempt.value["status"] == "pending")
                .unwrap();
            *self.before.lock().unwrap() = Some((state.journal.seq(), pending.value.clone()));
            if let Some(sync) = self.journal_fault {
                state.journal.fail_append(sync);
            }
            let text = self.text.clone();
            Ok(Box::pin(async_stream::stream! {
                yield Ok(json!({"type":"usage","usage":{"input":19,"output":0},"finalFields":["input","output"]}));
                yield Ok(json!({"type":"result","text":text,"stop":"stop"}));
            }))
        }
    }

    async fn run_fault(direct: bool, body_fault: Option<bool>, journal_fault: Option<bool>) {
        let directory = tempfile::tempdir().unwrap();
        let protocol = Arc::new(Script {
            session: Mutex::new(Weak::new()),
            journal_fault,
            before: Mutex::new(None),
            calls: AtomicUsize::new(0),
            text: if body_fault.is_some() {
                "界\"\\\n".repeat(3000)
            } else {
                "answer".into()
            },
        });
        let channel: Channel = if direct {
            WorkflowChannel {
                recall: None,
                configuration: None,
                configuration_declaration: Default::default(),
                knowledge: Default::default(),
                name: "adopt".into(),
                version: "1".into(),
                configurations: vec![WorkflowConfiguration {
                    name: "probe".into(),
                    model: "prov/text".into(),
                    ..Default::default()
                }],
                initial: Arc::new(|_| Ok(json!({}))),
                progress: None,
                advance: Arc::new(|_, context| {
                    Box::pin(async move {
                        let text = context.request("stable", "probe", None).await?;
                        context.finish(json!(text))
                    })
                }),
                max_model_calls: None,
                max_tool_calls: None,
                max_concurrent_tools: None,
                read_output: None,
                delegation: None,
                timeout_ms: None,
            }
            .into()
        } else {
            GenerationChannel {
                name: "adopt".into(),
                version: "1".into(),
                model: "prov/text".into(),
                ..Default::default()
            }
            .into()
        };
        let server = AgentServer::create(ServerOptions {
            data_dir:directory.path().into(), channels:vec![channel], mcp_sources: Vec::new(), registered_tools:vec![],
            providers:vec![json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1",
                "auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"text","contextTokens":8192,"maxOutputTokens":512}]})],
            authorize:Arc::new(|_| Decision::Allow), resolve_credential:Arc::new(|_,_| Ok("secret".into())), protocol:Some(protocol.clone()),
        }).unwrap();
        let session = server
            .create_session(
                "adopt",
                "00000000-0000-4000-8000-000000000023",
                json!({"namespace":"test","id":"owner"}),
                None,
            )
            .await
            .unwrap();
        *protocol.session.lock().unwrap() = Arc::downgrade(&session);
        let fault = body_fault.map(Journal::fail_response_body);
        let submission = session.submit("input", "question").unwrap();
        let outcome = tokio::time::timeout(Duration::from_secs(5), submission.wait())
            .await
            .unwrap();
        assert_eq!(outcome, json!({"status":"failed","code":"storage-failed"}));
        submission.join().await;
        {
            let state = session.lock();
            let attempts = select_attempts(state.journal.records(), state.journal.order()).unwrap();
            assert_eq!(attempts.len(), 1);
            let saved = attempts[0].value;
            let before = protocol.before.lock().unwrap().clone().unwrap();
            assert_eq!(saved["number"], before.1["number"]);
            assert_eq!(saved["startedAt"], before.1["startedAt"]);
            let request =
                &state.journal.records()[&format!("request:{}", attempts[0].request_reference)];
            assert!(request.get("result").is_none());
            for field in ["text", "blocks", "stop", "responseRef"] {
                assert!(saved.get(field).is_none());
            }
            if journal_fault.is_some() {
                assert_eq!(state.journal.seq(), before.0);
                assert_eq!(saved, &before.1);
                assert_eq!(state.attempt_observations.len(), 1);
                let observation = crate::core::model::observation::lock(
                    state.attempt_observations.values().next().unwrap(),
                );
                assert!(!observation.frozen);
                let mut observed = json!({});
                observation.merge_into(&mut observed);
                assert_eq!(observed["usage"], json!({"input":19,"output":0}));
            } else {
                assert_eq!(saved["status"], "failed");
                assert_eq!(saved["error"]["code"], "storage-failed");
                assert!(saved["finishedAt"].is_string());
                assert_eq!(saved["usage"], json!({"input":19,"output":0}));
                assert_eq!(saved["finalFields"], json!(["input", "output"]));
                assert!(state.attempt_observations.is_empty());
                assert_eq!(state.journal.versions(attempts[0].id, None).len(), 2);
            }
            if direct {
                assert!(
                    state.checkpoint.as_ref().unwrap()["requests"]
                        .get("stable")
                        .is_none()
                );
            }
        }
        assert_eq!(protocol.calls.load(Ordering::SeqCst), 1);
        drop(fault);
        server.close().await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn response_body_write_and_sync_fail_original_attempt_once_through_both_entries() {
        for direct in [false, true] {
            for sync in [false, true] {
                run_fault(direct, Some(sync), None).await;
            }
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn response_journal_write_and_sync_keep_pending_observations_and_sequence() {
        for direct in [false, true] {
            for sync in [false, true] {
                run_fault(direct, None, Some(sync)).await;
            }
        }
    }
}

#[cfg(test)]
mod tool_activity_liveness_tests {
    use super::*;
    use crate::definitions::{
        Execute, InteractiveChannel, Parse, Replay, define_interactive_channel,
    };
    use crate::llm::ModelStream;
    use crate::server::{AgentServer, ServerOptions};
    use futures_util::FutureExt;
    use std::collections::{BTreeSet, VecDeque};
    use std::sync::Weak;
    use std::time::Duration;
    use tokio::sync::Semaphore;

    const WAIT: Duration = Duration::from_secs(5);
    type Slot = Arc<Mutex<Weak<Session>>>;

    struct Script {
        main: Mutex<VecDeque<Value>>,
        child: Mutex<VecDeque<Value>>,
    }

    #[async_trait::async_trait]
    impl Protocol for Script {
        async fn stream(&self, request: Value) -> Result<ModelStream> {
            let child = request["payload"]["messages"][0]["content"]
                .as_str()
                .unwrap_or_default()
                .contains("Child probe.");
            let events = if child { &self.child } else { &self.main };
            let event = events
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| json!({"type":"result", "text":"done", "stop":"stop"}));
            Ok(Box::pin(futures_util::stream::once(async { Ok(event) })))
        }
    }

    fn tools(names: &[&str]) -> Value {
        json!({"type":"result", "text":"", "stop":"tools", "toolCalls":
            names.iter().enumerate().map(|(index, name)| json!({
                "id":format!("call-{index}"), "name":name,
                "arguments":json!({"n":index}).to_string()
            })).collect::<Vec<_>>()})
    }

    fn provider() -> Value {
        json!({"id":"prov", "type":"chat-completions", "baseUrl":"https://example.invalid/v1",
            "auth":{"scheme":"bearer", "credentialRef":"key"},
            "models":[{"id":"text", "contextTokens":1000000, "maxOutputTokens":512}]})
    }

    fn fixture(
        path: &std::path::Path,
        width: u64,
        events: Vec<Value>,
        execute: Execute,
        parse: Option<Parse>,
        authorize: Authorize,
    ) -> AgentServer {
        let channel = define_interactive_channel(InteractiveChannel {
            name: "chat".into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "Briefly".into(),
            tools: Some(vec!["echo".into()]),
            max_concurrent_tools: Some(width),
            delegation: Some(
                crate::definitions::define_delegation(crate::definitions::Delegation {
                    max_generation: 1,
                    max_children: 4,
                    targets: vec![WorkflowConfiguration {
                        name: "probe".into(),
                        model: "prov/text".into(),
                        instructions: "Child probe.".into(),
                        tools: Some(vec!["echo".into()]),
                        end: Some(json!({"type":"object"})),
                        ..Default::default()
                    }],
                })
                .unwrap(),
            ),
            ..Default::default()
        })
        .unwrap();
        fixture_channel(path, channel.into(), events, execute, parse, authorize)
    }

    fn fixture_channel(
        path: &std::path::Path,
        channel: Channel,
        events: Vec<Value>,
        execute: Execute,
        parse: Option<Parse>,
        authorize: Authorize,
    ) -> AgentServer {
        AgentServer::create(ServerOptions {
            data_dir: path.to_owned(),
            channels: vec![channel],
            providers: vec![provider()],
            authorize,
            resolve_credential: Arc::new(|_, _| Ok("secret".into())),
            protocol: Some(Arc::new(Script {
                main: Mutex::new(events.into()),
                child: Mutex::new(vec![tools(&["echo"]), tools(&["end"])].into()),
            })),
            mcp_sources: Vec::new(),
            registered_tools: vec![ToolDefinition {
                name: "echo".into(),
                description: "Echo".into(),
                parameters: json!({"type":"object"}),
                parse,
                execute,
                to_model: None,
                sources: vec![],
                replay: Replay::Unsafe,
            }],
        })
        .unwrap()
    }

    async fn open(server: &AgentServer, slot: &Slot) -> Arc<Session> {
        let session = server
            .create_session(
                "chat",
                "00000000-0000-4000-8000-000000000001",
                json!({"namespace":"test", "id":"alice"}),
                None,
            )
            .await
            .unwrap();
        *slot.lock().unwrap() = Arc::downgrade(&session);
        assert!(session.lock().active_tool_calls.is_empty());
        session
    }

    fn active(slot: &Slot) -> BTreeSet<String> {
        slot.lock()
            .unwrap()
            .upgrade()
            .unwrap()
            .lock()
            .active_tool_calls
            .clone()
    }

    async fn entered(signal: &Semaphore, count: usize) {
        tokio::time::timeout(WAIT, signal.acquire_many(count as u32))
            .await
            .unwrap()
            .unwrap()
            .forget();
    }

    async fn finish(submission: &Submission) -> Value {
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()
    }

    /// The synchronous execute callback reenters the actual Session before returning a future.
    /// Each N=2 future owns its lifetime independently, including an ordinary tool error.
    #[tokio::test]
    async fn actual_serial_and_parallel_callbacks_track_only_their_held_futures() {
        for width in [1, 2] {
            let directory = tempfile::tempdir().unwrap();
            let slot: Slot = Arc::default();
            let started = Arc::new(Semaphore::new(0));
            let releases = Arc::new([Semaphore::new(0), Semaphore::new(0)]);
            let references = Arc::new(Mutex::new(Vec::new()));
            let execute: Execute = {
                let (slot, started, releases, references) = (
                    slot.clone(),
                    started.clone(),
                    releases.clone(),
                    references.clone(),
                );
                Arc::new(move |context| {
                    let reference = context["callRef"].as_str().unwrap().to_owned();
                    assert!(
                        active(&slot).contains(&reference),
                        "register before synchronous host callback"
                    );
                    // Also exercise a normal authorized reentrant Session read without a held state lock.
                    slot.lock().unwrap().upgrade().unwrap().view().unwrap();
                    references.lock().unwrap().push(reference);
                    let index = context["arguments"]["n"].as_u64().unwrap() as usize;
                    let (started, releases) = (started.clone(), releases.clone());
                    Box::pin(async move {
                        started.add_permits(1);
                        releases[index].acquire().await.unwrap().forget();
                        if index == 1 {
                            Err(Error::new("tool-failed", 400))
                        } else {
                            Ok(json!("ok"))
                        }
                    })
                })
            };
            let server = fixture(
                directory.path(),
                width,
                vec![tools(&["echo", "echo"])],
                execute,
                None,
                Arc::new(|_| Decision::Allow),
            );
            let session = open(&server, &slot).await;
            let submission = session.submit("r1", "question").unwrap();
            entered(&started, width as usize).await;
            assert_eq!(active(&slot).len(), width as usize);
            releases[0].add_permits(1);
            if width == 1 {
                entered(&started, 1).await;
            } else {
                // Wait until join_all consumes the first result while the second stays held.
                tokio::time::timeout(WAIT, async {
                    while active(&slot).len() != 1 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
            }
            let second = references.lock().unwrap()[1].clone();
            assert_eq!(active(&slot), BTreeSet::from([second]));
            releases[1].add_permits(1);
            assert_eq!(finish(&submission).await["status"], "completed");
            assert!(active(&slot).is_empty());
            let calls = session.calls();
            assert!(calls.iter().any(|call| call["status"] == "failed"));
            assert!(calls.iter().any(|call| call["status"] == "succeeded"));
            server.close().await;
        }
    }

    #[tokio::test]
    async fn parse_and_authorization_callbacks_never_register_a_dispatch() {
        for width in [1, 2] {
            for mode in ["deny", "unknown", "parse"] {
                let directory = tempfile::tempdir().unwrap();
                let slot: Slot = Arc::default();
                let policy_slot = slot.clone();
                let authorize: Authorize = Arc::new(move |access| {
                    if access["action"] == "execute" && access["tool"]["name"] == "echo" {
                        assert!(
                            active(&policy_slot).is_empty(),
                            "authorization callback has no active dispatch"
                        );
                        return if mode == "deny" {
                            Decision::Deny
                        } else if mode == "unknown" {
                            Decision::Unknown
                        } else {
                            Decision::Allow
                        };
                    }
                    Decision::Allow
                });
                let parse: Option<Parse> = (mode == "parse").then(|| {
                    let slot = slot.clone();
                    Arc::new(move |_: &Value| {
                        assert!(active(&slot).is_empty());
                        Err(Error::new("invalid-arguments", 400))
                    }) as Parse
                });
                let server = fixture(
                    directory.path(),
                    width,
                    vec![tools(&["echo", "echo"])],
                    Arc::new(|_| panic!("rejected call must never execute")),
                    parse,
                    authorize,
                );
                let session = open(&server, &slot).await;
                let submission = session.submit("r1", "question").unwrap();
                let outcome = finish(&submission).await;
                assert_eq!(
                    outcome["status"],
                    if mode == "unknown" {
                        "blocked"
                    } else {
                        "completed"
                    },
                    "width={width} mode={mode} outcome={outcome}"
                );
                assert!(active(&slot).is_empty());
                server.close().await;
            }
        }
    }

    #[tokio::test]
    async fn a_local_guard_does_not_create_a_persisted_tool_fact() {
        let directory = tempfile::tempdir().unwrap();
        let slot: Slot = Arc::default();
        let server = fixture(
            directory.path(),
            1,
            vec![],
            Arc::new(|_| panic!("no execute")),
            None,
            Arc::new(|_| Decision::Allow),
        );
        let session = open(&server, &slot).await;
        let seq = session.lock().journal.seq();
        let guard = session.track_tool("local-only");
        assert_eq!(active(&slot), BTreeSet::from(["local-only".to_owned()]));
        assert_eq!(session.lock().journal.seq(), seq);
        assert!(session.calls().is_empty());
        drop(guard);
        assert!(active(&slot).is_empty());
        assert_eq!(session.lock().journal.seq(), seq);
        server.close().await;
    }

    #[tokio::test]
    async fn investigation_toolchain_uses_the_same_session_activity_owner() {
        use crate::definitions::{WorkflowChannel, define_workflow_channel};
        let directory = tempfile::tempdir().unwrap();
        let slot: Slot = Arc::default();
        let started = Arc::new(Semaphore::new(0));
        let release = Arc::new(Semaphore::new(0));
        let execute: Execute = {
            let (slot, started, release) = (slot.clone(), started.clone(), release.clone());
            Arc::new(move |context| {
                let session = slot.lock().unwrap().upgrade().unwrap();
                let state = session.lock();
                assert!(
                    state
                        .investigations
                        .values()
                        .any(|entry| entry.conversation["conversationId"]
                            == context["conversationId"])
                );
                assert!(
                    state
                        .active_tool_calls
                        .contains(context["callRef"].as_str().unwrap())
                );
                drop(state);
                let (started, release) = (started.clone(), release.clone());
                Box::pin(async move {
                    started.add_permits(1);
                    release.acquire().await.unwrap().forget();
                    Ok(json!({}))
                })
            })
        };
        let channel = define_workflow_channel(WorkflowChannel {
            recall: None,
            configuration: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            name: "chat".into(),
            version: "1".into(),
            max_concurrent_tools: Some(2),
            configurations: vec![WorkflowConfiguration {
                name: "probe".into(),
                model: "prov/text".into(),
                instructions: "Investigate".into(),
                tools: Some(vec!["echo".into()]),
                end: Some(json!({"type":"object"})),
                ..Default::default()
            }],
            progress: None,
            initial: Arc::new(|_| Ok(json!({}))),
            advance: Arc::new(|_, context| {
                Box::pin(async move {
                    let candidate = context
                        .investigate("lookup", "probe", Some("inspect"))
                        .await?;
                    context.finish(candidate)?;
                    Ok(())
                })
            }),
            max_model_calls: None,
            max_tool_calls: None,
            read_output: None,
            delegation: None,
            timeout_ms: None,
        })
        .unwrap();
        let server = fixture_channel(
            directory.path(),
            channel.into(),
            vec![tools(&["echo", "echo"]), tools(&["end"])],
            execute,
            None,
            Arc::new(|_| Decision::Allow),
        );
        let session = open(&server, &slot).await;
        let submission = session.submit("r1", "question").unwrap();
        entered(&started, 2).await;
        assert_eq!(session.lock().active_tool_calls.len(), 2);
        release.add_permits(2);
        assert_eq!(finish(&submission).await["status"], "completed");
        assert!(session.lock().active_tool_calls.is_empty());
        server.close().await;
    }

    #[tokio::test]
    async fn actual_child_and_coordinator_wait_share_the_owner_and_resume_the_original_call_ref() {
        let directory = tempfile::tempdir().unwrap();
        let slot: Slot = Arc::default();
        let started = Arc::new(Semaphore::new(0));
        let execute: Execute = {
            let (slot, started) = (slot.clone(), started.clone());
            Arc::new(move |context| {
                let session = slot.lock().unwrap().upgrade().unwrap();
                assert_ne!(
                    context["conversationId"],
                    session.conversation_id_of(Target::Main)
                );
                assert!(
                    session
                        .lock()
                        .active_tool_calls
                        .contains(context["callRef"].as_str().unwrap())
                );
                let started = started.clone();
                Box::pin(async move {
                    started.add_permits(1);
                    std::future::pending().await
                })
            })
        };
        let mut create = tools(&["conversation_create", "conversation_observe"]);
        create["toolCalls"][0]["arguments"] =
            json!(json!({"key":"child", "target":"probe", "material":"inspect"}).to_string());
        create["toolCalls"][1]["arguments"] = json!(json!({"wait":true}).to_string());
        let server = fixture(
            directory.path(),
            2,
            vec![create],
            execute,
            None,
            Arc::new(|_| Decision::Allow),
        );
        let session = open(&server, &slot).await;
        session.submit("r1", "question").unwrap();
        entered(&started, 1).await;
        let observe_ref = tokio::time::timeout(WAIT, async {
            loop {
                let state = session.lock();
                let reference = state
                    .calls
                    .iter()
                    .find(|(reference, call)| {
                        call["name"] == "conversation_observe"
                            && state.active_tool_calls.contains(*reference)
                            && call["prepared"]["wait"] == true
                    })
                    .map(|(reference, _)| reference.clone());
                drop(state);
                if let Some(reference) = reference {
                    break reference;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            session.lock().active_tool_calls.len(),
            2,
            "child execute and actual coordinator await"
        );
        tokio::time::timeout(WAIT, server.close()).await.unwrap();
        assert!(session.lock().active_tool_calls.is_empty());
        let reopened = fixture(
            directory.path(),
            2,
            vec![],
            Arc::new(|_| panic!("resume must not execute a user tool")),
            None,
            Arc::new(|_| Decision::Allow),
        );
        let restored = open(&reopened, &slot).await;
        let (record, submission, seq) = {
            let state = restored.lock();
            assert!(
                state.active_tool_calls.is_empty(),
                "cold replay never registers"
            );
            (
                state.inputs["r1"].clone(),
                state.submissions["r1"].clone(),
                state.journal.seq(),
            )
        };
        // Drive the exact before_round/resume consumer used by explicit recovery, while its
        // persisted working child remains held. No new dispatch, append or model send occurs.
        let mut resumed = Box::pin(crate::core::conversation::delegation::before_round(
            &restored,
            &submission,
            &record,
            Target::Main,
            record["turnId"].as_str().unwrap(),
            None,
        ));
        assert!(resumed.as_mut().now_or_never().is_none());
        assert_eq!(
            restored.lock().active_tool_calls,
            BTreeSet::from([observe_ref])
        );
        assert_eq!(restored.lock().journal.seq(), seq);
        drop(resumed);
        assert!(
            restored.lock().active_tool_calls.is_empty(),
            "dropping resumed wait releases original identity"
        );
        reopened.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_held_authorization_callback_is_not_actual_tool_activity() {
        let directory = tempfile::tempdir().unwrap();
        let slot: Slot = Arc::default();
        let entered_signal = Arc::new(Semaphore::new(0));
        let release = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
        let authorize: Authorize = {
            let (slot, entered_signal, release) =
                (slot.clone(), entered_signal.clone(), release.clone());
            Arc::new(move |access| {
                if access["tool"]["name"] == "echo" {
                    assert!(active(&slot).is_empty());
                    entered_signal.add_permits(1);
                    let (lock, changed) = &*release;
                    let _released = changed
                        .wait_while(lock.lock().unwrap(), |released| !*released)
                        .unwrap();
                    assert!(active(&slot).is_empty());
                    return Decision::Deny;
                }
                Decision::Allow
            })
        };
        let server = fixture(
            directory.path(),
            1,
            vec![tools(&["echo"])],
            Arc::new(|_| panic!("denied")),
            None,
            authorize,
        );
        let session = open(&server, &slot).await;
        let submission = session.submit("r1", "question").unwrap();
        entered(&entered_signal, 1).await;
        assert!(session.lock().active_tool_calls.is_empty());
        let (lock, changed) = &*release;
        *lock.lock().unwrap() = true;
        changed.notify_all();
        assert_eq!(finish(&submission).await["status"], "completed");
        server.close().await;
    }

    /// Cancellation/close drop the real driver-owned tool waits; Journal replay creates no activity.
    #[tokio::test]
    async fn cancel_and_close_release_all_actual_tool_guards() {
        for closing in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let slot: Slot = Arc::default();
            let started = Arc::new(Semaphore::new(0));
            let execute: Execute = {
                let (slot, started) = (slot.clone(), started.clone());
                Arc::new(move |context| {
                    assert!(active(&slot).contains(context["callRef"].as_str().unwrap()));
                    let started = started.clone();
                    Box::pin(async move {
                        started.add_permits(1);
                        std::future::pending().await
                    })
                })
            };
            let server = fixture(
                directory.path(),
                2,
                vec![tools(&["echo", "echo"])],
                execute,
                None,
                Arc::new(|_| Decision::Allow),
            );
            let session = open(&server, &slot).await;
            let submission = session.submit("r1", "question").unwrap();
            entered(&started, 2).await;
            assert_eq!(active(&slot).len(), 2);
            if closing {
                tokio::time::timeout(WAIT, server.close()).await.unwrap();
            } else {
                tokio::time::timeout(WAIT, session.cancel(Default::default()))
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(finish(&submission).await["status"], "cancelled");
                server.close().await;
            }
            assert!(active(&slot).is_empty());
            let reopened = fixture(
                directory.path(),
                2,
                vec![],
                Arc::new(|_| panic!("cold open dispatch")),
                None,
                Arc::new(|_| Decision::Allow),
            );
            let restored = reopened
                .create_session(
                    "chat",
                    "00000000-0000-4000-8000-000000000001",
                    json!({"namespace":"test", "id":"alice"}),
                    None,
                )
                .await
                .unwrap();
            assert!(restored.lock().active_tool_calls.is_empty());
            reopened.close().await;
        }
    }
}

pub(crate) fn investigation_usage_of(
    state: &SessionState,
    request_id: &str,
    key: &str,
    current_turn: &str,
) -> Result<(u64, u64)> {
    let records = state.journal.records();
    let mut references = std::collections::BTreeSet::new();
    let mut turns = std::collections::BTreeSet::new();
    for (id, request) in records {
        let Some(reference) = id.strip_prefix("request:") else {
            continue;
        };
        let purpose = request["purpose"].as_str();
        if !matches!(purpose, Some("answer" | "summary"))
            || !matches!(
                request["origin"].as_str(),
                Some("investigation" | "loop-round")
            )
            || request["owner"]["submissionId"] != request_id
            || request["owner"]["conversationKey"] != key
        {
            continue;
        }
        references.insert(reference);
        if purpose == Some("answer")
            && let Some(turn) = request["owner"]["turnId"].as_str()
        {
            turns.insert(turn);
        }
    }
    let models = select_attempts(state.journal.records(), state.journal.order())?
        .iter()
        .filter(|attempt| references.contains(attempt.request_reference))
        .count() as u64;
    if state
        .turns
        .get(current_turn)
        .is_some_and(|turn| turn["requestId"] == request_id)
    {
        turns.insert(current_turn);
    }
    let tools = state
        .calls
        .values()
        .filter(|call| {
            call["requestId"] == request_id
                && call["turnId"]
                    .as_str()
                    .is_some_and(|turn| turns.contains(turn))
        })
        .count() as u64;
    Ok((models, tools))
}

#[cfg(test)]
mod investigation_budget_tests {
    use super::*;
    use crate::definitions::{LoopChannel, define_loop_channel};
    use crate::llm::ModelStream;

    struct UnusedProtocol;

    #[async_trait::async_trait]
    impl Protocol for UnusedProtocol {
        async fn stream(&self, _: Value) -> Result<ModelStream> {
            panic!("budget selection must never dispatch")
        }
    }

    fn seeded(path: &std::path::Path, changes: &[Value]) -> Session {
        let mut journal = Journal::open(path).unwrap();
        journal.append(changes).unwrap();
        // Exercise the real journal replay and Session's normal record adoption.
        journal.close();
        let journal = Journal::open(path).unwrap();
        let channel = define_loop_channel(LoopChannel {
            recall: None,
            configuration: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            name: "flow".into(),
            version: "1".into(),
            interval_ms: 3_600_000,
            configurations: vec![WorkflowConfiguration {
                name: "probe".into(),
                model: "prov/text".into(),
                instructions: "Probe".into(),
                ..Default::default()
            }],
            progress: None,
            initial: Arc::new(|_| Ok(json!({}))),
            advance: Arc::new(|_, _| Box::pin(async { Ok(()) })),
            timeout_ms: None,
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            read_output: None,
            delegation: None,
        })
        .unwrap()
        .into();
        let session = Session::new(
            SessionParts {
                session_id: "budget".into(),
                channel,
                journal,
                available_hash: "h".into(),
                provider: Value::Null,
                model_entry: Value::Null,
                protocol: Some(Arc::new(UnusedProtocol)),
                authorize: Arc::new(|_| Decision::Allow),
                resolve_credential: Arc::new(|_, _| Ok("secret".into())),
                principal: json!({}),
                registry: Arc::new(crate::core::tool::Registry::new()),
                tools: vec![],
                configurations: vec![],
                delegation: None,
            },
            "2026-01-01T00:00:00Z".into(),
        )
        .unwrap();
        session.adopt_inputs().unwrap();
        session
    }

    fn request(
        reference: &str,
        turn: &str,
        key: &str,
        input: &str,
        purpose: &str,
        origin: &str,
    ) -> Value {
        change(
            format!("request:{reference}"),
            json!({
                "purpose": purpose, "origin": origin,
                "owner": {"submissionId": input, "conversationKey": key, "turnId": turn}
            }),
        )
    }

    fn attempt(id: &str, number: u64, status: &str) -> Value {
        change(
            format!("attempt:{id}"),
            json!({
                "number": number, "status": status,
                "startedAt": "2026-01-01T00:00:00Z", "usage": {"inputTokens": 7}
            }),
        )
    }

    fn call(turn: &str, input: &str, status: &str) -> [Value; 2] {
        [
            change(
                format!("turn:{turn}"),
                json!({"turnId": turn, "requestId": input}),
            ),
            change(
                format!("call:{turn}"),
                json!({
                    "callRef": turn, "turnId": turn, "requestId": input, "status": status
                }),
            ),
        ]
    }

    #[test]
    fn authoritative_attempts_and_tool_turns_keep_original_scoped_budget() {
        for scope in ["", "r1:", "00000000-0000-4000-8000-000000000001:"] {
            let directory = tempfile::tempdir().unwrap();
            let key = format!("conversation:investigation:{scope}lookup");
            let mut changes = vec![
                request(
                    "answer:one",
                    "old-one",
                    &key,
                    "original",
                    "answer",
                    "investigation",
                ),
                attempt("answer:one", 1, "failed"), // legacy stop-unknown still costs
                attempt("answer:one:2", 2, "pending"),
                request("two", "old-two", &key, "original", "answer", "loop-round"),
                attempt("two", 1, "pending"),
                attempt("two:1", 1, "succeeded"), // one authoritative logical attempt
                request(
                    "frozen",
                    "frozen",
                    &key,
                    "original",
                    "answer",
                    "investigation",
                ),
            ];
            changes[1]["value"]["error"] = json!({"code": "stop-unknown"});
            for (reference, input, purpose, origin, conversation) in [
                ("ask", "original", "ask", "investigation", key.clone()),
                (
                    "summary",
                    "original",
                    "summary",
                    "investigation",
                    key.clone(),
                ),
                ("child", "original", "answer", "child-workflow", key.clone()),
                (
                    "generation",
                    "original",
                    "answer",
                    "generation",
                    key.clone(),
                ),
                (
                    "sibling",
                    "original",
                    "answer",
                    "investigation",
                    format!("{key}-sibling"),
                ),
                (
                    "round",
                    "original",
                    "answer",
                    "loop-round",
                    "conversation:investigation:r99:lookup".into(),
                ),
                (
                    "ancestor",
                    "ancestor",
                    "answer",
                    "investigation",
                    key.clone(),
                ),
                (
                    "direct",
                    "original",
                    "answer",
                    "investigation",
                    String::new(),
                ),
            ] {
                changes.push(request(
                    reference,
                    reference,
                    &conversation,
                    input,
                    purpose,
                    origin,
                ));
                changes.push(attempt(&format!("{reference}:1"), 1, "pending"));
                changes.extend(call(reference, input, "not-executed"));
            }
            changes.extend(call("old-one", "original", "failed"));
            changes.extend(call("old-two", "original", "succeeded"));
            changes.extend(call("current", "original", "not-executed"));
            let session = seeded(&directory.path().join("session.jsonl"), &changes);
            let before = std::fs::read(directory.path().join("session.jsonl")).unwrap();
            // Current turn has no request yet; old-one's two attempts do not double its call.
            // The same-conversation summary attempt spends the model ceiling only.
            assert_eq!(
                session
                    .investigation_usage("original", &key, "current")
                    .unwrap(),
                (4, 3)
            );
            assert_eq!(
                session
                    .investigation_usage("original", &key, "old-two")
                    .unwrap(),
                (4, 2)
            );
            assert_eq!(
                session
                    .investigation_usage("other-input", &key, "current")
                    .unwrap(),
                (0, 0)
            );
            assert_eq!(
                std::fs::read(directory.path().join("session.jsonl")).unwrap(),
                before
            );
        }
    }

    #[test]
    fn prefix_related_request_references_do_not_share_attempt_allowance() {
        let directory = tempfile::tempdir().unwrap();
        let key = "conversation:investigation:lookup";
        let session = seeded(
            &directory.path().join("session.jsonl"),
            &[
                request("scope", "old", key, "original", "answer", "investigation"),
                attempt("scope:1", 1, "succeeded"),
                request(
                    "scope:child",
                    "child",
                    key,
                    "original",
                    "answer",
                    "child-workflow",
                ),
                attempt("scope:child:1", 1, "pending"),
            ],
        );
        assert_eq!(
            session
                .investigation_usage("original", key, "current")
                .unwrap(),
            (1, 0)
        );
    }

    #[test]
    fn conflicting_terminal_attempt_identity_is_not_a_zero_budget() {
        let directory = tempfile::tempdir().unwrap();
        let key = "conversation:investigation:lookup";
        let session = seeded(
            &directory.path().join("session.jsonl"),
            &[
                request(
                    "conflict",
                    "old",
                    key,
                    "original",
                    "answer",
                    "investigation",
                ),
                attempt("conflict", 1, "succeeded"),
                attempt("conflict:1", 1, "failed"),
            ],
        );
        assert_eq!(
            session
                .investigation_usage("original", key, "current")
                .unwrap_err()
                .code,
            "corrupt-session"
        );
    }
}
