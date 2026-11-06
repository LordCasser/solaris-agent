//! Session 句柄:持久接纳、恢复收尾与输入生命周期。
//!
//! 停止决定、取消、blocked 检查点与关闭收尾在 [stop](stop.rs);interactive 的
//! 队列与 turn 协调在 [interactive](interactive.rs);流程 kind 的检查点输入与
//! 调查闭合在 [workflow](workflow.rs),loop 的调度接纳与唤醒在 [loop](r#loop.rs);
//! 执行策略在 [driver](driver.rs)。

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use tokio::sync::watch;

use super::SessionKind;
use super::driver::drive;
use super::r#loop as loop_session;
use super::state::{
    Finalize, INBOX_PREFIX, INPUT_PREFIX, SessionState, Target, change, input_id, stopped_terminal,
    turn_id,
};
use super::submission::Submission;
use super::workflow;
use crate::core::artifacts_dir;
use crate::core::model::Sampling;
use crate::core::surface::{loop_view, session_view, submission_view};
use crate::definitions::{Channel, ToolDefinition, WorkflowChannel, WorkflowConfiguration};
use crate::errors::{Error, Result};
use crate::llm::Protocol;
use crate::records::checkpoint;
use crate::records::r#loop as schedule;
use crate::storage::Journal;
use crate::util::{clone, now};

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

/// 建立一个 session 所需的固定输入:channel 绑定、日志与宿主回调。
pub(crate) struct SessionParts {
    pub session_id: String,
    pub channel: Channel,
    pub provider: Value,
    pub model_entry: Value,
    pub journal: Journal,
    pub protocol: Arc<dyn Protocol>,
    pub authorize: Authorize,
    pub resolve_credential: ResolveCredential,
    pub principal: Value,
    /// 本 channel 的有效用户工具(装配时与 server 注册求交后的上限)。
    pub tools: Vec<Arc<ToolDefinition>>,
    /// workflow channel 的命名配置绑定;其他 kind 为空。
    pub configurations: Vec<ResolvedConfiguration>,
    /// interactive channel 的委派绑定;未声明为空。
    pub delegation: Option<DelegationBinding>,
}

/// 一个 session 及其输入、主 conversation 与停止决定的写入协调。
pub struct Session {
    session_id: String,
    channel: Channel,
    provider: Value,
    model_entry: Value,
    protocol: Arc<dyn Protocol>,
    authorize: Authorize,
    resolve_credential: ResolveCredential,
    principal: Value,
    created_at: String,
    tools: Vec<Arc<ToolDefinition>>,
    configurations: Vec<ResolvedConfiguration>,
    delegation: Option<DelegationBinding>,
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
    /// 等待方唤醒信号:每次终态提交后递增,等待点重新读取已提交事实。
    wake: watch::Sender<u64>,
    state: Mutex<SessionState>,
}

impl Session {
    pub(crate) fn new(parts: SessionParts, created_at: String) -> Result<Self> {
        let kind = SessionKind::of(&parts.channel);
        // 流程 kind 的执行声明在建立时定形一次:loop 的投影因此不再每轮重做。
        let flow = parts.channel.flow();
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
            tools: parts.tools,
            configurations: parts.configurations,
            delegation: parts.delegation,
            flow,
            closing: AtomicBool::new(false),
            wake: watch::Sender::new(0),
            state: Mutex::new(SessionState::new(parts.journal, kind)),
        };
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
    pub(crate) fn restore(parts: SessionParts) -> Result<Self> {
        let created_at = parts
            .journal
            .records()
            .get("session")
            .and_then(|value| value["createdAt"].as_str())
            .map(str::to_owned);
        let Some(created_at) = created_at else {
            return Err(Error::new("corrupt-session", 503));
        };
        let record = parts.journal.records().get(schedule::LOOP_KEY).cloned();
        let kind = SessionKind::of(&parts.channel);
        let session = Self::new(parts, created_at)?;
        session.adopt_stop()?;
        session.adopt_inputs()?;
        session.adopt_inbox();
        if session.channel.is_flow() {
            workflow::adopt(&session)?;
        }
        if kind == SessionKind::Loop {
            loop_session::adopt(&session, record.as_ref())?;
        }
        if session.channel.is_interactive() || session.channel.is_flow() {
            crate::core::conversation::delegation::adopt_children(&session)?;
        }
        Ok(session)
    }

    /// 收养重放出的停止决定;形状不对是会话损坏。
    fn adopt_stop(&self) -> Result<()> {
        let stop = {
            let state = self.lock();
            state.journal.records().get("stop").cloned()
        };
        let stop = match stop {
            Some(stop) if !stop.is_object() => return Err(Error::new("corrupt-session", 503)),
            Some(stop) if stop["requestId"].is_string() || stop["requestId"].is_null() => stop,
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
            let state = self.lock();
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
            // 已纳入的输入必须绑定已存在的 turn;排队投递没有 turn。
            if state.interactive() {
                match record["turnId"].as_str() {
                    None => {
                        if record["status"] == "accepted" {
                            return Err(Error::new("corrupt-session", 503));
                        }
                    }
                    Some(turn) if !state.turns.contains_key(turn) => {
                        return Err(Error::new("corrupt-session", 503));
                    }
                    _ => {}
                }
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
    fn adopt_inbox(&self) {
        let mut state = self.lock();
        let changes: Vec<Value> = state
            .journal
            .records()
            .iter()
            .filter(|(id, _)| id.starts_with(INBOX_PREFIX))
            .map(|(id, record)| change(id.clone(), record.clone()))
            .collect();
        state.apply(&changes);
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
    /// 检查、持久化与登记在同一次锁内完成;流程 kind 的 `initial` 因此是不重入
    /// session 的纯解析回调。
    pub fn submit(self: &Arc<Self>, request_id: &str, content: &str) -> Result<Arc<Submission>> {
        super::admission::submit(self, request_id, content, None, false)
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
        super::admission::submit(self, request_id, content, Some(branch_id), false)
    }

    /// 接纳一条 interactive steer 输入；同 requestId 经当前 read 权返回原句柄。
    ///
    /// 开放主 turn 为 running 或 blocked 时只持久接纳 queued/next-step，不绑定
    /// turn、不追加用户消息、不停止在途执行；空闲时沿普通 next-turn 接纳。
    /// 新 ID 的其他 channel kind 返回 `unsupported-capability`。
    pub fn steer(self: &Arc<Self>, request_id: &str, content: &str) -> Result<Arc<Submission>> {
        super::admission::submit(self, request_id, content, None, true)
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
        super::admission::submit(self, request_id, content, Some(branch_id), true)
    }

    /// 从已选中的 rewind 分支原检查点显式续行，不重新解析原正文。
    ///
    /// 同 requestId 按全 session 幂等返回原句柄；新 ID 仅支持 workflow，且
    /// 每个 rewind 分支只接纳一次。继承事实的当前 read 授权在提交锁外复核。
    pub fn continue_workflow(
        self: &Arc<Self>,
        request_id: &str,
        branch_id: &str,
    ) -> Result<Arc<Submission>> {
        super::continuation::continue_workflow(self, request_id, branch_id)
    }

    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    /// 最小只读摘要。interactive/workflow 按已提交 current branch 及其输入派生
    /// status/active；generation 沿输入记录派生 status，loop 另投影调度段。
    /// 不流出正文，读取不写日志、不派发或恢复工作。
    pub fn view(&self) -> Result<Value> {
        self.check("read")?;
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
    /// 的模型轮已闭合,等待从原 ToolCall 重建——child 子树同规则续跑或以
    /// `result-unknown` 闭合,turn 驱动任务重新启动。须在宿主运行时内调用。
    ///
    /// 这次收尾标记为 `Finalize::Interrupted`:结局是被崩溃丢掉的、没人判过
    /// 这个 turn,所以仍有效的 `queue=preserve` 决定继续管辖它——即使决定点名
    /// 的是崩溃前已经收尾的另一条输入(崩溃可能正落在"队首已被提升成新 turn、
    /// 但尚未派发"之时)。这是唯一传 `Interrupted` 的调用点,其余收尾都是服务
    /// 自己作出的判定。
    pub fn recover(self: &Arc<Self>) -> Result<bool> {
        if self.channel.is_loop() {
            return super::r#loop::recover(self);
        }
        let recovering = {
            let mut state = self.lock();
            state.recovering.take()
        };
        let Some(submission) = recovering else {
            return self.pump();
        };
        if self.channel.is_workflow() {
            return workflow::recover(self, &submission);
        }
        let request_id = submission.request_id.clone();
        let record = self
            .record(&request_id)
            .ok_or_else(|| Error::new("corrupt-session", 503))?;
        if self.resumable(&record) {
            let turn = record["turnId"].as_str().unwrap_or_default().to_owned();
            crate::core::conversation::delegation::resume_after_restart(self, &record, &turn);
            self.notify_waiters();
            start(self, &submission, &request_id);
            return Ok(true);
        }
        self.fail_input(
            &submission,
            &request_id,
            "result-unknown",
            Finalize::Interrupted,
        )?;
        // 已保存的停止决定要求保留队列时,这次收尾没有丢弃它们:提升队首,别把
        // 保留的输入留在无人推进的状态。丢弃过队列时提升自然找不到队首,所以
        // 这里不按选择分支。
        self.pump()?;
        Ok(true)
    }

    /// 一个被打断的 interactive turn 是否从它的挂起等待续跑。
    ///
    /// 尾部仍挂起的 observe(wait) 调用就是该 turn 的已提交位置:它的模型轮
    /// 已闭合(工具批存在),等待从原 ToolCall 重建;其余中断点一律
    /// `result-unknown` 收尾。
    fn resumable(&self, record: &Value) -> bool {
        if !self.channel.is_interactive() {
            return false;
        }
        let Some(turn) = record["turnId"].as_str() else {
            return false;
        };
        crate::core::conversation::delegation::suspended_wait(self, Target::Main, turn).is_some()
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
    ) -> Result<()> {
        if self.channel.is_interactive() {
            return self.fail_turn(submission, request_id, code, finalize);
        }
        if self.channel.is_flow() {
            return workflow::fail_input(self, submission, request_id, code);
        }
        let Some(record) = self.record(request_id) else {
            return Err(Error::new("corrupt-session", 503));
        };
        let mut terminal = record;
        terminal["status"] = json!("failed");
        terminal["code"] = json!(code);
        terminal["failedAt"] = json!(now());
        self.publish_terminal(submission, request_id, terminal)
    }

    /// 提交一个终态 input 记录并发布投影;已收尾时不再写入或覆盖。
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
        if state.settled_for(request_id) {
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
            &self.session_id,
            &self.principal,
        )
    }

    pub(crate) fn channel(&self) -> &Channel {
        &self.channel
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

    pub(crate) fn protocol(&self) -> &Arc<dyn Protocol> {
        &self.protocol
    }

    /// interactive 的委派绑定;未声明委派的 channel 没有。
    pub(crate) fn delegation(&self) -> Option<&DelegationBinding> {
        self.delegation.as_ref()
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
    pub(crate) fn tools(&self) -> &[Arc<ToolDefinition>] {
        &self.tools
    }

    /// 一个工具名在本 session 上声明的材料来源。
    ///
    /// 按**全部可派发的工具面**解析:channel 自己的用户工具、每个 workflow
    /// 命名配置与每个委派目标。一条已提交事实可能出自调查或 child 使用主
    /// channel 从未声明的配置工具,只按 channel 面查会让宿主看到空来源,
    /// 于是来源策略被绕过。任何派发面上都找不到这个名字时没有来源。
    pub(crate) fn declared_sources(&self, name: &str) -> Vec<String> {
        let mut declared: Vec<&Arc<ToolDefinition>> = self.tools.iter().collect();
        for resolved in &self.configurations {
            declared.extend(resolved.tools.iter());
        }
        if let Some(binding) = &self.delegation {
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

    /// 全部工具调用记录(预算计数用)。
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
                .ok_or_else(|| Error::new("invalid-workflow-call", 409))?;
            entry["conversationKey"]
                .as_str()
                .ok_or_else(|| Error::new("corrupt-session", 503))?
                .to_owned()
        };
        self.investigation_history(&record).map(|_| ())
    }

    /// 当前输入树或 continuation 固定祖先前缀中的原调用；定位不触发授权。
    pub(crate) fn workflow_call(&self, record: &Value, call_ref: &str) -> Result<Value> {
        let invalid = || Error::new("invalid-workflow-call", 409);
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

    /// 同一输入、同一 scoped 稳定调查历次 turn 的实际 answer attempt 与工具消耗。
    ///
    /// owner 来自原冻结 request，关闭前的 pending/stop-unknown 同样计数；ask、
    /// summary、其他稳定 key、祖先 submission 和 child 请求都不进入此调查的预算。
    /// 当前 turn 在首个 request 冻结前已接纳的调用也消耗工具额度。
    pub(crate) fn investigation_usage(
        &self,
        request_id: &str,
        key: &str,
        current_turn: &str,
    ) -> Result<(u64, u64)> {
        let state = self.lock();
        let records = state.journal.records();
        let mut references = std::collections::BTreeSet::new();
        let mut turns = std::collections::BTreeSet::new();
        for (id, request) in records {
            let Some(reference) = id.strip_prefix("request:") else {
                continue;
            };
            if request["purpose"] != "answer"
                || !matches!(request["origin"].as_str(), Some("investigation" | "loop-round"))
                || request["owner"]["submissionId"] != request_id
                || request["owner"]["conversationKey"] != key
            {
                continue;
            }
            references.insert(reference);
            if let Some(turn) = request["owner"]["turnId"].as_str() {
                turns.insert(turn);
            }
        }
        let models = super::stop::select_attempts(&state.journal)?
            .iter()
            .filter(|attempt| references.contains(attempt.request_reference))
            .count() as u64;
        if state.turns.get(current_turn).is_some_and(|turn| turn["requestId"] == request_id) {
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

    /// 本 session 驱动流程用的声明(见字段说明);非流程 kind 没有。
    pub(crate) fn flow(&self) -> Option<&WorkflowChannel> {
        self.flow.as_ref()
    }

    /// 按名字解析一个 workflow 命名配置;未声明的名字是无效调用。
    pub(crate) fn workflow_configuration(&self, name: &str) -> Result<ResolvedConfiguration> {
        self.configuration(name)
            .cloned()
            .ok_or_else(|| Error::new("invalid-workflow-call", 409))
    }

    /// 按名字借用一份 workflow 命名配置的绑定(采样身份需要它的生存期)。
    pub(crate) fn configuration(&self, name: &str) -> Option<&ResolvedConfiguration> {
        self.configurations
            .iter()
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
        if state.settled_for(request_id) { return Err(Error::new("invalid-workflow-call", 409)); }
        let workflow = state.checkpoint.as_ref().ok_or_else(|| Error::new("corrupt-session", 503))?;
        let workflow = checkpoint::with_request(workflow, key, text);
        let changes = vec![
            change(
                format!("attempt:{reference}:{}", attempt["number"]),
                attempt,
            ),
            change(checkpoint::WORKFLOW_KEY.to_owned(), workflow),
        ];
        state.append(&changes)?;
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
    pub(crate) fn lock(&self) -> std::sync::MutexGuard<'_, SessionState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// 启动一条已接纳 input 的驱动任务。
///
/// 先登记驱动任务再 spawn:join 永不漏等已结算的任务。
pub(crate) fn start(session: &Arc<Session>, submission: &Arc<Submission>, request_id: &str) {
    submission.attach();
    let session = Arc::clone(session);
    let submission = Arc::clone(submission);
    let request_id = request_id.to_owned();
    tokio::spawn(async move { drive(&session, &submission, &request_id).await });
}

/// 重放出的 input 记录形状:身份、状态词汇与可复用的正文。
fn valid_record(record: &Value, request_id: &str) -> bool {
    const STATUSES: [&str; 7] = [
        "accepted",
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
            name: "flow".into(), version: "1".into(), interval_ms: 3_600_000,
            configurations: vec![WorkflowConfiguration {
                name: "probe".into(), model: "prov/text".into(),
                instructions: "Probe".into(), ..Default::default()
            }],
            initial: Arc::new(|_| Ok(json!({}))),
            advance: Arc::new(|_, _| Box::pin(async { Ok(()) })),
            timeout_ms: None, max_model_calls: None, max_tool_calls: None, max_concurrent_tools: None,
            read_output: None,
        }).unwrap().into();
        let session = Session::new(SessionParts {
            session_id: "budget".into(), channel, journal,
            provider: Value::Null, model_entry: Value::Null,
            protocol: Arc::new(UnusedProtocol), authorize: Arc::new(|_| Decision::Allow),
            resolve_credential: Arc::new(|_, _| Ok("secret".into())),
            principal: json!({}), tools: vec![], configurations: vec![], delegation: None,
        }, "2026-01-01T00:00:00Z".into()).unwrap();
        session.adopt_inputs().unwrap();
        session
    }

    fn request(reference: &str, turn: &str, key: &str, input: &str, purpose: &str, origin: &str) -> Value {
        change(format!("request:{reference}"), json!({
            "purpose": purpose, "origin": origin,
            "owner": {"submissionId": input, "conversationKey": key, "turnId": turn}
        }))
    }

    fn attempt(id: &str, number: u64, status: &str) -> Value {
        change(format!("attempt:{id}"), json!({
            "number": number, "status": status,
            "startedAt": "2026-01-01T00:00:00Z", "usage": {"inputTokens": 7}
        }))
    }

    fn call(turn: &str, input: &str, status: &str) -> [Value; 2] {
        [
            change(format!("turn:{turn}"), json!({"turnId": turn, "requestId": input})),
            change(format!("call:{turn}"), json!({
                "callRef": turn, "turnId": turn, "requestId": input, "status": status
            })),
        ]
    }

    #[test]
    fn authoritative_attempts_and_tool_turns_keep_original_scoped_budget() {
        for scope in ["", "r1:", "00000000-0000-4000-8000-000000000001:"] {
            let directory = tempfile::tempdir().unwrap();
            let key = format!("conversation:investigation:{scope}lookup");
            let mut changes = vec![
                request("answer:one", "old-one", &key, "original", "answer", "investigation"),
                attempt("answer:one", 1, "failed"), // legacy stop-unknown still costs
                attempt("answer:one:2", 2, "pending"),
                request("two", "old-two", &key, "original", "answer", "loop-round"),
                attempt("two", 1, "pending"),
                attempt("two:1", 1, "succeeded"), // one authoritative logical attempt
                request("frozen", "frozen", &key, "original", "answer", "investigation"),
            ];
            changes[1]["value"]["error"] = json!({"code": "stop-unknown"});
            for (reference, input, purpose, origin, conversation) in [
                ("ask", "original", "ask", "investigation", key.clone()),
                ("summary", "original", "summary", "investigation", key.clone()),
                ("child", "original", "answer", "child-workflow", key.clone()),
                ("generation", "original", "answer", "generation", key.clone()),
                ("sibling", "original", "answer", "investigation", format!("{key}-sibling")),
                ("round", "original", "answer", "loop-round", "conversation:investigation:r99:lookup".into()),
                ("ancestor", "ancestor", "answer", "investigation", key.clone()),
                ("direct", "original", "answer", "investigation", String::new()),
            ] {
                changes.push(request(reference, reference, &conversation, input, purpose, origin));
                changes.push(attempt(&format!("{reference}:1"), 1, "pending"));
                changes.extend(call(reference, input, "not-executed"));
            }
            changes.extend(call("old-one", "original", "failed"));
            changes.extend(call("old-two", "original", "succeeded"));
            changes.extend(call("current", "original", "not-executed"));
            let session = seeded(&directory.path().join("session.jsonl"), &changes);
            let before = std::fs::read(directory.path().join("session.jsonl")).unwrap();
            // Current turn has no request yet; old-one's two attempts do not double its call.
            assert_eq!(session.investigation_usage("original", &key, "current").unwrap(), (3, 3));
            assert_eq!(session.investigation_usage("original", &key, "old-two").unwrap(), (3, 2));
            assert_eq!(session.investigation_usage("other-input", &key, "current").unwrap(), (0, 0));
            assert_eq!(std::fs::read(directory.path().join("session.jsonl")).unwrap(), before);
        }
    }

    #[test]
    fn prefix_related_request_references_do_not_share_attempt_allowance() {
        let directory = tempfile::tempdir().unwrap();
        let key = "conversation:investigation:lookup";
        let session = seeded(&directory.path().join("session.jsonl"), &[
            request("scope", "old", key, "original", "answer", "investigation"),
            attempt("scope:1", 1, "succeeded"),
            request("scope:child", "child", key, "original", "answer", "child-workflow"),
            attempt("scope:child:1", 1, "pending"),
        ]);
        assert_eq!(session.investigation_usage("original", key, "current").unwrap(), (1, 0));
    }

    #[test]
    fn conflicting_terminal_attempt_identity_is_not_a_zero_budget() {
        let directory = tempfile::tempdir().unwrap();
        let key = "conversation:investigation:lookup";
        let session = seeded(&directory.path().join("session.jsonl"), &[
            request("conflict", "old", key, "original", "answer", "investigation"),
            attempt("conflict", 1, "succeeded"),
            attempt("conflict:1", 1, "failed"),
        ]);
        assert_eq!(session.investigation_usage("original", key, "current").unwrap_err().code, "corrupt-session");
    }
}
