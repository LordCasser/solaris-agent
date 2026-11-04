//! session 的可变状态:input 记录、对话投影、检查点、loop 调度与停止决定。
//!
//! 每个字段都是已提交日志的镜像:写入先经 journal 提交、再由 [`SessionState::apply`]
//! 镜像,读取方(执行策略、视图)只消费这里的事实。接纳顺序(`order`)是 interactive
//! 的 FIFO 依据,冷重放按记录里的 `admittedSeq` 重建。
//!
//! 对话投影按物理身份分派:一条主 conversation 加若干条隔离调查与委派 child 对话,
//! 消息变更按 `message:<conversationId>:<index>` 归入所属对话。调查与 child 都以
//! **自己的日志记录 id** 寻址——记录的 id 已带上轮 scope 或父 turn,所以状态层不另造
//! 一层身份。loop 的调度记录同样镜像在这里,并且是那一个定时器的唯一来源(派生规则
//! 归 [loop](r#loop.rs))。

use std::collections::HashMap;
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
    /// session 自己的弱引用,由 `Session::attach` 在 `Arc` 建立后填上;唤醒回调据此
    /// 回到 session 而不形成所有权环(派生规则见 [loop](r#loop.rs))。
    pub(crate) session: Weak<super::handle::Session>,
    /// 正在执行的主 turn;忙时新输入排队。
    pub(crate) active: Option<String>,
    /// 已保存的停止决定;只作用于它点名的输入。
    pub(crate) stop: Option<Value>,
    pub(crate) submissions: HashMap<String, Arc<Submission>>,
    pub(crate) recovering: Option<Arc<Submission>>,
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
            conversation: None,
            messages: Vec::new(),
            investigations: HashMap::new(),
            children: HashMap::new(),
            inbox: HashMap::new(),
            checkpoint: None,
            schedule: None,
            timer: None,
            session: Weak::new(),
            active: None,
            stop: None,
            submissions: HashMap::new(),
            recovering: None,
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
        for change in changes {
            self.apply_one(change);
        }
        if changes
            .iter()
            .any(|change| change["id"] == schedule::LOOP_KEY)
        {
            self.rearm();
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
        self.input(request_id).is_some_and(|record| self.settled_view(record).is_some())
    }

    /// 一条输入的已收尾结果,工作仍开放时是 None。
    ///
    /// 绑定了 turn 的输入以 turn 为终态源(turn 拥有终态,输入只报投递态);
    /// 没有 turn 的输入按自己的状态词汇收尾(generation/workflow/loop 的
    /// 终态与被丢弃的排队投递)。
    pub(crate) fn settled_view(&self, record: &Value) -> Option<Value> {
        if let Some(turn) = record["turnId"].as_str().and_then(|turn| self.turns.get(turn)) {
            if turn["status"] == "running" {
                return None;
            }
            return Some(crate::core::surface::submission_view(record, Some(turn)));
        }
        settled_record(record).then(|| crate::core::surface::submission_view(record, None))
    }

    /// 一条输入的工作是否被打断、需要显式恢复。
    ///
    /// 绑定了 turn 的输入只在 turn 仍 running 时待恢复;没有 turn 的输入
    /// 是 generation/loop/workflow 已接纳但未收尾的那一条(interactive 的
    /// 排队投递没有工作可恢复,等它自己的提升)。
    pub(crate) fn awaits_recovery(&self, record: &Value) -> bool {
        match record["turnId"].as_str().and_then(|turn| self.turns.get(turn)) {
            Some(turn) => turn["status"] == "running",
            None => !self.interactive() && record["status"] == "accepted",
        }
    }

    /// `view()` 的状态:interactive 由开放 turn → 队列 → 最近的 turn 终态
    /// 推导;其他 kind 报第一条未结束输入的状态,否则最近的非级联终态。
    ///
    /// 只有绑定到输入的 turn 属于主 conversation:调查与 child 的 turn 不是
    /// session 自己的状态。排队投递没有 turn,所以队列状态单列。
    pub(crate) fn view_status(&self) -> Option<&str> {
        if !self.interactive() {
            return self.view_record().and_then(|record| record["status"].as_str());
        }
        let mut latest: Option<&Value> = None;
        for request_id in &self.order {
            let record = &self.inputs[request_id];
            let Some(turn) = record["turnId"].as_str().and_then(|turn| self.turns.get(turn))
            else {
                continue;
            };
            let status = turn["status"].as_str().unwrap_or_default();
            if OPEN_TURNS.contains(&status) {
                return Some(status);
            }
            latest = Some(turn);
        }
        if self
            .order
            .iter()
            .any(|request_id| self.inputs[request_id]["status"] == "queued")
        {
            return Some("queued");
        }
        latest.and_then(|turn| turn["status"].as_str())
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
        for key in ["code", "blockedAt", "failedAt", "completedAt"] {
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

/// 已保存的停止决定作为一条 running turn 的终态,仅当它点名这条 turn。
///
/// 停止之后才抵达的迟到终态不得改写它:turn 以停止决定自己的时刻收尾为
/// cancelled。没有 `requestId` 的旧形状覆盖所有开放 turn。
pub(crate) fn stopped_turn(stop: Option<&Value>, turn: &Value) -> Option<Value> {
    let stop = stop?;
    if turn["status"] != "running"
        || !addresses(stop, turn["requestId"].as_str().unwrap_or_default())
    {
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
    stop.is_some_and(|stop| stop["queue"].as_str() == Some(PRESERVE))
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

/// 停止决定是否点名该输入;旧形状没有 `requestId`,视为覆盖整个 session。
fn addresses(stop: &Value, request_id: &str) -> bool {
    stop["requestId"]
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

/// 把一条 input 记录收尾:沿用原事实,只改状态并加盖时间。
pub(crate) fn settled_as(record: &Value, status: &str, code: Option<&str>) -> Value {
    let mut settled = record.clone();
    settled["status"] = json!(status);
    if let Some(code) = code {
        settled["code"] = json!(code);
    }
    settled[format!("{status}At")] = json!(crate::util::now());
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

    /// interactive 的视图状态由开放 turn → 队列 → 最近 turn 终态推导;
    /// 排队投递没有 turn,队列状态单列。
    #[test]
    fn the_view_status_reads_the_open_turn_then_the_queue_then_the_latest_turn() {
        let directory = tempfile::tempdir().unwrap();
        let mut state = state(SessionKind::Interactive, directory.path());
        state.apply(&[
            json!({"id": "turn:t1", "value": {"turnId": "t1", "requestId": "r1",
                   "status": "running", "startedAt": "2026-01-01T00:00:00.000Z"}}),
            json!({"id": "input:r1", "value": {"requestId": "r1", "status": "accepted", "turnId": "t1"}}),
            json!({"id": "input:r2", "value": {"requestId": "r2", "status": "queued"}}),
        ]);
        assert_eq!(state.view_status(), Some("running"));
        state.apply(&[json!({"id": "turn:t1", "value": {"turnId": "t1", "requestId": "r1",
                        "status": "completed", "output": "answer",
                        "startedAt": "2026-01-01T00:00:00.000Z", "endedAt": "2026-01-01T00:00:01.000Z"}})]);
        assert_eq!(state.view_status(), Some("queued"), "队列还没有排到");
        state.apply(&[json!({"id": "input:r2", "value": {"requestId": "r2",
                        "status": "discarded", "code": "cancelled"}})]);
        assert_eq!(state.view_status(), Some("completed"), "最后归到最近的 turn 终态");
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
