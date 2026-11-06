//! loop 轮的 session 侧协调:调度接纳、定时唤醒、停止与空闲恢复。
//!
//! 一个 loop session 只拥有一条固定外部输入:首次外部接纳同批保存锚点、第一轮
//! 与调度起点;之后每一轮都由服务在固定时点上自己接纳——requestId 由该时点的
//! epoch 毫秒构成,所以同一时点最多接纳一次。轮本身是一条普通流程输入,调查闭合、
//! 终态发布与检查点恢复都沿用 [workflow](workflow.rs);本模块只把"调度记录的
//! revision"与该轮的工作放进同一批,并从已提交的调度派生唯一一个进程内定时器。
//!
//! 固定时点算术在 [records/loop](../records/loop.rs),一轮的执行在
//! [core/execution/loop](../core/execution/loop/README.md)。

use std::sync::Arc;

use serde_json::{Value, json};

use super::handle::{Session, start};
use super::state::{SessionState, input_id};
use super::submission::Submission;
use super::workflow;
use super::{SessionKind, change};
use crate::definitions::{Channel, LoopChannel, WorkflowChannel};
use crate::errors::{Error, Result};
use crate::records::checkpoint;
use crate::records::r#loop as schedule;
use crate::util::{call_later, deadline_after, epoch_ms, expired, now, remaining};

/// 组装首轮(外部接纳)批:输入、检查点与调度起点同一批提交。
///
/// 锚点、第一轮的 `scheduledAt` 与解析出的状态是一个事实,所以回执丢失后按同 ID
/// 重提交拿到的是同一轮,不会另起一份调度。保留前缀 `loop-` 属于服务生成的轮次,
/// 外部提交不得声称。
pub(crate) fn stage_first(
    state: &SessionState,
    channel: &Channel,
    request_id: &str,
    content: &str,
) -> Result<(Vec<Value>, Value)> {
    if request_id.starts_with(schedule::REQUEST_PREFIX) {
        return Err(Error::new("invalid-request-id", 400));
    }
    let at = now();
    let flow = flow_declaration(channel)?;
    let record = round_record(state, channel, request_id, content, &at, "external", 1);
    let first = schedule::first_record(&at, interval(channel), request_id);
    Ok((
        admission_batch(record.clone(), initial(&flow, content)?, first),
        record,
    ))
}

/// 组装下一轮(定时接纳)批:重解析那条固定输入、空检查点与推进后的调度。
///
/// 该轮重跑 `initial`,所以它的状态从空开始:上一轮的阶段进度、已缓存请求与调查
/// 都不为它可达,它的对话记在自己的轮命名空间里。只由 `admit` 在最终资格复查后
/// 同锁组批并提交,不能把组好的批次带到另一次锁持有里。
fn stage_round(state: &SessionState, channel: &Channel, at: &str) -> Result<(Vec<Value>, Value)> {
    let record = state.schedule.as_ref().ok_or_else(corrupt)?;
    let content = fixed_content(state, record)?;
    let flow = flow_declaration(channel)?;
    let request_id = schedule::request_id(at);
    let admitted = round_record(
        state,
        channel,
        &request_id,
        content,
        at,
        "schedule",
        rounds(record) + 1,
    );
    Ok((
        admission_batch(
            admitted.clone(),
            initial(&flow, content)?,
            schedule::admitted(record, &request_id, at),
        ),
        admitted,
    ))
}

/// 那条固定的外部输入正文:调度记录 `first` 点名的输入。
fn fixed_content<'a>(state: &'a SessionState, record: &Value) -> Result<&'a str> {
    let first = record["first"].as_str().unwrap_or_default();
    state
        .input(first)
        .and_then(|input| input["content"].as_str())
        .ok_or_else(corrupt)
}

/// 一轮接纳批:input、该轮首个检查点 revision 与调度 revision 同批。
///
/// 检查点带本轮的轮序与可信调度(`source`/`scheduledAt`,声明期限时还有
/// `deadlineAt`),因此本轮的 `advance` 能读到自己那个固定时点。
fn admission_batch(record: Value, parsed: Value, schedule_record: Value) -> Vec<Value> {
    let mut trusted = json!({"source": record["source"], "scheduledAt": record["scheduledAt"]});
    if record.get("deadlineAt").is_some() {
        trusted["deadlineAt"] = record["deadlineAt"].clone();
    }
    vec![
        change(
            input_id(record["requestId"].as_str().unwrap_or_default()),
            record.clone(),
        ),
        change(
            checkpoint::WORKFLOW_KEY.to_owned(),
            checkpoint::initial_record(parsed, record["round"].as_i64(), Some(trusted)),
        ),
        change(schedule::LOOP_KEY.to_owned(), schedule_record),
    ]
}

/// 单轮自己的输入记录,携带可信的 `scheduledAt`、`source` 与轮序。
///
/// 声明了 `timeoutMs` 时期限从**该轮**接纳起算,不沿用首轮接纳的那一刻。
fn round_record(
    state: &SessionState,
    channel: &Channel,
    request_id: &str,
    content: &str,
    at: &str,
    source: &str,
    round: i64,
) -> Value {
    let deadline = channel.timeout_ms().map(deadline_after);
    let mut record = json!({
        "requestId": request_id,
        "content": content,
        "status": "accepted",
        "acceptedAt": now(),
        "scheduledAt": at,
        "source": source,
        "round": round,
        "admittedSeq": state.order.len() as u64 + 1,
    });
    if let Some(deadline) = deadline {
        record["deadlineAt"] = json!(deadline);
    }
    record
}

/// 一轮终态所属的调度 revision。
///
/// 收尾的轮清掉活动标记并把下一时点推到它结束的时刻之后;受阻的轮保留它的检查点
/// 并让调度停在受阻状态,等宿主决定。别的输入的终态不是这份调度事实。
pub(crate) fn terminal_changes(state: &SessionState, terminal: &Value) -> Vec<Value> {
    terminal_changes_with(state, terminal, now)
}

/// 阶段成功提交使用锁外预取时刻；持 invocation gate 时不调用宿主 Clock。
pub(crate) fn terminal_changes_at(state: &SessionState, terminal: &Value, at: &str) -> Vec<Value> {
    terminal_changes_with(state, terminal, || at.to_owned())
}

fn terminal_changes_with(
    state: &SessionState,
    terminal: &Value,
    at: impl FnOnce() -> String,
) -> Vec<Value> {
    let Some(record) = state.schedule.as_ref() else {
        return Vec::new();
    };
    if record["active"].as_str() != terminal["requestId"].as_str()
        || record.get("stoppedAt").is_some()
    {
        return Vec::new();
    }
    let status = terminal["status"].as_str().unwrap_or_default();
    if status == "blocked" {
        return vec![schedule_change(schedule::blocked(
            record,
            terminal["code"].as_str().unwrap_or_default(),
        ))];
    }
    if super::state::FINISHED.contains(&status) {
        return vec![schedule_change(schedule::settled(record, &at()))];
    }
    Vec::new()
}

/// 结束未来触发的那一次调度 revision;已停止时不再写。
pub(crate) fn stop_changes(state: &SessionState) -> Vec<Value> {
    let Some(record) = state.schedule.as_ref() else {
        return Vec::new();
    };
    if record.get("stoppedAt").is_some() {
        return Vec::new();
    }
    vec![schedule_change(schedule::stopped(record, &now()))]
}

/// 收养重放出的调度记录;形状不符是会话损坏。
pub(crate) fn adopt(session: &Session, record: Option<&Value>) -> Result<()> {
    let adopted = record.map(schedule::checked).transpose()?;
    session.lock().schedule = adopted;
    Ok(())
}

/// 保存本次接纳失败的调度受阻原因;调用方仍持有接纳资格复查时的提交锁。
///
/// 失败与它所属的 schedule 使用同一锁边界,不能把旧快照交给另一次提交。
/// 写入失败时保留已提交位置并撤掉定时器,不在回调里重试。
fn block(state: &mut SessionState, code: &str) {
    let record = state.schedule.as_ref().expect("admission has a schedule");
    let changes = [schedule_change(schedule::blocked(record, code))];
    if state.journal.append(&changes).is_err() {
        state.cancel_timer();
    } else {
        state.apply(&changes);
    }
}

/// 从已镜像的调度派生那一个进程内定时器。
///
/// 调度是定时器的唯一来源:运行中、已停止或已受阻都不装,等待中的调度正好装上
/// 下一个时点;等待期间不占模型或工具许可。唤醒只在 session 的 `Arc` 已建立后
/// 派生——冷重放收养阶段弱引用还是空的,而"读取不创建下一轮"也要求 `view`
/// 与重放不装定时器。回调持弱引用:状态就在 `SessionState` 里,持强引用会形成
/// 永不释放的所有权环;session 已释放时唤醒什么都不做,因为它已无可写之处。
pub(crate) fn rearm(state: &mut SessionState) {
    cancel_timer(state);
    if state.kind != SessionKind::Loop
        || state
            .session
            .upgrade()
            .is_none_or(|session| session.closing())
    {
        return;
    }
    let Some(record) = state.schedule.as_ref() else {
        return;
    };
    if schedule::holds_no_wait(record) {
        return;
    }
    let waiting = record["nextAt"].as_str().unwrap_or_default().to_owned();
    let session = state.session.clone();
    state.timer = Some(call_later(remaining(&waiting), move || {
        if let Some(session) = session.upgrade() {
            fire(&session);
        }
    }));
}

/// 撤掉已装的唤醒;已触发或已撤销的唤醒,撤销是空操作。
pub(crate) fn cancel_timer(state: &mut SessionState) {
    if let Some(timer) = state.timer.take() {
        timer.cancel();
    }
}

/// 定时器回调:接纳最近一个已到点的时点并驱动它,或保存受阻原因。
///
/// 跨过多个时点的唤醒只取最近已到点,被跳过的点不排队补跑;提前到达的唤醒(时钟
/// 向后调整)重新装上原时点,不提前接纳。接纳失败保存原因并让调度停下,不在回调
/// 里无限重试。由 [`SessionState::apply`](super::state::SessionState::apply) 在
/// 调度镜像后装上,所以调用方不持锁。
pub(crate) fn fire(session: &Arc<Session>) {
    session.lock().cancel_timer();
    let Some(record) = session.lock().schedule.clone() else {
        return;
    };
    if schedule::holds_no_wait(&record) {
        return;
    }
    let next_at = record["nextAt"].as_str().unwrap_or_default();
    if !expired(Some(next_at)) {
        // 唤醒提前到达(时钟向后调整):不提前接纳,重新等原来那个时点。
        session.lock().rearm();
        return;
    }
    let anchor = record["anchorAt"].as_str().unwrap_or_default();
    let due = schedule::passed_point(anchor, interval_of(&record), &now());
    admit(session, &schedule::later(next_at, &due));
}

/// 接纳并驱动一轮:授权在锁外,资格复查、组批、落盘与任务登记在同一锁内。
fn admit(session: &Arc<Session>, at: &str) {
    let channel = session.channel();
    let authorized = session.check("execute");
    let mut state = session.lock();
    if session.closing() {
        return;
    }
    let Some(current) = state.schedule.as_ref() else {
        return;
    };
    if schedule::holds_no_wait(current) {
        return;
    }
    // fire 的快照只决定候选时点:停止、另一轮或恢复都可能已经先提交。
    // nextAt 只前进,所以已越过的固定点不能再次 initial 或替换原句柄。
    let next_at = current["nextAt"].as_str().unwrap_or_default();
    if epoch_ms(at).unwrap_or_default() < epoch_ms(next_at).unwrap_or_default()
        || !expired(Some(at))
    {
        state.rearm();
        return;
    }
    let outcome = authorized.and_then(|()| {
        let (changes, record) = stage_round(&state, channel, at)?;
        let request_id = record["requestId"].as_str().unwrap_or_default().to_owned();
        state.journal.append(&changes)?;
        state.apply(&changes);
        let submission = Arc::new(Submission::new(request_id.clone()));
        state
            .submissions
            .insert(request_id.clone(), Arc::clone(&submission));
        state.active = Some(request_id.clone());
        // start 只登记并 spawn,不取 session 锁也不 await。任务登记不能落在
        // 解锁后,否则先拿到锁的 cancel/close 会漏等这条已接纳轮。
        start(session, &submission, &request_id);
        Ok(())
    });
    if let Err(error) = outcome {
        block(&mut state, &error.code);
    }
}

/// 显式恢复:先续行被打断的那一轮,否则跳过所有已到点并重新派生定时器。
///
/// 空闲离线期间跨过的时点一个都不补跑,只保留未来那一个;重复恢复不改变正常等待,
/// 也不重复注册唤醒。
pub(crate) fn recover(session: &Arc<Session>) -> Result<bool> {
    let recovering = session.lock().recovering.take();
    if let Some(submission) = recovering {
        return workflow::recover(session, &submission);
    }
    let mut state = session.lock();
    if session.closing() {
        return Ok(false);
    }
    let Some(record) = state.schedule.as_ref() else {
        return Ok(false);
    };
    if schedule::holds_no_wait(record) {
        state.rearm();
        return Ok(false);
    }
    let awaited = schedule::settled(record, &now());
    if awaited["nextAt"] == record["nextAt"] {
        // 恢复时点仍早于下一时点:保留它并重新装上唤醒。
        state.rearm();
        return Ok(false);
    }
    let changes = [schedule_change(awaited)];
    state.journal.append(&changes)?;
    state.apply(&changes);
    Ok(true)
}

/// 取消目标:仍持有调度的那一轮;纯等待中的调度没有轮可收尾。
pub(crate) fn unfinished(state: &SessionState) -> Option<Value> {
    state
        .order
        .iter()
        .filter_map(|request_id| state.input(request_id))
        .find(|record| {
            !super::state::FINISHED.contains(&record["status"].as_str().unwrap_or_default())
        })
        .cloned()
}

fn schedule_change(value: Value) -> Value {
    change(schedule::LOOP_KEY.to_owned(), value)
}

/// 该 channel 声明的固定间隔(毫秒)。
fn interval(channel: &Channel) -> i64 {
    channel
        .loop_channel()
        .map(LoopChannel::interval)
        .unwrap_or_default()
}

fn interval_of(record: &Value) -> i64 {
    record["intervalMs"].as_i64().unwrap_or_default()
}

fn rounds(record: &Value) -> i64 {
    record["rounds"].as_i64().unwrap_or_default()
}

/// loop 声明投影出的流程声明:一轮就是一条 workflow 输入。
fn flow_declaration(channel: &Channel) -> Result<WorkflowChannel> {
    channel
        .flow()
        .ok_or_else(|| Error::new("invalid-channel", 500))
}

/// 用流程声明的 `initial` 解析正文;解析失败按无效输入拒绝,不产生半初始化轮次。
fn initial(flow: &WorkflowChannel, content: &str) -> Result<Value> {
    (flow.initial)(content).map_err(|_| Error::new("invalid-input", 400))
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}
