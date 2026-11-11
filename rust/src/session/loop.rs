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

use super::handle::{Resume, Session, start};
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
/// 外部提交不得声称。调用前已经保存的会话停止拒绝为 `loop-stopped`,
/// 不调用 `initial`,也不创建这一轮。回调期间才落下的停止由接纳方在提交前丢掉这批。
pub(crate) fn stage_first(
    admitted_seq: u64,
    channel: &Channel,
    request_id: &str,
    content: &str,
    stopped: bool,
) -> Result<(Vec<Value>, Value)> {
    if request_id.starts_with(schedule::REQUEST_PREFIX) {
        return Err(Error::new("invalid-request-id", 400));
    }
    if stopped {
        return Err(Error::new("loop-stopped", 409));
    }
    let at = now();
    let flow = flow_declaration(channel)?;
    let record = round_record(
        admitted_seq,
        channel,
        request_id,
        content,
        &at,
        "external",
        1,
    );
    let first = schedule::first_record(&at, interval(channel), request_id);
    Ok((
        admission_batch(record.clone(), &flow, initial(&flow, content)?, first)?,
        record,
    ))
}

/// 组装下一轮(定时接纳)批:重解析那条固定输入、空检查点与推进后的调度。
///
/// 该轮重跑 `initial`,所以它的状态从空开始:上一轮的阶段进度、已缓存请求与调查
/// 都不为它可达,它的对话记在自己的轮命名空间里。这里仅使用捕获的普通值,
/// initial/progress 和 Clock 全在锁外;最终采用仍由 admit 的原提交锁裁决。
fn stage_round(
    admitted_seq: u64,
    original: &Value,
    content: &str,
    channel: &Channel,
    at: &str,
) -> Result<(Vec<Value>, Value)> {
    let flow = flow_declaration(channel)?;
    let request_id = schedule::request_id(at);
    let admitted = round_record(
        admitted_seq,
        channel,
        &request_id,
        content,
        at,
        "schedule",
        rounds(original) + 1,
    );
    Ok((
        admission_batch(
            admitted.clone(),
            &flow,
            initial(&flow, content)?,
            schedule::admitted(original, &request_id, at),
        )?,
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
fn admission_batch(
    record: Value,
    flow: &WorkflowChannel,
    parsed: Value,
    schedule_record: Value,
) -> Result<Vec<Value>> {
    let mut trusted = json!({"source": record["source"], "scheduledAt": record["scheduledAt"]});
    if record.get("deadlineAt").is_some() {
        trusted["deadlineAt"] = record["deadlineAt"].clone();
    }
    let checkpoint = workflow::evaluate_progress(
        flow,
        checkpoint::initial_record(parsed, record["round"].as_i64(), Some(trusted)),
    )?;
    Ok(vec![
        change(
            input_id(record["requestId"].as_str().unwrap_or_default()),
            record.clone(),
        ),
        change(checkpoint::WORKFLOW_KEY.to_owned(), checkpoint),
        change(schedule::LOOP_KEY.to_owned(), schedule_record),
    ])
}

/// 单轮自己的输入记录,携带可信的 `scheduledAt`、`source` 与轮序。
///
/// 声明了 `timeoutMs` 时期限从**该轮**接纳起算,不沿用首轮接纳的那一刻。
fn round_record(
    admitted_seq: u64,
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
        "admittedSeq": admitted_seq,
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

/// 持久化首次接纳前的会话停止,并撤掉定时器。
///
/// 记下的记录只有 `{stoppedAt, rounds:0}`:没有锚点,也没有输入。重复停止
/// 不再追加。已经存在的调度仍走原来的停止修订,不会被这个空形状替换。
pub(crate) fn commit_unadmitted_stop(state: &mut SessionState) -> Result<()> {
    if state.schedule.is_none() {
        let changes = [schedule_change(schedule::stopped_unadmitted(&now()))];
        state.append(&changes)?;
        state.apply(&changes);
        return Ok(());
    }
    if schedule::is_stopped(state.schedule.as_ref()) {
        cancel_timer(state);
        return Ok(());
    }
    let changes = stop_changes(state);
    if changes.is_empty() {
        cancel_timer(state);
    } else {
        state.append(&changes)?;
        state.apply(&changes);
    }
    Ok(())
}

/// 调度是否已经停下;接纳用它拒绝新的一轮。
pub(crate) fn is_stopped(record: Option<&Value>) -> bool {
    schedule::is_stopped(record)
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
    if state.append_raw(&changes).is_err() {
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
    admit(session, &record, &schedule::later(next_at, &due));
}

/// 接纳与失败阻塞都只采用原 waiting schedule;所有宿主 staging 在锁外。
fn admit(session: &Arc<Session>, original: &Value, at: &str) {
    let staging = {
        let state = session.lock();
        if !waiting_for(session, &state, original) {
            return;
        }
        fixed_content(&state, original)
            .map(|content| (state.order.len() as u64 + 1, content.to_owned()))
    };
    let authorized = session.check("execute");
    // 时钟也属于宿主回调,不得夹在最终资格锁内。
    let due = expired(Some(at));
    {
        let mut state = session.lock();
        if !waiting_for(session, &state, original) {
            return;
        }
        let next_at = original["nextAt"].as_str().unwrap_or_default();
        if epoch_ms(at).unwrap_or_default() < epoch_ms(next_at).unwrap_or_default() || !due {
            state.rearm();
            return;
        }
    }
    let outcome = authorized.and_then(|()| {
        let (admitted_seq, content) = staging?;
        stage_round(admitted_seq, original, &content, session.channel(), at)
    });
    let due = expired(Some(at));
    let mut state = session.lock();
    if !waiting_for(session, &state, original) {
        return;
    }
    if !due {
        state.rearm();
        return;
    }
    let prepared = outcome.and_then(|(mut changes, mut record)| {
        // 每轮都是新输入:在最终提交锁内、initial 回调返回之后取当时的选择,
        // 与本轮 input 同批提交;固定时间锚点不受影响。
        super::selection::stamp_admitted(&state, &mut changes, &mut record)?;
        Ok((changes, record))
    });
    let outcome = match prepared {
        Ok((changes, record)) => {
            let seq = state.journal.seq();
            match super::selection::skill_read_needed(&record) {
                Ok(true) => {
                    drop(state);
                    let authorized = super::selection::authorize_selected(session, &record);
                    state = session.lock();
                    match authorized.and_then(|()| {
                        super::selection::skill_read_current(session, &state, seq)
                    }) {
                        Ok(()) => {
                            commit_round(session, &mut state, original, at, changes, &record)
                        }
                        Err(error) => Err(error),
                    }
                }
                Ok(false) => commit_round(session, &mut state, original, at, changes, &record),
                Err(error) => Err(error),
            }
        }
        Err(error) => Err(error),
    };
    if let Err(error) = outcome {
        if waiting_for(session, &state, original) {
            block(&mut state, &error.code);
        }
    }
}

fn commit_round(
    session: &Arc<Session>,
    state: &mut SessionState,
    original: &Value,
    at: &str,
    changes: Vec<Value>,
    record: &Value,
) -> Result<()> {
    if !waiting_for(session, state, original) {
        return Ok(());
    }
    if !expired(Some(at)) {
        state.rearm();
        return Ok(());
    }
    let request_id = record["requestId"].as_str().unwrap_or_default().to_owned();
    state.append_raw(&changes)?;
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
}

fn waiting_for(session: &Session, state: &SessionState, original: &Value) -> bool {
    !session.closing()
        && state.schedule.as_ref() == Some(original)
        && !schedule::holds_no_wait(original)
}

/// 显式恢复的收尾段:被打断轮的收尾经 workflow 的收尾段执行(任何门裁决下),
/// 空闲调度与收尾已完成轮仍等待的调度,重派生属续行,等 `execute` 门放行
/// (design-f12 D3)——获准的首次恢复即经 `ScheduleWait`/`resume_wait` 装表,
/// 无需再次调用。
///
/// 空闲离线期间跨过的时点一个都不补跑,只保留未来那一个(见
/// [`resume_wait`]);重复恢复不改变正常等待,也不重复注册唤醒。
pub(crate) fn settle(session: &Arc<Session>) -> Result<Option<Resume>> {
    if session.lock().recovering.is_some() {
        return workflow::settle(session);
    }
    let record = {
        let state = session.lock();
        state.schedule.clone()
    };
    Ok(record.map(Resume::ScheduleWait))
}

/// 等待调度的续行段(空闲恢复与收尾已完成轮的门后续行共用):跳过所有
/// 离线期间已到点的时点并重新派生定时器。
///
/// 恢复时点仍早于下一时点时保留它并重装唤醒;关闭后不跳过也不重装,调度
/// 原样等待获准后的下一次恢复。
pub(crate) fn resume_wait(session: &Arc<Session>, record: &Value) -> Result<bool> {
    let mut state = session.lock();
    if session.closing() {
        return Ok(false);
    }
    if schedule::holds_no_wait(record) {
        state.rearm();
        return Ok(false);
    }
    let awaited = schedule::settled(record, &now());
    if awaited["nextAt"] == record["nextAt"] {
        state.rearm();
        return Ok(false);
    }
    let changes = [schedule_change(awaited)];
    state.append_raw(&changes)?;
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
