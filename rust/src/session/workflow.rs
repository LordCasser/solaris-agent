//! workflow 输入的 session 侧协调:接纳、调查闭合、停止与恢复。
//!
//! 模块函数收走拥有状态的 [`Session`],与 [interactive](interactive.rs) 同形:
//! [batch](interactive/batch.rs) 决定"写什么",这里决定 workflow 输入在各边界
//! 上写哪些事实。检查点是恢复锚:失败或停止把活动调查与未配对调用同批闭合,
//! 输入本身只按它自己的终态收尾。

use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use serde_json::{Value, json};

use super::CancelScope;
use super::handle::{Resume, Session};
use super::state::{
    CALL_PREFIX, CALL_STATUSES, InvestigationState, SessionState, change, deadline_of, input_id,
    settled_as, settled_record, stopped_terminal, turn_id,
};
use super::submission::Submission;
use crate::core::conversation::{append_messages, closed_turn, message_id, read_messages};
use crate::core::surface::submission_view;
use crate::core::tool::stage_open_closures;
use crate::definitions::{Channel, WorkflowChannel};
use crate::errors::{Error, Result};
use crate::records::{checkpoint, r#loop as loop_schedule};
use crate::session::Target;
use crate::util::{deadline_after, expired, now};

/// 组装 workflow 接纳批:已接纳输入与首个检查点同批提交。
///
/// `initial` 把正文解析成流程状态;解析失败按无效输入拒绝接纳。
pub(crate) fn admission(
    admitted_seq: u64,
    channel: &Channel,
    request_id: &str,
    content: &str,
    branch_id: &str,
) -> Result<(Vec<Value>, Value)> {
    let workflow = channel
        .flow()
        .ok_or_else(|| Error::new("invalid-channel", 500))?;
    let parsed = (workflow.initial)(content).map_err(|_| Error::new("invalid-input", 400))?;
    // 与 loop 轮记录同形:只在声明了期限时写 deadlineAt,从这次接纳起算。
    let deadline = channel.timeout_ms().map(deadline_after);
    let mut record = json!({
        "requestId": request_id,
        "content": content,
        "status": "accepted",
        "acceptedAt": now(),
        "admittedSeq": admitted_seq,
    });
    record["branchId"] = json!(branch_id);
    if let Some(deadline) = deadline {
        record["deadlineAt"] = json!(deadline);
    }
    let changes = vec![
        change(input_id(request_id), record.clone()),
        change(
            checkpoint::WORKFLOW_KEY.to_owned(),
            evaluate_progress(&workflow, checkpoint::initial_record(parsed, None, None))?,
        ),
    ];
    Ok((changes, record))
}

/// initial/显式 save 共用的同步业务投影:调用方不持 Session 锁或 invocation gate。
/// Error 保留宿主稳定语义;仅 progress 的 panic 映射 invalid-progress。
pub(crate) fn evaluate_progress(flow: &WorkflowChannel, mut value: Value) -> Result<Value> {
    if let Some(progress) = &flow.progress {
        let view = checkpoint::callback_view(&value);
        let projected = catch_unwind(AssertUnwindSafe(|| progress(&view)))
            .map_err(|_| Error::new("invalid-progress", 400))??;
        value["progress"] = projected;
    }
    Ok(value)
}

/// 同批闭合活动调查及其未配对调用,并登记失败条目。
///
/// 未派发的调用按 not-executed、已派发的按 failed + 原因闭合,回执进入该调查
/// 自己的对话,因此历史始终配对且不混入公开消息面。声明了委派的 channel 还在
/// 同一批里级联闭合这条调查的 child 子树:调查是委派树的第 0 代父级,它的终态
/// 与子项收尾必须同批落盘,重放才不会看到"父已收尾而 child 仍 working"。
pub(crate) fn stage_closures(
    state: &SessionState,
    changes: &mut Vec<Value>,
    request_id: &str,
    code: &str,
) -> Result<()> {
    let Some(workflow) = state.checkpoint.clone() else {
        return Ok(());
    };
    let mut closed = Vec::new();
    for (key, entry) in workflow["investigations"].as_object().into_iter().flatten() {
        if entry["status"] != "active" {
            continue;
        }
        // 条目里的 `conversationKey` 就是这条调查对话的记录 id(含所属轮的
        // 命名空间),因此闭合总落在它自己的对话上,不猜另一个轮的记录。
        let record_id = entry["conversationKey"]
            .as_str()
            .ok_or_else(corrupt)?
            .to_owned();
        let record = state.investigation(&record_id).ok_or_else(corrupt)?;
        let turn = record.conversation["turnId"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        let mut messages = Vec::new();
        stage_open_closures(
            state,
            Target::Investigation(&record_id),
            changes,
            &mut messages,
            &turn,
            request_id,
            code,
        );
        if !messages.is_empty() {
            append_messages(changes, &record_id, &record.conversation, messages, &turn);
        }
        // 调查子树随父级同批收束;没有 child 时是空操作。
        crate::core::conversation::delegation::stage_turn_closures(state, changes, &turn, code);
        if let Some(value) = state.turns.get(&turn) {
            changes.push(change(
                turn_id(&turn),
                closed_turn(value, "failed", None, None),
            ));
        }
        let mut failed = entry.clone();
        failed["status"] = json!("failed");
        failed["code"] = json!(code);
        closed.push((key.clone(), failed));
    }
    if !closed.is_empty() {
        changes.push(change(
            checkpoint::WORKFLOW_KEY.to_owned(),
            checkpoint::with_investigations(&workflow, &closed),
        ));
    }
    Ok(())
}

/// 以失败收尾一条 workflow 输入:活动调查与未配对调用同批闭合。
///
/// `details` 是本次失败自带的诊断,经与 attempt 记录同一道门之后写在终态的
/// `code` 旁;没有可公开诊断时终态保持 code-only 形状。
pub(crate) fn fail_input(
    session: &Session,
    submission: &Submission,
    request_id: &str,
    code: &str,
    details: Option<&Value>,
) -> Result<()> {
    let Some(record) = session.record(request_id) else {
        return Err(corrupt());
    };
    let mut terminal = record;
    terminal["status"] = json!("failed");
    terminal["code"] = json!(code);
    terminal["failedAt"] = json!(now());
    if let Some(diagnostics) = crate::core::model::public_diagnostics(details) {
        terminal["details"] = diagnostics;
    }
    publish(session, submission, request_id, terminal, code, true, false)
}

/// 组装停止批:停止决定、cancelled 终态、调查闭合与调度 revision。
///
/// `scope` 只在有未来触发的地方可观察,而那只有 loop 有:`Session` 与停止决定
/// 同批结束未来触发(提交 `stoppedAt`,重启后不会再按时点接纳新一轮);
/// `CurrentTurn` 只停这一轮,同批带上该轮自己的调度 revision 而不是停止事实,
/// 于是下一个固定时点照常接纳——取消只停一轮时不得顺手停掉调用方没要求结束
/// 的调度。workflow 输入没有未来触发,两种取值在这里写下的是同一批。
pub(crate) fn stage_cancel(
    state: &SessionState,
    record: &Value,
    scope: CancelScope,
) -> Result<(Vec<Value>, Value)> {
    let request_id = record["requestId"].as_str().unwrap_or_default();
    let stopped = settled_as(record, "cancelled", None);
    let stop = json!({
        "status": "cancelled",
        "requestId": request_id,
        "requestedAt": stopped["cancelledAt"],
    });
    let mut changes = vec![
        change("stop".to_owned(), stop),
        change(input_id(request_id), stopped.clone()),
    ];
    stage_closures(state, &mut changes, request_id, "cancelled")?;
    match scope {
        CancelScope::Session => changes.extend(crate::session::r#loop::stop_changes(state)),
        CancelScope::CurrentTurn => {
            changes.extend(crate::session::r#loop::terminal_changes(state, &stopped));
        }
    }
    Ok((changes, stopped))
}

/// 单独提交一次恢复闭合:被打断的调查以给定原因收尾。
pub(crate) fn close_investigations(session: &Session, request_id: &str, code: &str) -> Result<()> {
    let mut state = session.lock();
    let mut changes = Vec::new();
    stage_closures(&state, &mut changes, request_id, code)?;
    if changes.is_empty() {
        return Ok(());
    }
    state.append(&changes)?;
    state.apply(&changes);
    drop(state);
    // 级联收束的子项不能再继续推进:唤醒等待方并协作取消各驱动任务。
    crate::core::conversation::delegation::notify(session);
    crate::core::conversation::delegation::cancel_tasks(session, None);
    Ok(())
}

/// 收养重放出的检查点记录与仍为 active 的调查对话。
///
/// 还没有被接纳过输入的 session 没有检查点,这不是损坏;已有检查点但形状
/// 不符、或活动条目找不回它的对话/turn/配置名,才是会话损坏,不猜测。
///
/// workflow 通道不装 hydrate,这里克隆整份投影(活动调查的历史与 TS
/// `captureHistory` 一样要全量)。loop 的 hydrate 前缀只按 id 取检查点、
/// 活动调查和它的 turn/call,不解码已闭合历史正文。
pub(crate) fn adopt(session: &Session) -> Result<()> {
    if session.lock().journal.prefix_lazy() {
        return adopt_lazy(session);
    }
    let (value, records, turns) = {
        let state = session.lock();
        (
            state
                .journal
                .records()
                .get(checkpoint::WORKFLOW_KEY)
                .cloned(),
            state.journal.records().clone(),
            state.turns.clone(),
        )
    };
    let Some(value) = value else {
        return Ok(());
    };
    let workflow = checkpoint::checked(&value)?;
    let mut rebuilt = Vec::new();
    for entry in workflow["investigations"]
        .as_object()
        .into_iter()
        .flat_map(|items| items.values())
    {
        if entry["status"] != "active" {
            continue;
        }
        let conversation_key = entry["conversationKey"].as_str().ok_or_else(corrupt)?;
        let conversation = records
            .get(conversation_key)
            .filter(|value| value.is_object())
            .cloned()
            .ok_or_else(corrupt)?;
        let turn = conversation["turnId"]
            .as_str()
            .filter(|turn| !turn.is_empty())
            .ok_or_else(corrupt)?;
        if !turns.contains_key(turn) {
            return Err(corrupt());
        }
        let configuration = conversation["configuration"].as_str().ok_or_else(corrupt)?;
        session.workflow_configuration(configuration)?;
        let messages = read_messages(&records, &conversation)?;
        // 投影按对话的记录 id 索引(记录 id 已含所属轮的命名空间),与执行期
        // `create` 写入的键一致;稳定 key 只在检查点条目里寻址。
        let record_id = conversation_key.to_owned();
        rebuilt.push((
            record_id,
            InvestigationState {
                conversation,
                messages,
            },
        ));
    }
    let mut state = session.lock();
    state.checkpoint = Some(workflow);
    for (record_id, record) in rebuilt {
        state.investigations.insert(record_id, record);
    }
    Ok(())
}

/// loop/generation hydrate 恢复:不克隆整份 records。
fn adopt_lazy(session: &Session) -> Result<()> {
    let (workflow, revived) = {
        let mut state = session.lock();
        let Some(value) = state.journal.materialize(checkpoint::WORKFLOW_KEY)? else {
            return Ok(());
        };
        let workflow = checkpoint::checked(&value)?;
        let mut revived = Vec::new();
        let entries: Vec<Value> = workflow["investigations"]
            .as_object()
            .into_iter()
            .flat_map(|items| items.values().cloned())
            .filter(|entry| entry["status"] == "active")
            .collect();
        for entry in entries {
            let conversation_key = entry["conversationKey"]
                .as_str()
                .ok_or_else(corrupt)?
                .to_owned();
            let conversation = state
                .journal
                .materialize(&conversation_key)?
                .filter(|value| value.is_object())
                .ok_or_else(corrupt)?;
            let turn = conversation["turnId"]
                .as_str()
                .filter(|turn| !turn.is_empty())
                .ok_or_else(corrupt)?
                .to_owned();
            let turn_record = state
                .journal
                .materialize(&turn_id(&turn))?
                .ok_or_else(corrupt)?;
            let configuration = conversation["configuration"]
                .as_str()
                .ok_or_else(corrupt)?
                .to_owned();
            let conversation_id = conversation["conversationId"]
                .as_str()
                .ok_or_else(corrupt)?
                .to_owned();
            let count = conversation["messageCount"]
                .as_u64()
                .filter(|count| *count >= 1)
                .ok_or_else(corrupt)?;
            let mut messages_by_id = BTreeMap::new();
            for index in 0..count as usize {
                let id = message_id(&conversation_id, index);
                let message = state.journal.materialize(&id)?.ok_or_else(corrupt)?;
                messages_by_id.insert(id, message);
            }
            let messages = read_messages(&messages_by_id, &conversation)?;
            let call_keys: Vec<String> = state
                .journal
                .record_keys()
                .iter()
                .filter(|id| id.starts_with(CALL_PREFIX))
                .cloned()
                .collect();
            let mut call_ids = Vec::new();
            for id in call_keys {
                let same_turn = state
                    .journal
                    .peek_record(&id)
                    .and_then(|record| record["turnId"].as_str())
                    == Some(turn.as_str());
                if same_turn {
                    call_ids.push(id);
                }
            }
            let mut calls = Vec::new();
            for id in call_ids {
                let record = state.journal.materialize(&id)?.ok_or_else(corrupt)?;
                let call_ref = id.strip_prefix(CALL_PREFIX).unwrap_or_default();
                if record["callRef"].as_str() != Some(call_ref)
                    || !CALL_STATUSES.contains(&record["status"].as_str().unwrap_or_default())
                    || record["turnId"].as_str().is_none()
                    || crate::core::tool::receipt::checked_continuation(&record).is_err()
                {
                    return Err(corrupt());
                }
                calls.push((call_ref.to_owned(), record));
            }
            revived.push(Revived {
                record_id: conversation_key,
                conversation,
                messages,
                turn_id: turn,
                turn: turn_record,
                calls,
                configuration,
            });
        }
        (workflow, revived)
    };
    for item in &revived {
        session.workflow_configuration(&item.configuration)?;
    }
    let mut state = session.lock();
    for item in revived {
        state.turns.insert(item.turn_id, item.turn);
        for (call_ref, record) in item.calls {
            state.calls.insert(call_ref, record);
        }
        state.investigations.insert(
            item.record_id,
            InvestigationState {
                conversation: item.conversation,
                messages: item.messages,
            },
        );
    }
    state.checkpoint = Some(workflow);
    Ok(())
}

struct Revived {
    record_id: String,
    conversation: Value,
    messages: Vec<Value>,
    turn_id: String,
    turn: Value,
    calls: Vec<(String, Value)>,
    configuration: String,
}

/// 恢复的收尾段:已保存停止决定的收尾与被打断调查的闭合,在任何门裁决下
/// 执行(design-f12 D3)。
///
/// 已保存的停止决定优先,输入按 cancelled 收尾。没有决定的中断输入先判自己
/// 的原期限(与 interactive/generation 的收尾段同判据):已到期沿既有
/// deadline 终态路径以 `failed`/`deadline` 收尾,被打断调查保持没人判过的
/// `result-unknown` 同批闭合;未到期检查点仍是恢复锚,输入不因重启失败,
/// 活动调查以 `result-unknown` 闭合(未配对调用同批配对)。两个收终态的
/// 分支都只落纯持久事实:loop 轮的调度修订同批落盘但收尾段不装表——重
/// 启用属获准的续行,门放行的**同一次**恢复即经 [`Resume::ScheduleWait`]
/// (`resume_wait`)装上仍等待的调度,被拒与未决零装表。返回的续行
/// ([`Resume::Drive`],从最后检查点重入 `advance`)是唯一等 `execute` 门
/// 放行的部分;被拒时中断保持原状,获准后再次 recover 续行。
pub(crate) fn settle(session: &Arc<Session>) -> Result<Option<Resume>> {
    // 只读发现中断;清槽发生在收尾或获准的续行内:被拒的 recover 不消耗中断,
    // 原输入保持恢复资格,获准后再次调用恢复同一输入。
    let recovering = session.lock().recovering.clone();
    let Some(submission) = recovering else {
        return Ok(None);
    };
    let request_id = submission.request_id.clone();
    let record = session.record(&request_id).ok_or_else(corrupt)?;
    let stopped = {
        let state = session.lock();
        stopped_terminal(state.stop.as_ref(), &record)
    };
    if let Some(stopped) = stopped {
        session.lock().recovering.take();
        publish(
            session,
            &submission,
            &request_id,
            stopped,
            "cancelled",
            false,
            false,
        )?;
        return Ok(Some(schedule_resume(session)));
    }
    // 到期判定收尾不驱动:到期说明这轮已不可能从检查点继续,续行留给获准的
    // recover,这里只落已可判定的期限事实。
    if expired(deadline_of(&record).as_deref()) {
        session.lock().recovering.take();
        let terminal = settled_as(&record, "failed", Some("deadline"));
        publish(
            session,
            &submission,
            &request_id,
            terminal,
            "result-unknown",
            false,
            false,
        )?;
        return Ok(Some(schedule_resume(session)));
    }
    close_investigations(session, &request_id, "result-unknown")?;
    Ok(Some(Resume::Drive(submission)))
}

/// 收尾分支的门后续行:loop 仍等待的调度属获准恢复的重启用,门放行即与
/// 空闲恢复同一续行(跳过已过时点并重装唤醒);调度已停止/受阻或非 loop
/// 轮没有可重启用的未来触发,按已处理返回(design-f12 D3)。
fn schedule_resume(session: &Session) -> Resume {
    let schedule = session.lock().schedule.clone();
    match schedule {
        Some(record) if !loop_schedule::holds_no_wait(&record) => Resume::ScheduleWait(record),
        _ => Resume::Finished,
    }
}

/// 收尾一条 blocked 的 workflow/loop 输入:停止决定或到期。
///
/// 替换 blocked 检查点,调查按没人判过的 `result-unknown` 闭合,不重装定时器。
pub(crate) fn close_blocked(
    session: &Session,
    submission: &Submission,
    request_id: &str,
    terminal: Value,
) -> Result<()> {
    publish(
        session,
        submission,
        request_id,
        terminal,
        "result-unknown",
        false,
        true,
    )
}

/// 提交一条 workflow 输入的终态并发布投影;活动调查同批闭合。
///
/// 停止决定晚于终态时以它的收尾为准;已收尾的记录不再改写。调查闭合原因
/// `closure_code` 由调用方给出:执行链失败与停止收尾沿用终态自己的 code,
/// 恢复收尾段的到期收尾只判输入的期限,被打断调查保持没人判过的
/// `result-unknown`。`rearm` 决定提交后是否按最新调度重装定时器:执行链的
/// 普通终态照旧重装(loop 正常轮转仍自动调度),恢复收尾段不重装——它在
/// 任何门裁决下落盘调度事实,被拒的 recover 不得经收尾重启用度,获准的
/// 恢复经 `Resume::ScheduleWait`/`resume_wait` 重新装上(design-f12 D3)。
fn publish(
    session: &Session,
    submission: &Submission,
    request_id: &str,
    terminal: Value,
    closure_code: &str,
    rearm: bool,
    replace_blocked: bool,
) -> Result<()> {
    // 关闭已开始:终态与调查闭合都不提交,检查点保持可恢复。
    if session.closing() {
        return Ok(());
    }
    let mut state = session.lock();
    if state.input(request_id).is_none_or(|record| {
        settled_record(record) && !(replace_blocked && record["status"] == "blocked")
    }) {
        return Ok(());
    }
    let terminal = stopped_terminal(state.stop.as_ref(), &terminal).unwrap_or(terminal);
    let mut changes = vec![change(input_id(request_id), terminal.clone())];
    stage_closures(&state, &mut changes, request_id, closure_code)?;
    // 一条 loop 轮在终态同一批里推进它留下的调度。
    changes.extend(crate::session::r#loop::terminal_changes(&state, &terminal));
    state.append(&changes)?;
    if rearm {
        state.apply(&changes);
    } else {
        state.apply_records(&changes);
    }
    submission.finish(submission_view(&terminal, None));
    Ok(())
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}
