//! workflow 输入的 session 侧协调:接纳、调查闭合、停止与恢复。
//!
//! 模块函数收走拥有状态的 [`Session`],与 [interactive](interactive.rs) 同形:
//! [batch](interactive/batch.rs) 决定"写什么",这里决定 workflow 输入在各边界
//! 上写哪些事实。检查点是恢复锚:失败或停止把活动调查与未配对调用同批闭合,
//! 输入本身只按它自己的终态收尾。

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use serde_json::{Value, json};

use super::handle::{Resume, Session};
use super::state::{
    InvestigationState, SessionState, change, input_id, settled_as, settled_record,
    stopped_terminal, turn_id,
};
use super::submission::Submission;
use super::CancelScope;
use crate::core::conversation::{append_messages, closed_turn, read_messages};
use crate::core::surface::submission_view;
use crate::core::tool::stage_open_closures;
use crate::definitions::{Channel, WorkflowChannel};
use crate::errors::{Error, Result};
use crate::records::checkpoint;
use crate::session::Target;
use crate::util::now;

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
    let mut record = json!({
        "requestId": request_id,
        "content": content,
        "status": "accepted",
        "acceptedAt": now(),
        "admittedSeq": admitted_seq,
    });
    record["branchId"] = json!(branch_id);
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
            changes.push(change(turn_id(&turn), closed_turn(value, "failed", None, None)));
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
pub(crate) fn fail_input(
    session: &Session,
    submission: &Submission,
    request_id: &str,
    code: &str,
) -> Result<()> {
    let Some(record) = session.record(request_id) else {
        return Err(corrupt());
    };
    let mut terminal = record;
    terminal["status"] = json!("failed");
    terminal["code"] = json!(code);
    terminal["failedAt"] = json!(now());
    publish(session, submission, request_id, terminal)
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
pub(crate) fn adopt(session: &Session) -> Result<()> {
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

/// 恢复的收尾段:已保存停止决定的收尾与被打断调查的闭合,在任何门裁决下
/// 执行(design-f12 D3)。
///
/// 检查点是恢复锚,所以输入本身不因重启失败:活动调查以 `result-unknown`
/// 闭合(未配对调用同批配对),已保存的停止决定优先,输入按 cancelled 收尾。
/// 返回的续行([`Resume::Drive`],从最后检查点重入 `advance`)是唯一等
/// `execute` 门放行的部分;被拒时中断保持原状,获准后再次 recover 续行。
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
        publish(session, &submission, &request_id, stopped)?;
        return Ok(Some(Resume::Finished));
    }
    close_investigations(session, &request_id, "result-unknown")?;
    Ok(Some(Resume::Drive(submission)))
}

/// 提交一条 workflow 输入的终态并发布投影;活动调查同批闭合。
///
/// 停止决定晚于终态时以它的收尾为准;已收尾的记录不再改写。
fn publish(
    session: &Session,
    submission: &Submission,
    request_id: &str,
    terminal: Value,
) -> Result<()> {
    // 关闭已开始:终态与调查闭合都不提交,检查点保持可恢复。
    if session.closing() {
        return Ok(());
    }
    let mut state = session.lock();
    if state.input(request_id).is_none_or(settled_record) {
        return Ok(());
    }
    let terminal = stopped_terminal(state.stop.as_ref(), &terminal).unwrap_or(terminal);
    let code = terminal["code"]
        .as_str()
        .or_else(|| terminal["status"].as_str())
        .unwrap_or_default()
        .to_owned();
    let mut changes = vec![change(input_id(request_id), terminal.clone())];
    stage_closures(&state, &mut changes, request_id, &code)?;
    // 一条 loop 轮在终态同一批里推进它留下的调度。
    changes.extend(crate::session::r#loop::terminal_changes(&state, &terminal));
    state.append(&changes)?;
    state.apply(&changes);
    submission.finish(submission_view(&terminal, None));
    Ok(())
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}
