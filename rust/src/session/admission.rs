//! 普通输入与 steer 的唯一 session 接纳边界。
//!
//! requestId 幂等、分支资格、容量判定、批次提交与句柄登记都在同一把
//! `SessionState` 锁内完成。流程 initial/progress 在两段短锁之间求值,成功
//! 提交后同锁登记流程驱动;其他 kind 仍沿原启动路径。

use std::sync::Arc;

use super::handle::{Session, start, validate_input};
use super::interactive::{admission, admission_on_branch, require_capacity};
use super::r#loop as loop_session;
use super::state::{OPEN_TURNS, SessionState, change, input_id, stopped_turn};
use super::submission::Submission;
use super::{SessionKind, SubmitMode, SubmitOptions, Submitter, workflow};
use crate::core::conversation::inbox::{self, TargetKind};
use crate::core::conversation::{INTERRUPT_NOTE, RECORD_KEY, append_messages};
use crate::errors::{Error, Result};
use crate::records::attempt::select_attempts;
use crate::records::timeline;

/// 统一选项接纳入口:分派 followUp、steer 与同轮原位打断(`mode = Interrupt`)。
pub(crate) fn submit_with_options(
    session: &Arc<Session>,
    request_id: &str,
    content: &str,
    options: SubmitOptions<'_>,
) -> Result<Arc<Submission>> {
    let mode = options.mode.unwrap_or(SubmitMode::FollowUp);
    if mode == SubmitMode::Interrupt {
        return submit_interrupt(session, request_id, content, options);
    }
    let state = match replay(
        session,
        session.lock(),
        request_id,
        options.submitter.as_ref(),
    )? {
        Replay::Existing(existing) => return Ok(existing),
        Replay::Open(state) => state,
    };
    if options.turn_id.is_some() {
        return Err(Error::new("invalid-input", 400));
    }
    drop(state);
    submit(
        session,
        request_id,
        content,
        options.branch_id,
        mode == SubmitMode::Steer,
        options.submitter,
    )
}

/// 同轮原位打断接纳:首个宿主回调前捕获分支与候选采样,最终同步段单批落盘生效。
fn submit_interrupt(
    session: &Arc<Session>,
    request_id: &str,
    content: &str,
    options: SubmitOptions<'_>,
) -> Result<Arc<Submission>> {
    let state = match replay(
        session,
        session.lock(),
        request_id,
        options.submitter.as_ref(),
    )? {
        Replay::Existing(existing) => return Ok(existing),
        Replay::Open(state) => state,
    };
    let Some(turn_id) = options.turn_id.filter(|id| !id.is_empty()) else {
        return Err(Error::new("invalid-input", 400));
    };
    if options.branch_id.is_some_and(str::is_empty) {
        return Err(Error::new("invalid-branch-id", 400));
    }
    validate_input(request_id, content)?;
    if let Some(submitter) = options.submitter.as_ref() {
        require_submitter_shape(submitter)?;
    }
    if state.kind != SessionKind::Interactive || options.submitter.is_some() {
        return Err(Error::new("unsupported-capability", 400));
    }
    let entry_branch = current_branch(&state, None)?;
    let branch_id = options
        .branch_id
        .map_or_else(|| entry_branch.clone(), str::to_owned);
    let captured = interrupt_candidate(&state, turn_id)?;
    drop(state);

    session.check("submit")?;
    let at = crate::util::now();

    let mut state = session.lock();
    state = match replay(session, state, request_id, None)? {
        Replay::Existing(existing) => return Ok(existing),
        Replay::Open(state) => state,
    };
    super::summary_resume::require_no_manual(&state)?;
    let _ = current_branch(&state, Some(&entry_branch))?;
    let _ = current_branch(&state, Some(&branch_id))?;

    let Some(turn) = state.turns.get(turn_id).cloned() else {
        return Err(Error::new("turn-not-found", 404));
    };
    let Some(turn_owner_id) = turn["requestId"].as_str() else {
        return Err(corrupt());
    };
    let Some(turn_owner) = state.input(turn_owner_id) else {
        return Err(Error::new("turn-not-found", 404));
    };
    if turn_owner["turnId"].as_str() != Some(turn_id) {
        return Err(Error::new("turn-not-found", 404));
    }
    let other_open = state.inputs.values().any(|inp| {
        matches!(inp["status"].as_str(), Some("accepted" | "included"))
            && inp["turnId"].as_str().is_some_and(|tid| {
                tid != turn_id
                    && state.turns.get(tid).is_some_and(|t| {
                        OPEN_TURNS.contains(&t["status"].as_str().unwrap_or_default())
                    })
            })
    });
    if turn_owner["branchId"].as_str() != Some(branch_id.as_str()) || other_open {
        return Err(Error::new("turn-mismatch", 409));
    }
    let effective_dl = match (
        turn_owner["deadlineAt"].as_str(),
        turn["deadlineAt"].as_str(),
    ) {
        (Some(a), Some(b)) => Some(if crate::util::epoch_ms(a) <= crate::util::epoch_ms(b) {
            a
        } else {
            b
        }),
        (Some(v), None) | (None, Some(v)) => Some(v),
        (None, None) => None,
    };
    let at_ms = crate::util::epoch_ms(&at);
    if !OPEN_TURNS.contains(&turn["status"].as_str().unwrap_or_default())
        || stopped_turn(state.stop.as_ref(), &turn).is_some()
        || effective_dl.is_some_and(|dl| crate::util::epoch_ms(dl) <= at_ms)
    {
        return Err(Error::new("turn-finished", 409));
    }
    if state.journal.closed() {
        return Err(Error::new("session-closed", 503));
    }
    let current = interrupt_candidate(&state, turn_id)?;
    let (Some(captured), Some((request_ref, attempt_num))) = (&captured, current) else {
        return Err(Error::new("no-interruptible-answer", 409));
    };
    if session.closing()
        || turn["status"] != "running"
        || captured.0 != request_ref
        || captured.1 != attempt_num
        || state.inputs.values().any(|inp| inp["status"] == "pending")
    {
        return Err(Error::new("no-interruptible-answer", 409));
    }

    let timeout_ms =
        super::selection::selected_timeout(&state)?.or_else(|| session.channel().timeout_ms());
    let mut input_record = serde_json::json!({
        "requestId": request_id,
        "content": content,
        "branchId": branch_id,
        "status": "pending",
        "turnId": turn_id,
        "interrupt": {"requestRef": request_ref, "attempt": attempt_num},
        "acceptedAt": at,
        "admittedSeq": state.order.len() as u64 + 1,
    });
    if let (Some(ms), Some(base_ms)) = (timeout_ms, at_ms) {
        input_record["deadlineAt"] = serde_json::json!(crate::util::iso_at(base_ms + ms as i64));
    }

    let selected = select_attempts(state.journal.records(), state.journal.order())?
        .into_iter()
        .find(|item| item.request_reference == request_ref && item.number == attempt_num)
        .ok_or_else(|| Error::new("no-interruptible-answer", 409))?;
    let attempt_key = selected.id.to_owned();
    let pending_attempt_val = selected.value.clone();
    let conversation = state.conversation.as_ref().ok_or_else(corrupt)?.clone();
    let index = conversation["messageCount"].as_u64().ok_or_else(corrupt)? as usize;

    let mut changes = vec![
        change(input_id(request_id), input_record),
        change(
            format!("interrupt:{request_ref}:{attempt_num}"),
            serde_json::json!({
                "requestId": request_id,
                "turnId": turn_id,
                "branchId": branch_id,
                "requestRef": request_ref,
                "attempt": attempt_num,
                "index": index,
            }),
        ),
    ];
    append_messages(
        &mut changes,
        RECORD_KEY,
        &conversation,
        vec![serde_json::json!({
            "role": "system",
            "kind": "interrupt",
            "content": INTERRUPT_NOTE,
            "requestId": request_id,
            "createdAt": at,
        })],
        turn_id,
    );
    changes.push(change(attempt_key, pending_attempt_val));

    let obs_handle = state.commit_interrupt_batch(&request_ref, attempt_num, &mut changes)?;
    let submission = Arc::new(Submission::new(request_id.to_owned()));
    state
        .submissions
        .insert(request_id.to_owned(), Arc::clone(&submission));
    drop(state);

    crate::core::model::observation::lock(&obs_handle).interrupt();
    session.notify_waiters();
    Ok(submission)
}

/// 按物理登记序取指定主轮最新冻结的 `interactive-turn/answer` 请求。
pub(crate) fn latest_main_answer(
    state: &SessionState,
    turn_id: &str,
) -> Option<(String, serde_json::Value)> {
    let records = state.journal.records();
    state.journal.order().iter().rev().find_map(|id| {
        let reference = id.strip_prefix("request:")?;
        let record = records.get(id)?;
        (record["origin"] == "interactive-turn"
            && record["purpose"] == "answer"
            && record["owner"]["turnId"].as_str() == Some(turn_id)
            && record["owner"]["conversationKey"].as_str() == Some(RECORD_KEY))
        .then(|| (reference.to_owned(), record.clone()))
    })
}

/// 当前进程内已实际启动(`started == true`)且尚未持久采纳结果或失效决定的主回答采样。
pub(crate) fn interrupt_candidate(
    state: &SessionState,
    turn_id: &str,
) -> Result<Option<(String, u64)>> {
    let Some((request_ref, answer)) = latest_main_answer(state, turn_id) else {
        return Ok(None);
    };
    if answer.get("result").is_some() {
        return Ok(None);
    }
    let records = state.journal.records();
    let attempt = crate::core::execution::next_attempt_number_in(records, &request_ref) - 1;
    if attempt < 1 || records.contains_key(&format!("interrupt:{request_ref}:{attempt}")) {
        return Ok(None);
    }
    let is_pending = select_attempts(records, state.journal.order())?
        .into_iter()
        .any(|item| {
            item.request_reference == request_ref
                && item.number == attempt
                && item.value["status"] == "pending"
        });
    if !is_pending {
        return Ok(None);
    }
    let started = state
        .attempt_observations
        .get(&(request_ref.clone(), attempt))
        .is_some_and(|handle| crate::core::model::observation::lock(handle).started);
    Ok(started.then_some((request_ref, attempt)))
}

/// 在最终提交锁内接纳输入。`branch_id == None` 表示捕获此刻的 current。
///
/// `steer` 只改变新 interactive 输入的投递位置；开放主 turn 时登记为
/// queued/next-step，空闲时沿普通 next-turn 接纳，不停止或另起执行。
/// 已登记的 requestId 按全 session 幂等优先于 branch/content/kind 校验：命中与取
/// 句柄在 state 锁内完成，释放锁后在交付前检查一次当前 `read`。原句柄及其
/// 分支、正文不可变，所以旧 ID 不再重做分支、正文或 kind 校验；拒绝或无法
/// 确认读取权时不返回句柄、不追加记录、不派发模型。
/// 新 ID 在格式校验之后、任何宿主 staging 回调与业务校验之前过一次
/// `submit` 门（design-f12 D1）：拒绝零追加、零宿主回调，错误优先级固化为
/// "格式→授权→业务"。
pub(crate) fn submit(
    session: &Arc<Session>,
    request_id: &str,
    content: &str,
    branch_id: Option<&str>,
    steer: bool,
    submitter: Option<Submitter>,
) -> Result<Arc<Submission>> {
    let state = match replay(session, session.lock(), request_id, submitter.as_ref())? {
        Replay::Existing(existing) => return Ok(existing),
        Replay::Open(state) => state,
    };

    if steer && state.kind != SessionKind::Interactive {
        return Err(Error::new("unsupported-capability", 400));
    }
    // requestId 形状与正文先于授权与业务校验:多错误输入的错误优先级固化为
    // "格式→授权→业务"(design-f12 D1)。带提交者的新 ID 紧接着校验两个非空
    // 字段，再拒绝非 interactive followUp，然后才过 submit 门。
    validate_input(request_id, content)?;
    if let Some(submitter) = submitter.as_ref() {
        require_submitter_shape(submitter)?;
        if steer || state.kind != SessionKind::Interactive {
            return Err(Error::new("unsupported-capability", 400));
        }
    }
    // 新 ID 的 submit 门:在幂等查找与格式校验之后、任何宿主 staging 回调与
    // 业务校验(branch/current/容量)之前;拒绝或无法确认时零追加、零宿主回调
    // (design-f12 D1)。replay 路径维持上面的 read。普通 submit、steer、
    // continue_workflow 与忙时 interrupt_and_send 的四个接纳入口共用同一位。
    // 只有这次可信新接纳才把 submitter 附在原授权描述上。
    drop(state);
    if let Some(submitter) = submitter.as_ref() {
        session.check_submit(submitter)?;
    } else {
        session.check("submit")?;
    }
    let mut state = session.lock();
    // 授权回调可能重入并接纳同一个 ID。重新拿锁后先按原 read 复核，
    // 已有记录直接返回或冲突，不能再用本次批次覆盖它。
    state = match replay(session, state, request_id, submitter.as_ref())? {
        Replay::Existing(existing) => return Ok(existing),
        Replay::Open(state) => state,
    };
    if state.kind == SessionKind::Interactive {
        super::summary_resume::require_no_manual(&state)?;
    }
    if matches!(state.kind, SessionKind::Generation | SessionKind::Loop) {
        if branch_id.is_some() {
            return Err(Error::new("unsupported-capability", 400));
        }
        // 保留 generation/loop 原默认接纳顺序与 input-limit 行为。
        if !state.order.is_empty() {
            return Err(Error::new("input-limit", 409));
        }
    }

    let accepted_branch = match state.kind {
        SessionKind::Interactive | SessionKind::Workflow => {
            Some(current_branch(&state, branch_id)?)
        }
        SessionKind::Generation | SessionKind::Loop => None,
    };

    if state.kind == SessionKind::Workflow {
        let branch = accepted_branch.as_deref().ok_or_else(corrupt)?;
        if !is_initial_branch(&state, branch)? {
            return Err(Error::new("invalid-input", 400));
        }
        if !state.order.is_empty() {
            return Err(Error::new("input-limit", 409));
        }
    }
    if state.kind == SessionKind::Interactive {
        require_capacity(&state, session.channel(), &[], 1)?;
    }

    // 流程回调与时间来源都可重入。只捕获普通 staging 数据,不预占输入或句柄。
    let staged_flow = if matches!(state.kind, SessionKind::Workflow | SessionKind::Loop) {
        let admitted_seq = state.order.len() as u64 + 1;
        let original_head = if state.kind == SessionKind::Workflow {
            timeline::checked_timeline(state.journal.records())?
                .current
                .map(|current| current.head)
        } else {
            None
        };
        let original_schedule = state.schedule.clone();
        let looped = state.kind == SessionKind::Loop;
        let already_stopped = looped && loop_session::is_stopped(state.schedule.as_ref());
        drop(state);
        let staged = if looped {
            loop_session::stage_first(
                admitted_seq,
                session.channel(),
                request_id,
                content,
                already_stopped,
            )
        } else {
            workflow::admission(
                admitted_seq,
                session.channel(),
                request_id,
                content,
                accepted_branch.as_deref().ok_or_else(corrupt)?,
            )
        };
        state = session.lock();
        // 同 ID 在回调里成功接纳时优先返回原句柄,仍锁外复核当前读取权。
        state = match replay(session, state, request_id, submitter.as_ref())? {
            Replay::Existing(existing) => return Ok(existing),
            Replay::Open(state) => state,
        };
        if session.closing() {
            return Err(Error::new("session-closed", 503));
        }
        if !looped {
            let branch = current_branch(&state, accepted_branch.as_deref())?;
            if !is_initial_branch(&state, &branch)? {
                return Err(Error::new("invalid-input", 400));
            }
            if !state.order.is_empty() {
                return Err(Error::new("input-limit", 409));
            }
            let current = timeline::checked_timeline(state.journal.records())?
                .current
                .ok_or_else(corrupt)?;
            if Some(current.head) != original_head {
                return Err(Error::new("stale-branch", 409));
            }
        }
        if !state.order.is_empty() {
            return Err(Error::new("input-limit", 409));
        }
        if looped {
            // 保留前缀先于停止:外部不得声称服务轮次,即使调度已经停下。
            if let Err(error) = &staged {
                if error.code == "invalid-request-id" {
                    return Err(error.clone());
                }
            }
            // 停止赢了同锁竞争(含落在 initial/progress 里的那一次):丢掉
            // 尚未提交的首轮批,不创建输入,也不装表。
            if loop_session::is_stopped(state.schedule.as_ref()) {
                return Err(Error::new("loop-stopped", 409));
            }
            if state.schedule != original_schedule {
                return Err(Error::new("invalid-workflow-call", 400));
            }
        }
        Some(staged?)
    } else {
        None
    };
    let mut wakeup = true;
    let (mut changes, mut record) = match state.kind {
        SessionKind::Loop | SessionKind::Workflow => staged_flow.expect("flow staging"),
        SessionKind::Interactive => {
            let branch = accepted_branch.as_deref().ok_or_else(corrupt)?;
            let next_step = steer && has_open_main_turn(&state, branch);
            let active = if steer {
                !next_step
            } else {
                state.active.is_none()
            };
            let target = if next_step {
                TargetKind::NextStep
            } else {
                TargetKind::NextTurn
            };
            let delivery = inbox::deliver(
                target,
                || Ok(branch),
                // create/execute 仍在各自原入口；提交锁内不调用宿主授权。
                || Ok(()),
                |branch| {
                    let mut admitted = admission_on_branch(
                        &state,
                        session.channel(),
                        request_id,
                        content,
                        branch,
                        active,
                    )?;
                    if next_step {
                        // queued staging 只有原 input；不建 turn、不提前追加用户消息。
                        admitted.record["delivery"] = "next-step".into();
                        admitted.changes =
                            vec![change(input_id(request_id), admitted.record.clone())];
                    }
                    Ok((admitted.changes, admitted.record))
                },
            )?;
            wakeup = delivery.wakeup;
            (delivery.changes, delivery.record)
        }
        SessionKind::Generation => {
            let admitted = admission(&state, session.channel(), request_id, content, true)?;
            (admitted.changes, admitted.record)
        }
    };
    let point_kind = (state.kind == SessionKind::Workflow).then_some("workflow-start");
    // 全部宿主 staging(initial/progress)已经返回;本同步段里的 configure 决定
    // 的才是这一批。选择与输入同批提交,之后 configure/rebind 不改变它。
    if let Some(submitter) = submitter.as_ref() {
        record["submitter"] = serde_json::json!({
            "namespace": submitter.namespace,
            "id": submitter.id,
        });
    }
    super::selection::stamp_admitted(&state, &mut changes, &mut record)?;
    let seq = state.journal.seq();
    if super::selection::skill_read_needed(&record)? {
        // 授权回调可重入只读入口,不能拿着提交锁问宿主。
        drop(state);
        super::selection::authorize_selected(session, &record)?;
        state = session.lock();
        state = match replay(session, state, request_id, submitter.as_ref())? {
            Replay::Existing(existing) => return Ok(existing),
            Replay::Open(state) => state,
        };
        if state.kind == SessionKind::Interactive {
            super::summary_resume::require_no_manual(&state)?;
        }
        super::selection::skill_read_current(session, &state, seq)?;
    }
    state.append_with_point(&changes, point_kind)?;
    state.apply(&changes);
    let submission = Arc::new(Submission::new(request_id.to_owned()));
    state
        .submissions
        .insert(request_id.to_owned(), Arc::clone(&submission));
    let starting = wakeup && record["status"] == "accepted";
    if starting {
        state.active = Some(request_id.to_owned());
        if session.channel().is_flow() {
            // 与采用批同锁登记驱动,cancel/close 不会漏等刚接纳的流程输入。
            start(session, &submission, request_id);
        }
    }
    drop(state);
    if starting && !session.channel().is_flow() {
        start(session, &submission, request_id);
    } else if record["status"] == "queued" && record["delivery"] == "next-step" {
        // 只通知原完成/join 等待者复查；旧 ID 早已返回，内部 send 不受影响。
        session.notify_waiters();
    }
    Ok(submission)
}

/// 只沿本 branch 的主 input 绑定判开放 turn，排除 child/调查。
/// 冷重放不重建 `state.active`，running 与 blocked 都仍占住主 turn。
fn has_open_main_turn(state: &SessionState, branch_id: &str) -> bool {
    state.inputs.values().any(|input| {
        input["branchId"] == branch_id
            && input["turnId"]
                .as_str()
                .and_then(|turn| state.turns.get(turn))
                .is_some_and(|turn| {
                    OPEN_TURNS.contains(&turn["status"].as_str().unwrap_or_default())
                })
    })
}

/// 当前分支是在提交锁保护下读取的；显式目标只按 opaque ID 与 current 比较。
fn current_branch(state: &SessionState, requested: Option<&str>) -> Result<String> {
    if requested.is_some_and(str::is_empty) {
        return Err(Error::new("invalid-branch-id", 400));
    }
    let index = timeline::checked_timeline(state.journal.records())?;
    let current = index.current.as_ref().ok_or_else(corrupt)?;
    if requested.is_some_and(|branch_id| branch_id != current.branch_id) {
        return Err(Error::new("stale-branch", 409));
    }
    Ok(current.branch_id.clone())
}

/// 普通 workflow content 只可创建初始 branch 的首个 initial checkpoint。
fn is_initial_branch(state: &SessionState, branch_id: &str) -> Result<bool> {
    let index = timeline::checked_timeline(state.journal.records())?;
    let branch = index.branches.get(branch_id).ok_or_else(corrupt)?;
    let root = index.nodes.get(&branch.base_head).ok_or_else(corrupt)?;
    Ok(root.parent.is_none() && branch.created_seq == root.seq)
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}

/// 已登记 requestId 的重读：先放锁过当前 `read`，再比较本次提交者。
enum Replay<'a> {
    Existing(Arc<Submission>),
    Open(std::sync::MutexGuard<'a, SessionState>),
}

fn replay<'a>(
    session: &'a Session,
    state: std::sync::MutexGuard<'a, SessionState>,
    request_id: &str,
    submitter: Option<&Submitter>,
) -> Result<Replay<'a>> {
    let Some(existing) = state.submissions.get(request_id).cloned() else {
        return Ok(Replay::Open(state));
    };
    // 未声明提交者的普通重读只交还句柄，不读取或复制记录上的身份。
    let bound = submitter.and_then(|_| state.input(request_id).and_then(stored_submitter));
    // 授权回调可以重入本 session 的只读入口，故先放锁再问宿主。
    drop(state);
    session.check("read")?;
    if let Some(claimed) = submitter {
        require_submitter_shape(claimed)?;
        if bound.as_ref() != Some(claimed) {
            return Err(Error::new("submitter-conflict", 409));
        }
    }
    Ok(Replay::Existing(existing))
}

fn require_submitter_shape(submitter: &Submitter) -> Result<()> {
    if submitter.namespace.is_empty() || submitter.id.is_empty() {
        return Err(Error::new("invalid-submitter", 400));
    }
    Ok(())
}

/// 首次接纳写下的身份。缺字段或形状不完整都视为没有身份。
fn stored_submitter(record: &serde_json::Value) -> Option<Submitter> {
    let value = record.get("submitter")?;
    let namespace = value.get("namespace")?.as_str()?.to_owned();
    let id = value.get("id")?.as_str()?.to_owned();
    if namespace.is_empty() || id.is_empty() {
        return None;
    }
    Some(Submitter { namespace, id })
}

#[cfg(test)]
mod workflow_call_status {
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use serde_json::{Value, json};

    use super::Session;
    use crate::definitions::{
        Advance, LoopChannel, WorkflowChannel, WorkflowConfiguration, define_loop_channel,
        define_workflow_channel,
    };
    use crate::errors::Error;
    use crate::llm::{ModelStream, Protocol};
    use crate::server::{AgentServer, ServerOptions};
    use crate::session::Decision;

    const ID: &str = "00000000-0000-4000-8000-0000000000a1";

    struct Hold {
        started: tokio::sync::Semaphore,
        release: tokio::sync::Semaphore,
    }

    #[async_trait]
    impl Protocol for Hold {
        async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
            self.started.add_permits(1);
            self.release.acquire().await.unwrap().forget();
            let result = json!({"type": "result", "text": "", "stop": "tools", "toolCalls": [
                {"id": "end", "name": "end", "arguments": "{\"answer\":\"a\"}"}
            ]});
            Ok(Box::pin(futures_util::stream::once(
                async move { Ok(result) },
            )))
        }
    }

    fn provider() -> Value {
        json!({
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}]
        })
    }

    fn server(
        path: &std::path::Path,
        channel: impl Into<crate::definitions::Channel>,
        protocol: Option<Arc<Hold>>,
    ) -> AgentServer {
        AgentServer::create(ServerOptions {
            data_dir: path.into(),
            channels: vec![channel.into()],
            providers: vec![provider()],
            mcp_sources: Vec::new(),
            registered_tools: Vec::new(),
            authorize: Arc::new(|_| Decision::Allow),
            resolve_credential: Arc::new(|_, _| Ok("secret".into())),
            protocol: protocol.map(|protocol| protocol as Arc<dyn Protocol>),
        })
        .unwrap()
    }

    async fn open(owner: &AgentServer, channel: &str) -> Arc<Session> {
        owner
            .create_session(
                channel,
                ID,
                json!({"namespace": "test", "id": "owner"}),
                None,
            )
            .await
            .unwrap()
    }

    async fn context_status() -> u16 {
        let directory = tempfile::tempdir().unwrap();
        let protocol = Arc::new(Hold {
            started: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        });
        let captured = Arc::new(Mutex::new(None::<Error>));
        let advance: Advance = {
            let protocol = Arc::clone(&protocol);
            let captured = Arc::clone(&captured);
            Arc::new(move |_workflow, context| {
                let protocol = Arc::clone(&protocol);
                let captured = Arc::clone(&captured);
                Box::pin(async move {
                    let pending = {
                        let context = context.clone();
                        tokio::spawn(
                            async move { context.investigate("a", "probe", Some("a")).await },
                        )
                    };
                    protocol.started.acquire().await.unwrap().forget();
                    *captured.lock().unwrap() =
                        Some(context.save(json!({"premature": true})).unwrap_err());
                    protocol.release.add_permits(1);
                    pending.await.unwrap()?;
                    context.finish(json!({"done": true}))
                })
            })
        };
        let channel = define_workflow_channel(WorkflowChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: "flow".into(),
            version: "1".into(),
            configurations: vec![WorkflowConfiguration {
                name: "probe".into(),
                model: "prov/text".into(),
                instructions: "Probe".into(),
                end: Some(json!({
                    "type": "object",
                    "properties": {"answer": {"type": "string"}},
                    "required": ["answer"]
                })),
                ..Default::default()
            }],
            progress: None,
            initial: Arc::new(|_| Ok(json!({}))),
            advance,
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            read_output: None,
            delegation: None,
            timeout_ms: None,
        })
        .unwrap();
        let owner = server(directory.path(), channel, Some(protocol));
        let session = open(&owner, "flow").await;
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            session.submit("r1", "question").unwrap().wait(),
        )
        .await
        .unwrap();
        assert_eq!(result["status"], "completed", "{result}");
        let error = captured.lock().unwrap().take().unwrap();
        assert_eq!(error.code, "invalid-workflow-call");
        assert!(error.details.is_none());
        owner.close().await;
        error.status
    }

    async fn submit_status() -> u16 {
        let directory = tempfile::tempdir().unwrap();
        let session_slot: Arc<Mutex<Option<Arc<Session>>>> = Arc::new(Mutex::new(None));
        let hooked = Arc::clone(&session_slot);
        let initial = Arc::new(move |_content: &str| {
            let session = hooked.lock().unwrap().clone().unwrap();
            // 公开 API 写不出「未停止、且还没有输入」的调度替换。这里只把
            // 回调前捕获的快照换成另一份未停止记录，让 submit 走到那个分支。
            session.lock().schedule = Some(json!({
                "anchorAt": "2026-01-01T00:00:00.000Z",
                "intervalMs": 3_600_000,
                "nextAt": "2026-01-01T01:00:00.000Z",
                "active": "ghost",
                "rounds": 1,
                "first": "ghost"
            }));
            Ok(json!({}))
        });
        let channel = define_loop_channel(LoopChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: "tick".into(),
            version: "1".into(),
            interval_ms: 3_600_000,
            configurations: vec![WorkflowConfiguration {
                name: "probe".into(),
                model: "prov/text".into(),
                ..Default::default()
            }],
            timeout_ms: None,
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            progress: None,
            initial,
            advance: Arc::new(|_, _| Box::pin(std::future::pending())),
            read_output: None,
            delegation: None,
        })
        .unwrap();
        let owner = server(directory.path(), channel, None);
        let session = open(&owner, "tick").await;
        *session_slot.lock().unwrap() = Some(Arc::clone(&session));
        let error = session.submit("r1", "daily").unwrap_err();
        assert_eq!(error.code, "invalid-workflow-call");
        assert!(error.details.is_none());
        assert!(session.find_input("r1").unwrap().is_none());
        owner.close().await;
        error.status
    }

    #[tokio::test]
    async fn submit_and_workflow_context_share_invalid_workflow_call_status() {
        let context = context_status().await;
        let submit = submit_status().await;
        assert_eq!(context, submit);
        assert_eq!(context, 400);
    }
}
