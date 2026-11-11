//! 普通输入与 steer 的唯一 session 接纳边界。
//!
//! requestId 幂等、分支资格、容量判定、批次提交与句柄登记都在同一把
//! `SessionState` 锁内完成。流程 initial/progress 在两段短锁之间求值,成功
//! 提交后同锁登记流程驱动;其他 kind 仍沿原启动路径。

use std::sync::Arc;

use super::handle::{Session, start, validate_input};
use super::interactive::{admission, admission_on_branch, require_capacity};
use super::r#loop as loop_session;
use super::state::{OPEN_TURNS, SessionState, change, input_id};
use super::submission::Submission;
use super::{SessionKind, workflow};
use crate::core::conversation::inbox::{self, TargetKind};
use crate::errors::{Error, Result};
use crate::records::timeline;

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
) -> Result<Arc<Submission>> {
    let state = session.lock();
    if let Some(existing) = state.submissions.get(request_id).cloned() {
        // 授权回调可以重入本 session 的只读入口，故先放锁再问宿主。
        drop(state);
        session.check("read")?;
        return Ok(existing);
    }

    if steer && state.kind != SessionKind::Interactive {
        return Err(Error::new("unsupported-capability", 400));
    }
    // requestId 形状与正文先于授权与业务校验:多错误输入的错误优先级固化为
    // "格式→授权→业务"(design-f12 D1)。
    validate_input(request_id, content)?;
    // 新 ID 的 submit 门:在幂等查找与格式校验之后、任何宿主 staging 回调与
    // 业务校验(branch/current/容量)之前;拒绝或无法确认时零追加、零宿主回调
    // (design-f12 D1)。replay 路径维持上面的 read。普通 submit、steer、
    // continue_workflow 与忙时 interrupt_and_send 的四个接纳入口共用同一位。
    drop(state);
    session.check("submit")?;
    let mut state = session.lock();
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
        if let Some(existing) = state.submissions.get(request_id).cloned() {
            drop(state);
            session.check("read")?;
            return Ok(existing);
        }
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
    super::selection::stamp_admitted(&state, &mut changes, &mut record)?;
    let seq = state.journal.seq();
    if super::selection::skill_read_needed(&record)? {
        // 授权回调可重入只读入口,不能拿着提交锁问宿主。
        drop(state);
        super::selection::authorize_selected(session, &record)?;
        state = session.lock();
        if let Some(existing) = state.submissions.get(request_id).cloned() {
            drop(state);
            session.check("read")?;
            return Ok(existing);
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
