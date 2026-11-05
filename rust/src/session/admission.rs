//! 普通输入的唯一 session 接纳边界。
//!
//! requestId 幂等、分支资格、容量判定、批次提交与句柄登记都在同一把
//! `SessionState` 锁内完成。执行任务只在成功提交并释放锁后启动。

use std::sync::Arc;

use super::handle::{Session, start, validate_input};
use super::interactive::{admission, admission_on_branch, require_capacity};
use super::r#loop as loop_session;
use super::state::SessionState;
use super::submission::Submission;
use super::{SessionKind, workflow};
use crate::core::conversation::inbox::{self, TargetKind};
use crate::errors::{Error, Result};
use crate::records::timeline;

/// 在最终提交锁内接纳普通输入。`branch_id == None` 表示捕获此刻的 current。
///
/// 已登记的 requestId 按全 session 幂等优先于 branch/content 校验：命中与取
/// 句柄在 state 锁内完成，释放锁后在交付前检查一次当前 `read`。原句柄及其
/// 分支、正文不可变，所以旧 ID 不再重做分支、正文或 kind 校验；拒绝或无法
/// 确认读取权时不返回句柄、不追加记录、不派发模型。
pub(crate) fn submit(
    session: &Arc<Session>,
    request_id: &str,
    content: &str,
    branch_id: Option<&str>,
) -> Result<Arc<Submission>> {
    let mut state = session.lock();
    if let Some(existing) = state.submissions.get(request_id).cloned() {
        // 授权回调可以重入本 session 的只读入口，故先放锁再问宿主。
        drop(state);
        session.check("read")?;
        return Ok(existing);
    }

    if matches!(state.kind, SessionKind::Generation | SessionKind::Loop) {
        if branch_id.is_some() {
            return Err(Error::new("unsupported-capability", 400));
        }
        // 保留 generation/loop 原默认接纳顺序与 input-limit 行为。
        if !state.order.is_empty() {
            return Err(Error::new("input-limit", 409));
        }
        validate_input(request_id, content)?;
    } else {
        validate_input(request_id, content)?;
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
        require_capacity(&state, session.channel())?;
    }

    let mut wakeup = true;
    let (changes, record) = match state.kind {
        SessionKind::Loop => {
            loop_session::stage_first(&state, session.channel(), request_id, content)?
        }
        SessionKind::Workflow => workflow::admission(
            &state,
            session.channel(),
            request_id,
            content,
            accepted_branch.as_deref().ok_or_else(corrupt)?,
        )?,
        SessionKind::Interactive => {
            let active = state.active.is_none();
            let delivery = inbox::deliver(
                TargetKind::NextTurn,
                || accepted_branch.as_deref().ok_or_else(corrupt),
                // create/execute 仍在各自原入口；提交锁内不调用宿主授权。
                || Ok(()),
                |branch| {
                    let admitted = admission_on_branch(
                        &state,
                        session.channel(),
                        request_id,
                        content,
                        branch,
                        active,
                    )?;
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
    state.append_with_point(&changes, point_kind)?;
    state.apply(&changes);
    let submission = Arc::new(Submission::new(request_id.to_owned()));
    state
        .submissions
        .insert(request_id.to_owned(), Arc::clone(&submission));
    let starting = wakeup && record["status"] == "accepted";
    if starting {
        state.active = Some(request_id.to_owned());
    }
    drop(state);
    if starting {
        start(session, &submission, request_id);
    }
    Ok(submission)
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
