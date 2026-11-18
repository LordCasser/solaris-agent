//! 显式 workflow 续行:固定 rewind 前缀、锁外读取授权与原接纳边界。

use std::sync::Arc;

use serde_json::{json, Value};

use super::handle::{start, validate_input, Session};
use super::history::{HistorySnapshot, MessageQuery};
use super::state::{change, input_id, SessionState, INPUT_PREFIX};
use super::{SessionKind, Submission, Target};
use crate::core::conversation::inbox::{self, TargetKind};
use crate::errors::{Error, Result};
use crate::records::{checkpoint, timeline};
use crate::util::{deadline_after, new_ref, now};

#[derive(Clone, PartialEq, Eq)]
struct Location {
    branch: String,
    head: String,
    created_seq: u64,
}

/// 只定位真正由 rewind 建立、尚未接纳输入且仍在 base head 的当前分支。
fn locate(state: &SessionState, branch_id: &str) -> Result<Location> {
    if state.kind != SessionKind::Workflow {
        return Err(Error::new("unsupported-capability", 400));
    }
    if branch_id.is_empty() {
        return Err(Error::new("invalid-branch-id", 400));
    }
    let index = timeline::checked_timeline(state.journal.records())?;
    let current = index.current.as_ref().ok_or_else(corrupt)?;
    if current.branch_id != branch_id {
        return Err(Error::new("stale-branch", 409));
    }
    let branch = index.branches.get(branch_id).ok_or_else(corrupt)?;
    let rewound = state.journal.records().iter().any(|(id, receipt)| {
        id.starts_with("rewind:")
            && receipt["branch"] == json!({"branchId": branch_id, "head": branch.base_head})
            && receipt["commitSeq"].as_u64() == Some(branch.created_seq)
            && receipt["pointId"]
                .as_str()
                .and_then(|point| index.points.get(point))
                .is_some_and(|point| point.node_id == branch.base_head)
    });
    if !rewound {
        return Err(Error::new("invalid-input", 400));
    }
    if state
        .inputs
        .values()
        .any(|input| input["branchId"] == branch_id)
    {
        return Err(Error::new("input-limit", 409));
    }
    if current.head != branch.base_head {
        return Err(Error::new("stale-branch", 409));
    }
    Ok(Location {
        branch: branch_id.to_owned(),
        head: branch.base_head.clone(),
        created_seq: branch.created_seq,
    })
}

pub(super) fn continue_workflow(
    session: &Arc<Session>,
    request_id: &str,
    branch_id: &str,
) -> Result<Arc<Submission>> {
    let state = session.lock();
    if let Some(existing) = state.submissions.get(request_id).cloned() {
        drop(state);
        session.check("read")?;
        return Ok(existing);
    }
    // 多错误输入的错误优先级固化为"格式→授权→业务"(design-f12 D1):新续行
    // 输入先过格式校验与共享 submit 门,再定位分支——拒绝时零读取授权、零
    // 交付回调、零追加;上面的 replay 保持 read。
    validate_input(request_id, "continuation")?;
    drop(state);
    session.check("submit")?;
    let state = session.lock();
    let expected = locate(&state, branch_id)?;
    let snapshot = HistorySnapshot::capture(
        &state,
        &MessageQuery {
            branch_id: Some(expected.branch.clone()),
            head: Some(expected.head.clone()),
            ..Default::default()
        },
    )?;
    let mut workflow = checkpoint::checked(
        snapshot
            .records
            .get(checkpoint::WORKFLOW_KEY)
            .ok_or_else(corrupt)?,
    )?;
    // BTreeMap 的字典序不表示接纳顺序:沿物理首次插入序选择固定前缀最后的输入。
    let source = state
        .journal
        .order()
        .iter()
        .rev()
        .filter(|id| id.starts_with(INPUT_PREFIX))
        .find_map(|id| snapshot.records.get(id))
        .ok_or_else(corrupt)?;
    let source_id = source["requestId"].as_str().ok_or_else(corrupt)?.to_owned();
    // 续行是新窗口:按这次接纳时刻重算,不读原输入的 deadlineAt。
    let deadline = session.channel().timeout_ms().map(deadline_after);
    let mut record = json!({
        "requestId": request_id,
        "content": source["content"],
        "status": "accepted",
        "acceptedAt": now(),
        "admittedSeq": state.order.len() as u64 + 1,
        "branchId": expected.branch,
        "continuation": {"requestId": source["requestId"], "head": expected.head},
    });
    if let Some(deadline) = deadline {
        record["deadlineAt"] = json!(deadline);
    }
    let inherited: Vec<(String, Vec<Value>)> = workflow["investigations"]
        .as_object()
        .into_iter()
        .flat_map(|entries| entries.values())
        .map(|entry| {
            let key = entry["conversationKey"]
                .as_str()
                .ok_or_else(corrupt)?
                .to_owned();
            let messages = snapshot.messages(Target::Investigation(&key))?;
            Ok((key, messages))
        })
        .collect::<Result<_>>()?;
    drop(state);

    let delivery = inbox::deliver(
        TargetKind::NextTurn,
        || Ok(expected.clone()),
        || {
            session.check("read")?;
            for (key, messages) in &inherited {
                snapshot.authorize(session, Target::Investigation(key), messages)?;
            }
            Ok(())
        },
        |_| {
            workflow = checkpoint::bind_input(&workflow, request_id, Some(&source_id))?;
            workflow["scope"] = json!(new_ref());
            Ok((
                vec![
                    change(input_id(request_id), record.clone()),
                    change(checkpoint::WORKFLOW_KEY.to_owned(), workflow),
                ],
                record,
            ))
        },
    )?;
    let mut changes = delivery.changes;
    let mut record = delivery.record;
    let mut state = session.lock();
    if let Some(existing) = state.submissions.get(request_id).cloned() {
        drop(state);
        session.check("read")?;
        return Ok(existing);
    }
    if locate(&state, branch_id)? != expected {
        return Err(Error::new("stale-branch", 409));
    }
    // 续行是新输入:在最终提交锁内、全部宿主回调之后取当时的默认层加显式层,
    // 与本批 input 一起提交。旧分支上已接纳输入的 selection 不受影响。
    super::selection::stamp_admitted(&state, &mut changes, &mut record)?;
    let seq = state.journal.seq();
    if super::selection::skill_read_needed(&record)? {
        drop(state);
        super::selection::authorize_selected(session, &record)?;
        state = session.lock();
        if let Some(existing) = state.submissions.get(request_id).cloned() {
            drop(state);
            session.check("read")?;
            return Ok(existing);
        }
        if locate(&state, branch_id)? != expected {
            return Err(Error::new("stale-branch", 409));
        }
        super::selection::skill_read_current(session, &state, seq)?;
    }
    state.append(&changes)?;
    state.apply(&changes);
    let submission = Arc::new(Submission::new(request_id.to_owned()));
    state
        .submissions
        .insert(request_id.to_owned(), Arc::clone(&submission));
    if delivery.wakeup {
        state.active = Some(request_id.to_owned());
    }
    drop(state);
    if delivery.wakeup {
        start(session, &submission, request_id);
    }
    Ok(submission)
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}
