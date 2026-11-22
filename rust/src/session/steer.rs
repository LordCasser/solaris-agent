//! 主 turn 的 steer claim 与成员结果发布；状态仍只归 SessionState。
//!
//! pending 集、绑定、消息和期限在原提交锁内构造并整批采用。这里不创建
//! turn/driver；未 claim 输入只在原终态批退化，不在冷开时消费。

use serde_json::{Value, json};

use super::handle::Session;
use super::interactive::{Discarded, publish_discards};
use super::state::{SessionState, change, deadline_of, input_id, settled_as_at};
use crate::core::conversation::{RECORD_KEY, append_messages, inbox};
use crate::core::surface::submission_view;
use crate::errors::{Error, Result};
use crate::util::{epoch_ms, now};

/// 一次锁内确定的候选批；不持有运行态或第二份队列。
#[derive(Default)]
pub(super) struct Claim {
    pub claimed: bool,
    pub marks: Vec<Value>,
    pub entries: Vec<Value>,
    pub discarded: Vec<Discarded>,
    pub tightened_deadline: Option<String>,
}

impl Session {
    /// 每个主安全边界从当前 turn 派生执行期限，不改 input 或冻结请求。
    pub(crate) fn main_turn_record(&self, record: &Value) -> Value {
        effective_record(&self.lock(), record)
    }

    /// 供整棵输入树(主轮、受监督 child 与等待点)读取收紧后的有效期限。
    pub(crate) fn effective_tree_deadline(&self, request_id: &str) -> Option<String> {
        let state = self.lock();
        let record = state.input(request_id)?;
        deadline_of(&effective_record(&state, record))
    }

    /// 将已纳入输入收紧的绝对期限传播至该输入树在跑采样与等待点。
    pub(crate) fn tighten_tree_deadline(&self, request_id: &str, deadline_at: &str) {
        let handles: Vec<_> = {
            let state = self.lock();
            state
                .attempt_observations
                .iter()
                .filter(|((reference, _), _)| {
                    state
                        .journal
                        .records()
                        .get(&format!("request:{reference}"))
                        .is_some_and(|req| {
                            req["owner"]["submissionId"].as_str() == Some(request_id)
                        })
                })
                .map(|(_, handle)| handle.clone())
                .collect()
        };
        for handle in handles {
            crate::core::model::observation::lock(&handle).tighten_deadline(deadline_at);
        }
        crate::core::conversation::delegation::notify(self);
        self.notify_waiters();
    }

    /// 完成前 join 只读发现有效 pending，实际 claim 仍由原同步提交负责。
    pub(crate) fn has_main_steer(&self, request_id: &str) -> Result<bool> {
        let at = now();
        let state = self.lock();
        if self.closing() {
            return Ok(false);
        }
        Ok(pending(&state, request_id, &at)?.claimed)
    }

    /// 上一个完整工具批之后、冻结下一模型之前 claim 全部 pending。
    pub(crate) fn claim_steer(&self, request_id: &str) -> Result<bool> {
        let included_at = now();
        let mut state = self.lock();
        if self.closing() {
            return Ok(false);
        }
        let claim = pending(&state, request_id, &included_at)?;
        if claim.marks.is_empty() {
            return Ok(false);
        }
        let turn = state
            .input(request_id)
            .and_then(|record| record["turnId"].as_str())
            .ok_or_else(corrupt)?
            .to_owned();
        let mut changes = Vec::new();
        stage(&state, &turn, &claim, &mut changes, Vec::new())?;
        state.append(&changes)?;
        state.apply(&changes);
        publish_discards(&state, &claim.discarded);
        drop(state);
        if let Some(ref deadline_at) = claim.tightened_deadline {
            self.tighten_tree_deadline(request_id, deadline_at);
        } else {
            self.notify_waiters();
        }
        Ok(claim.claimed)
    }
}

fn effective_record(state: &SessionState, record: &Value) -> Value {
    let mut effective = record.clone();
    if let Some(turn) = record["turnId"]
        .as_str()
        .and_then(|turn| state.turns.get(turn))
    {
        let deadline = earliest(record["deadlineAt"].as_str(), turn["deadlineAt"].as_str());
        if let Some(deadline) = deadline {
            effective["deadlineAt"] = json!(deadline);
        }
    }
    effective
}

/// 最终提交锁内复查 canonical 主 turn、branch、停止、原期限与共享额度，再按物理接纳序合并。
pub(super) fn pending(state: &SessionState, request_id: &str, included_at: &str) -> Result<Claim> {
    let Some(owner) = state.input(request_id) else {
        return Ok(Claim::default());
    };
    let Some(turn_id) = owner["turnId"].as_str() else {
        return Ok(Claim::default());
    };
    let Some(turn) = state.turns.get(turn_id) else {
        return Err(corrupt());
    };
    if !state.interactive()
        || turn["requestId"] != request_id
        || turn["status"] != "running"
        || state.settled_for(request_id)
    {
        return Ok(Claim::default());
    }
    let branch = owner["branchId"].as_str().ok_or_else(corrupt)?;
    if state
        .journal
        .records()
        .get("current")
        .is_none_or(|current| current["branchId"] != branch)
    {
        return Ok(Claim::default());
    }
    let at_ms = epoch_ms(included_at);
    let effective = effective_record(state, owner);
    if effective["deadlineAt"]
        .as_str()
        .is_some_and(|dl| epoch_ms(dl) <= at_ms)
    {
        return Err(Error::deadline());
    }
    let pending_interrupt = state
        .order
        .iter()
        .filter_map(|id| state.input(id))
        .find(|input| input["status"] == "pending");
    let pending_id = match pending_interrupt {
        Some(pending) => {
            if pending["turnId"].as_str() != Some(turn_id) {
                return Err(corrupt());
            }
            Some(
                pending["requestId"]
                    .as_str()
                    .ok_or_else(corrupt)?
                    .to_owned(),
            )
        }
        None => None,
    };
    if pending_id.is_some()
        && crate::core::execution::tree_quota::remaining_shared_model_calls(state, request_id)
            == Some(0)
    {
        return Err(Error::new(
            crate::core::execution::tree_quota::MODEL_CODE,
            400,
        ));
    }
    let mut claim = Claim::default();
    let mut deadline = effective["deadlineAt"].as_str().map(str::to_owned);
    for input in state.order.iter().filter_map(|id| state.input(id)) {
        let is_pending = input["status"] == "pending";
        let is_steer = input["status"] == "queued"
            && input["delivery"] == "next-step"
            && !input["turnId"].is_string();
        if (!is_pending && !is_steer) || input["branchId"] != branch {
            continue;
        }
        let id = input["requestId"].as_str().ok_or_else(corrupt)?;
        if input["deadlineAt"]
            .as_str()
            .is_some_and(|dl| epoch_ms(dl) <= at_ms)
        {
            let discarded = settled_as_at(input, "discarded", Some("deadline"), included_at);
            claim.marks.push(change(input_id(id), discarded.clone()));
            claim.discarded.push((id.to_owned(), discarded));
            continue;
        }
        let mut bound = input.clone();
        bound["status"] = json!("accepted");
        bound["delivery"] = json!("claimed");
        bound["turnId"] = json!(turn_id);
        bound["includedAt"] = json!(included_at);
        deadline = earliest(deadline.as_deref(), input["deadlineAt"].as_str()).map(str::to_owned);
        claim.marks.push(change(input_id(id), bound));
        claim
            .entries
            .push(json!({"role": "user", "content": input["content"]}));
    }
    let tightened = !claim.entries.is_empty()
        && deadline.is_some()
        && deadline.as_deref() != turn["deadlineAt"].as_str();
    if tightened || pending_id.is_some() {
        let mut bounded_turn = turn.clone();
        if tightened {
            let dl = deadline.clone().expect("tightened deadline");
            bounded_turn["deadlineAt"] = json!(dl);
            claim.tightened_deadline = Some(dl);
        }
        if let Some(ref pid) = pending_id {
            bounded_turn["resumeAfterInterrupt"] = json!(pid);
        }
        if &bounded_turn != turn {
            claim
                .marks
                .push(change(super::state::turn_id(turn_id), bounded_turn));
        }
    }
    claim.claimed = !claim.entries.is_empty() || pending_id.is_some();
    Ok(claim)
}

/// 原 end 回执等消息排在 steer 用户消息之前，共用一次物理编号与计数递增。
pub(super) fn stage(
    state: &SessionState,
    turn: &str,
    claim: &Claim,
    changes: &mut Vec<Value>,
    mut messages: Vec<Value>,
) -> Result<()> {
    let conversation = state.conversation.as_ref().ok_or_else(corrupt)?;
    messages.extend(claim.entries.iter().cloned());
    if claim.marks.is_empty() {
        append_messages(changes, RECORD_KEY, conversation, messages, turn);
    } else {
        inbox::claim(
            changes,
            RECORD_KEY,
            conversation,
            claim.marks.clone(),
            messages,
            turn,
        );
    }
    Ok(())
}

/// 终态批只把本 branch 尚未绑定的 steer 退化为 next-turn，不重新接纳或写消息。
/// `keep` 是同批已独立写入的 input；原停止批仍保持每个 id 只出现一次。
pub(super) fn stage_fallback(
    state: &SessionState,
    changes: &mut Vec<Value>,
    branch: &str,
    keep: Option<&str>,
) {
    for input in state.order.iter().filter_map(|id| state.input(id)) {
        if input["branchId"] != branch
            || input["status"] != "queued"
            || input["delivery"] != "next-step"
            || input["turnId"].is_string()
        {
            continue;
        }
        let Some(id) = input["requestId"].as_str() else {
            continue;
        };
        if Some(id) == keep || changes.iter().any(|change| change["id"] == input_id(id)) {
            continue;
        }
        let mut fallback = input.clone();
        fallback["delivery"] = json!("next-turn");
        changes.push(change(input_id(id), fallback));
    }
}

/// 只发布已提交 turn 的投影，input 不复制终态或 output/code。
pub(super) fn publish_turn(state: &SessionState, turn: &str) {
    let Some(terminal) = state
        .turns
        .get(turn)
        .filter(|value| value["status"] != "running")
    else {
        return;
    };
    for (id, input) in &state.inputs {
        if input["turnId"] == turn
            && matches!(input["status"].as_str(), Some("accepted" | "included"))
        {
            if let Some(submission) = state.submissions.get(id) {
                submission.finish(submission_view(input, Some(terminal)));
            }
        }
    }
}

fn earliest<'a>(left: Option<&'a str>, right: Option<&'a str>) -> Option<&'a str> {
    match (left, right) {
        (Some(left), Some(right)) => Some(if epoch_ms(left) <= epoch_ms(right) {
            left
        } else {
            right
        }),
        (Some(value), None) | (None, Some(value)) => Some(value),
        (None, None) => None,
    }
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}
