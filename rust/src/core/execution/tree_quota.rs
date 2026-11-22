//! 一条外部 submission 整棵树上的共享额度。
//!
//! channel 把 `configuration.limits.maxModelCalls` / `maxToolCalls` 固定到
//! 已接纳输入上时，这个整数是该输入及其全部后代的同一份预算：根采样、调查、
//! 委派 child、ask 与压缩摘要。计数只读已提交的请求和 ToolCall，不另建账。
//! 未写入 selection 的限额不在这里生效，调用方仍用 conversation 的
//! `model-limit` / `tool-limit`。宿主上限与这份共享额度并行，互不替换。
//!
//! 检查和冻结新逻辑请求的 append 在同一次同步提交里完成，两个 child 不能
//! 同时越过同一份剩余额度。已冻结请求的后续 attempt，以及带 `replaces` 的
//! 压缩替换，都不是新的逻辑模型调用。取消 child 不删除已提交事实，因此不退额。

use std::collections::BTreeSet;

use serde_json::Value;

use super::qualification::{self, Qualification};
use crate::errors::{Error, Result};
use crate::records::attempt::select_attempts;
use crate::records::checkpoint::INVESTIGATION_PREFIX;
use crate::session::{Finalize, Session, SessionState, turn_id};

pub(crate) const MODEL_CODE: &str = "model-call-limit";
pub(crate) const TOOL_CODE: &str = "tool-call-limit";

/// 工具批对共享额度的结论。`Over` 时调用方已经写好未执行回执，或即将去写。
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum ToolAdmission {
    Execute,
    Settled,
    Over,
}

/// 模型冻结的结论。`Stopped` 表示没有写入新请求：输入已收尾，或超额后已失败。
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum ModelFreeze {
    Committed,
    Stopped,
}

/// 归这条外部 submission 的逻辑模型请求数。
///
/// 带 `replaces` 的替换与 attempt 记录都不算新调用。
pub(crate) fn logical_model_calls(
    records: &std::collections::BTreeMap<String, Value>,
    submission_id: &str,
) -> u64 {
    records
        .iter()
        .filter(|(key, value)| {
            key.starts_with("request:")
                && value.get("replaces").is_none()
                && value["owner"]["submissionId"] == submission_id
        })
        .count() as u64
}

/// 归这条外部 submission 的逻辑工具调用数。同一 callRef 的修订只留一条。
pub(crate) fn logical_tool_calls(
    records: &std::collections::BTreeMap<String, Value>,
    submission_id: &str,
) -> u64 {
    records
        .iter()
        .filter(|(key, value)| key.starts_with("call:") && value["requestId"] == submission_id)
        .count() as u64
}

/// 把这批变更里真正新增的逻辑请求冻进日志，或在超额时失败输入且不写入。
///
/// 同一批里对已有请求的修订（压缩标记）和带 `replaces` 的行都不计数。
/// 读额度和 append 之间没有 await。超额时的 `fail_input` 发生在提交锁释放之后。
pub(crate) fn commit_model_changes(
    session: &Session,
    submission_id: &str,
    changes: &[Value],
    qualification: Option<&dyn Qualification>,
) -> Result<ModelFreeze> {
    let decision = qualification::qualified(session, qualification, |state| {
        match decide_model(state, session.closing(), submission_id, changes)? {
            ModelDecision::Commit => {
                state.append(changes)?;
                state.apply(changes);
                Ok(ModelDecision::Commit)
            }
            decision => Ok(decision),
        }
    })?;
    match decision {
        ModelDecision::Commit => Ok(ModelFreeze::Committed),
        ModelDecision::Stop => Ok(ModelFreeze::Stopped),
        ModelDecision::Over => {
            fail_tree(session, submission_id, MODEL_CODE)?;
            Ok(ModelFreeze::Stopped)
        }
    }
}

/// 这条 conversation 自己的 channel `maxModelCalls` 是否还允许下一次采样。
///
/// 计入该 conversation 已提交的 answer、summary 与它发出的 ask attempt:ask 在
/// 发送方窗口采样,所以占发送方 conversation 的额度。attempt 是计数事实,pending
/// 与 stop-unknown 不送恢复额度,已冻结未派发的请求不算;`replaces` 与重试是同一
/// 请求的另一次 attempt,不另加逻辑调用。范围是原 submission、这条 conversation
/// 记录键与它自己的轮次(调查跨恢复 turn,子对话只有自己的 turn),ask 目标、其他
/// conversation、祖先 submission 与直接 generation 请求不在内。
///
/// 超出返回 `model-limit`:调查没有独立终态,由它使整输入 failed;child 有自己的
/// 可观测终态,以 `failed/model-limit` 收尾后由接纳它的输入决定后续。输入 selection
/// 上固定的 `maxModelCalls` 是另一本树级额度,见 [`commit_model_changes`]。
pub(crate) fn take_model_call(
    session: &Session,
    submission_id: &str,
    conversation_key: &str,
    turn: &str,
) -> Result<()> {
    if conversation_key == crate::core::conversation::RECORD_KEY {
        return Ok(());
    }
    let Some(ceiling) = session.channel().max_model_calls() else {
        return Ok(());
    };
    let state = session.lock();
    let used = conversation_model_calls(
        state.journal.records(),
        state.journal.order(),
        submission_id,
        conversation_key,
        turn,
    )?;
    if used >= ceiling {
        return Err(Error::new("model-limit", 400));
    }
    Ok(())
}

/// 输入共享模型额度的剩余逻辑请求数;未设置共享上限时返回 `None`。
pub(crate) fn remaining_shared_model_calls(
    state: &SessionState,
    submission_id: &str,
) -> Option<u64> {
    let ceiling = stored_limit(selection_of(state, submission_id), "maxModelCalls")?;
    Some(ceiling.saturating_sub(logical_model_calls(state.journal.records(), submission_id)))
}

/// 单条 conversation 在 channel `maxModelCalls` 下的剩余尝试数;未设置上限时返回 `None`。
pub(crate) fn remaining_conversation_model_calls(
    session: &Session,
    submission_id: &str,
    conversation_key: &str,
    turn: &str,
) -> Result<Option<u64>> {
    if conversation_key == crate::core::conversation::RECORD_KEY {
        return Ok(None);
    }
    let Some(ceiling) = session.channel().max_model_calls() else {
        return Ok(None);
    };
    let state = session.lock();
    let used = conversation_model_calls(
        state.journal.records(),
        state.journal.order(),
        submission_id,
        conversation_key,
        turn,
    )?;
    Ok(Some(ceiling.saturating_sub(used)))
}

/// 一条 conversation 自己 answer/summary/ask/recall 请求上的 attempt 数。
fn conversation_model_calls(
    records: &std::collections::BTreeMap<String, Value>,
    order: &[String],
    submission_id: &str,
    conversation_key: &str,
    turn: &str,
) -> Result<u64> {
    let turns = investigation_turns(records, conversation_key, turn);
    let owned: BTreeSet<&str> = records
        .iter()
        .filter_map(|(id, request)| {
            let reference = id.strip_prefix("request:")?;
            let owner = &request["owner"];
            (own_round(request["origin"].as_str())
                && matches!(
                    request["purpose"].as_str(),
                    Some("answer" | "summary" | "ask" | "recall")
                )
                && owner["submissionId"].as_str() == Some(submission_id)
                && owner["conversationKey"].as_str() == Some(conversation_key)
                && owner["turnId"]
                    .as_str()
                    .is_some_and(|turn| turns.contains(turn)))
            .then_some(reference)
        })
        .collect();
    Ok(select_attempts(records, order)?
        .iter()
        .filter(|attempt| owned.contains(attempt.request_reference))
        .count() as u64)
}

/// 一条 conversation 自己轮次的集合:当前 turn,调查另加同 submission 的历史 answer turn。
///
/// 调查恢复会换 turn,原冻结 answer 请求仍带着原 submission 与 conversation 键;
/// child 与主对话没有调查记录键形状,只有当前 turn。
fn investigation_turns(
    records: &std::collections::BTreeMap<String, Value>,
    conversation_key: &str,
    turn: &str,
) -> BTreeSet<String> {
    let mut turns = BTreeSet::from([turn.to_owned()]);
    if !conversation_key.starts_with(INVESTIGATION_PREFIX) {
        return turns;
    }
    let request_id = records
        .get(&turn_id(turn))
        .and_then(|record| record["requestId"].as_str());
    for (id, request) in records {
        if !id.starts_with("request:") {
            continue;
        }
        let owner = &request["owner"];
        if matches!(
            request["origin"].as_str(),
            Some("investigation" | "loop-round")
        ) && request["purpose"] == "answer"
            && owner["submissionId"].as_str() == request_id
            && owner["conversationKey"].as_str() == Some(conversation_key)
            && let Some(owner_turn) = owner["turnId"].as_str()
        {
            turns.insert(owner_turn.to_owned());
        }
    }
    turns
}

/// 一次采样是不是这条 conversation 自己的轮:调查/loop 轮本身或 `child-<kind>` 轮。
///
/// 直接 generation 请求与 interactive 主 turn 保持原宿主轮次上限,不算入这里。
fn own_round(origin: Option<&str>) -> bool {
    matches!(origin, Some("investigation" | "loop-round"))
        || origin.is_some_and(|origin| origin.starts_with("child-"))
}

/// 这批尚未运行的调用能否放入共享工具额度。
///
/// 没有额度时直接 `Execute`。已收尾的输入返回 `Settled`，不得再写新的停止原因。
pub(crate) fn admit_tool_batch(
    state: &SessionState,
    submission_id: &str,
    calls: &[Value],
) -> ToolAdmission {
    if state.settled_for(submission_id) {
        return ToolAdmission::Settled;
    }
    let Some(ceiling) = stored_limit(selection_of(state, submission_id), "maxToolCalls") else {
        return ToolAdmission::Execute;
    };
    if projected_tools(state.journal.records(), submission_id, calls) > ceiling {
        ToolAdmission::Over
    } else {
        ToolAdmission::Execute
    }
}

/// selection 上这个限额的已固定整数；字段不存在就是未启用。
///
/// 参数是输入记录上的 `selection` 对象本身，不是整份 input。
pub(crate) fn stored_limit(selection: Option<&Value>, name: &str) -> Option<u64> {
    let limits = selection?.get("limits")?.as_object()?;
    if !limits.contains_key(name) {
        return None;
    }
    limits.get(name).and_then(Value::as_u64)
}

/// 失败整棵外部输入。已经收尾、正在关闭，或输入记录缺失时不覆盖先写下来的原因。
pub(crate) fn fail_tree(session: &Session, submission_id: &str, code: &str) -> Result<()> {
    if session.closing() || session.input_settled(submission_id) {
        return Ok(());
    }
    let (submission, arc) = {
        let state = session.lock();
        if state.input(submission_id).is_none() {
            return Err(Error::new("corrupt-session", 503));
        }
        if state.settled_for(submission_id) {
            return Ok(());
        }
        (
            state.submissions.get(submission_id).cloned(),
            state.session.upgrade(),
        )
    };
    let Some(submission) = submission else {
        return Err(Error::new(code, 400));
    };
    let Some(arc) = arc else {
        return Err(Error::new("session-closed", 503));
    };
    // 额度耗尽不是模型请求上的判定:没有上游诊断,公开面也不写 retryable。
    arc.fail_input(&submission, submission_id, code, Finalize::Judged, None)
}

fn selection_of<'a>(state: &'a SessionState, submission_id: &str) -> Option<&'a Value> {
    state.input(submission_id)?.get("selection")
}

fn projected_tools(
    records: &std::collections::BTreeMap<String, Value>,
    submission_id: &str,
    calls: &[Value],
) -> u64 {
    let mut seen: std::collections::BTreeSet<&str> = records
        .keys()
        .filter_map(|key| key.strip_prefix("call:"))
        .collect();
    let mut extra = 0_u64;
    for call in calls {
        let Some(reference) = call["callRef"].as_str() else {
            continue;
        };
        if !seen.insert(reference) {
            continue;
        }
        extra += 1;
    }
    logical_tool_calls(records, submission_id) + extra
}

enum ModelDecision {
    Commit,
    Stop,
    Over,
}

fn decide_model(
    state: &SessionState,
    closing: bool,
    submission_id: &str,
    changes: &[Value],
) -> Result<ModelDecision> {
    if closing || state.settled_for(submission_id) {
        return Ok(ModelDecision::Stop);
    }
    if state.input(submission_id).is_none() {
        return Err(Error::new("corrupt-session", 503));
    }
    let fresh = fresh_model_changes(state, changes);
    if fresh > 0
        && let Some(ceiling) = stored_limit(selection_of(state, submission_id), "maxModelCalls")
    {
        let used = logical_model_calls(state.journal.records(), submission_id);
        if used + fresh > ceiling {
            return Ok(ModelDecision::Over);
        }
    }
    Ok(ModelDecision::Commit)
}

fn fresh_model_changes(state: &SessionState, changes: &[Value]) -> u64 {
    let records = state.journal.records();
    changes
        .iter()
        .filter(|change| {
            let Some(identifier) = change["id"].as_str() else {
                return false;
            };
            if !identifier.starts_with("request:") || records.contains_key(identifier) {
                return false;
            }
            change["value"].get("replaces").is_none()
        })
        .count() as u64
}

#[cfg(test)]
mod tests {
    use super::{
        conversation_model_calls, logical_model_calls, logical_tool_calls, projected_tools,
    };
    use serde_json::json;
    use std::collections::BTreeMap;

    fn records(entries: &[(&str, serde_json::Value)]) -> BTreeMap<String, serde_json::Value> {
        entries
            .iter()
            .map(|(key, value)| ((*key).to_owned(), value.clone()))
            .collect()
    }

    fn ordered(
        entries: &[(&str, serde_json::Value)],
    ) -> (BTreeMap<String, serde_json::Value>, Vec<String>) {
        let order = entries.iter().map(|(key, _)| (*key).to_owned()).collect();
        (records(entries), order)
    }

    fn request(purpose: &str, origin: &str, key: &str, turn: &str) -> serde_json::Value {
        json!({
            "purpose": purpose,
            "origin": origin,
            "owner": {"submissionId": "r1", "conversationKey": key, "turnId": turn},
        })
    }

    fn attempt(number: u64) -> serde_json::Value {
        json!({"number": number, "status": "succeeded"})
    }

    #[test]
    fn one_conversations_answers_asks_and_summaries_share_its_budget() {
        let key = "conversation:child:t:probe";
        let (saved, order) = ordered(&[
            ("turn:ct", json!({"requestId": "r1"})),
            ("request:a", request("answer", "child-workflow", key, "ct")),
            ("attempt:a:1", attempt(1)),
            ("request:s", request("summary", "child-workflow", key, "ct")),
            ("attempt:s:1", attempt(1)),
            ("request:q", request("ask", "child-workflow", key, "ct")),
            ("attempt:q:1", attempt(1)),
            ("request:rc", request("recall", "child-workflow", key, "ct")),
            ("attempt:rc:1", attempt(1)),
            (
                "request:o",
                request("answer", "child-loop", "conversation:child:t:other", "ct"),
            ),
            ("attempt:o:1", attempt(1)),
        ]);
        assert_eq!(
            conversation_model_calls(&saved, &order, "r1", key, "ct").unwrap(),
            4
        );
        assert_eq!(
            conversation_model_calls(&saved, &order, "r1", "conversation:child:t:other", "ct")
                .unwrap(),
            1
        );
    }

    #[test]
    fn a_frozen_request_charges_nothing_and_one_attempt_counts_once() {
        let key = "conversation:child:t:probe";
        let (mut saved, mut order) = ordered(&[
            ("turn:ct", json!({"requestId": "r1"})),
            ("request:a", request("answer", "child-workflow", key, "ct")),
            ("attempt:a:1", attempt(1)),
            ("request:s", request("summary", "child-workflow", key, "ct")),
        ]);
        assert_eq!(
            conversation_model_calls(&saved, &order, "r1", key, "ct").unwrap(),
            1
        );
        for (id, value) in [
            ("attempt:s:1", json!({"number": 1, "status": "pending"})),
            ("attempt:s", json!({"number": 1, "status": "succeeded"})),
        ] {
            saved.insert(id.to_owned(), value);
            order.push(id.to_owned());
        }
        assert_eq!(
            conversation_model_calls(&saved, &order, "r1", key, "ct").unwrap(),
            2
        );
    }

    #[test]
    fn only_the_conversations_own_turns_are_counted() {
        let key = "conversation:investigation:lookup";
        let (saved, order) = ordered(&[
            ("turn:t1", json!({"requestId": "r1"})),
            ("turn:t2", json!({"requestId": "r1"})),
            ("request:a", request("answer", "investigation", key, "t1")),
            ("attempt:a:1", attempt(1)),
            ("request:q", request("ask", "investigation", key, "t2")),
            ("attempt:q:1", attempt(1)),
            ("request:s", request("summary", "investigation", key, "t3")),
            ("attempt:s:1", attempt(1)),
        ]);
        assert_eq!(
            conversation_model_calls(&saved, &order, "r1", key, "t1").unwrap(),
            1
        );
        assert_eq!(
            conversation_model_calls(&saved, &order, "r1", key, "t2").unwrap(),
            2
        );
    }

    #[test]
    fn replacements_and_attempts_are_not_new_model_calls() {
        let saved = records(&[
            ("request:a", json!({"owner": {"submissionId": "r1"}})),
            (
                "request:b",
                json!({"owner": {"submissionId": "r1"}, "replaces": "a"}),
            ),
            ("request:c", json!({"owner": {"submissionId": "other"}})),
            (
                "attempt:a:1",
                json!({"owner": {"submissionId": "r1"}, "status": "failed"}),
            ),
        ]);
        assert_eq!(logical_model_calls(&saved, "r1"), 1);
    }

    #[test]
    fn one_call_ref_is_one_logical_tool_call_even_after_revision() {
        let mut saved = records(&[(
            "call:c1",
            json!({"callRef": "c1", "requestId": "r1", "status": "running"}),
        )]);
        assert_eq!(logical_tool_calls(&saved, "r1"), 1);
        saved.insert(
            "call:c1".to_owned(),
            json!({"callRef": "c1", "requestId": "r1", "status": "succeeded"}),
        );
        assert_eq!(logical_tool_calls(&saved, "r1"), 1);
        let same = json!({"callRef": "c1", "name": "fetch"});
        let fresh = json!({"callRef": "c2", "name": "fetch"});
        assert_eq!(projected_tools(&saved, "r1", &[same]), 1);
        assert_eq!(
            projected_tools(&saved, "r1", std::slice::from_ref(&fresh)),
            2
        );
    }
}
