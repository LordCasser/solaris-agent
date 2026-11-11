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

use serde_json::Value;

use super::qualification::{self, Qualification};
use crate::errors::{Error, Result};
use crate::session::{Finalize, Session, SessionState};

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
    arc.fail_input(&submission, submission_id, code, Finalize::Judged)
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
    use super::{logical_model_calls, logical_tool_calls, projected_tools};
    use serde_json::json;
    use std::collections::BTreeMap;

    fn records(entries: &[(&str, serde_json::Value)]) -> BTreeMap<String, serde_json::Value> {
        entries
            .iter()
            .map(|(key, value)| ((*key).to_owned(), value.clone()))
            .collect()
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
        assert_eq!(projected_tools(&saved, "r1", std::slice::from_ref(&fresh)), 2);
    }
}
