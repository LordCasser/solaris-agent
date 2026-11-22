//! 委派系统调用的回执:staged 变更、调用终态与配对消息同批提交。

use serde_json::{Value, json};

use crate::core::conversation::append_messages;
use crate::core::execution::qualification::{self, Qualification};
use crate::core::tool::{evidence, projection, receipt};
use crate::errors::{Error, Result};
use crate::session::{Session, Target, change};

/// 提交一次成功的协调调用:证据成形、投影、staged 变更与配对消息一批落盘。
///
/// 已被停止或闭合批改成非 running 的调用保持原状:迟到结果不重写、不重复
/// 配对。staged 携带调用自身的额外事实(child 记录、收件箱条目等)。`sources`
/// 是这次成功结果实际读到的材料集合:处理方在工具声明之外解析出来时给出,随
/// 调用记录冻结,使同一回执的后续转述继续检查原来源。
pub(crate) fn succeed(
    session: &Session,
    target: Target<'_>,
    record: &Value,
    call: &Value,
    turn: &str,
    prepared: &Value,
    value: &Value,
    sources: Option<&[String]>,
    staged: &[Value],
    qualification: Option<&dyn Qualification>,
) -> Result<()> {
    let directory = session.artifacts_dir();
    let evidence_record = qualification::qualified(session, qualification, |_| {
        evidence::shape(value, &directory)
    })?;
    let call_ref = call["callRef"].as_str().unwrap_or_default();
    let projected = projection::project_qualified(
        session,
        qualification,
        &evidence_record,
        None,
        &directory,
        projection::ContinuationProducer {
            call_ref,
            session_id: &|| projection::committed_session_id(session),
        },
    )?;
    let mut terminal = match session.call(call_ref) {
        Some(existing) => existing,
        None => receipt::new_call(call, record, turn, &directory)?,
    };
    terminal["status"] = json!("succeeded");
    terminal["prepared"] = prepared.clone();
    terminal["evidence"] = evidence_record;
    if let Some(continuation) = projected.continuation {
        terminal["continuation"] = continuation.record();
    }
    if let Some(sources) = sources {
        terminal["sources"] = json!(sources);
    }
    let message = receipt::tool_value(call, &projected.content, false);
    commit(
        session,
        target,
        call,
        terminal,
        message,
        staged,
        qualification,
    )
}

/// 提交一次失败的协调调用:对话在回执后继续。
pub(crate) fn fail(
    session: &Session,
    target: Target<'_>,
    record: &Value,
    call: &Value,
    turn: &str,
    error: &Error,
    qualification: Option<&dyn Qualification>,
) -> Result<()> {
    let directory = session.artifacts_dir();
    let failure = receipt::failure(&error.code, error.details.as_ref());
    let text = receipt::error_text(&error.code, failure.get("details"));
    let base = match session.call(call["callRef"].as_str().unwrap_or_default()) {
        Some(existing) => existing,
        None => receipt::new_call(call, record, turn, &directory)?,
    };
    let mut terminal = base;
    terminal["status"] = json!("failed");
    terminal["error"] = failure;
    commit(
        session,
        target,
        call,
        terminal,
        receipt::tool_value(call, &text, true),
        &[],
        qualification,
    )
}

/// 提交一次未派发的协调调用(not-executed)。
pub(crate) fn reject(
    session: &Session,
    target: Target<'_>,
    record: &Value,
    call: &Value,
    turn: &str,
    code: &str,
    qualification: Option<&dyn Qualification>,
) -> Result<()> {
    let directory = session.artifacts_dir();
    let terminal = receipt::rejected(call, record, turn, code, None, &directory)?;
    let message = receipt::tool_value(call, &receipt::error_text(code, None), true);
    commit(session, target, call, terminal, message, &[], qualification)
}

/// end 完成被推迟时,先把 end 回执与终态变更成批入史,循环继续。
pub(crate) fn commit_deferred(
    session: &Session,
    target: Target<'_>,
    turn: &str,
    changes: &[Value],
    messages: &[Value],
    qualification: Option<&dyn Qualification>,
) -> Result<()> {
    qualification::qualified(session, qualification, |state| {
        let conversation = state
            .conversation_of(target)
            .cloned()
            .ok_or_else(|| Error::new("corrupt-session", 503))?;
        let mut batch = changes.to_vec();
        append_messages(
            &mut batch,
            &target.record_id(),
            &conversation,
            messages.to_vec(),
            turn,
        );
        state.append(&batch)?;
        state.apply(&batch);
        Ok(())
    })
}

/// 带守卫的整批提交:调用已非 running 时不再改写它。
fn commit(
    session: &Session,
    target: Target<'_>,
    call: &Value,
    terminal: Value,
    message: Value,
    staged: &[Value],
    qualification: Option<&dyn Qualification>,
) -> Result<()> {
    let corrupt = || Error::new("corrupt-session", 503);
    let call_ref = call["callRef"].as_str().unwrap_or_default().to_owned();
    let turn = terminal["turnId"].as_str().unwrap_or_default().to_owned();
    qualification::qualified(session, qualification, |state| {
        if state
            .calls
            .get(&call_ref)
            .is_some_and(|existing| existing["status"] != "running")
        {
            return Ok(());
        }
        let conversation = state.conversation_of(target).cloned().ok_or_else(corrupt)?;
        let mut batch = staged.to_vec();
        for change in &mut batch {
            if change["id"]
                .as_str()
                .is_some_and(|id| id.starts_with("inbox:"))
            {
                super::message::check_send_commit(
                    session,
                    state,
                    target,
                    &terminal,
                    &change["value"],
                )?;
                change["value"]["admittedSeq"] = json!(state.journal.seq() + 1);
            }
        }
        batch.push(change(format!("call:{call_ref}"), terminal));
        append_messages(
            &mut batch,
            &target.record_id(),
            &conversation,
            vec![message],
            &turn,
        );
        state.append(&batch)?;
        state.apply(&batch);
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::super::state;

    #[test]
    fn child_keys_and_inbox_keys_are_stable_log_ids() {
        assert_eq!(
            state::child_key("t1", "probe.a-1"),
            "conversation:child:t1:probe.a-1"
        );
        assert_eq!(state::inbox_key("c9"), "inbox:c9");
    }
}
