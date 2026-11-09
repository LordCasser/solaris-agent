//! workflow 推进:从最后一个检查点逐阶段调用宿主 `advance`。
//!
//! 每次调用拿到最新检查点的副本与一个新上下文:阶段经 `save` 持久,终态经
//! `finish` 提交。没有提交任何进度的 `advance` 不能无限循环,输入以
//! `workflow-no-progress` 失败;停止信号已生效时不做任何收尾写入,输入保留
//! 可恢复检查点。

use std::sync::Arc;

use serde_json::Value;

use super::context::{WorkflowContext, invalid};
use super::invocation::{CloseGuard, ClosingAdvance};
use crate::errors::{Error, Result};
use crate::records::checkpoint;
use crate::session::deadline_of;
use crate::session::{Session, Submission};
use crate::util::{expired, remaining};

/// 驱动一条已接纳 workflow 输入,直到终态或停止。
pub(crate) async fn run_workflow(
    session: &Arc<Session>,
    submission: &Arc<Submission>,
    record: &Value,
) -> Result<()> {
    let channel = session
        .flow()
        .cloned()
        .ok_or_else(|| Error::new("invalid-channel", 500))?;
    while !session.input_settled(&submission.request_id) {
        let Some(workflow) = session.checkpoint() else {
            return Err(Error::new("corrupt-session", 503));
        };
        let context = WorkflowContext::new(session, submission, record);
        let _close = CloseGuard(Arc::clone(&context.invocation));
        // Construct only after the guard exists: advance can panic synchronously.
        let mut advance = ClosingAdvance {
            future: (channel.advance)(checkpoint::callback_view(&workflow), context.clone()),
            invocation: Arc::clone(&context.invocation),
        };
        let deadline = deadline_of(record);
        let outcome = tokio::select! {
            biased;
            () = submission.cancelled() => None,
            () = expire(deadline.as_deref()) => Some(Err(Error::deadline())),
            outcome = &mut advance => Some(outcome),
        };
        let active = context.close();
        crate::core::conversation::delegation::quiesce_input(session, &submission.request_id).await;
        session.record_stop_unknown(Some(&submission.request_id))?;
        let Some(outcome) = outcome else {
            return Ok(());
        };
        if context.stopped() || session.closing() {
            return Ok(());
        }
        if expired(deadline.as_deref()) {
            return Err(Error::deadline());
        }
        outcome?;
        if active {
            return Err(invalid());
        }
        if session.input_settled(&submission.request_id) {
            return Ok(());
        }
        if !context.changed() {
            return Err(Error::new("workflow-no-progress", 400));
        }
    }
    Ok(())
}

async fn expire(deadline: Option<&'_ str>) {
    match deadline {
        Some(deadline) => tokio::time::sleep(remaining(deadline)).await,
        None => std::future::pending::<()>().await,
    }
}
