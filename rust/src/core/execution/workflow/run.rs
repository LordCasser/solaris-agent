//! workflow 推进:从最后一个检查点逐阶段调用宿主 `advance`。
//!
//! 每次调用拿到最新检查点的副本与一个新上下文:阶段经 `save` 持久,终态经
//! `finish` 提交。没有提交任何进度的 `advance` 不能无限循环,输入以
//! `workflow-no-progress` 失败;停止信号已生效时不做任何收尾写入,输入保留
//! 可恢复检查点。

use std::sync::Arc;

use serde_json::Value;

use super::context::WorkflowContext;
use crate::errors::{Error, Result};
use crate::session::{Session, Submission};
use crate::util::clone;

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
        let outcome = (channel.advance)(clone(&workflow), context.clone()).await;
        context.close();
        if context.stopped() {
            return Ok(());
        }
        outcome?;
        if session.input_settled(&submission.request_id) {
            return Ok(());
        }
        if !context.changed() {
            return Err(Error::new("workflow-no-progress", 400));
        }
    }
    Ok(())
}
