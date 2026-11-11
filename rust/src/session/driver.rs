//! 主驱动:按 session 的 channel 选择执行策略并保证终态一定发布。
//!
//! 无论成功、失败还是意外 panic,Submission 都必须拿到终态:等待方不能因为
//! 驱动任务崩溃而永久挂起。panic 与无法归类的失败统一收尾为 internal-error;
//! 终态落盘失败时仍以同一 code 发布视图,不让等待方等一个不会到来的结果。

use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use futures_util::FutureExt;
use serde_json::json;

use super::handle::Session;
use super::state::Finalize;
use super::submission::Submission;
use crate::core::execution::{run_generation, run_loop, run_turn, run_workflow};

/// 驱动一条已接纳输入,终态由策略交回 session 提交。
///
/// `resume_ref` 只给 generation 的 blocked 续行:重发同一冻结请求,其他 kind 忽略。
pub(crate) async fn drive(
    session: &Arc<Session>,
    submission: &Arc<Submission>,
    request_id: &str,
    resume_ref: Option<&str>,
) {
    let record = session.record(request_id).unwrap_or_default();
    let channel = session.channel();
    let guarded = AssertUnwindSafe(async {
        if channel.is_interactive() {
            run_turn(session, submission, &record).await
        } else if channel.is_workflow() {
            run_workflow(session, submission, &record).await
        } else if channel.is_loop() {
            run_loop(session, submission, &record).await
        } else {
            run_generation(session, submission, &record, resume_ref).await
        }
    })
    .catch_unwind();
    let code = match guarded.await {
        Ok(Ok(())) => None,
        Ok(Err(error)) => Some(error.code),
        Err(_) => Some("internal-error".to_owned()),
    };
    if let Some(code) = code.as_deref() {
        if channel.is_flow() {
            crate::core::conversation::delegation::quiesce_input(session, request_id).await;
            let _ = session.record_stop_unknown(Some(request_id));
        }
        publish_failure(session, submission, request_id, code);
    }
    submission.settle();
}

/// 统一失败收尾:授权不明保持 blocked 检查点,其余按原 code 失败。
///
/// 落盘失败也发布同一 code,等待方不会挂起;已保存的停止决定与已收尾状态
/// 使这次收尾成为空操作(停止优先)。
///
/// 这里失败都是服务自己在执行链上作出的判定(`Finalize::Judged`),所以排队
/// 输入按缺省丢弃:崩溃丢掉的结局只由 `Session::recover` 收尾。
fn publish_failure(
    session: &Arc<Session>,
    submission: &Arc<Submission>,
    request_id: &str,
    raised: &str,
) {
    let blocked = raised == "authorization-unavailable";
    let outcome = if blocked {
        session.block_input(submission, request_id, raised)
    } else {
        session.fail_input(submission, request_id, raised, Finalize::Judged)
    };
    if outcome.is_err() {
        let status = if blocked { "blocked" } else { "failed" };
        submission.finish(json!({"status": status, "code": raised}));
    }
}
