//! 主驱动:按 session 的 channel 选择执行策略并保证终态一定发布。
//!
//! 无论成功、失败还是意外 panic,Submission 都必须拿到终态:等待方不能因为
//! 驱动任务崩溃而永久挂起。panic 与无法归类的失败统一收尾为 internal-error;
//! 终态落盘失败时仍以同一 code 发布视图,不让等待方等一个不会到来的结果。

use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use futures_util::FutureExt;
use serde_json::{Value, json};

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
    drive_with_turn(session, submission, request_id, resume_ref, None, false).await;
}

pub(crate) async fn drive_with_turn(
    session: &Arc<Session>,
    submission: &Arc<Submission>,
    request_id: &str,
    resume_ref: Option<&str>,
    turn_resume: Option<(String, Value)>,
    claimed: bool,
) {
    let record = session.record(request_id).unwrap_or_default();
    let channel = session.channel();
    let guarded = AssertUnwindSafe(async {
        if channel.is_interactive() {
            run_turn(session, submission, &record, turn_resume, claimed).await
        } else if channel.is_workflow() {
            run_workflow(session, submission, &record).await
        } else if channel.is_loop() {
            run_loop(session, submission, &record).await
        } else {
            run_generation(session, submission, &record, resume_ref).await
        }
    })
    .catch_unwind();
    // 失败终态从实际失败读一次:稳定 code 与它允许的诊断一起走,执行链不再
    // 需要另开一条通道重抄细节。panic 没有可公开诊断。
    let failure = match guarded.await {
        Ok(Ok(())) => None,
        Ok(Err(error)) => Some((error.code, error.details)),
        Err(_) => Some(("internal-error".to_owned(), None)),
    };
    if let Some((code, details)) = failure {
        if channel.is_flow() {
            crate::core::conversation::delegation::quiesce_input(session, request_id).await;
            let _ = session.record_stop_unknown(Some(request_id));
        }
        publish_failure(session, submission, request_id, &code, details.as_ref());
    }
    submission.settle();
}

/// 统一失败收尾:授权不明保持 blocked 检查点,其余按原 code 失败。
///
/// 落盘失败也发布同一 code,等待方不会挂起;已保存的停止决定与已收尾状态
/// 使这次收尾成为空操作(停止优先)。
///
/// 这里失败都是服务自己在执行链上作出的判定(`Finalize::Judged`),所以排队
/// 输入按缺省丢弃:崩溃丢掉的结局只由 `Session::recover` 收尾。`details` 是失败
/// 自带的诊断,`fail_input` 用与 attempt 记录同一道门决定它是否落盘;检查点不是
/// 失败,因此 blocked 不接受诊断。
fn publish_failure(
    session: &Arc<Session>,
    submission: &Arc<Submission>,
    request_id: &str,
    raised: &str,
    details: Option<&Value>,
) {
    let blocked = raised == "authorization-unavailable";
    let outcome = if blocked {
        session.block_input(submission, request_id, raised)
    } else {
        session.fail_input(submission, request_id, raised, Finalize::Judged, details)
    };
    if outcome.is_err() {
        // 落盘失败没有可重放的记录,但等待方仍要拿到这一次的公开形状:用与提交
        // 成功时同一个投影,免得同一失败在两条路径上给出两种字段。
        let status = if blocked { "blocked" } else { "failed" };
        let mut terminal = json!({"status": status, "code": raised});
        if !blocked && let Some(diagnostics) = crate::core::model::public_diagnostics(details) {
            terminal["details"] = diagnostics;
        }
        submission.finish(crate::core::surface::submission_view(&terminal, None));
    }
}
