//! 模型请求生命周期:冻结的逻辑请求与单次尝试。
//!
//! 重试与许可池未实现;一次提交只发一次,失败即终态。已声明的期限约束
//! 单次尝试的等待:到期即停止消费并以 `deadline` 结算(见 attempt)。

mod attempt;
pub(crate) mod observation;
mod request;
pub(crate) mod selection;
pub(crate) mod skill_catalog;
pub(crate) mod skill_text;

pub(crate) use attempt::{
    ATTEMPT_INTERRUPTED, cancelled_attempt_at, failed_attempt, pending_attempt, public_diagnostics,
    run_attempt, started_at, stopped_unknown_attempt, succeeded_attempt, with_number,
};
pub(crate) use request::{
    Attribution, Purpose, RecallCandidateLocator, RecallNext, RecallRequestLink, Sampling,
    build_request, parse_recall_link, reestimate_budget, save_estimated_input, submitter_input_id,
    submitter_snapshot,
};
