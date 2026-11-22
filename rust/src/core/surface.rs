//! 从事实派生的只读视图:不追加持久事件,不拥有执行任务。
//!
//! 本轮提供最小投影、消息分页、usage、固定活动快照、纯工具 facts、观察流的
//! 惰性工具 metadata 游标与 InputView；preview 生产与观察消息尚未实现。

mod activity;
mod context;
mod fact_scope;
mod facts;
mod inputs;
mod request;
mod response;
mod tool_events;
mod usage;
mod verdict;
mod views;

pub(crate) use activity::{ActivityRuntime, activity_view};
pub(crate) use context::context_budget_view;
pub(crate) use fact_scope::FactScope;
pub(crate) use facts::{FactsRuntime, tool_facts};
pub(crate) use inputs::{InputRuntime, input_view};
pub(crate) use request::manual_owner;
pub(crate) use response::response_view;
pub(crate) use tool_events::ToolEventCursor;

pub(crate) use usage::usage_view;
pub(crate) use verdict::{Verdict, judged as judged_failure, verdict_of};
pub(crate) use views::{
    DEFAULT_LIMIT, loop_view, message_page, model_retryable, session_view, submission_view,
};
