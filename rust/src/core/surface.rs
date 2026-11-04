//! 从事实派生的只读视图:不追加持久事件,不拥有执行任务。
//!
//! 本轮只有最小投影与消息分页(user/assistant/tool 公开角色);activity/
//! facts/preview 与观察流未实现。

mod usage;
mod views;

pub(crate) use views::{DEFAULT_LIMIT, loop_view, message_page, session_view, submission_view};
