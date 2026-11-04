//! 一轮定时轮的执行:一条 loop 轮就是一条普通 workflow 输入。
//!
//! 一轮拥有自己的 submission、检查点与 conversation 树,所以它由
//! [workflow](../workflow/README.md) 的执行策略原样驱动。调度随该轮终态在同一批
//! 里推进(见 [session/loop](../../../session/loop.rs)),因此这里不记得任何定时器:
//! 收尾、失败或受阻的轮已经带上它留下的下一个固定时点。失败的一轮不在原地重试
//! ——下一轮就是下一个固定时点。

use std::sync::Arc;

use serde_json::Value;

use crate::errors::Result;
use crate::session::{Session, Submission};

/// 驱动一条已接纳的定时轮,直到它的持久终态。
pub(crate) async fn run_loop(
    session: &Arc<Session>,
    submission: &Arc<Submission>,
    record: &Value,
) -> Result<()> {
    crate::core::execution::run_workflow(session, submission, record).await
}
