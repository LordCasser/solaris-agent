//! 逐次派发授权与宿主执行上下文。

use serde_json::{Value, json};

use crate::errors::{Error, Result};
use crate::session::{Decision, Session, Target};

/// 把一次工具动作交给宿主授权回调。
///
/// `Allow` 放行;`Deny` 拒绝(`forbidden`,调用不派发);`Unknown` 表示当前
/// 无法确认:调用方阻塞整个 turn 而不是判定失败。
pub(crate) fn authorize(
    session: &Session,
    action: &str,
    tool: Value,
    sources: &[String],
) -> Result<()> {
    let access = json!({
        "action": action,
        "channel": session.channel().name(),
        "sessionId": session.session_id(),
        "principal": session.principal(),
        "tool": tool,
        "sources": sources,
    });
    match (session.authorize())(&access) {
        Decision::Allow => Ok(()),
        Decision::Deny => Err(Error::new("forbidden", 403)),
        Decision::Unknown => Err(Error::new("authorization-unavailable", 503)),
    }
}

/// 构造一次调用的执行上下文:纯事实,不是扩展点。
///
/// `conversationId` 是本次调用真正所属的对话:interactive 是主 conversation,
/// workflow 调查是它自己的隔离 conversation。期限与停止信号由执行层闭包
/// 持有,不经此对象暴露。
pub(crate) fn tool_context(
    session: &Session,
    target: Target<'_>,
    turn: &str,
    record: &Value,
    call: &Value,
    prepared: &Value,
) -> Value {
    json!({
        "callRef": call["callRef"],
        "name": call["name"],
        "arguments": prepared,
        "sessionId": session.session_id(),
        "channel": session.channel().name(),
        "conversationId": session.conversation_id_of(target),
        "turnId": turn,
        "requestId": record["requestId"],
        "principal": session.principal(),
    })
}
