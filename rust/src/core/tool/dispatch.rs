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
/// workflow 调查是它自己的隔离 conversation。`configurationKey`、`generation`
/// 与 `parentConversationId` 从该对话记录读取,不替代当前授权,也不另存字段。
/// 期限与停止信号由执行层闭包持有,不经此对象暴露。
pub(crate) fn tool_context(
    session: &Session,
    target: Target<'_>,
    turn: &str,
    record: &Value,
    call: &Value,
    prepared: &Value,
) -> Value {
    let (configuration_key, generation, parent_conversation_id) = execution_place(session, target);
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
        "configurationKey": configuration_key,
        "generation": generation,
        "parentConversationId": parent_conversation_id,
    })
}

/// 当前目标对话的配置选择与归属。
///
/// 调查记录的 `configuration` 优先;委派 child 没有该字段时用 `target`。
/// 没有 parent 的根代数是 0,child 取记录上的真实代数,父 id 取 parent。
fn execution_place(session: &Session, target: Target<'_>) -> (Value, u64, Value) {
    let conversation = session.lock().conversation_of(target).cloned();
    let Some(conversation) = conversation else {
        return (Value::Null, 0, Value::Null);
    };
    let parent = conversation
        .get("parent")
        .filter(|parent| !parent.is_null());
    let configuration_key = string_field(&conversation, "configuration")
        .or_else(|| string_field(&conversation, "target"))
        .map(|name| Value::String(name.to_owned()))
        .unwrap_or(Value::Null);
    let generation = if parent.is_none() {
        0
    } else {
        conversation
            .get("generation")
            .and_then(Value::as_u64)
            .unwrap_or(0)
    };
    let parent_conversation_id = parent
        .filter(|parent| parent.is_object())
        .and_then(|parent| string_field(parent, "conversationId"))
        .map(|id| Value::String(id.to_owned()))
        .unwrap_or(Value::Null);
    (configuration_key, generation, parent_conversation_id)
}

fn string_field<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value.get(key).and_then(Value::as_str)
}
