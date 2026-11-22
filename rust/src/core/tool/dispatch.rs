//! 逐次派发授权与宿主执行上下文。

use serde_json::{Value, json};

use crate::errors::{Error, Result};
use crate::session::{Decision, Session, Target};

/// 把一次工具动作交给宿主授权回调。
///
/// `Allow` 放行;`Deny` 拒绝(`forbidden`,调用不派发);`Unknown` 表示当前
/// 无法确认:调用方阻塞整个 turn 而不是判定失败。read 与系统工具走这条，
/// 不附提交者。
pub(crate) fn authorize(
    session: &Session,
    action: &str,
    tool: Value,
    sources: &[String],
) -> Result<()> {
    decide(session, action, tool, sources, None)
}

/// 普通工具的 execute 授权。有提交者时附一份独立快照；没有时与 [`authorize`] 同形。
pub(crate) fn authorize_execute(
    session: &Session,
    tool: Value,
    sources: &[String],
    submitter: Option<&Value>,
) -> Result<()> {
    decide(session, "execute", tool, sources, submitter)
}

fn decide(
    session: &Session,
    action: &str,
    tool: Value,
    sources: &[String],
    submitter: Option<&Value>,
) -> Result<()> {
    let access = authorization_access(
        action,
        session.channel().name(),
        session.session_id(),
        session.principal(),
        tool,
        sources,
        submitter,
    );
    match (session.authorize())(&access) {
        Decision::Allow => Ok(()),
        Decision::Deny => Err(Error::new("forbidden", 403)),
        Decision::Unknown => Err(Error::new("authorization-unavailable", 503)),
    }
}

pub(crate) fn authorization_access(
    action: &str,
    channel: &str,
    session_id: &str,
    principal: &Value,
    tool: Value,
    sources: &[String],
    submitter: Option<&Value>,
) -> Value {
    let mut access = json!({
        "action": action,
        "channel": channel,
        "sessionId": session_id,
        "principal": principal,
        "tool": tool,
        "sources": sources,
    });
    if let Some(submitter) = submitter {
        access["submitter"] = submitter.clone();
    }
    access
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
    submitter: Option<&Value>,
) -> Value {
    let (configuration_key, generation, parent_conversation_id) = execution_place(session, target);
    let mut context = json!({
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
    });
    if let Some(submitter) = submitter {
        context["submitter"] = submitter.clone();
    }
    context
}

/// 从已冻结的主回答请求读取提交者。只查这一条输入在 `historySource.untilCommit` 的版本。
pub(crate) fn frozen_submitter(session: &Session, reference: &str) -> Option<Value> {
    if reference.is_empty() {
        return None;
    }
    let state = session.lock();
    let request = state
        .journal
        .records()
        .get(&format!("request:{reference}"))?;
    if request["origin"] != "interactive-turn" || request["purpose"] != "answer" {
        return None;
    }
    if request["owner"]["conversationKey"] != "conversation:main" {
        return None;
    }
    let id = request.get("submitterInputId").and_then(Value::as_str)?;
    if request["owner"]["submissionId"].as_str() != Some(id) {
        return None;
    }
    let until = request
        .get("historySource")
        .and_then(|source| source.get("untilCommit"))
        .and_then(Value::as_u64)?;
    let versions = state.journal.versions(&format!("input:{id}"), Some(until));
    let (_, input) = versions.last()?;
    crate::core::model::submitter_snapshot(input)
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

#[cfg(test)]
mod tests {
    use super::authorization_access;
    use serde_json::json;

    #[test]
    fn execute_authorization_copies_submitter_without_changing_the_default_shape() {
        let prepared = json!({"path":"/tmp"});
        let tool = json!({"name":"lookup","arguments":prepared});
        let plain = authorization_access(
            "execute",
            "chat",
            "s1",
            &json!("group"),
            tool.clone(),
            &[],
            None,
        );
        assert!(plain.get("submitter").is_none());
        assert_eq!(
            plain,
            json!({
                "action":"execute","channel":"chat","sessionId":"s1","principal":"group",
                "tool":tool,"sources":[]
            })
        );
        let identity = json!({"namespace":"mail","id":"a"});
        let mut stored = identity.clone();
        stored["token"] = json!("secret");
        let described = authorization_access(
            "execute",
            "chat",
            "s1",
            &json!("group"),
            tool,
            &["notes".into()],
            Some(&identity),
        );
        assert_eq!(described["submitter"], identity);
        assert_eq!(described["action"], "execute");
        stored["id"] = json!("changed");
        assert_eq!(described["submitter"]["id"], "a");
    }
}
