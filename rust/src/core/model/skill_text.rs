//! 发送时才把选中的 skill 正文附到协议消息副本上。
//!
//! 冻结请求只留 `skill:<id>` 来源。正文来自 session 的私有快照,不回写日志,
//! 也不进入上下文估算。

use serde_json::{Value, json};

use crate::errors::{Error, Result};
use crate::session::Session;

const PREFIX: &str = "skill:";

/// `skill:<id>` 来源,保持原顺序。其他项留下不看。
pub(crate) fn skill_source_names(sources: Option<&Value>) -> Vec<String> {
    let Some(sources) = sources.and_then(Value::as_array) else {
        return Vec::new();
    };
    sources
        .iter()
        .filter_map(Value::as_str)
        .filter(|source| source.starts_with(PREFIX) && source.len() > PREFIX.len())
        .map(str::to_owned)
        .collect()
}

/// 对这些来源做当前 `read`。空列表什么都不问。
pub(crate) fn authorize_skill_read(session: &Session, sources: &[String]) -> Result<()> {
    if sources.is_empty() {
        return Ok(());
    }
    let access = json!({
        "action": "read",
        "channel": session.channel().name(),
        "sessionId": session.session_id(),
        "principal": session.principal(),
        "sources": sources,
    });
    crate::session::decide(session.authorize(), &access)
}

/// 检查一份冻结请求上已经记下的 skill 来源。没有就不问。
pub(crate) fn authorize_saved_skills(session: &Session, request: &Value) -> Result<()> {
    authorize_skill_read(session, &skill_source_names(request.get("sources")))
}

/// 给协议准备一份请求副本,把快照正文接在消息后面。
///
/// 没有选中的 skill 时原样借用,不授权。快照缺正文是 `corrupt-session`。
pub(crate) fn outbound<'a>(
    session: &Session,
    request: &'a Value,
) -> Result<std::borrow::Cow<'a, Value>> {
    let sources = skill_source_names(request.get("sources"));
    if sources.is_empty() {
        return Ok(std::borrow::Cow::Borrowed(request));
    }
    authorize_skill_read(session, &sources)?;
    let Some(existing) = request.get("messages").and_then(Value::as_array) else {
        return Err(corrupt());
    };
    let mut messages = existing.clone();
    for source in &sources {
        let id = &source[PREFIX.len()..];
        let Some(body) = session.skill_snapshot().get(id) else {
            return Err(corrupt());
        };
        messages.push(json!({
            "role": "system",
            "content": format!("{source}\n{body}"),
        }));
    }
    let mut copy = request.clone();
    copy["messages"] = Value::Array(messages);
    Ok(std::borrow::Cow::Owned(copy))
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}
