//! 发送时把选中的 skill 正文附到协议消息副本上,并检查请求的整份来源。
//!
//! 冻结请求只留来源标识。正文来自 session 的私有快照,不回写日志,也不进入
//! 上下文估算。[`outbound`] 是每次 provider 派发都要经过的正文投影;来源的
//! 当前 `read` 由各真实发送点在登记 pending attempt 之前自行调用
//! [`authorize_request_read`]——转述材料在接纳时可读、发送前可能已被撤销,
//! 被拒的派发不能留下一条会被当作花费的 attempt。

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

/// 一份冻结请求即将发送的全部来源,不只是 `skill:`。
///
/// 缺字段是没有来源;其他形状按会话损坏处理,不静默收窄材料闭包。
fn request_sources(request: &Value) -> Result<Vec<String>> {
    Ok(crate::records::read_sources::call_sources(request)?.unwrap_or_default())
}

/// 对请求自己的整份来源做一次当前 `read`。
///
/// 每个真实发送点在最后一次宿主回调之后、登记 pending attempt 之前调用它;
/// generation 在登记前查一次,并在登记后的最后 execute 回调之后再查一次。
/// 拒绝经调用方既有失败路径落地(`forbidden`),不可确认落 `blocked`。
pub(crate) fn authorize_request_read(session: &Session, request: &Value) -> Result<()> {
    authorize_skill_read(session, &request_sources(request)?)
}

/// 给协议准备一份请求副本,把快照正文接在消息后面。
///
/// 没有选中的 skill 时原样借用。快照缺正文是 `corrupt-session`。这里只做
/// 正文投影:来源授权是调用方登记 attempt 前的独立步骤,不在投影里重复。
pub(crate) fn outbound<'a>(
    session: &Session,
    request: &'a Value,
) -> Result<std::borrow::Cow<'a, Value>> {
    let sources = skill_source_names(request.get("sources"));
    if sources.is_empty() {
        return Ok(std::borrow::Cow::Borrowed(request));
    }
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
