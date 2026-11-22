//! 发送时把选中的 skill 正文附到协议消息副本上,并检查请求的整份来源。
//!
//! 冻结请求只留来源标识。正文来自 session 的私有快照,不回写日志。
//! [`outbound`] 是每次 provider 派发都要经过的正文投影;[`estimate_outbound`]
//! 估算同一份投影,计入实际发送的技能正文、指令、历史和工具,不计认证、地址
//! 或 HTTP 封装。来源的当前 `read` 由各真实发送点在登记 pending attempt 之前
//! 自行调用 [`authorize_request_read`]——转述材料在接纳时可读、发送前可能已被
//! 撤销,被拒的派发不能留下一条会被当作花费的 attempt。

use std::collections::BTreeMap;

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

/// 解析本次输入自身预选的 `skill:<id>` 来源。
///
/// 无法定位 submissionId 时返回 `None`（沿用请求自身列表）；找到或按会话查不到
/// 预选时返回 `Some(vec)`，只展开当前输入预选的技能正文，不把目录或转述来的
/// `skill:` 标签误注入为正文。
fn preselected_skills(session: &Session, request: &Value) -> Result<Option<Vec<String>>> {
    let Some(submission_id) = request
        .get("owner")
        .and_then(|owner| owner.get("submissionId"))
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
    else {
        return Ok(None);
    };
    let record = {
        let state = session.lock();
        state
            .input(submission_id)
            .or_else(|| {
                state
                    .journal
                    .records()
                    .get(&format!("input:{submission_id}"))
            })
            .cloned()
    };
    let Some(record) = record else {
        return Ok(Some(Vec::new()));
    };
    Ok(Some(
        crate::core::model::selection::skill_sources(&record)?.unwrap_or_default(),
    ))
}

/// 给协议准备一份请求副本,只把当前输入预选的 skill 快照正文接在消息后面。
///
/// 目录或转述来的 `skill:` 来源仍参与读取授权,不因出现在 `request.sources` 中就
/// 注入正文。没有需要展开的 skill 时原样借用;快照缺正文是 `corrupt-session`。
/// 这里只做正文投影:来源授权是调用方登记 attempt 前的独立步骤,不在投影里重复。
pub(crate) fn outbound<'a>(
    session: &Session,
    request: &'a Value,
) -> Result<std::borrow::Cow<'a, Value>> {
    let preselected = preselected_skills(session, request)?;
    outbound_with_preselected(session.skill_snapshot(), preselected.as_deref(), request)
}

/// 按给定快照与可选输入预选集合投影协议出向副本。
pub(crate) fn outbound_with_preselected<'a>(
    snapshot: &BTreeMap<String, String>,
    preselected: Option<&[String]>,
    request: &'a Value,
) -> Result<std::borrow::Cow<'a, Value>> {
    let listed = skill_source_names(request.get("sources"));
    let catalog: std::collections::HashSet<String> =
        skill_source_names(request.get("catalogSkills"))
            .into_iter()
            .collect();
    let request = super::request::provider_request(request);
    if listed.is_empty() {
        return Ok(request);
    }
    let sources: Vec<String> = match preselected {
        Some(selected) => listed
            .into_iter()
            .filter(|source| selected.iter().any(|item| item == source))
            .collect(),
        None => listed
            .into_iter()
            .filter(|source| !catalog.contains(source))
            .collect(),
    };
    if sources.is_empty() {
        return Ok(request);
    }
    let Some(existing) = request.get("messages").and_then(Value::as_array) else {
        return Err(corrupt());
    };
    let mut messages = existing.clone();
    for source in &sources {
        let id = &source[PREFIX.len()..];
        let Some(body) = snapshot.get(id) else {
            return Err(corrupt());
        };
        messages.push(json!({
            "role": "system",
            "content": format!("{source}\n{body}"),
        }));
    }
    let mut copy = request.into_owned();
    copy["messages"] = Value::Array(messages);
    Ok(std::borrow::Cow::Owned(copy))
}

/// 实际发送投影的输入估值,与 [`outbound`] 是同一份模型可见正文。
///
/// 没有选中技能时就是剥离内部字段后的冻结请求。快照缺正文同样是
/// `corrupt-session`。这里不算来源授权,也不改冻结请求。
pub(crate) fn estimate_outbound(session: &Session, request: &Value) -> Result<u64> {
    let projected = outbound(session, request)?;
    Ok(crate::llm::chat_completions::estimate_input_tokens(projected.as_ref()) as u64)
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use serde_json::json;

    use super::outbound_with_preselected;

    #[test]
    fn outbound_expands_only_preselected_skill_bodies() {
        let request = json!({
            "model": "prov/text",
            "wireModel": "text",
            "maxOutputTokens": 20,
            "origin": "interactive-turn",
            "purpose": "answer",
            "owner": {"submissionId": "r1"},
            "messages": [{"role": "user", "content": "q"}],
            "sources": ["skill:secret", "skill:doc"],
            "frozenAt": "t",
        });
        let snapshot = BTreeMap::from([
            ("secret".to_owned(), "SKILLBODY_SECRET".to_owned()),
            ("doc".to_owned(), "SKILLBODY_DOC".to_owned()),
        ]);

        let selected = vec!["skill:doc".to_owned()];
        let directory_only =
            outbound_with_preselected(&snapshot, Some(&selected), &request).unwrap();
        let messages = directory_only["messages"].as_array().unwrap();
        assert!(!messages.iter().any(|m| {
            m["content"]
                .as_str()
                .is_some_and(|c| c.contains("SKILLBODY_SECRET"))
        }));
        assert!(
            messages
                .iter()
                .any(|m| m["content"] == "skill:doc\nSKILLBODY_DOC")
        );

        let unlabeled = outbound_with_preselected(&snapshot, Some(&[]), &request).unwrap();
        assert_eq!(
            unlabeled["messages"].as_array().unwrap().len(),
            request["messages"].as_array().unwrap().len()
        );
    }
}
