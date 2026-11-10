//! 已接纳输入的冻结选择:请求只抄这一份,不读当前显式层。
//!
//! 输入记录在接纳批里保存已解析的 `selection`(见 [session/selection]);本模块
//! 在冻结请求前把该输入**自己的**选择换成采样身份与消息面:目录模型、输出额度、
//! 普通工具名单、`skill:<id>` 来源,以及 `main`/`generate` 的系统前缀预设正文。
//! 没有 `selection` 的旧输入保持调用方原来的绑定。
//!
//! 本模块不写日志、不派发、不取时间:`build_request` 仍只按调用方给出的采样
//! 身份冻结记录。

use std::sync::Arc;

use serde_json::{Map, Value, json};

use super::Sampling;
use crate::core::context::init_message;
use crate::definitions::ToolDefinition;
use crate::errors::{Error, Result};
use crate::session::{Session, Target};

/// 一条对话对应的配置选择器。
///
/// 主 conversation 是 `main`,调查用它锁定的命名配置,委派 child 用
/// `delegate:<target>`。目标身份取自会话事实而不是记录里的可选字段;形状不符
/// 或没有选择器的对话返回 `None`。
pub(crate) fn selector_of(target: Target<'_>, conversation: &Value) -> Option<String> {
    match target {
        Target::Main => Some("main".to_owned()),
        Target::Investigation(_) => conversation
            .get("configuration")
            .and_then(Value::as_str)
            .filter(|name| !name.is_empty())
            .map(str::to_owned),
        Target::Child(_) => conversation
            .get("target")
            .and_then(Value::as_str)
            .filter(|target| !target.is_empty())
            .map(|target| format!("delegate:{target}")),
    }
}

/// 输入选定的 `skill:<id>` 来源;未选知识项时为 `None`。
pub(crate) fn skill_sources(record: &Value) -> Result<Option<Vec<String>>> {
    let Some(selection) = selection(record)? else {
        return Ok(None);
    };
    let Some(knowledge) = selection.get("knowledge").and_then(Value::as_array) else {
        return Ok(None);
    };
    if knowledge.is_empty() {
        return Ok(None);
    }
    let mut sources = Vec::with_capacity(knowledge.len());
    for id in knowledge {
        let id = id
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or_else(corrupt)?;
        sources.push(format!("skill:{id}"));
    }
    Ok(Some(sources))
}

/// 一个选择器固定的普通工具名;该位置没有固定 `tools` 时是 `None`。
pub(crate) fn selected_tools(record: &Value, selector: &str) -> Result<Option<Vec<String>>> {
    let Some(choice) = choice(record, Some(selector))? else {
        return Ok(None);
    };
    let Some(names) = choice.get("tools") else {
        return Ok(None);
    };
    let names = names.as_array().ok_or_else(corrupt)?;
    let mut selected = Vec::with_capacity(names.len());
    for name in names {
        selected.push(name.as_str().ok_or_else(corrupt)?.to_owned());
    }
    Ok(Some(selected))
}

/// 按输入固定的名字收窄一次请求的普通工具面;未固定该字段时原样返回。
pub(crate) fn narrow(
    tools: &[Arc<ToolDefinition>],
    record: &Value,
    selector: &str,
) -> Result<Vec<Arc<ToolDefinition>>> {
    let Some(names) = selected_tools(record, selector)? else {
        return Ok(tools.to_vec());
    };
    Ok(tools
        .iter()
        .filter(|tool| names.iter().any(|name| name == &tool.name))
        .cloned()
        .collect())
}

/// 把技能来源附到即将冻结的请求;未选来源时不写该键。
pub(crate) fn attach_sources(request: &mut Value, record: &Value) -> Result<()> {
    if let Some(sources) = skill_sources(record)? {
        if !sources.is_empty() {
            request["sources"] = json!(sources);
        }
    }
    Ok(())
}

/// 一次请求按已固定选择得到的采样身份与消息面。
///
/// `entry` 与 `messages` 都是拥有的副本:选择一旦落到输入上,后续 configure、
/// 清空或 rebind 都不改变本次请求。
pub(crate) struct Selected {
    model: String,
    max_output_tokens: Option<u64>,
    entry: Value,
    messages: Vec<Value>,
}

impl Selected {
    /// 本次请求的采样身份;provider 仍取调用方的绑定。
    pub(crate) fn sampling<'a>(&'a self, provider: &'a Value) -> Sampling<'a> {
        Sampling {
            model: &self.model,
            max_output_tokens: self.max_output_tokens,
            entry: &self.entry,
            provider,
        }
    }

    pub(crate) fn messages(&self) -> &[Value] {
        &self.messages
    }
}

/// 按输入自己的选择给出本选择器的采样身份与消息前缀。
///
/// 旧输入没有选择(或选择里没有该选择器)时保持调用方原来的绑定。选中的模型
/// 必须仍在本次会话的目录里;`main`/`generate` 才按预设 id 替换系统前缀,
/// 其他对话保留创建时写入的前缀(那段文本也承载各自的完成契约)。
pub(crate) fn apply(
    session: &Session,
    record: &Value,
    selector: Option<&str>,
    sampling: Sampling<'_>,
    messages: &[Value],
) -> Result<Selected> {
    let Some(choice) = choice(record, selector)? else {
        return Ok(Selected {
            model: sampling.model.to_owned(),
            max_output_tokens: sampling.max_output_tokens,
            entry: sampling.entry.clone(),
            messages: messages.to_vec(),
        });
    };
    let model = match choice.get("model") {
        Some(model) => model
            .as_str()
            .filter(|model| !model.is_empty())
            .ok_or_else(corrupt)?
            .to_owned(),
        None => sampling.model.to_owned(),
    };
    let max_output_tokens = match choice.get("maxOutputTokens") {
        Some(output) => Some(output.as_u64().ok_or_else(corrupt)?),
        None => sampling.max_output_tokens,
    };
    let entry = if model == sampling.model {
        sampling.entry.clone()
    } else {
        configured_entry(session, &model)?
    };
    let messages = prefix(session, selector, choice, messages)?;
    Ok(Selected {
        model,
        max_output_tokens,
        entry,
        messages,
    })
}

/// 输入记录里的 `selection`;没有该字段是旧记录,形状不符是会话损坏。
fn selection(record: &Value) -> Result<Option<&Map<String, Value>>> {
    let Some(selection) = record.get("selection") else {
        return Ok(None);
    };
    selection.as_object().map(Some).ok_or_else(corrupt)
}

/// 一个选择器在 `selection.conversations` 里的选择;未知选择器为 `None`。
fn choice<'a>(record: &'a Value, selector: Option<&str>) -> Result<Option<&'a Map<String, Value>>> {
    let Some(selection) = selection(record)? else {
        return Ok(None);
    };
    let Some(selector) = selector else {
        return Ok(None);
    };
    let Some(conversations) = selection.get("conversations").and_then(Value::as_object) else {
        return Ok(None);
    };
    conversations
        .get(selector)
        .map(|choice| choice.as_object().ok_or_else(corrupt))
        .transpose()
}

/// 选中模型在本次会话绑定位置上的目录条目。
fn configured_entry(session: &Session, model: &str) -> Result<Value> {
    let entry = session
        .configuration_models()
        .get(model)
        .cloned()
        .ok_or_else(corrupt)?;
    if entry.get("maxOutputTokens").is_none() {
        return Err(corrupt());
    }
    Ok(entry)
}

/// 按选中的预设 id 重建系统前缀;未知预设或非 system 首条保持原消息面。
fn prefix(
    session: &Session,
    selector: Option<&str>,
    choice: &Map<String, Value>,
    messages: &[Value],
) -> Result<Vec<Value>> {
    if !matches!(selector, Some("main" | "generate")) {
        return Ok(messages.to_vec());
    }
    let Some(preset) = choice.get("instructions") else {
        return Ok(messages.to_vec());
    };
    let preset = preset
        .as_str()
        .filter(|preset| !preset.is_empty())
        .ok_or_else(corrupt)?;
    let Some(text) = session
        .channel()
        .instruction_preset(selector.unwrap(), preset)
    else {
        return Ok(messages.to_vec());
    };
    let Some(first) = messages.first() else {
        return Ok(messages.to_vec());
    };
    if first["role"] != "system" {
        return Ok(messages.to_vec());
    }
    let mut replaced = messages.to_vec();
    replaced[0]["content"] = json!(init_message(text));
    Ok(replaced)
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}
