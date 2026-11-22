//! server 级工具注册与 channel 有效工具解析。

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use serde_json::{Value, json};

use super::{end, read_artifact};
use crate::definitions::ToolDefinition;
use crate::errors::{Error, Result};
use crate::util::clone;

/// server 级注册表:工具名 → 冻结声明。
pub(crate) type Registry = HashMap<String, Arc<ToolDefinition>>;

/// 校验 server 级注册:禁止系统保留名且名称必须唯一。
pub(crate) fn build_registry(registered: Vec<ToolDefinition>) -> Result<Registry> {
    let mut registry = Registry::new();
    for tool in registered {
        if crate::definitions::RESERVED_TOOL_NAMES.contains(&tool.name.as_str()) {
            return Err(Error::new("reserved-tool-name", 400));
        }
        if registry.contains_key(&tool.name) {
            return Err(Error::new("invalid-tool", 400));
        }
        registry.insert(tool.name.clone(), Arc::new(tool));
    }
    Ok(registry)
}

/// 解析声明过的有效用户工具。
///
/// 声明列表是 channel(或一个 workflow 命名配置)的上限:每个名字必须在
/// server 级注册,否则装配以 `invalid-channel` 拒绝。系统工具按场景注入,
/// 从不在此声明。
pub(crate) fn channel_tools(
    names: &[String],
    registry: &Registry,
) -> Result<Vec<Arc<ToolDefinition>>> {
    names
        .iter()
        .map(|name| {
            registry
                .get(name)
                .cloned()
                .ok_or_else(|| Error::new("invalid-channel", 400))
        })
        .collect()
}

/// 刷新期的声明名 ∩ 当前注册,保持声明顺序。
///
/// 来源不再列出的名字从面上消失,调用落到既有 `tool-not-allowed`。刷新本身
/// 不因名字消失而拒绝——那是装配期 `channel_tools` 的严格判据。
pub(crate) fn resolved_tools(names: &[String], registry: &Registry) -> Vec<Arc<ToolDefinition>> {
    names
        .iter()
        .filter_map(|name| registry.get(name).cloned())
        .collect()
}

/// 一份 conversation 声明的可继承面。
///
/// `ceiling` 是 channel 已解析的用户工具(interactive 的委派目标);为 `None`
/// 时没有 channel 级工具(workflow/loop),继承整个注册面。上限里的名字可能
/// 已随刷新离开注册面,只继承当前仍注册的那些。
fn inheritable_face(
    registry: &Registry,
    ceiling: Option<&[Arc<ToolDefinition>]>,
) -> Vec<Arc<ToolDefinition>> {
    match ceiling {
        Some(face) => face
            .iter()
            .filter_map(|tool| registry.get(&tool.name).cloned())
            .collect(),
        None => {
            // 注册表是 HashMap,迭代顺序不稳定:继承整个注册面时按名字排序,
            // 使装配与刷新得到同一份确定顺序。显式名单仍保持声明顺序。
            let mut names: Vec<&str> = registry.keys().map(String::as_str).collect();
            names.sort_unstable();
            names
                .into_iter()
                .filter_map(|name| registry.get(name).cloned())
                .collect()
        }
    }
}

/// 装配期解析一份 conversation 工具声明的三态。
///
/// `None` 省略:继承可继承面;`Some([])` 是显式空集合,没有用户工具;
/// `Some(names)` 与可继承面求交并保持声明顺序。名字已注册但不在上限内时
/// 静默退出;未注册的名字以 `invalid-channel` 拒绝装配。系统工具不在这里
/// 解析。
pub(crate) fn conversation_tools(
    declared: Option<&[String]>,
    registry: &Registry,
    ceiling: Option<&[Arc<ToolDefinition>]>,
) -> Result<Vec<Arc<ToolDefinition>>> {
    let face = inheritable_face(registry, ceiling);
    let Some(declared) = declared else {
        return Ok(face);
    };
    let allowed: HashSet<&str> = face.iter().map(|tool| tool.name.as_str()).collect();
    let mut resolved = Vec::with_capacity(declared.len());
    for name in declared {
        let tool = registry
            .get(name)
            .ok_or_else(|| Error::new("invalid-channel", 400))?;
        if allowed.contains(tool.name.as_str()) {
            resolved.push(Arc::clone(tool));
        }
    }
    Ok(resolved)
}

/// 刷新期解析同一三态:注册面不再列出的名字直接退出,不拒绝刷新。
///
/// 省略仍然继承当前面——新增名字自动进入,消失的名字自动退出;显式名单与
/// 当前注册面、当前上限求交。
pub(crate) fn refreshed_conversation_tools(
    declared: Option<&[String]>,
    registry: &Registry,
    ceiling: Option<&[Arc<ToolDefinition>]>,
) -> Vec<Arc<ToolDefinition>> {
    let face = inheritable_face(registry, ceiling);
    let Some(declared) = declared else {
        return face;
    };
    let allowed: HashSet<&str> = face.iter().map(|tool| tool.name.as_str()).collect();
    declared
        .iter()
        .filter_map(|name| {
            let tool = registry.get(name)?;
            allowed
                .contains(tool.name.as_str())
                .then(|| Arc::clone(tool))
        })
        .collect()
}

/// 投影请求冻结的工具 schema:用户工具加注入的系统工具。
///
/// `end` 只在调用方显式给出候选 schema 时列入请求。`None` 保留实际启用的
/// 用户工具、委派系统工具和 `read_artifact`,不补 `end`。`system` 携带场景
/// 注入的系统工具 schema(声明了委派目标的 channel 注入 conversation_* 工具)。
/// 带 `end` 合同却没有用户工具的场景(无工具调查)仍注入 `read_artifact` 与
/// `end`,因为完成只能经 `end` 达成。没有用户工具、系统工具也没有 `end`
/// 合同的请求不带工具,模型伪调即 `unexpected-tool-call`。
pub(crate) fn request_specs(
    tools: &[Arc<ToolDefinition>],
    end: Option<&Value>,
    system: &[Value],
) -> Vec<Value> {
    let mut specs = tools
        .iter()
        .map(|tool| {
            json!({
                "name": tool.name,
                "description": tool.description,
                "parameters": clone(&tool.parameters),
            })
        })
        .collect::<Vec<_>>();
    specs.extend(system.iter().cloned());
    if !specs.is_empty() || end.is_some() {
        specs.push(read_artifact::spec());
    }
    if let Some(parameters) = end {
        specs.push(end::spec_for(parameters));
    }
    specs
}
