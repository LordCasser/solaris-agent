//! server 级工具注册与 channel 有效工具解析。

use std::collections::HashMap;
use std::sync::Arc;

use serde_json::{Value, json};

use super::{end, read_artifact};
use crate::definitions::ToolDefinition;
use crate::errors::{Error, Result};
use crate::util::clone;

/// server 级注册表:工具名 → 冻结声明。
pub(crate) type Registry = HashMap<String, Arc<ToolDefinition>>;

/// 校验 server 级注册:名称必须唯一。
pub(crate) fn build_registry(registered: Vec<ToolDefinition>) -> Result<Registry> {
    let mut registry = Registry::new();
    for tool in registered {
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

/// 投影请求冻结的工具 schema:用户工具加注入的系统工具。
///
/// `end` 是本次请求锁定的候选 schema:interactive turn 用系统默认,
/// workflow 调查与委派 child 用其配置声明的候选。`system` 携带场景注入的
/// 系统工具 schema(声明了委派目标的 channel 注入 conversation_* 工具)。
/// 带 `end` 合同却没有用户工具的场景(无工具调查)仍注入系统工具,因为
/// 它的完成只能经 `end` 达成。没有用户工具、系统工具也没有 `end` 合同的
/// 请求不带工具,模型伪调即 `unexpected-tool-call`。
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
        specs.push(end::spec_for(end));
    }
    specs
}
