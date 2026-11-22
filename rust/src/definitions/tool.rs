//! 公开工具声明:宿主定义的名字、schema、回调与材料来源。

use std::sync::Arc;

use futures_util::future::BoxFuture;
use serde_json::Value;

use crate::errors::{Error, Result};

/// 系统保留名:宿主不得注册,由 SDK 按场景注入。
pub const RESERVED_TOOL_NAMES: [&str; 10] = [
    "end",
    "read_artifact",
    "recall",
    "search_tools",
    "search_skills",
    "load_skill",
    "conversation_create",
    "conversation_observe",
    "conversation_cancel",
    "conversation_message",
];

/// `parse` 回调:把已校验的原始参数转换成执行快照。
///
/// 回调自己的 `Err` 原样成为该调用的失败(code 与诊断都不改写)。
/// SDK 的 JSON/schema 判定失败仍是 `invalid-arguments`。
pub type Parse = Arc<dyn Fn(&Value) -> Result<Value> + Send + Sync>;
/// `execute` 回调:收一份纯事实 ToolContext,返回原始证据值或带 code 的失败。
///
/// ToolContext 另含 configurationKey、generation 与 parentConversationId(根为 null);这些事实不替代当前授权。
///
/// 返回装箱 future:宿主既可以同步返回,也可以在其中等待真实 I/O。
pub type Execute = Arc<dyn Fn(Value) -> BoxFuture<'static, Result<Value>> + Send + Sync>;
/// `to_model` 回调:从证据副本派生模型可见文本;失败即 `invalid-tool-projection`。
pub type ToModel = Arc<dyn Fn(&Value) -> Result<String> + Send + Sync>;

/// 同一 call 再次派发是否外部安全;缺省不安全。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Replay {
    #[default]
    Unsafe,
    Safe,
}

/// 一份宿主工具声明;`define_tool` 校验并冻结后进入 server 级注册。
///
/// 声明字段向 registry 与模型描述工具;回调只留在内存,永不持久化。
#[derive(Clone)]
pub struct ToolDefinition {
    pub name: String,
    pub description: String,
    /// JSON schema,参数校验用。
    pub parameters: Value,
    pub parse: Option<Parse>,
    pub execute: Execute,
    pub to_model: Option<ToModel>,
    /// 材料来源列表;授权时与调用链来源合并。
    pub sources: Vec<String>,
    pub replay: Replay,
}

impl std::fmt::Debug for ToolDefinition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ToolDefinition")
            .field("name", &self.name)
            .field("replay", &self.replay)
            .finish_non_exhaustive()
    }
}

/// 校验并冻结一份宿主工具声明。
///
/// 保留名 `end`/`read_artifact`/`recall`/`search_tools`/`search_skills`/`load_skill`
/// 与四个 `conversation_*` 委派系统工具名拒绝注册(`reserved-tool-name`);名字、描述、
/// schema、来源列表不合形状一律 `invalid-tool`。
pub fn define_tool(tool: ToolDefinition) -> Result<ToolDefinition> {
    if !valid_tool_name(&tool.name) {
        return Err(Error::new("invalid-tool", 400));
    }
    if RESERVED_TOOL_NAMES.contains(&tool.name.as_str()) {
        return Err(Error::new("reserved-tool-name", 400));
    }
    if tool.description.is_empty() {
        return Err(Error::new("invalid-tool", 400));
    }
    if !tool.parameters.is_object() || tool.parameters["type"] != "object" {
        return Err(Error::new("invalid-tool", 400));
    }
    if tool.sources.iter().any(String::is_empty)
        || tool.sources.len()
            != tool
                .sources
                .iter()
                .collect::<std::collections::HashSet<_>>()
                .len()
    {
        return Err(Error::new("invalid-tool", 400));
    }
    Ok(tool)
}

/// 校验并归一化一份 `deferred_tools` 声明:省略与 `[]` 同义,均归为 `None`。
///
/// 重复项、非法工具名或系统保留名在声明期拒绝(`invalid-channel`);是否已注册
/// 且落在该位置静态普通工具上限内留给装配期核对。
pub(super) fn normalize_deferred_tools(
    deferred: Option<Vec<String>>,
) -> Result<Option<Vec<String>>> {
    let Some(names) = deferred else {
        return Ok(None);
    };
    if names.is_empty() {
        return Ok(None);
    }
    let mut seen = std::collections::HashSet::with_capacity(names.len());
    for name in &names {
        if !valid_tool_name(name)
            || !seen.insert(name.as_str())
            || RESERVED_TOOL_NAMES.contains(&name.as_str())
        {
            return Err(Error::new("invalid-channel", 400));
        }
    }
    Ok(Some(names))
}

/// 工具名形状:字母数字起始,允许 `-`/`_`,至多 64 个字符。
pub(super) fn valid_tool_name(name: &str) -> bool {
    let mut chars = name.chars();
    let head = chars.next().is_some_and(|c| c.is_ascii_alphanumeric());
    head && (1..=64).contains(&name.chars().count())
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
}

#[cfg(test)]
mod tests {
    use super::{Replay, ToolDefinition, define_tool};
    use crate::errors::Result;
    use serde_json::{Value, json};
    use std::sync::Arc;

    fn tool(name: &str, parameters: Value) -> ToolDefinition {
        let execute: super::Execute =
            Arc::new(|_context| Box::pin(async { Ok(json!({"ok": true})) }));
        ToolDefinition {
            name: name.into(),
            description: "Echo.".into(),
            parameters,
            parse: None,
            execute,
            to_model: None,
            sources: Vec::new(),
            replay: Replay::Unsafe,
        }
    }

    fn code(result: Result<ToolDefinition>) -> String {
        result.unwrap_err().code
    }

    #[test]
    fn validates_names_descriptions_and_schemas() {
        assert_eq!(
            code(define_tool(tool("bad tool", json!({"type": "object"})))),
            "invalid-tool"
        );
        assert_eq!(
            code(define_tool(tool("end", json!({"type": "object"})))),
            "reserved-tool-name"
        );
        assert_eq!(
            code(define_tool(tool(
                "read_artifact",
                json!({"type": "object"})
            ))),
            "reserved-tool-name"
        );
        assert_eq!(
            code(define_tool(tool("recall", json!({"type": "object"})))),
            "reserved-tool-name"
        );
        for name in [
            "search_tools",
            "search_skills",
            "load_skill",
            "conversation_create",
            "conversation_observe",
            "conversation_cancel",
            "conversation_message",
        ] {
            assert_eq!(
                code(define_tool(tool(name, json!({"type": "object"})))),
                "reserved-tool-name",
                "{name} 伪装系统工具"
            );
        }
        assert_eq!(
            code(define_tool(tool("ok", json!({"type": "string"})))),
            "invalid-tool"
        );
        let mut empty = tool("ok", json!({"type": "object"}));
        empty.description = String::new();
        assert_eq!(code(define_tool(empty)), "invalid-tool");
    }

    #[test]
    fn sources_must_be_unique_nonempty_strings() {
        let mut duplicated = tool("ok", json!({"type": "object"}));
        duplicated.sources = vec!["notes".into(), "notes".into()];
        assert_eq!(code(define_tool(duplicated)), "invalid-tool");
        let mut blank = tool("ok", json!({"type": "object"}));
        blank.sources = vec![String::new()];
        assert_eq!(code(define_tool(blank)), "invalid-tool");
        let defined = define_tool(tool("ok", json!({"type": "object"}))).unwrap();
        assert_eq!(defined.replay, Replay::Unsafe);
    }
}
