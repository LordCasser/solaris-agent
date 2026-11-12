//! 公开 MCP 工具来源:冻结启动声明,并把已列出的工具转成普通工具定义。
//!
//! `define_mcp_tools` 只冻结声明,不连接。宿主在装配前显式 `connect`(握手 +
//! 分页 `tools/list`)。装配保持同步,只转换已经列出的工具,因此执行事实路径
//! 与本地 `define_tool` 相同。本模块在 feature 关闭时仍可编译;缺失可选依赖
//! 在声明期就返回 `unsupported-capability`。

use std::sync::{Arc, Mutex};

use futures_util::future::BoxFuture;
use serde_json::{Value, json};

use super::tool::{Replay, ToolDefinition, define_tool};
use crate::core::tool::mcp::{self, McpConnection, McpDeclaredSource};
use crate::errors::{Error, Result};
use crate::util::clone;

const SUBSET: [&str; 5] = ["type", "required", "properties", "items", "enum"];

/// 一个已声明的 MCP 服务:启动命令、附加环境、名字前缀。
///
/// 声明字段固定。连接生命周期属于这个来源:`connect` 在握手与列出成功后
/// 保存会话;刷新只在新注册面校验通过后替换它。装配读取已保存的连接,自己
/// 不连接。
pub struct McpToolSource {
    command: Vec<String>,
    env: Option<Vec<(String, String)>>,
    name_prefix: String,
    connection: Mutex<Option<Arc<McpConnection>>>,
}

impl McpToolSource {
    /// 启动命令。刷新前后保持不变,作为 `sources` 里的 server 身份。
    pub fn command(&self) -> &[String] {
        &self.command
    }

    /// 附加环境。`None` 表示继承进程环境;显式映射在启动时替换环境。
    pub fn env(&self) -> Option<&[(String, String)]> {
        self.env.as_deref()
    }

    /// 注册名的前缀。缺省 `mcp_`;空前缀合法。
    pub fn name_prefix(&self) -> &str {
        &self.name_prefix
    }

    /// 已保存的连接。未连接时为 `None`。
    pub(crate) fn connection(&self) -> Option<Arc<McpConnection>> {
        self.connection
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// 握手、列出工具,并把连接保存在这个来源上。
    ///
    /// 已保存连接时幂等返回同一对象,包括该连接已经关闭之后,不再打开第二个
    /// 进程。重连与重新列出只属于 `AgentServer::refresh_mcp_tools`。失败属于
    /// `invalid-channel`(缺依赖为 `unsupported-capability`),并且什么都不保存。
    pub async fn connect(&self) -> Result<()> {
        if self.connection().is_some() {
            return Ok(());
        }
        let connection = Arc::new(mcp::connect(&self.declared()).await?);
        self.store(connection);
        Ok(())
    }

    /// 记住这个来源现在拥有的连接。
    ///
    /// `connect` 只在握手与列出成功后调用。刷新只在候选注册面校验通过后
    /// 调用,因此失败的刷新留下上一次连接。
    pub(crate) fn store(&self, connection: Arc<McpConnection>) {
        *self
            .connection
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(connection);
    }

    pub(crate) fn declared(&self) -> McpDeclaredSource {
        McpDeclaredSource {
            command: self.command.clone(),
            env: self.env.clone(),
            name_prefix: self.name_prefix.clone(),
        }
    }
}

/// 校验并冻结一份 MCP 工具来源声明。
///
/// 声明是惰性的:这里不启动、不连接。可选依赖在声明期就要求存在,缺 feature
/// 得到一条明确安装提示,而不是装配时才失败。形状错误与本地 `define_tool`
/// 一样是 `invalid-tool`。
pub fn define_mcp_tools(
    command: Vec<String>,
    env: Option<Vec<(String, String)>>,
    name_prefix: Option<&str>,
) -> Result<Arc<McpToolSource>> {
    mcp::require_mcp()?;
    if command.is_empty() || command.iter().any(|part| part.is_empty()) {
        return Err(Error::new("invalid-tool", 400));
    }
    let env = match env {
        Some(pairs) if pairs.is_empty() => None,
        Some(pairs) if pairs.iter().any(|(key, _)| key.is_empty()) => {
            return Err(Error::new("invalid-tool", 400));
        }
        other => other,
    };
    Ok(Arc::new(McpToolSource {
        command,
        env,
        name_prefix: name_prefix.unwrap_or("mcp_").to_owned(),
        connection: Mutex::new(None),
    }))
}

/// 把一个连接已列出的工具转成注册定义。
///
/// 名字加声明前缀;保留名与注册冲突沿用本地拒绝。`sources` 是稳定的
/// `mcp:<启动命令>:<工具名>`,同一声明的刷新前后一致。`replay` 为 `Unsafe`。
/// `parse` 不设置:prepared 快照就是已校验的 JSON 对象。
pub(crate) fn convert_face(
    connection: &Arc<McpConnection>,
    source: &McpToolSource,
) -> Result<Vec<ToolDefinition>> {
    let mut face = Vec::new();
    for tool in &connection.tools {
        if tool.name.is_empty() {
            return Err(Error::new("invalid-channel", 400).with_details(json!({
                "toolSource": source.name_prefix(),
                "reason": "mcp-tool-without-name",
            })));
        }
        let name = format!("{}{}", source.name_prefix(), tool.name);
        let description = tool.description.clone().filter(|text| !text.is_empty());
        let Some(description) = description else {
            return Err(Error::new("invalid-channel", 400).with_details(json!({
                "tool": name,
                "reason": "mcp-tool-without-description",
            })));
        };
        let mcp_name = tool.name.clone();
        let live = Arc::clone(connection);
        let source_id = format!("mcp:{}:{mcp_name}", connection.server_id);
        face.push(define_tool(ToolDefinition {
            name,
            description,
            parameters: parameters(
                tool.input_schema.as_ref(),
                &format!("{}{}", source.name_prefix(), tool.name),
            )?,
            parse: None,
            execute: Arc::new(move |context| execute(Arc::clone(&live), mcp_name.clone(), context)),
            to_model: None,
            sources: vec![source_id],
            replay: Replay::Unsafe,
        })?);
    }
    Ok(face)
}

fn parameters(schema: Option<&Value>, name: &str) -> Result<Value> {
    let Some(schema) = schema else {
        return Ok(json!({"type": "object"}));
    };
    let mut problems = Vec::new();
    check_subset(schema, &mut problems, "$");
    if !problems.is_empty() {
        return Err(Error::new("invalid-channel", 400).with_details(json!({
            "tool": name,
            "unsupported": problems,
        })));
    }
    Ok(clone(schema))
}

fn check_subset(schema: &Value, problems: &mut Vec<String>, path: &str) {
    let Some(object) = schema.as_object() else {
        problems.push(path.to_owned());
        return;
    };
    for keyword in object.keys() {
        if !SUBSET.contains(&keyword.as_str()) {
            problems.push(format!("{path}.{keyword}"));
        }
    }
    if let Some(declared) = object.get("type")
        && !declared.is_string()
    {
        problems.push(format!("{path}.type"));
    }
    if let Some(required) = object.get("required")
        && (!required.is_array()
            || required
                .as_array()
                .is_some_and(|items| items.iter().any(|item| !item.is_string())))
    {
        problems.push(format!("{path}.required"));
    }
    match object.get("properties") {
        Some(Value::Object(properties)) => {
            for (key, sub) in properties {
                check_subset(sub, problems, &format!("{path}.properties.{key}"));
            }
        }
        Some(_) => problems.push(format!("{path}.properties")),
        None => {}
    }
    if let Some(items) = object.get("items") {
        check_subset(items, problems, &format!("{path}.items"));
    }
    if let Some(enum_value) = object.get("enum")
        && !enum_value.is_array()
    {
        problems.push(format!("{path}.enum"));
    }
}

fn execute(
    connection: Arc<McpConnection>,
    mcp_name: String,
    context: Value,
) -> BoxFuture<'static, Result<Value>> {
    Box::pin(async move {
        let arguments = match context.get("arguments") {
            Some(Value::Object(object)) => Some(object.clone()),
            _ => None,
        };
        let result = connection
            .client
            .call_tool(&mcp_name, arguments)
            .await
            .map_err(|error| {
                if error.code == "tool-failed" || error.code == "invalid-tool-result" {
                    error
                } else {
                    Error::new("tool-failed", 400)
                }
            })?;
        if result.is_error {
            return Err(Error::new("tool-failed", 400));
        }
        let mut texts = Vec::new();
        for item in result.content {
            match item {
                mcp::McpContent::Text(text) => texts.push(text),
                mcp::McpContent::Other => {
                    return Err(Error::new("invalid-tool-result", 400));
                }
            }
        }
        Ok(Value::String(texts.join("\n")))
    })
}

#[cfg(all(test, not(feature = "mcp")))]
mod tests {
    use super::define_mcp_tools;

    #[test]
    fn feature_off_refuses_with_an_install_hint() {
        let declared = define_mcp_tools(vec!["python".into()], None, None);
        let Err(error) = declared else {
            panic!("feature off must refuse the declaration");
        };
        assert_eq!(error.code, "unsupported-capability");
        assert_eq!(error.details.unwrap()["capability"], "mcp");
    }
}
