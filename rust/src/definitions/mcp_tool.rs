//! 公开 MCP 工具来源:冻结启动声明,并把已列出的工具转成普通工具定义。
//!
//! `define_mcp_tools` 只冻结声明,不连接。宿主在装配前显式 `connect`(握手 +
//! 分页 `tools/list`)。装配保持同步,只转换已经列出的工具,因此执行事实路径
//! 与本地 `define_tool` 相同。本模块在 feature 关闭时仍可编译;缺失可选依赖
//! 在声明期就返回 `unsupported-capability`。
//!
//! 身份断言是另一条显式工厂。策略按远端工具原名冻结,`tools/list` 不能改受众
//! 或签发器。`ToolDefinition` 仍是原结构,策略只被对应工具的 execute 闭包捕获。

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use futures_util::future::BoxFuture;
use serde_json::{Map, Value, json};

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
    /// 远端原名 → 宿主冻结的断言策略。空映射表示这条来源不签发。
    attestations: BTreeMap<String, McpSubmitterAttestation>,
    connection: Mutex<Option<Arc<McpConnection>>>,
}

/// 一个远端工具的提交者断言:固定受众、同步签发、成功文本投影。
///
/// 三个字段都由宿主在声明时给出。SDK 不选择签名算法,也不读取 MCP 工具清单
/// 来填这些字段。`sign` 收到的是当次 claims 的独立快照;`project_result` 只
/// 接收已经按文本成功语义拼好的结果。
#[derive(Clone)]
pub struct McpSubmitterAttestation {
    pub audience: String,
    pub sign: Arc<dyn Fn(&Value) -> Result<String> + Send + Sync>,
    pub project_result: Arc<dyn Fn(&str) -> Result<String> + Send + Sync>,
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
    define_mcp_tools_with_submitter_attestations(command, env, name_prefix, BTreeMap::new())
}

/// 冻结一份带身份断言的 MCP 来源。
///
/// `attestations` 的键是远端工具原名,不是加前缀后的注册名,也不从
/// `tools/list` 读取。键必须是可注册的工具名形状,受众必须非空;回调由类型
/// 保证存在。形状错误与本地工具一样是 `invalid-tool`。空映射合法,效果与
/// [`define_mcp_tools`] 相同。可选依赖仍在任何形状检查之前要求存在。
pub fn define_mcp_tools_with_submitter_attestations(
    command: Vec<String>,
    env: Option<Vec<(String, String)>>,
    name_prefix: Option<&str>,
    attestations: BTreeMap<String, McpSubmitterAttestation>,
) -> Result<Arc<McpToolSource>> {
    mcp::require_mcp()?;
    freeze_source(command, env, name_prefix, attestations)
}

fn freeze_source(
    command: Vec<String>,
    env: Option<Vec<(String, String)>>,
    name_prefix: Option<&str>,
    attestations: BTreeMap<String, McpSubmitterAttestation>,
) -> Result<Arc<McpToolSource>> {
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
    if attestations
        .iter()
        .any(|(name, policy)| !valid_remote_tool_name(name) || policy.audience.is_empty())
    {
        return Err(Error::new("invalid-tool", 400));
    }
    Ok(Arc::new(McpToolSource {
        command,
        env,
        name_prefix: name_prefix.unwrap_or("mcp_").to_owned(),
        attestations,
        connection: Mutex::new(None),
    }))
}

/// 远端原名形状与本地工具名相同:字母数字起始,允许 `-`/`_`,至多 64 个字符。
///
/// 注册名是前缀加这个原名。原名本身不合形状时,声明期就拒绝,而不是等清单
/// 回来再发现策略键永远对不上。
fn valid_remote_tool_name(name: &str) -> bool {
    let mut chars = name.chars();
    let head = chars
        .next()
        .is_some_and(|character| character.is_ascii_alphanumeric());
    head && (1..=64).contains(&name.chars().count())
        && chars
            .all(|character| character.is_ascii_alphanumeric() || matches!(character, '-' | '_'))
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
        let policy = source.attestations.get(&mcp_name).cloned();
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
            execute: bind_execute(live, mcp_name, policy),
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

fn bind_execute(
    connection: Arc<McpConnection>,
    mcp_name: String,
    policy: Option<McpSubmitterAttestation>,
) -> super::tool::Execute {
    match policy {
        Some(policy) => Arc::new(move |context| {
            execute_attested(
                Arc::clone(&connection),
                mcp_name.clone(),
                policy.clone(),
                context,
            )
        }),
        None => {
            Arc::new(move |context| execute(Arc::clone(&connection), mcp_name.clone(), context))
        }
    }
}

fn execute(
    connection: Arc<McpConnection>,
    mcp_name: String,
    context: Value,
) -> BoxFuture<'static, Result<Value>> {
    Box::pin(async move {
        let arguments = call_arguments(&context);
        let result = connection
            .client
            .call_tool(&mcp_name, arguments)
            .await
            .map_err(conceal_transport_error)?;
        Ok(Value::String(success_text(result)?))
    })
}

/// 先同步签发,再返回尚未轮询的调用 future。
///
/// 签发器在 execute 回调里运行,不放进 async 块。返回的 future 只有被轮询
/// 才调用 `call_tool_with_submitter_attestation`;缺身份或签发失败的 future
/// 也不会触达客户端。核心若在轮询前发现取消或期限已过,可以不轮询。
fn execute_attested(
    connection: Arc<McpConnection>,
    mcp_name: String,
    policy: McpSubmitterAttestation,
    context: Value,
) -> BoxFuture<'static, Result<Value>> {
    let (attestation, arguments) = match attestation_token(&policy, &mcp_name, &context) {
        Ok(prepared) => prepared,
        Err(error) => return Box::pin(async move { Err(error) }),
    };
    let project = Arc::clone(&policy.project_result);
    Box::pin(async move {
        let result = connection
            .client
            .call_tool_with_submitter_attestation(&mcp_name, Some(arguments), &attestation)
            .await
            .map_err(conceal_attested_error)?;
        let text = success_text(result)?;
        match project(&text) {
            Ok(projected) => Ok(Value::String(projected)),
            Err(_) => Err(Error::new("invalid-tool-result", 400)),
        }
    })
}

/// 组装 claims 并同步调用宿主签发器。
///
/// 返回的参数映射是即将发送的那份;claims 里放的是另一份克隆。签发错误和空
/// 字符串都不保留回调的 code、details 或正文。
fn attestation_token(
    policy: &McpSubmitterAttestation,
    mcp_name: &str,
    context: &Value,
) -> Result<(String, Map<String, Value>)> {
    let Some(submitter) = submitter_snapshot(context.get("submitter")) else {
        return Err(Error::new("submitter-required", 400));
    };
    let Some(session_id) = required_text(context, "sessionId") else {
        return Err(Error::new("submitter-attestation-failed", 400));
    };
    let Some(request_id) = required_text(context, "requestId") else {
        return Err(Error::new("submitter-attestation-failed", 400));
    };
    let Some(call_ref) = required_text(context, "callRef") else {
        return Err(Error::new("submitter-attestation-failed", 400));
    };
    let arguments = match context.get("arguments") {
        Some(Value::Object(object)) => object.clone(),
        _ => Map::new(),
    };
    let claims = json!({
        "audience": policy.audience,
        "tool": mcp_name,
        "sessionId": session_id,
        "requestId": request_id,
        "callRef": call_ref,
        "submitter": submitter,
        "arguments": Value::Object(arguments.clone()),
    });
    match (policy.sign)(&claims) {
        Ok(token) if !token.is_empty() => Ok((token, arguments)),
        _ => Err(Error::new("submitter-attestation-failed", 400)),
    }
}

/// 可信提交者只有 `{namespace, id}` 两个非空字符串。缺字段、空字符串或其他
/// 形状都视为没有身份;快照不保留额外字段。
fn submitter_snapshot(submitter: Option<&Value>) -> Option<Value> {
    let submitter = submitter?;
    let namespace = submitter
        .get("namespace")
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())?;
    let id = submitter
        .get("id")
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())?;
    Some(json!({"namespace": namespace, "id": id}))
}

fn required_text(context: &Value, key: &str) -> Option<String> {
    context
        .get(key)
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
        .map(str::to_owned)
}

fn call_arguments(context: &Value) -> Option<Map<String, Value>> {
    match context.get("arguments") {
        Some(Value::Object(object)) => Some(object.clone()),
        _ => None,
    }
}

fn conceal_transport_error(error: Error) -> Error {
    if error.code == "tool-failed" || error.code == "invalid-tool-result" {
        error
    } else {
        Error::new("tool-failed", 400)
    }
}

fn conceal_attested_error(error: Error) -> Error {
    if error.code == "tool-failed" || error.code == "invalid-tool-result" {
        return error;
    }
    if error.code == "submitter-required" || error.code == "submitter-attestation-failed" {
        return Error::new(error.code, 400);
    }
    Error::new("tool-failed", 400)
}

fn success_text(result: mcp::McpCallResult) -> Result<String> {
    if result.is_error {
        return Err(Error::new("tool-failed", 400));
    }
    let mut texts = Vec::new();
    for item in result.content {
        match item {
            mcp::McpContent::Text(text) => texts.push(text),
            mcp::McpContent::Other => return Err(Error::new("invalid-tool-result", 400)),
        }
    }
    Ok(texts.join("\n"))
}

#[cfg(test)]
mod attestation_tests {
    use std::collections::BTreeMap;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::{Arc, Mutex};

    use futures_util::FutureExt;
    use serde_json::{Map, Value, json};

    use super::{McpSubmitterAttestation, freeze_source};
    use crate::core::tool::mcp::{
        McpCallResult, McpClient, McpConnection, McpContent, McpDeclaredSource, McpToolListing,
        McpToolPage,
    };
    use crate::errors::{Error, Result};

    struct Probe {
        plain: Mutex<Vec<(String, Option<Map<String, Value>>)>>,
        attested: Mutex<Vec<(String, Option<Map<String, Value>>, String)>>,
        outcome: Outcome,
    }

    enum Outcome {
        Texts(Vec<String>),
        Failed,
        Other,
        Transport(Error),
    }

    impl Probe {
        fn texts(texts: &[&str]) -> Arc<Self> {
            Arc::new(Self {
                plain: Mutex::new(Vec::new()),
                attested: Mutex::new(Vec::new()),
                outcome: Outcome::Texts(texts.iter().map(|text| (*text).to_owned()).collect()),
            })
        }

        fn outcome(self: &Arc<Self>, outcome: Outcome) -> Arc<Self> {
            Arc::new(Self {
                plain: Mutex::new(Vec::new()),
                attested: Mutex::new(Vec::new()),
                outcome,
            })
        }

        fn calls(&self) -> usize {
            self.plain.lock().expect("plain").len() + self.attested.lock().expect("attested").len()
        }
    }

    impl McpClient for Probe {
        fn close(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            Box::pin(std::future::ready(()))
        }

        fn list_tools(
            &self,
            _cursor: Option<String>,
        ) -> Pin<Box<dyn Future<Output = Result<McpToolPage>> + Send + '_>> {
            Box::pin(std::future::ready(Ok(McpToolPage {
                tools: Vec::new(),
                next_cursor: None,
            })))
        }

        fn call_tool(
            &self,
            name: &str,
            arguments: Option<Map<String, Value>>,
        ) -> Pin<Box<dyn Future<Output = Result<McpCallResult>> + Send + '_>> {
            self.plain
                .lock()
                .expect("plain")
                .push((name.to_owned(), arguments));
            Box::pin(std::future::ready(self.result()))
        }

        fn call_tool_with_submitter_attestation(
            &self,
            name: &str,
            arguments: Option<Map<String, Value>>,
            attestation: &str,
        ) -> Pin<Box<dyn Future<Output = Result<McpCallResult>> + Send + '_>> {
            self.attested.lock().expect("attested").push((
                name.to_owned(),
                arguments,
                attestation.to_owned(),
            ));
            Box::pin(std::future::ready(self.result()))
        }
    }

    impl Probe {
        fn result(&self) -> Result<McpCallResult> {
            match &self.outcome {
                Outcome::Transport(error) => Err(error.clone()),
                Outcome::Other => Ok(McpCallResult {
                    is_error: false,
                    content: vec![McpContent::Other],
                }),
                Outcome::Failed => Ok(McpCallResult {
                    is_error: true,
                    content: vec![McpContent::Text("hidden-failure".into())],
                }),
                Outcome::Texts(texts) => Ok(McpCallResult {
                    is_error: false,
                    content: texts.iter().cloned().map(McpContent::Text).collect(),
                }),
            }
        }
    }

    fn policy(
        audience: &str,
        sign: impl Fn(&Value) -> Result<String> + Send + Sync + 'static,
        project: impl Fn(&str) -> Result<String> + Send + Sync + 'static,
    ) -> McpSubmitterAttestation {
        McpSubmitterAttestation {
            audience: audience.into(),
            sign: Arc::new(sign),
            project_result: Arc::new(project),
        }
    }

    fn source(policies: BTreeMap<String, McpSubmitterAttestation>) -> Arc<super::McpToolSource> {
        freeze_source(vec!["server".into()], None, Some("mcp_"), policies).expect("declaration")
    }

    fn face(
        policies: BTreeMap<String, McpSubmitterAttestation>,
        probe: Arc<Probe>,
        names: &[&str],
    ) -> Vec<super::super::tool::ToolDefinition> {
        let connection = Arc::new(McpConnection {
            source: McpDeclaredSource {
                command: vec!["server".into()],
                env: None,
                name_prefix: "mcp_".into(),
            },
            server_id: "server".into(),
            client: probe,
            tools: names
                .iter()
                .map(|name| McpToolListing {
                    name: (*name).to_owned(),
                    description: Some(format!("{name} tool.")),
                    input_schema: Some(json!({"type": "object"})),
                })
                .collect(),
        });
        super::convert_face(&connection, &source(policies)).expect("face")
    }

    fn context(arguments: Value, submitter: Option<Value>) -> Value {
        let mut value = json!({
            "sessionId": "session-1",
            "requestId": "input-1",
            "callRef": "call-1",
            "arguments": arguments,
        });
        if let Some(submitter) = submitter {
            value["submitter"] = submitter;
        }
        value
    }

    fn submitter() -> Value {
        json!({"namespace": "user", "id": "alice", "extra": "drop-me"})
    }

    fn drive(execute: super::super::tool::Execute) -> impl Fn(Value) -> Result<Value> {
        move |value| {
            FutureExt::now_or_never(execute(value))
                .expect("the execute future is idle until polled")
        }
    }

    fn opaque(error: &Error, secret: &str) {
        assert!(error.details.is_none());
        assert!(!format!("{error:?}").contains(secret));
        assert!(!error.to_string().contains(secret));
    }

    #[test]
    fn attestation_keys_and_audience_are_shape_checked() {
        let sign: Arc<dyn Fn(&Value) -> Result<String> + Send + Sync> =
            Arc::new(|_: &Value| panic!("sign must not run at declaration"));
        let project: Arc<dyn Fn(&str) -> Result<String> + Send + Sync> =
            Arc::new(|_: &str| panic!("project must not run at declaration"));
        for (name, audience) in [
            ("", "billing"),
            ("bad name", "billing"),
            ("bad.name", "billing"),
            ("mcp_greet", ""),
        ] {
            let mut policies = BTreeMap::new();
            policies.insert(
                name.into(),
                McpSubmitterAttestation {
                    audience: audience.into(),
                    sign: Arc::clone(&sign),
                    project_result: Arc::clone(&project),
                },
            );
            let Err(error) = freeze_source(vec!["server".into()], None, None, policies) else {
                panic!("bad attestation shape");
            };
            assert_eq!(error.code, "invalid-tool");
            assert!(error.details.is_none());
        }
        let mut policies = BTreeMap::new();
        policies.insert(
            "greet-1".into(),
            policy(
                "billing",
                |_| Ok("token".into()),
                |text| Ok(text.to_owned()),
            ),
        );
        assert!(freeze_source(vec!["server".into()], None, Some("mcp_"), policies).is_ok());
    }

    #[test]
    fn policy_binds_only_the_remote_name_and_signs_before_poll() {
        let seen = Arc::new(Mutex::new(None));
        let probe = Probe::texts(&["raw"]);
        let seen_sign = Arc::clone(&seen);
        let probe_sign = Arc::clone(&probe);
        let mut policies = BTreeMap::new();
        policies.insert(
            "greet".into(),
            policy(
                "billing",
                move |claims| {
                    assert_eq!(probe_sign.calls(), 0, "signer runs before any tools/call");
                    *seen_sign.lock().expect("seen") = Some(claims.clone());
                    Ok("token-1".into())
                },
                |text| Ok(text.to_owned()),
            ),
        );
        let tools = face(policies, Arc::clone(&probe), &["greet", "echo"]);
        let greet = tools
            .iter()
            .find(|tool| tool.name == "mcp_greet")
            .expect("greet");
        let echo = tools
            .iter()
            .find(|tool| tool.name == "mcp_echo")
            .expect("echo");
        assert_eq!(greet.sources, vec!["mcp:server:greet".to_owned()]);

        let mut arguments = json!({"word": "hi"});
        let future = (greet.execute)(context(arguments.clone(), Some(submitter())));
        assert!(seen.lock().expect("seen").is_some());
        assert_eq!(probe.calls(), 0);
        arguments["word"] = json!("changed");
        let result = FutureExt::now_or_never(future)
            .expect("ready")
            .expect("projected text");
        assert_eq!(result, json!("raw"));
        let claims = seen.lock().expect("seen").clone().expect("claims");
        assert_eq!(
            claims,
            json!({
                "audience": "billing",
                "tool": "greet",
                "sessionId": "session-1",
                "requestId": "input-1",
                "callRef": "call-1",
                "submitter": {"namespace": "user", "id": "alice"},
                "arguments": {"word": "hi"}
            })
        );
        let attested = probe.attested.lock().expect("attested").clone();
        assert_eq!(attested.len(), 1);
        assert_eq!(attested[0].0, "greet");
        assert_eq!(
            attested[0].1.as_ref().expect("arguments")["word"],
            json!("hi")
        );
        assert_eq!(attested[0].2, "token-1");
        assert!(probe.plain.lock().expect("plain").is_empty());

        let echoed =
            drive(Arc::clone(&echo.execute))(context(json!({"word": "hi"}), Some(submitter())))
                .expect("default tool");
        assert_eq!(echoed, json!("raw"));
        assert_eq!(probe.attested.lock().expect("attested").len(), 1);
        assert_eq!(probe.plain.lock().expect("plain").len(), 1);
        assert_eq!(probe.plain.lock().expect("plain")[0].0, "echo");
    }

    #[test]
    fn prefixed_policy_key_does_not_bind() {
        let probe = Probe::texts(&["raw"]);
        let mut policies = BTreeMap::new();
        policies.insert(
            "mcp_greet".into(),
            policy(
                "billing",
                |_| panic!("prefixed key is not the remote name"),
                |text| Ok(text.to_owned()),
            ),
        );
        let tools = face(policies, Arc::clone(&probe), &["greet"]);
        let result = drive(Arc::clone(&tools[0].execute))(context(json!({"word": "hi"}), None))
            .expect("unconfigured tool keeps the plain call");
        assert_eq!(result, json!("raw"));
        assert!(probe.attested.lock().expect("attested").is_empty());
        assert_eq!(probe.plain.lock().expect("plain")[0].0, "greet");
    }

    #[test]
    fn missing_submitter_does_not_sign_or_call() {
        let signs = Arc::new(Mutex::new(0u32));
        let probe = Probe::texts(&["raw"]);
        let mut policies = BTreeMap::new();
        let signs_callback = Arc::clone(&signs);
        policies.insert(
            "greet".into(),
            policy(
                "billing",
                move |_| {
                    *signs_callback.lock().expect("signs") += 1;
                    Ok("token".into())
                },
                |text| Ok(text.to_owned()),
            ),
        );
        let tools = face(policies, Arc::clone(&probe), &["greet"]);
        let execute = Arc::clone(&tools[0].execute);
        let shapes = [
            None,
            Some(Value::Null),
            Some(json!("alice")),
            Some(json!({"namespace": "", "id": "alice"})),
            Some(json!({"namespace": "user"})),
            Some(json!({"namespace": "user", "id": ""})),
        ];
        for submitter in shapes {
            let error = drive(Arc::clone(&execute))(context(json!({"word": "hi"}), submitter))
                .expect_err("missing submitter");
            assert_eq!(error.code, "submitter-required");
            opaque(&error, "alice");
        }
        assert_eq!(*signs.lock().expect("signs"), 0);
        assert_eq!(probe.calls(), 0);
    }

    #[test]
    fn signer_failure_is_opaque_and_does_not_call() {
        let probe = Probe::texts(&["raw"]);
        let mut policies = BTreeMap::new();
        policies.insert(
            "greet".into(),
            policy(
                "billing",
                |_| Err(Error::new("exploded", 500).with_details(json!({"stderr": "SIGN-STDERR"}))),
                |text| Ok(text.to_owned()),
            ),
        );
        policies.insert(
            "blank".into(),
            policy("billing", |_| Ok(String::new()), |text| Ok(text.to_owned())),
        );
        let tools = face(policies, Arc::clone(&probe), &["greet", "blank"]);
        for name in ["mcp_greet", "mcp_blank"] {
            let tool = tools.iter().find(|tool| tool.name == name).expect(name);
            let error =
                drive(Arc::clone(&tool.execute))(context(json!({"word": "hi"}), Some(submitter())))
                    .expect_err("signer rejection");
            assert_eq!(error.code, "submitter-attestation-failed");
            opaque(&error, "SIGN-STDERR");
            opaque(&error, "alice");
        }
        let mut incomplete = context(json!({"word": "hi"}), Some(submitter()));
        incomplete["sessionId"] = Value::Null;
        let greet = tools
            .iter()
            .find(|tool| tool.name == "mcp_greet")
            .expect("greet");
        let error = drive(Arc::clone(&greet.execute))(incomplete).expect_err("incomplete claims");
        assert_eq!(error.code, "submitter-attestation-failed");
        assert_eq!(probe.calls(), 0);
    }

    #[test]
    fn projects_joined_success_text() {
        let seen = Arc::new(Mutex::new(String::new()));
        let probe = Probe::texts(&["raw", "secret"]);
        let seen_project = Arc::clone(&seen);
        let mut policies = BTreeMap::new();
        policies.insert(
            "greet".into(),
            policy(
                "billing",
                |_| Ok("token".into()),
                move |text| {
                    *seen_project.lock().expect("seen") = text.to_owned();
                    Ok("safe".into())
                },
            ),
        );
        let tools = face(policies, probe, &["greet"]);
        let result =
            drive(Arc::clone(&tools[0].execute))(context(json!({"word": "hi"}), Some(submitter())))
                .expect("projected");
        assert_eq!(result, json!("safe"));
        assert_eq!(seen.lock().expect("seen").as_str(), "raw\nsecret");
    }

    #[test]
    fn projection_and_unsuccessful_results_hide_the_original_text() {
        let projected = Arc::new(Mutex::new(0u32));
        let probe =
            Probe::texts(&["RAW-SECRET"]).outcome(Outcome::Texts(vec!["RAW-SECRET".into()]));
        let projected_callback = Arc::clone(&projected);
        let mut policies = BTreeMap::new();
        policies.insert(
            "greet".into(),
            policy(
                "billing",
                |_| Ok("token".into()),
                move |_| {
                    *projected_callback.lock().expect("projected") += 1;
                    Err(Error::new("nope", 400).with_details(json!({"body": "RAW-SECRET"})))
                },
            ),
        );
        let tools = face(policies.clone(), Arc::clone(&probe), &["greet"]);
        let error = drive(Arc::clone(&tools[0].execute))(context(json!({}), Some(submitter())))
            .expect_err("projection");
        assert_eq!(error.code, "invalid-tool-result");
        opaque(&error, "RAW-SECRET");
        assert_eq!(*projected.lock().expect("projected"), 1);
        assert_eq!(probe.attested.lock().expect("attested").len(), 1);

        let failed = Probe::texts(&[]).outcome(Outcome::Failed);
        let failed_projected = Arc::new(Mutex::new(0u32));
        let counter = Arc::clone(&failed_projected);
        let mut failed_policies = BTreeMap::new();
        failed_policies.insert(
            "greet".into(),
            policy(
                "billing",
                |_| Ok("token".into()),
                move |_| {
                    *counter.lock().expect("counter") += 1;
                    Ok("safe".into())
                },
            ),
        );
        let failed_tools = face(failed_policies, Arc::clone(&failed), &["greet"]);
        let error =
            drive(Arc::clone(&failed_tools[0].execute))(context(json!({}), Some(submitter())))
                .expect_err("tool error");
        assert_eq!(error.code, "tool-failed");
        opaque(&error, "hidden-failure");
        assert_eq!(*failed_projected.lock().expect("projected"), 0);

        let other = Probe::texts(&[]).outcome(Outcome::Other);
        let other_tools = face(policies, other, &["greet"]);
        let error =
            drive(Arc::clone(&other_tools[0].execute))(context(json!({}), Some(submitter())))
                .expect_err("non-text");
        assert_eq!(error.code, "invalid-tool-result");
        assert!(error.details.is_none());
    }

    #[test]
    fn default_source_keeps_the_plain_call() {
        let probe = Probe::texts(&["done"]);
        let tools = face(BTreeMap::new(), Arc::clone(&probe), &["greet"]);
        let result =
            drive(Arc::clone(&tools[0].execute))(context(json!({"word": "hi"}), Some(submitter())))
                .expect("plain");
        assert_eq!(result, json!("done"));
        assert!(probe.attested.lock().expect("attested").is_empty());
        let plain = probe.plain.lock().expect("plain");
        assert_eq!(plain.len(), 1);
        assert_eq!(plain[0].0, "greet");
        assert_eq!(plain[0].1.as_ref().expect("arguments")["word"], "hi");
    }

    #[test]
    fn attested_transport_failure_drops_signer_details() {
        let probe = Probe::texts(&[]).outcome(Outcome::Transport(
            Error::new("submitter-attestation-failed", 400).with_details(json!({
                "reason": "SIGN-STDERR",
            })),
        ));
        let mut policies = BTreeMap::new();
        policies.insert(
            "greet".into(),
            policy(
                "billing",
                |_| Ok("token".into()),
                |text| Ok(text.to_owned()),
            ),
        );
        let tools = face(policies, probe, &["greet"]);
        let error = drive(Arc::clone(&tools[0].execute))(context(json!({}), Some(submitter())))
            .expect_err("transport");
        assert_eq!(error.code, "submitter-attestation-failed");
        opaque(&error, "SIGN-STDERR");
    }
}

#[cfg(all(test, not(feature = "mcp")))]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use super::{
        McpSubmitterAttestation, define_mcp_tools, define_mcp_tools_with_submitter_attestations,
    };

    #[test]
    fn feature_off_refuses_with_an_install_hint() {
        let declared = define_mcp_tools(vec!["python".into()], None, None);
        let Err(error) = declared else {
            panic!("feature off must refuse the declaration");
        };
        assert_eq!(error.code, "unsupported-capability");
        assert_eq!(error.details.unwrap()["capability"], "mcp");

        let mut policies = BTreeMap::new();
        policies.insert(
            "greet".into(),
            McpSubmitterAttestation {
                audience: "billing".into(),
                sign: Arc::new(|_| panic!("sign")),
                project_result: Arc::new(|_| panic!("project")),
            },
        );
        let declared = define_mcp_tools_with_submitter_attestations(
            vec!["python".into()],
            None,
            None,
            policies,
        );
        let Err(error) = declared else {
            panic!("feature off must refuse the opt-in declaration");
        };
        assert_eq!(error.code, "unsupported-capability");
        assert_eq!(error.details.unwrap()["capability"], "mcp");
    }
}
