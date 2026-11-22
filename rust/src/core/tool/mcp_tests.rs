//! MCP 双路注册与重连刷新。
//!
//! 内存双工替换 stdio 传输;握手、分页列出、转换与 `call_tool` 走真实 rmcp
//! 客户端与服务端。只在 `--features mcp` 下编译。
//!
//! 本模块在 crate 内运行:传输工厂与依赖钩子是进程级私有槽(`pub(crate)`),
//! 外部集成测试看不见它们,所以用例和被测入口必须共享同一个 crate。串行仍然
//! 必要——同一测试二进制里的其它模块也只经 [`super::seam_guard`] 换槽。

use std::collections::VecDeque;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures_util::future::{BoxFuture, FutureExt};
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, ListToolsResult,
    PaginatedRequestParams, ServerCapabilities, ServerConfig, Tool,
};
use rmcp::service::{RequestContext, RoleServer, ServiceExt};
use rmcp::{ErrorData, ServerHandler};
use serde_json::{Map, Value, json};

use super::{
    McpCallResult, McpClient, McpContent, McpDeclaredSource, McpToolPage,
    SUBMITTER_ATTESTATION_META, client_from_running, seam_guard, set_require_mcp,
    set_stdio_transport,
};
use crate::{
    Advance, AgentServer, Authorize, Decision, Error, InteractiveChannel, LoopChannel, ModelStream,
    Protocol, Replay, ServerOptions, ToolDefinition, WorkflowChannel, WorkflowConfiguration,
    WorkflowContext, define_interactive_channel, define_loop_channel, define_mcp_tools,
    define_tool, define_workflow_channel,
};
use tokio::io::duplex;

/// 传输工厂与依赖钩子是进程槽。本文件的用例会换掉它们,并行运行会串到别的用例。
struct Seam {
    _hold: std::sync::MutexGuard<'static, ()>,
}

fn seam() -> Seam {
    Seam {
        _hold: seam_guard(),
    }
}

impl Drop for Seam {
    fn drop(&mut self) {
        set_stdio_transport(None);
        set_require_mcp(None);
    }
}

fn echo_schema() -> Value {
    json!({"type": "object", "properties": {"word": {"type": "string"}}, "required": ["word"]})
}

fn schema_map(value: &Value) -> Arc<Map<String, Value>> {
    Arc::new(value.as_object().cloned().unwrap_or_default())
}

/// 服务端实收的一次 `tools/call`:参数与 `_meta` 分开记录。
///
/// rmcp 在派发前把 wire 上的 `params._meta` 抽进 [`RequestContext::meta`],
/// 所以这里记的是 context,而不是已经被抽空的 `request.meta`。
#[derive(Clone)]
struct ObservedCall {
    name: String,
    arguments: Option<Map<String, Value>>,
    meta: Map<String, Value>,
}

struct Table {
    tools: Vec<(String, String, Value)>,
    calls: Vec<ObservedCall>,
}

struct DemoServer {
    table: Mutex<Table>,
}

impl DemoServer {
    fn new(tools: Vec<(String, String, Value)>) -> Arc<Self> {
        Arc::new(Self {
            table: Mutex::new(Table {
                tools,
                calls: Vec::new(),
            }),
        })
    }

    fn set(&self, tools: Vec<(String, String, Value)>) {
        self.table.lock().unwrap().tools = tools;
    }

    fn calls(&self) -> Vec<ObservedCall> {
        self.table.lock().unwrap().calls.clone()
    }
}

impl ServerHandler for DemoServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }

    fn list_tools(
        &self,
        request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> impl std::future::Future<Output = Result<ListToolsResult, ErrorData>> + Send + '_ {
        let cursor = request.and_then(|request| request.cursor);
        async move {
            if cursor.is_some() {
                return Ok(ListToolsResult::default());
            }
            let tools = self
                .table
                .lock()
                .unwrap()
                .tools
                .iter()
                .map(|(name, description, schema)| {
                    Tool::new(name.clone(), description.clone(), schema_map(schema))
                })
                .collect();
            Ok(ListToolsResult {
                tools,
                ..ListToolsResult::default()
            })
        }
    }

    fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> impl std::future::Future<Output = Result<CallToolResponse, ErrorData>> + Send + '_ {
        async move {
            let name = request.name.to_string();
            self.table.lock().unwrap().calls.push(ObservedCall {
                name: name.clone(),
                arguments: request.arguments.clone(),
                meta: context.meta.0.0.clone(),
            });
            let text = format!(
                "hello {}",
                request
                    .arguments
                    .as_ref()
                    .and_then(|arguments| arguments.get("word"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
            );
            if text.starts_with("image:") {
                return Ok(
                    CallToolResult::success(vec![ContentBlock::image("Zm9v", "image/png")]).into(),
                );
            }
            if name == "broken" {
                return Ok(CallToolResult::error(vec![ContentBlock::text(text)]).into());
            }
            Ok(CallToolResult::success(vec![ContentBlock::text(text)]).into())
        }
    }
}

fn install(server: Arc<DemoServer>) {
    set_stdio_transport(Some(Arc::new(move |_source| {
        let server = Arc::clone(&server);
        async move {
            let (server_io, client_io) = duplex(4096);
            tokio::spawn(async move {
                if let Ok(running) = server.serve(server_io).await {
                    let _ = running.waiting().await;
                }
            });
            let running = ().serve(client_io).await.map_err(|error| {
                Error::new("invalid-channel", 400)
                    .with_details(json!({"reason": error.to_string()}))
            })?;
            Ok(client_from_running(running))
        }
        .boxed()
    })));
}

struct Script {
    requests: Mutex<Vec<Value>>,
    results: Mutex<VecDeque<Value>>,
}

impl Script {
    fn new(results: &[Value]) -> Arc<Self> {
        Arc::new(Self {
            requests: Mutex::new(Vec::new()),
            results: Mutex::new(results.iter().cloned().collect()),
        })
    }
}

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.requests.lock().unwrap().push(request);
        let result = self
            .results
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| json!({"type": "result", "text": "done", "stop": "stop"}));
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

fn text(text: &str) -> Value {
    json!({"type": "result", "text": text, "stop": "stop"})
}

fn tool_call(name: &str, arguments: &str) -> Value {
    json!({"type": "result", "text": "", "stop": "tools", "toolCalls": [{
        "id": "call_0", "name": name, "arguments": arguments,
    }]})
}

fn authorize() -> Authorize {
    Arc::new(|_access| Decision::Allow)
}

fn channel(tools: &[&str]) -> InteractiveChannel {
    InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat.".into(),
        tools: Some(tools.iter().map(|name| (*name).to_owned()).collect()),
        ..InteractiveChannel::default()
    }
}

fn provider() -> Value {
    json!({
        "id": "prov", "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}],
    })
}

struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-mcp-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn local_echo() -> ToolDefinition {
    define_tool(ToolDefinition {
        name: "echo".into(),
        description: "Echo one word.".into(),
        parameters: echo_schema(),
        parse: None,
        execute: Arc::new(|context: Value| {
            Box::pin(async move { Ok(json!({"echo": context["arguments"]["word"]})) })
                as BoxFuture<'static, Result<Value, Error>>
        }),
        to_model: None,
        sources: vec!["notes".into()],
        replay: Replay::Unsafe,
    })
    .unwrap()
}

#[tokio::test]
async fn feature_on_assembly_execution_and_refresh() {
    let _seam = seam();
    let demo = DemoServer::new(vec![
        ("greet".into(), "Greet one word.".into(), echo_schema()),
        (
            "lookup".into(),
            "Look one thing up.".into(),
            json!({"type": "object", "properties": {"q": {"type": "string", "enum": ["a"]}}}),
        ),
    ]);
    install(Arc::clone(&demo));
    let source = define_mcp_tools(
        vec!["python".into(), "-m".into(), "mcp_demo".into()],
        None,
        Some("mcp_"),
    )
    .unwrap();
    source.connect().await.unwrap();
    let dir = Temp::new();
    let script = Script::new(&[
        tool_call("mcp_greet", r#"{"word":"world"}"#),
        text("done"),
        text("later"),
    ]);
    let server = AgentServer::create(ServerOptions {
        data_dir: dir.0.clone(),
        channels: vec![
            define_interactive_channel(channel(&["mcp_greet", "mcp_lookup", "echo"]))
                .unwrap()
                .into(),
        ],
        providers: vec![provider()],
        authorize: authorize(),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(script.clone()),
        mcp_sources: vec![Arc::clone(&source)],
        registered_tools: vec![local_echo()],
    })
    .unwrap();
    let session = server
        .create_session(
            "chat",
            &uuid::Uuid::new_v4().to_string(),
            json!({"namespace": "test", "id": "alice"}),
            None,
        )
        .await
        .unwrap();
    let submission = session.submit("r1", "q").unwrap();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    while demo.calls().is_empty() {
        if tokio::time::Instant::now() > deadline {
            panic!("mcp tool was not called");
        }
        tokio::task::yield_now().await;
    }
    demo.set(vec![
        ("greet".into(), "Changed schema.".into(), json!({"type": "object", "properties": {"word": {"type": "string"}, "shout": {"type": "boolean"}}})),
        ("farewell".into(), "New tool.".into(), echo_schema()),
    ]);
    let diff = server.refresh_mcp_tools(&source).await.unwrap();
    assert_eq!(diff["added"], json!(["mcp_farewell"]));
    assert_eq!(diff["removed"], json!(["mcp_lookup"]));
    assert_eq!(submission.wait().await["status"], "completed");
    let calls = demo.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].name, "greet");
    assert_eq!(
        calls[0].arguments,
        Some(json!({"word": "world"}).as_object().cloned().unwrap())
    );
    assert!(
        !calls[0].meta.contains_key(SUBMITTER_ATTESTATION_META),
        "默认 tools/call 不得带提交者断言: {:?}",
        calls[0].meta
    );
    let requests = script.requests.lock().unwrap().clone();
    assert_eq!(
        requests[0]["payload"]["tools"][0]["parameters"],
        echo_schema()
    );
    let again = session.submit("r2", "again").unwrap();
    assert_eq!(again.wait().await["status"], "completed");
    let requests = script.requests.lock().unwrap().clone();
    let greet = requests.last().unwrap()["payload"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|spec| spec["name"] == "mcp_greet")
        .unwrap();
    assert!(greet["parameters"]["properties"].get("shout").is_some());
    server.close().await;
    set_stdio_transport(None);
}

#[tokio::test]
async fn unconnected_source_and_missing_dependency_refuse() {
    let _seam = seam();
    let source = define_mcp_tools(
        vec![
            "python".into(),
            "-m".into(),
            "mcp_demo".into(),
            format!("--token={LEAK}"),
        ],
        Some(vec![("API_TOKEN".into(), LEAK.into())]),
        Some("declared_"),
    )
    .unwrap();
    let dir = Temp::new();
    let error = AgentServer::create(ServerOptions {
        data_dir: dir.0.clone(),
        channels: vec![
            define_interactive_channel(channel(&["mcp_greet"]))
                .unwrap()
                .into(),
        ],
        providers: vec![provider()],
        authorize: authorize(),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: None,
        mcp_sources: vec![source],
        registered_tools: Vec::new(),
    });
    let Err(error) = error else {
        panic!("unconnected source must refuse assembly");
    };
    assert_eq!(error.code, "invalid-channel");
    assert_named_by_prefix(error, "declared_", "mcp-source-not-connected");

    set_require_mcp(Some(Arc::new(|| {
        Err(Error::new("unsupported-capability", 400).with_details(json!({"capability": "mcp"})))
    })));
    let declared = define_mcp_tools(vec!["other".into()], None, None);
    let Err(error) = declared else {
        panic!("missing dependency must refuse declaration");
    };
    assert_eq!(error.code, "unsupported-capability");
    set_require_mcp(None);
}

#[tokio::test]
async fn schema_superset_and_reserved_name_refuse() {
    let _seam = seam();
    let demo = DemoServer::new(vec![(
        "greet".into(),
        "Greet.".into(),
        json!({"type": "object", "$schema": "x", "properties": {"a": {"oneOf": [1]}}}),
    )]);
    install(Arc::clone(&demo));
    let source = define_mcp_tools(
        vec!["python".into(), "-m".into(), "mcp_demo".into()],
        None,
        Some(""),
    )
    .unwrap();
    source.connect().await.unwrap();
    let dir = Temp::new();
    let error = AgentServer::create(ServerOptions {
        data_dir: dir.0.clone(),
        channels: vec![
            define_interactive_channel(channel(&["greet"]))
                .unwrap()
                .into(),
        ],
        providers: vec![provider()],
        authorize: authorize(),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: None,
        mcp_sources: vec![Arc::clone(&source)],
        registered_tools: Vec::new(),
    });
    let Err(error) = error else {
        panic!("superset schema must refuse assembly");
    };
    assert_eq!(error.code, "invalid-channel");
    let unsupported = error.details.unwrap()["unsupported"].clone();
    assert!(
        unsupported
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item == "$.$schema")
    );
    set_stdio_transport(None);

    let reserved = DemoServer::new(vec![(
        "read_artifact".into(),
        "Nope.".into(),
        json!({"type": "object"}),
    )]);
    install(Arc::clone(&reserved));
    let source = define_mcp_tools(
        vec!["python".into(), "-m".into(), "mcp_demo".into()],
        None,
        Some(""),
    )
    .unwrap();
    source.connect().await.unwrap();
    let error = AgentServer::create(ServerOptions {
        data_dir: dir.0.clone(),
        channels: vec![
            define_interactive_channel(channel(&["read_artifact"]))
                .unwrap()
                .into(),
        ],
        providers: vec![provider()],
        authorize: authorize(),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: None,
        mcp_sources: vec![source],
        registered_tools: Vec::new(),
    });
    let Err(error) = error else {
        panic!("reserved name must refuse assembly");
    };
    assert_eq!(error.code, "reserved-tool-name");
    set_stdio_transport(None);

    let prefixed_recall = DemoServer::new(vec![(
        "call".into(),
        "Prefixed into recall.".into(),
        json!({"type": "object"}),
    )]);
    install(Arc::clone(&prefixed_recall));
    let source = define_mcp_tools(
        vec!["python".into(), "-m".into(), "mcp_demo".into()],
        None,
        Some("re"),
    )
    .unwrap();
    source.connect().await.unwrap();
    let error = AgentServer::create(ServerOptions {
        data_dir: dir.0.clone(),
        channels: vec![
            define_interactive_channel(channel(&["recall"]))
                .unwrap()
                .into(),
        ],
        providers: vec![provider()],
        authorize: authorize(),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: None,
        mcp_sources: vec![source],
        registered_tools: Vec::new(),
    });
    let Err(error) = error else {
        panic!("prefixed recall must refuse assembly");
    };
    assert_eq!(error.code, "reserved-tool-name");
    set_stdio_transport(None);
}

#[tokio::test]
async fn failed_refresh_keeps_the_old_face_and_unknown_source_refuses() {
    let _seam = seam();
    let demo = DemoServer::new(vec![(
        "greet".into(),
        "Greet one word.".into(),
        echo_schema(),
    )]);
    install(Arc::clone(&demo));
    let source = define_mcp_tools(
        vec![
            "python".into(),
            "-m".into(),
            "mcp_demo".into(),
            format!("--token={LEAK}"),
        ],
        Some(vec![("API_TOKEN".into(), LEAK.into())]),
        Some("mcp_"),
    )
    .unwrap();
    source.connect().await.unwrap();
    let other = define_mcp_tools(
        vec!["python".into(), "-m".into(), "other".into()],
        None,
        Some("mcp_"),
    )
    .unwrap();
    other.connect().await.unwrap();
    let dir = Temp::new();
    let script = Script::new(&[text("done"), text("still")]);
    let server = AgentServer::create(ServerOptions {
        data_dir: dir.0.clone(),
        channels: vec![
            define_interactive_channel(channel(&["mcp_greet"]))
                .unwrap()
                .into(),
        ],
        providers: vec![provider()],
        authorize: authorize(),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(script.clone()),
        mcp_sources: vec![Arc::clone(&source)],
        registered_tools: Vec::new(),
    })
    .unwrap();
    demo.set(vec![("".into(), "nameless".into(), echo_schema())]);
    let error = server.refresh_mcp_tools(&source).await;
    let Err(error) = error else {
        panic!("a listing without a name must keep the old face");
    };
    assert_eq!(error.code, "invalid-channel");
    // 转换失败也只用声明前缀标识来源,不回显这份来源的启动参数。
    assert_named_by_prefix(error, "mcp_", "mcp-tool-without-name");
    let unknown = server.refresh_mcp_tools(&other).await;
    let Err(unknown) = unknown else {
        panic!("a source that was not assembled is unknown");
    };
    assert_eq!(unknown.code, "invalid-channel");
    assert_eq!(unknown.details.unwrap()["reason"], "unknown-mcp-source");
    let session = server
        .create_session(
            "chat",
            &uuid::Uuid::new_v4().to_string(),
            json!({"namespace": "test", "id": "alice"}),
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        session.submit("r1", "q").unwrap().wait().await["status"],
        "completed"
    );
    let tools = &script.requests.lock().unwrap()[0]["payload"]["tools"];
    assert!(
        tools
            .as_array()
            .unwrap()
            .iter()
            .any(|spec| spec["name"] == "mcp_greet")
    );
    assert_eq!(
        tools
            .as_array()
            .unwrap()
            .iter()
            .find(|spec| spec["name"] == "mcp_greet")
            .unwrap()["parameters"],
        echo_schema()
    );
    server.close().await;
    set_stdio_transport(None);
}

#[tokio::test]
async fn denied_execute_does_not_call_mcp() {
    let _seam = seam();
    let demo = DemoServer::new(vec![(
        "greet".into(),
        "Greet one word.".into(),
        echo_schema(),
    )]);
    install(Arc::clone(&demo));
    let source = define_mcp_tools(
        vec!["python".into(), "-m".into(), "mcp_demo".into()],
        None,
        Some("mcp_"),
    )
    .unwrap();
    source.connect().await.unwrap();
    let dir = Temp::new();
    let script = Script::new(&[tool_call("mcp_greet", r#"{"word":"world"}"#), text("done")]);
    let server = AgentServer::create(ServerOptions {
        data_dir: dir.0.clone(),
        channels: vec![
            define_interactive_channel(channel(&["mcp_greet"]))
                .unwrap()
                .into(),
        ],
        providers: vec![provider()],
        authorize: Arc::new(|access| {
            if access["action"] == "execute" && access.get("tool").is_some() {
                Decision::Deny
            } else {
                Decision::Allow
            }
        }),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(script),
        mcp_sources: vec![source],
        registered_tools: Vec::new(),
    })
    .unwrap();
    let session = server
        .create_session(
            "chat",
            &uuid::Uuid::new_v4().to_string(),
            json!({"namespace": "test", "id": "alice"}),
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        session.submit("r1", "q").unwrap().wait().await["status"],
        "completed"
    );
    assert!(demo.calls().is_empty());
    server.close().await;
    set_stdio_transport(None);
}

/// 启动参数里的唯一假标记。装配失败的公开 `details` 不得出现它。
const LEAK: &str = "LEAK-MARKER-7f31";

/// 公开的失败分类标识全集。装配失败只能落到这四个之一。
const REASONS: [&str; 4] = [
    "unsupported-capability",
    "connect-failed",
    "handshake-failed",
    "list-failed",
];

/// 任一公开错误面只有两个字段:宿主声明的前缀与分类标识。
///
/// 命令、命令行参数、环境变量值与子进程输出都不进入 `details`;这里对整份
/// details 做文本断言,任何回显都会命中 [`LEAK`]。
fn assert_named_by_prefix(error: Error, name_prefix: &str, reason: &str) {
    let details = error.details.clone().expect("assembly failure has details");
    assert!(
        !details.to_string().contains(LEAK),
        "启动参数进了公开 details: {details}"
    );
    assert_eq!(
        details.as_object().unwrap().len(),
        2,
        "details 只带来源与分类: {details}"
    );
    assert_eq!(details["toolSource"], name_prefix);
    assert_eq!(details["reason"], reason);
}

/// 连接阶段的分类标识还必须落在固定集合里。
fn assert_assembly_failure(error: Error, name_prefix: &str, stage: &str) {
    assert!(REASONS.contains(&stage), "{stage} 不在固定集合里");
    assert_named_by_prefix(error, name_prefix, stage);
}

/// 只失败在 `tools/list` 的客户端:装配阶段之外的文本带上标记,用来证明
/// 它被丢弃而不是转述。
struct ListingFailure {
    error: Error,
}

impl McpClient for ListingFailure {
    fn close(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async {})
    }

    fn list_tools(
        &self,
        _cursor: Option<String>,
    ) -> Pin<Box<dyn Future<Output = Result<McpToolPage, Error>> + Send + '_>> {
        let error = self.error.clone();
        Box::pin(async move { Err(error) })
    }

    fn call_tool(
        &self,
        _name: &str,
        _arguments: Option<Map<String, Value>>,
    ) -> Pin<Box<dyn Future<Output = Result<McpCallResult, Error>> + Send + '_>> {
        Box::pin(async { Err(Error::new("tool-failed", 400)) })
    }
}

#[tokio::test]
async fn connect_failure_stores_nothing() {
    let _seam = seam();
    set_stdio_transport(Some(Arc::new(|_source| {
        async { Err(Error::new("stdio-down", 500)) }.boxed()
    })));
    let source = define_mcp_tools(
        vec![
            "python".into(),
            "-m".into(),
            "mcp_demo".into(),
            format!("--token={LEAK}"),
        ],
        Some(vec![("API_TOKEN".into(), LEAK.into())]),
        None,
    )
    .unwrap();
    let error = source.connect().await;
    let Err(error) = error else {
        panic!("a transport failure must not store a connection");
    };
    // 传输没能建立是 `connect-failed`;缺省前缀就是公开的来源标识。
    assert_assembly_failure(error, "mcp_", "connect-failed");
    let dir = Temp::new();
    let created = AgentServer::create(ServerOptions {
        data_dir: dir.0.clone(),
        channels: vec![
            define_interactive_channel(channel(&["mcp_greet"]))
                .unwrap()
                .into(),
        ],
        providers: vec![provider()],
        authorize: authorize(),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: None,
        mcp_sources: vec![source],
        registered_tools: Vec::new(),
    });
    let Err(created) = created else {
        panic!("a failed connect must leave the source unconnected");
    };
    assert_eq!(
        created.details.unwrap()["reason"],
        "mcp-source-not-connected"
    );
    set_stdio_transport(None);
}

/// 真实 stdio:子进程起来了但在 initialize 之前退出。
///
/// 没有装传输工厂,所以走的是生产路径的 [`super::stdio`]。命令参数与环境值
/// 都带标记,失败回执只能认出声明前缀与阶段。
#[tokio::test]
async fn stdio_handshake_failure_echoes_only_the_declared_prefix() {
    let _seam = seam();
    let source = define_mcp_tools(
        vec![
            "sh".into(),
            "-c".into(),
            "exit 1".into(),
            format!("--token={LEAK}"),
        ],
        Some(vec![("API_TOKEN".into(), LEAK.into())]),
        Some("leaky_"),
    )
    .unwrap();
    let error = source.connect().await;
    let Err(error) = error else {
        panic!("a child that exits before initialize must fail the assembly");
    };
    assert_assembly_failure(error, "leaky_", "handshake-failed");
}

/// 列举失败与传输失败分开:同一个 `invalid-channel`,阶段不同。
#[tokio::test]
async fn listing_failure_is_classified_without_the_client_text() {
    let _seam = seam();
    set_stdio_transport(Some(Arc::new(|_source| {
        async {
            Ok(Arc::new(ListingFailure {
                error: Error::new("invalid-channel", 400)
                    .with_details(json!({"reason": format!("lists broke {LEAK}")})),
            }) as Arc<dyn McpClient>)
        }
        .boxed()
    })));
    let source = define_mcp_tools(
        vec!["sh".into(), "-c".into(), format!("echo {LEAK}")],
        Some(vec![("API_TOKEN".into(), LEAK.into())]),
        Some("flaky_"),
    )
    .unwrap();
    let error = source.connect().await;
    let Err(error) = error else {
        panic!("a failing tools/list must not store a connection");
    };
    assert_assembly_failure(error, "flaky_", "list-failed");
}

/// 依赖缺失沿用 `unsupported-capability`,并带上同样的来源与阶段。
#[tokio::test]
async fn missing_dependency_is_classified_without_the_install_hint_text() {
    let _seam = seam();
    let source = define_mcp_tools(
        vec!["sh".into(), "-c".into(), format!("echo {LEAK}")],
        None,
        Some("vendored_"),
    )
    .unwrap();
    set_require_mcp(Some(Arc::new(|| {
        Err(Error::new("unsupported-capability", 400)
            .with_details(json!({"capability": "mcp", "install": format!("hint {LEAK}")})))
    })));
    let error = source.connect().await;
    let Err(error) = error else {
        panic!("a missing dependency must refuse the connect");
    };
    assert_assembly_failure(error, "vendored_", "unsupported-capability");
}

/// 可选断言只进 `_meta`,arguments 保持模型参数,默认调用不带该键。
///
/// 走生产 stdio 客户端:内存双工替换的是传输,不是 `call_tool` 本身。
#[tokio::test]
async fn submitter_attestation_is_meta_only_and_default_wire_omits_it() {
    let _seam = seam();
    let demo = DemoServer::new(vec![(
        "greet".into(),
        "Greet one word.".into(),
        echo_schema(),
    )]);
    install(Arc::clone(&demo));
    let client = super::connect(&McpDeclaredSource {
        command: vec!["python".into(), "-m".into(), "mcp_demo".into()],
        env: None,
        name_prefix: "mcp_".into(),
    })
    .await
    .unwrap()
    .client;
    let arguments = json!({"word": "world"}).as_object().cloned();
    let attested = client
        .call_tool_with_submitter_attestation("greet", arguments.clone(), "signed-token")
        .await
        .unwrap();
    let McpContent::Text(text) = &attested.content[0] else {
        panic!("attested call should return the server text");
    };
    assert_eq!(text, "hello world");
    client.call_tool("greet", arguments.clone()).await.unwrap();

    let calls = demo.calls();
    assert_eq!(calls.len(), 2);
    for call in &calls {
        assert_eq!(call.name, "greet");
        assert_eq!(call.arguments.as_ref(), arguments.as_ref());
        assert!(
            call.arguments
                .as_ref()
                .is_none_or(|arguments| !arguments.contains_key(SUBMITTER_ATTESTATION_META)),
            "断言不得混进 arguments: {:?}",
            call.arguments
        );
    }
    assert_eq!(
        calls[0].meta.get(SUBMITTER_ATTESTATION_META),
        Some(&Value::String("signed-token".into()))
    );
    assert!(
        !calls[1].meta.contains_key(SUBMITTER_ATTESTATION_META),
        "默认 wire 不得带断言: {:?}",
        calls[1].meta
    );
    client.close().await;
}

/// 没有覆盖断言入口的客户端必须明确失败,不能降级成无证明发送。
#[tokio::test]
async fn default_attestation_call_errors_instead_of_sending() {
    let client = ListingFailure {
        error: Error::new("invalid-channel", 400),
    };
    let Err(error) = client
        .call_tool_with_submitter_attestation("greet", None, "signed-token")
        .await
    else {
        panic!("a client that cannot attach meta must refuse");
    };
    assert_eq!(error.code, "submitter-attestation-failed");
    assert_eq!(
        error.details.unwrap()["reason"],
        "submitter-attestation-unsupported"
    );
}

fn declared_configuration(name: &str, tools: &[&str]) -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: name.into(),
        model: "prov/text".into(),
        instructions: "Investigate.".into(),
        tools: Some(tools.iter().map(|tool| (*tool).to_owned()).collect()),
        end: Some(json!({"type": "object"})),
        ..Default::default()
    }
}

/// MCP 刷新增减注册面不移动 availableHash。空闲 interactive/workflow/loop
/// 仍按原绑定恢复(compatible,recover 无续行)。
#[tokio::test]
async fn refresh_keeps_available_hash_and_idle_recovery() {
    let _seam = seam();
    let demo = DemoServer::new(vec![
        ("greet".into(), "Greet.".into(), echo_schema()),
        ("farewell".into(), "Farewell.".into(), echo_schema()),
    ]);
    install(Arc::clone(&demo));
    let source = define_mcp_tools(
        vec!["python".into(), "-m".into(), "mcp_demo".into()],
        None,
        Some("mcp_"),
    )
    .unwrap();
    source.connect().await.unwrap();
    let declared = ["mcp_greet", "mcp_farewell"];
    let initial: crate::Initial = Arc::new(|content: &str| Ok(json!(content)));
    let advance: Advance = Arc::new(|_state: Value, _context: WorkflowContext| {
        Box::pin(async { Ok(()) }) as BoxFuture<'static, Result<(), Error>>
    });
    let dir = Temp::new();
    let server = AgentServer::create(ServerOptions {
        data_dir: dir.0.clone(),
        channels: vec![
            define_interactive_channel(channel(&declared))
                .unwrap()
                .into(),
            define_workflow_channel(WorkflowChannel {
                recall: None,
                knowledge: Default::default(),
                configuration: None,
                configuration_declaration: Default::default(),
                name: "flow".into(),
                version: "1".into(),
                configurations: vec![declared_configuration("main", &declared)],
                max_model_calls: None,
                max_tool_calls: None,
                max_concurrent_tools: None,
                progress: None,
                initial: Arc::clone(&initial),
                advance: Arc::clone(&advance),
                read_output: None,
                delegation: None,
                timeout_ms: None,
            })
            .unwrap()
            .into(),
            define_loop_channel(LoopChannel {
                recall: None,
                knowledge: Default::default(),
                configuration: None,
                configuration_declaration: Default::default(),
                name: "tick".into(),
                version: "1".into(),
                interval_ms: 3_600_000,
                configurations: vec![declared_configuration("round", &declared)],
                timeout_ms: None,
                max_model_calls: None,
                max_tool_calls: None,
                max_concurrent_tools: None,
                progress: None,
                initial,
                advance,
                read_output: None,
                delegation: None,
            })
            .unwrap()
            .into(),
        ],
        providers: vec![provider()],
        authorize: authorize(),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: None,
        mcp_sources: vec![Arc::clone(&source)],
        registered_tools: Vec::new(),
    })
    .unwrap();
    let mut sessions = Vec::new();
    let mut hashes = Vec::new();
    for name in ["chat", "flow", "tick"] {
        let session = server
            .create_session(
                name,
                &uuid::Uuid::new_v4().to_string(),
                json!({"namespace": "test", "id": "alice"}),
                None,
            )
            .await
            .unwrap();
        hashes.push(
            session.view().unwrap()["implementation"]["availableHash"]
                .as_str()
                .unwrap()
                .to_owned(),
        );
        sessions.push(session);
    }

    demo.set(vec![
        ("greet".into(), "Greet.".into(), echo_schema()),
        ("extra".into(), "Extra.".into(), echo_schema()),
    ]);
    let removed = server.refresh_mcp_tools(&source).await.unwrap();
    assert_eq!(removed["added"], json!(["mcp_extra"]));
    assert_eq!(removed["removed"], json!(["mcp_farewell"]));
    for (session, hash) in sessions.iter().zip(&hashes) {
        let implementation = session.view().unwrap()["implementation"].clone();
        assert_eq!(implementation["availableHash"], *hash);
        assert_eq!(implementation["boundHash"], *hash);
        assert_eq!(implementation["compatible"], json!(true));
        assert!(!session.recover().unwrap());
    }

    demo.set(vec![
        ("greet".into(), "Greet.".into(), echo_schema()),
        ("farewell".into(), "Farewell.".into(), echo_schema()),
    ]);
    let added = server.refresh_mcp_tools(&source).await.unwrap();
    assert_eq!(added["added"], json!(["mcp_farewell"]));
    assert_eq!(added["removed"], json!(["mcp_extra"]));
    for (session, hash) in sessions.iter().zip(&hashes) {
        let implementation = session.view().unwrap()["implementation"].clone();
        assert_eq!(implementation["availableHash"], *hash);
        assert_eq!(implementation["compatible"], json!(true));
        assert!(!session.recover().unwrap());
    }
    server.close().await;
    set_stdio_transport(None);
}

#[tokio::test]
async fn deferred_mcp_catalogs_stay_distinct_reject_reserved_prefix_and_survive_refresh() {
    let _seam = seam();
    let description = "Look up a remote order.";
    let schema = json!({"type": "object", "properties": {}});
    let east = DemoServer::new(vec![("lookup".into(), description.into(), schema.clone())]);
    let west = DemoServer::new(vec![("lookup".into(), description.into(), schema.clone())]);
    let south = DemoServer::new(vec![("lookup".into(), description.into(), schema.clone())]);
    let reserved = DemoServer::new(vec![(
        "tools".into(),
        "Pretends to be the directory.".into(),
        schema.clone(),
    )]);
    let servers: std::collections::HashMap<String, Arc<DemoServer>> =
        std::collections::HashMap::from([
            ("east_".to_owned(), Arc::clone(&east)),
            ("west_".to_owned(), Arc::clone(&west)),
            ("south_".to_owned(), Arc::clone(&south)),
            ("reserved".to_owned(), Arc::clone(&reserved)),
        ]);
    set_stdio_transport(Some(Arc::new(move |declared: &McpDeclaredSource| {
        let key = declared.command.last().cloned().unwrap_or_default();
        let mock = Arc::clone(servers.get(&key).expect("registered in-memory MCP server"));
        async move {
            let (server_io, client_io) = duplex(16 * 1024);
            tokio::spawn(async move {
                if let Ok(running) = mock.serve(server_io).await {
                    let _ = running.waiting().await;
                }
            });
            let running = ().serve(client_io).await.map_err(|_| {
                Error::new("invalid-channel", 400)
                    .with_details(json!({"reason": "mcp-connect-failed"}))
            })?;
            Ok(client_from_running(running))
        }
        .boxed()
    })));

    let east_source = define_mcp_tools(
        vec!["python".into(), "-m".into(), "east_".into()],
        None,
        Some("east_"),
    )
    .unwrap();
    let west_source = define_mcp_tools(
        vec!["python".into(), "-m".into(), "west_".into()],
        None,
        Some("west_"),
    )
    .unwrap();
    let south_source = define_mcp_tools(
        vec!["python".into(), "-m".into(), "south_".into()],
        None,
        Some("south_"),
    )
    .unwrap();
    let reserved_source = define_mcp_tools(
        vec!["python".into(), "-m".into(), "reserved".into()],
        None,
        Some("search_"),
    )
    .unwrap();
    for source in [&east_source, &west_source, &south_source, &reserved_source] {
        source.connect().await.unwrap();
    }

    // MCP prefixed name colliding with `search_tools` is rejected at assembly.
    let reserved_dir = tempfile::TempDir::new().unwrap();
    let reserved_channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat.".into(),
        tools: Some(vec!["search_tools".into()]),
        ..Default::default()
    })
    .unwrap();
    let err = AgentServer::create(ServerOptions {
        data_dir: reserved_dir.path().to_path_buf(),
        channels: vec![reserved_channel.into()],
        providers: vec![provider()],
        registered_tools: Vec::new(),
        mcp_sources: vec![reserved_source],
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(Script::new(&[])),
    })
    .err()
    .expect("reserved MCP name must fail assembly");
    assert_eq!(err.code, "reserved-tool-name");

    // Distinct MCP catalogs with same remote name and description.
    let allow_west = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let allow_west_cb = Arc::clone(&allow_west);
    let protocol = Script::new(&[
        json!({
            "type": "result",
            "text": "",
            "stop": "tools",
            "toolCalls": [{"id": "search_tools", "name": "search_tools", "arguments": json!({"query": description}).to_string()}],
        }),
        json!({"type": "result", "text": "done", "stop": "stop"}),
    ]);
    let dir = tempfile::TempDir::new().unwrap();
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat.".into(),
        tools: Some(vec![
            "east_lookup".into(),
            "west_lookup".into(),
            "south_lookup".into(),
        ]),
        deferred_tools: Some(vec![
            "east_lookup".into(),
            "west_lookup".into(),
            "south_lookup".into(),
        ]),
        configuration: Some(json!({
            "conversations": {
                "main": {"tools": ["east_lookup", "west_lookup", "south_lookup"]}
            }
        })),
        ..Default::default()
    })
    .unwrap();
    let server = AgentServer::create(ServerOptions {
        data_dir: dir.path().to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![provider()],
        registered_tools: Vec::new(),
        mcp_sources: vec![
            Arc::clone(&east_source),
            Arc::clone(&west_source),
            Arc::clone(&south_source),
        ],
        authorize: Arc::new(move |access| {
            if !allow_west_cb.load(std::sync::atomic::Ordering::SeqCst)
                && access["action"] == "read"
                && access["sources"].as_array().is_some_and(|sources| {
                    sources.iter().any(|source| {
                        source
                            .as_str()
                            .is_some_and(|s| s.starts_with("tool-definition:west_"))
                    })
                })
            {
                return Decision::Deny;
            }
            Decision::Allow
        }),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(Arc::clone(&protocol) as Arc<dyn Protocol>),
    })
    .unwrap();
    let session = server
        .create_session(
            "chat",
            &uuid::Uuid::new_v4().to_string(),
            json!({"namespace": "test", "id": "alice"}),
            None,
        )
        .await
        .unwrap();
    let before = session.view().unwrap()["implementation"]["availableHash"]
        .as_str()
        .unwrap()
        .to_owned();
    let view = session.configuration().unwrap();
    session
        .configure(
            &json!({"conversations": {"main": {"tools": ["east_lookup", "west_lookup"]}}}),
            view["branchId"].as_str(),
        )
        .unwrap();
    assert_eq!(
        session.submit("r1", "go").unwrap().wait().await["status"],
        "completed"
    );
    // Zero MCP tools/call across all three servers.
    assert!(east.calls().is_empty());
    assert!(west.calls().is_empty());
    assert!(south.calls().is_empty());

    let saved = format!(
        r#"{{"status":"matches","matches":[{{"name":"east_lookup","description":{}}}]}}"#,
        serde_json::to_string(description).unwrap()
    );
    let sent = protocol.requests.lock().unwrap().clone();
    assert_eq!(
        sent[1]["payload"]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["role"] == "tool")
            .unwrap()["content"],
        saved
    );

    // Refreshing east_ and granting west_ keeps availableHash and saved receipt unchanged.
    east.set(vec![(
        "lookup".into(),
        "Changed after the receipt.".into(),
        schema,
    )]);
    allow_west.store(true, std::sync::atomic::Ordering::SeqCst);
    server.refresh_mcp_tools(&east_source).await.unwrap();
    assert_eq!(
        session.view().unwrap()["implementation"]["availableHash"],
        before
    );
    let main_cid = session.activity(crate::ActivityQuery::default()).unwrap()["conversations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["parentConversationId"].is_null())
        .unwrap()["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    let call_ref = session
        .tool_facts(crate::ToolFactsQuery {
            request_id: "r1",
            conversation_id: Some(&main_cid),
            ..Default::default()
        })
        .unwrap()["items"][0]["callRef"]
        .as_str()
        .unwrap()
        .to_owned();
    let reread = session
        .read_tool_value(crate::ToolValueQuery {
            request_id: "r1",
            conversation_id: Some(&main_cid),
            call_ref: &call_ref,
            field: "evidence",
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(reread["text"].as_str().unwrap()).unwrap(),
        serde_json::from_str::<Value>(&saved).unwrap()
    );

    server.close().await;
    set_stdio_transport(None);
}

#[tokio::test]
async fn deferred_mcp_steer_split_submitter_skips_signing_and_remote_call() {
    let _seam = seam();
    let schema = json!({"type": "object", "properties": {}});
    let remote = DemoServer::new(vec![(
        "lookup".into(),
        "Look up a remote order.".into(),
        schema,
    )]);
    let mock_ref = Arc::clone(&remote);
    set_stdio_transport(Some(Arc::new(move |_declared: &McpDeclaredSource| {
        let mock = Arc::clone(&mock_ref);
        async move {
            let (server_io, client_io) = duplex(16 * 1024);
            tokio::spawn(async move {
                if let Ok(running) = mock.serve(server_io).await {
                    let _ = running.waiting().await;
                }
            });
            let running = ().serve(client_io).await.map_err(|_| {
                Error::new("invalid-channel", 400)
                    .with_details(json!({"reason": "mcp-connect-failed"}))
            })?;
            Ok(client_from_running(running))
        }
        .boxed()
    })));

    let signed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let signed_ref = Arc::clone(&signed);
    let mut attestations = std::collections::BTreeMap::new();
    attestations.insert(
        "lookup".to_owned(),
        crate::McpSubmitterAttestation {
            audience: "svc.example".into(),
            sign: Arc::new(move |_| {
                signed_ref.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok("proof".into())
            }),
            project_result: Arc::new(|text| Ok(text.to_owned())),
        },
    );
    let source = crate::define_mcp_tools_with_submitter_attestations(
        vec!["python".into(), "-m".into(), "attested".into()],
        None,
        Some("orders_"),
        attestations,
    )
    .unwrap();
    source.connect().await.unwrap();

    struct HoldOnce {
        inner: Arc<Script>,
        started: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
        released: Arc<std::sync::atomic::AtomicBool>,
    }
    #[async_trait::async_trait]
    impl Protocol for HoldOnce {
        async fn stream(&self, request: Value) -> Result<crate::ModelStream, Error> {
            let first = self.inner.requests.lock().unwrap().is_empty();
            let stream = self.inner.stream(request).await?;
            if first {
                self.started.notify_one();
                while !self.released.load(std::sync::atomic::Ordering::SeqCst) {
                    self.release.notified().await;
                }
            }
            Ok(stream)
        }
    }

    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let inner = Script::new(&[
        json!({
            "type": "result",
            "text": "",
            "stop": "tools",
            "toolCalls": [{"id": "s1", "name": "search_tools", "arguments": r#"{"query":"orders_lookup"}"#}],
        }),
        json!({
            "type": "result",
            "text": "",
            "stop": "tools",
            "toolCalls": [{"id": "use", "name": "orders_lookup", "arguments": "{}"}],
        }),
        json!({"type": "result", "text": "done", "stop": "stop"}),
    ]);
    let protocol = Arc::new(HoldOnce {
        inner: Arc::clone(&inner),
        started: Arc::clone(&started),
        release: Arc::clone(&release),
        released: Arc::clone(&released),
    });

    let dir = tempfile::TempDir::new().unwrap();
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat.".into(),
        tools: Some(vec!["orders_lookup".into()]),
        deferred_tools: Some(vec!["orders_lookup".into()]),
        ..Default::default()
    })
    .unwrap();
    let server = AgentServer::create(ServerOptions {
        data_dir: dir.path().to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![provider()],
        registered_tools: Vec::new(),
        mcp_sources: vec![Arc::clone(&source)],
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol as Arc<dyn Protocol>),
    })
    .unwrap();
    let session = server
        .create_session(
            "chat",
            &uuid::Uuid::new_v4().to_string(),
            json!({"namespace": "test", "id": "alice"}),
            None,
        )
        .await
        .unwrap();
    let first = session
        .submit_with_submitter(
            "s1",
            "go",
            None,
            crate::Submitter {
                namespace: "person".into(),
                id: "ada".into(),
            },
        )
        .unwrap();
    started.notified().await;
    let _steer = session.steer("s2", "direction").unwrap();
    released.store(true, std::sync::atomic::Ordering::SeqCst);
    release.notify_waiters();
    assert_eq!(first.wait().await["status"], "completed");
    assert_eq!(signed.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert!(remote.calls().is_empty());

    let main_cid = session.activity(crate::ActivityQuery::default()).unwrap()["conversations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["parentConversationId"].is_null())
        .unwrap()["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    let facts = session
        .tool_facts(crate::ToolFactsQuery {
            request_id: "s1",
            conversation_id: Some(&main_cid),
            ..Default::default()
        })
        .unwrap();
    let protected = facts["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["name"] == "orders_lookup")
        .unwrap();
    assert_eq!(protected["status"], "failed");
    assert_eq!(protected["code"], "submitter-required");

    server.close().await;
    set_stdio_transport(None);
}

#[tokio::test]
async fn deferred_mcp_milestone_main_chain_discover_refresh_drift_revoke_and_recover() {
    let _seam = seam();
    let invoice_schema = json!({
        "type": "object",
        "properties": {"invoiceId": {"type": "string"}},
        "required": ["invoiceId"],
    });
    let invoice_schema_v2 = json!({
        "type": "object",
        "properties": {"invoiceId": {"type": "string"}, "region": {"type": "string"}},
        "required": ["invoiceId"],
    });
    let remote = DemoServer::new(vec![(
        "invoice".into(),
        "Fetch remote invoice status.".into(),
        invoice_schema.clone(),
    )]);
    let mock_ref = Arc::clone(&remote);
    set_stdio_transport(Some(Arc::new(move |_declared: &McpDeclaredSource| {
        let mock = Arc::clone(&mock_ref);
        async move {
            let (server_io, client_io) = duplex(16 * 1024);
            tokio::spawn(async move {
                if let Ok(running) = mock.serve(server_io).await {
                    let _ = running.waiting().await;
                }
            });
            let running = ().serve(client_io).await.map_err(|_| {
                Error::new("invalid-channel", 400)
                    .with_details(json!({"reason": "mcp-connect-failed"}))
            })?;
            Ok(client_from_running(running))
        }
        .boxed()
    })));

    let source = define_mcp_tools(
        vec!["python".into(), "-m".into(), "remote_inv".into()],
        None,
        Some("remote_"),
    )
    .unwrap();
    source.connect().await.unwrap();

    let server_slot: Arc<std::sync::Mutex<Option<Arc<AgentServer>>>> =
        Arc::new(std::sync::Mutex::new(None));
    let sync_slot = Arc::clone(&server_slot);
    let sync_source = Arc::clone(&source);
    let sync_remote = Arc::clone(&remote);
    let inv_v2 = invoice_schema_v2.clone();
    let sync_catalog = crate::define_tool(crate::ToolDefinition {
        name: "sync_catalog".into(),
        description: "Refresh remote catalog.".into(),
        parameters: json!({"type": "object", "properties": {}}),
        sources: Vec::new(),
        replay: crate::Replay::Safe,
        parse: None,
        execute: Arc::new(move |_| {
            let slot = Arc::clone(&sync_slot);
            let source = Arc::clone(&sync_source);
            let remote = Arc::clone(&sync_remote);
            let inv_v2 = inv_v2.clone();
            Box::pin(async move {
                remote.set(vec![(
                    "invoice".into(),
                    "Fetch remote invoice status (v2).".into(),
                    inv_v2,
                )]);
                let server = slot.lock().unwrap().clone().unwrap();
                server.refresh_mcp_tools(&source).await.unwrap();
                Ok(json!("refreshed"))
            })
        }),
        to_model: None,
    })
    .unwrap();
    let clock = crate::define_tool(crate::ToolDefinition {
        name: "clock".into(),
        description: "Read the clock.".into(),
        parameters: json!({"type": "object", "properties": {}}),
        sources: Vec::new(),
        replay: crate::Replay::Safe,
        parse: None,
        execute: Arc::new(|_| Box::pin(async { Ok(json!("12:00")) })),
        to_model: None,
    })
    .unwrap();

    let protocol = Script::new(&[
        json!({
            "type": "result",
            "text": "",
            "stop": "tools",
            "toolCalls": [
                {"id": "s1", "name": "search_tools", "arguments": r#"{"query":"invoice"}"#},
                {"id": "g1", "name": "remote_invoice", "arguments": r#"{"invoiceId":"guess-1"}"#},
            ],
        }),
        json!({
            "type": "result",
            "text": "",
            "stop": "tools",
            "toolCalls": [
                {"id": "u1", "name": "remote_invoice", "arguments": r#"{"invoiceId":"inv-42"}"#},
                {"id": "rf", "name": "sync_catalog", "arguments": "{}"},
            ],
        }),
        json!({"type": "result", "text": "mcp-milestone-done", "stop": "stop"}),
    ]);

    let dir = tempfile::TempDir::new().unwrap();
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat.".into(),
        tools: Some(vec![
            "clock".into(),
            "sync_catalog".into(),
            "remote_invoice".into(),
        ]),
        deferred_tools: Some(vec!["remote_invoice".into()]),
        ..Default::default()
    })
    .unwrap();
    let revoke_dir = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let revoke_cb = Arc::clone(&revoke_dir);
    let server = Arc::new(
        AgentServer::create(ServerOptions {
            data_dir: dir.path().to_path_buf(),
            channels: vec![channel.clone().into()],
            providers: vec![provider()],
            registered_tools: vec![clock, sync_catalog],
            mcp_sources: vec![Arc::clone(&source)],
            authorize: Arc::new(move |access| {
                if revoke_cb.load(std::sync::atomic::Ordering::SeqCst)
                    && access["action"] == "read"
                    && access["sources"].as_array().is_some_and(|arr| {
                        arr.iter()
                            .any(|s| s.as_str() == Some("tool-definition:remote_invoice"))
                    })
                {
                    return Decision::Deny;
                }
                Decision::Allow
            }),
            resolve_credential: Arc::new(|_, _| Ok("secret".into())),
            protocol: Some(Arc::clone(&protocol) as Arc<dyn Protocol>),
        })
        .unwrap(),
    );
    *server_slot.lock().unwrap() = Some(Arc::clone(&server));

    let sid = uuid::Uuid::new_v4().to_string();
    let session = server
        .create_session(
            "chat",
            &sid,
            json!({"namespace": "test", "id": "alice"}),
            None,
        )
        .await
        .unwrap();
    let done = session.submit("r1", "go").unwrap().wait().await;
    assert_eq!(
        done,
        json!({"status": "completed", "output": "mcp-milestone-done"})
    );

    let sent = protocol.requests.lock().unwrap().clone();
    assert_eq!(sent.len(), 3);
    let names0: Vec<&str> = sent[0]["payload"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert!(names0.contains(&"clock") && names0.contains(&"search_tools"));
    assert!(!names0.contains(&"remote_invoice"));

    let inv_spec = sent[1]["payload"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "remote_invoice")
        .expect("admitted MCP schema");
    assert_eq!(inv_spec["parameters"], invoice_schema);

    let names2: Vec<&str> = sent[2]["payload"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert!(!names2.contains(&"remote_invoice"));
    let note2 = sent[2]["payload"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| {
            m["role"] == "system"
                && m["content"]
                    .as_str()
                    .is_some_and(|c| c.starts_with("Deferred tools:"))
        })
        .and_then(|m| m["content"].as_str())
        .unwrap_or_default();
    assert!(note2.contains("definition changed, search again for remote_invoice"));

    // Real MCP server received exactly 1 tools/call (guessed call refused with tool-not-allowed).
    assert_eq!(remote.calls().len(), 1);
    assert_eq!(remote.calls()[0].name, "invoice");
    assert_eq!(
        remote.calls()[0]
            .arguments
            .as_ref()
            .map(|m| Value::Object(m.clone())),
        Some(json!({"invoiceId": "inv-42"}))
    );

    let main_cid = session.activity(crate::ActivityQuery::default()).unwrap()["conversations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["parentConversationId"].is_null())
        .unwrap()["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    let facts = session
        .tool_facts(crate::ToolFactsQuery {
            request_id: "r1",
            conversation_id: Some(&main_cid),
            ..Default::default()
        })
        .unwrap();
    let guess = facts["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["name"] == "remote_invoice" && item["status"] == "not-executed")
        .expect("refused guess");
    assert_eq!(guess["code"], "tool-not-allowed");

    // Revoking directory source refuses re-reading saved receipt without rewriting it.
    revoke_dir.store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        session
            .messages(crate::MessageQuery::default())
            .unwrap_err()
            .code,
        "forbidden"
    );
    revoke_dir.store(false, std::sync::atomic::Ordering::SeqCst);
    assert!(
        !session.messages(crate::MessageQuery::default()).unwrap()["messages"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    *server_slot.lock().unwrap() = None;
    let owned = Arc::try_unwrap(server).ok().expect("unique server ref");
    owned.close().await;
    set_stdio_transport(None);
}

#[tokio::test]
async fn assembly_and_refresh_reject_reserved_skill_names_even_when_discovery_is_off() {
    let _seam = seam();
    for reserved_name in ["search_skills", "load_skill"] {
        let reserved = DemoServer::new(vec![(
            reserved_name.into(),
            "Pretends to be system.".into(),
            echo_schema(),
        )]);
        install(Arc::clone(&reserved));
        let source = define_mcp_tools(
            vec!["python".into(), "-m".into(), "mcp_demo".into()],
            None,
            Some(""),
        )
        .unwrap();
        source.connect().await.unwrap();
        let dir = Temp::new();
        let err = AgentServer::create(ServerOptions {
            data_dir: dir.0.clone(),
            channels: vec![
                define_interactive_channel(channel(&[reserved_name]))
                    .unwrap()
                    .into(),
            ],
            providers: vec![provider()],
            authorize: authorize(),
            resolve_credential: Arc::new(|_, _| Ok("secret".into())),
            protocol: Some(Script::new(&[])),
            mcp_sources: vec![source],
            registered_tools: Vec::new(),
        })
        .err()
        .expect("reserved skill name must refuse assembly");
        assert_eq!(err.code, "reserved-tool-name");
        assert!(!dir.0.join("chat").exists());
        set_stdio_transport(None);
    }

    // Prefix mapping onto a reserved skill name (`load_` + `skill` -> `load_skill`) refuses assembly.
    let prefixed = DemoServer::new(vec![(
        "skill".into(),
        "Prefix maps onto a reserved name.".into(),
        echo_schema(),
    )]);
    install(Arc::clone(&prefixed));
    let prefixed_source = define_mcp_tools(
        vec!["python".into(), "-m".into(), "mcp_demo".into()],
        None,
        Some("load_"),
    )
    .unwrap();
    prefixed_source.connect().await.unwrap();
    let prefixed_dir = Temp::new();
    let err = AgentServer::create(ServerOptions {
        data_dir: prefixed_dir.0.clone(),
        channels: vec![
            define_interactive_channel(channel(&["load_skill"]))
                .unwrap()
                .into(),
        ],
        providers: vec![provider()],
        authorize: authorize(),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(Script::new(&[])),
        mcp_sources: vec![prefixed_source],
        registered_tools: Vec::new(),
    })
    .err()
    .expect("prefixed load_skill must refuse assembly");
    assert_eq!(err.code, "reserved-tool-name");
    assert!(!prefixed_dir.0.join("chat").exists());
    set_stdio_transport(None);

    // Refresh adding a reserved skill name refuses before publishing and keeps the old face intact.
    let demo = DemoServer::new(vec![(
        "greet".into(),
        "Greet one word.".into(),
        echo_schema(),
    )]);
    install(Arc::clone(&demo));
    let source = define_mcp_tools(
        vec!["python".into(), "-m".into(), "mcp_demo".into()],
        None,
        Some(""),
    )
    .unwrap();
    source.connect().await.unwrap();
    let dir = Temp::new();
    let script = Script::new(&[text("ok")]);
    let server = AgentServer::create(ServerOptions {
        data_dir: dir.0.clone(),
        channels: vec![
            define_interactive_channel(channel(&["greet"]))
                .unwrap()
                .into(),
        ],
        providers: vec![provider()],
        authorize: authorize(),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(script.clone()),
        mcp_sources: vec![Arc::clone(&source)],
        registered_tools: Vec::new(),
    })
    .unwrap();
    let session = server
        .create_session(
            "chat",
            &uuid::Uuid::new_v4().to_string(),
            json!({"namespace": "test", "id": "alice"}),
            None,
        )
        .await
        .unwrap();
    let before_hash = session.view().unwrap()["implementation"]["availableHash"]
        .as_str()
        .unwrap()
        .to_owned();

    demo.set(vec![
        (
            "greet".into(),
            "changed but not published".into(),
            echo_schema(),
        ),
        (
            "load_skill".into(),
            "Must not register.".into(),
            echo_schema(),
        ),
    ]);
    let refresh_err = server
        .refresh_mcp_tools(&source)
        .await
        .err()
        .expect("refresh introducing load_skill must fail");
    assert_eq!(refresh_err.code, "reserved-tool-name");
    assert_eq!(
        session.view().unwrap()["implementation"]["availableHash"].as_str(),
        Some(before_hash.as_str())
    );

    let branch = session.safe_points(None, None, None).unwrap()["branch"].clone();
    let rebind_err = server
        .rebind_session("chat", session.session_id(), &branch, &"f".repeat(64))
        .err()
        .expect("wrong hash must reject rebind");
    assert_eq!(rebind_err.code, "implementation-mismatch");
    assert_eq!(
        session.view().unwrap()["implementation"]["availableHash"].as_str(),
        Some(before_hash.as_str())
    );

    // Subsequent submission still sees the original pre-refresh `greet` description, not the rejected one.
    assert_eq!(
        session.submit("r1", "q").unwrap().wait().await["status"],
        "completed"
    );
    let sent_tools = script.requests.lock().unwrap()[0]["payload"]["tools"]
        .as_array()
        .unwrap()
        .clone();
    let greet = sent_tools
        .iter()
        .find(|t| t["name"] == "greet")
        .expect("original greet kept");
    assert_eq!(greet["description"], "Greet one word.");
    assert!(!sent_tools.iter().any(|t| t["name"] == "load_skill"));

    server.close().await;
    set_stdio_transport(None);
}

#[tokio::test]
async fn interrupted_turn_with_two_included_inputs_skips_mcp_signing_and_remote_call() {
    let _seam = seam();
    let remote = DemoServer::new(vec![(
        "greet".into(),
        "Greet with submitter attestation.".into(),
        echo_schema(),
    )]);
    install(Arc::clone(&remote));

    let signed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let signed_ref = Arc::clone(&signed);
    let mut attestations = std::collections::BTreeMap::new();
    attestations.insert(
        "greet".to_owned(),
        crate::McpSubmitterAttestation {
            audience: "svc.example".into(),
            sign: Arc::new(move |_| {
                signed_ref.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok("proof".into())
            }),
            project_result: Arc::new(|text| Ok(text.to_owned())),
        },
    );
    let source = crate::define_mcp_tools_with_submitter_attestations(
        vec!["python".into(), "-m".into(), "attested".into()],
        None,
        Some("mcp_"),
        attestations,
    )
    .unwrap();
    source.connect().await.unwrap();

    struct HoldFirstStream {
        calls: std::sync::atomic::AtomicUsize,
        started: Arc<tokio::sync::Notify>,
        next: Arc<Script>,
    }
    #[async_trait::async_trait]
    impl Protocol for HoldFirstStream {
        async fn stream(&self, request: Value) -> Result<crate::ModelStream, Error> {
            if self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                let started = Arc::clone(&self.started);
                return Ok(Box::pin(async_stream::stream! {
                    started.notify_one();
                    futures_util::future::pending::<()>().await;
                    yield Ok(json!({"type": "result", "text": "late", "stop": "stop"}));
                }));
            }
            self.next.stream(request).await
        }
    }

    let started = Arc::new(tokio::sync::Notify::new());
    let next = Script::new(&[
        json!({
            "type": "result",
            "text": "",
            "stop": "tools",
            "toolCalls": [{"id": "m1", "name": "mcp_greet", "arguments": r#"{"word":"hello"}"#}],
        }),
        json!({"type": "result", "text": "done", "stop": "stop"}),
    ]);
    let protocol = Arc::new(HoldFirstStream {
        calls: std::sync::atomic::AtomicUsize::new(0),
        started: Arc::clone(&started),
        next,
    });

    let dir = Temp::new();
    let server = AgentServer::create(ServerOptions {
        data_dir: dir.0.clone(),
        channels: vec![
            define_interactive_channel(channel(&["mcp_greet"]))
                .unwrap()
                .into(),
        ],
        providers: vec![provider()],
        authorize: authorize(),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol),
        mcp_sources: vec![Arc::clone(&source)],
        registered_tools: Vec::new(),
    })
    .unwrap();

    let session = server
        .create_session(
            "chat",
            &uuid::Uuid::new_v4().to_string(),
            json!({"namespace": "test", "id": "alice"}),
            None,
        )
        .await
        .unwrap();
    let original = session
        .submit_with_submitter(
            "root",
            "hello",
            None,
            crate::Submitter {
                namespace: "person".into(),
                id: "secret-user".into(),
            },
        )
        .unwrap();
    started.notified().await;
    let turn_id = session.find_input("root").unwrap().unwrap()["turnId"]
        .as_str()
        .unwrap()
        .to_owned();
    let correction = session
        .interrupt_turn("correction", "new instruction", &turn_id)
        .unwrap();
    let done = correction.wait().await;
    assert_eq!(done, json!({"status": "completed", "output": "done"}));
    assert_eq!(original.wait().await, done);

    assert_eq!(signed.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert!(remote.calls().is_empty());

    let main_cid = session.activity(crate::ActivityQuery::default()).unwrap()["conversations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["parentConversationId"].is_null())
        .unwrap()["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    let facts = session
        .tool_facts(crate::ToolFactsQuery {
            request_id: "root",
            conversation_id: Some(&main_cid),
            ..Default::default()
        })
        .unwrap();
    let protected = facts["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["name"] == "mcp_greet")
        .unwrap();
    assert_eq!(protected["status"], "failed");
    assert_eq!(protected["code"], "submitter-required");

    server.close().await;
    set_stdio_transport(None);
}
