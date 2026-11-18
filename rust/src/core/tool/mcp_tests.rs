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
    McpCallResult, McpClient, McpToolPage, client_from_running, seam_guard, set_require_mcp,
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

struct Table {
    tools: Vec<(String, String, Value)>,
    calls: Vec<(String, Option<Map<String, Value>>)>,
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

    fn calls(&self) -> Vec<(String, Option<Map<String, Value>>)> {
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
        _context: RequestContext<RoleServer>,
    ) -> impl std::future::Future<Output = Result<CallToolResponse, ErrorData>> + Send + '_ {
        async move {
            let name = request.name.to_string();
            self.table
                .lock()
                .unwrap()
                .calls
                .push((name.clone(), request.arguments.clone()));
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
    assert_eq!(
        demo.calls(),
        vec![(
            "greet".into(),
            Some(json!({"word": "world"}).as_object().cloned().unwrap())
        )]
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
