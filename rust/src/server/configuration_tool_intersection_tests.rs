//! 公开配置面的 `tools` 选项跟随装配后的有效用户工具面。
//!
//! 逐项对齐 `python/tests/test_configuration_tool_intersection.py`:声明期只能
//! 按该 conversation 自己的声明校验——省略 `tools` 的位置继承面未知,显式名单
//! 也还没与注册面和 channel 上限求交,所以声明期不投影那里的 `tools` 选项,而
//! 不是拒绝它。装配在绑定解析后按有效面重建采纳副本的公开面:`tools` 选项只留
//! 仍在面内且宿主声明过的名字,宿主默认就是该面;PUT 面外名字仍是
//! `invalid-configuration`。`refresh_mcp_tools` 提交注册面时按刷新后的面再重建
//! 一次,只影响其后新建的 session;失败保持已提交的面。重建只改采纳副本:原
//! channel 声明、其声明期默认值与只取声明名的 availableHash 都不动。
//!
//! 语言差异:①Rust 的 channel 按所有权移交给装配,没有"宿主随后改原声明"的
//! 路径,这里只验证声明期快照与装配后视图各是各的;②工作流 session 的 `configure`
//! 需要显式 `branchId`,与 interactive 同形;③MCP 刷新的用例只在
//! `--features mcp` 下编译运行(进程级传输槽,同一把串行锁)。
//!
//! 本模块在 crate 内运行:MCP 刷新要替换 stdio 传输,而传输槽是 crate 私有缝
//! (`pub(crate)`),外部集成测试看不见它。槽的串行由 [`crate::core::tool::mcp::seam_guard`]
//! 提供,同一测试二进制里的其它模块也抢同一把锁。

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{
    AgentServer, Authorize, Decision, Delegation, Error, Initial, InteractiveChannel, ModelStream,
    Protocol, Replay, ServerOptions, Session, ToolDefinition, WorkflowChannel,
    WorkflowConfiguration, WorkflowContext, define_interactive_channel, define_tool,
    define_workflow_channel,
};

const CHAT: &str = "Chat briefly.";
const INVESTIGATE: &str = "Investigate.";
const CHILD: &str = "Help the child.";

fn end_schema() -> Value {
    json!({"type": "object", "properties": {"answer": {"type": "string"}},
           "required": ["answer"]})
}

fn provider() -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [
            {"id": "text", "contextTokens": 8192, "maxOutputTokens": 512},
        ],
    })
}

fn principal() -> Value {
    json!({"namespace": "test", "id": "alice"})
}

fn allow_all() -> Authorize {
    Arc::new(|_access| Decision::Allow)
}

fn tool(name: &str) -> ToolDefinition {
    define_tool(ToolDefinition {
        name: name.into(),
        description: name.into(),
        parameters: json!({"type": "object", "properties": {}}),
        parse: None,
        execute: Arc::new(|_context: Value| {
            Box::pin(async { Ok(json!({})) }) as BoxFuture<'static, Result<Value, crate::Error>>
        }),
        to_model: None,
        sources: vec!["probe".into()],
        replay: Replay::Unsafe,
    })
    .unwrap()
}

/// 立即完成的协议替身:记下每次请求,回复同一段正文。
struct Script {
    requests: Mutex<Vec<Value>>,
}

impl Script {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            requests: Mutex::new(Vec::new()),
        })
    }
}

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.requests.lock().unwrap().push(request);
        let result = json!({"type": "result", "text": "done", "stop": "stop"});
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

/// 一个 interactive channel:主 conversation 的工具上限,可选委派目标。
fn chat(
    tools: &[&str],
    target: Option<WorkflowConfiguration>,
    configuration: Option<Value>,
) -> InteractiveChannel {
    InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: CHAT.into(),
        tools: Some(tools.iter().map(|name| (*name).to_owned()).collect()),
        delegation: target.map(|target| Delegation {
            max_generation: 2,
            max_children: 2,
            targets: vec![target],
        }),
        configuration,
        ..Default::default()
    }
}

/// 一个委派目标配置;`tools` 保持三态。
fn child(tools: Option<Vec<String>>) -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: "helper".into(),
        model: "prov/text".into(),
        instructions: CHILD.into(),
        tools,
        end: Some(end_schema()),
        ..Default::default()
    }
}

/// 一个单命名配置的 workflow channel:`main` 的工具声明同样保持三态。
fn flow(configuration: Option<Value>, tools: Option<Vec<String>>) -> WorkflowChannel {
    let initial: Initial = Arc::new(|content: &str| Ok(json!({"content": content})));
    WorkflowChannel {
        recall: None,
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![WorkflowConfiguration {
            name: "main".into(),
            model: "prov/text".into(),
            instructions: INVESTIGATE.into(),
            tools,
            end: Some(end_schema()),
            ..Default::default()
        }],
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        initial,
        progress: None,
        advance: Arc::new(|_state: Value, context: WorkflowContext| {
            Box::pin(async move { context.finish(json!({"done": true})) })
        }),
        read_output: None,
        delegation: None,
        configuration,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        timeout_ms: None,
    }
}

fn server(
    data_dir: &Path,
    channels: Vec<crate::Channel>,
    registered: Vec<ToolDefinition>,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels,
        providers: vec![provider()],
        authorize: allow_all(),
        resolve_credential: Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into())),
        protocol: Some(Script::new()),
        mcp_sources: Vec::new(),
        registered_tools: registered,
    })
    .unwrap()
}

async fn create(server: &AgentServer, channel: &str) -> Arc<Session> {
    server
        .create_session(channel, &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap()
}

fn branch_of(view: &Value) -> String {
    view["branchId"]
        .as_str()
        .expect("branched session")
        .to_owned()
}

fn names(value: &Value) -> Vec<String> {
    value
        .as_array()
        .into_iter()
        .flatten()
        .map(|name| name.as_str().expect("tool name").to_owned())
        .collect()
}

fn option_tools(view: &Value, selector: &str) -> Vec<String> {
    names(&view["options"]["conversations"][selector]["tools"])
}

fn value_tools(view: &Value, selector: &str) -> Vec<String> {
    names(&view["values"]["conversations"][selector]["tools"])
}

fn journal_lines(data_dir: &Path, session_id: &str, channel: &str) -> Vec<Value> {
    let path = data_dir.join(channel).join(format!("{session_id}.jsonl"));
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// 从日志重建当前记录集(后者覆盖前者)。
fn stored_records(data_dir: &Path, session_id: &str, channel: &str) -> BTreeMap<String, Value> {
    let mut records = BTreeMap::new();
    for line in journal_lines(data_dir, session_id, channel) {
        for change in line["changes"].as_array().cloned().unwrap_or_default() {
            if let Some(id) = change["id"].as_str() {
                records.insert(id.to_owned(), change["value"].clone());
            }
        }
    }
    records
}

/// ① 省略 `tools` 的委派目标:声明期不投影,装配后选项与默认都是继承面。
#[tokio::test]
async fn an_omitted_target_tools_opens_the_inherited_face() {
    let data_dir = tempfile::tempdir().unwrap();
    let declared = define_interactive_channel(chat(
        &["alpha", "beta"],
        Some(child(None)),
        Some(json!({"conversations": {
            "delegate:helper": {"tools": ["alpha", "beta"]},
        }})),
    ))
    .unwrap();
    // 声明期看不到继承面:该选择器此时只有空投影,不是 `invalid-configuration`。
    assert_eq!(
        declared.configuration.as_ref().unwrap()["options"],
        json!({})
    );
    assert_eq!(
        declared.configuration.as_ref().unwrap()["values"],
        json!({})
    );

    let server = server(
        data_dir.path(),
        vec![declared.into()],
        vec![tool("alpha"), tool("beta")],
    );
    let session = create(&server, "chat").await;
    let view = session.configuration().unwrap();
    assert_eq!(option_tools(&view, "delegate:helper"), ["alpha", "beta"]);
    assert_eq!(value_tools(&view, "delegate:helper"), ["alpha", "beta"]);

    let chosen = session
        .configure(
            &json!({"conversations": {"delegate:helper": {"tools": ["beta"]}}}),
            Some(&branch_of(&view)),
        )
        .unwrap();
    assert_eq!(value_tools(&chosen, "delegate:helper"), ["beta"]);

    let submission = session.submit("r1", "go").unwrap();
    assert_eq!(submission.wait().await["status"], "completed");
    let records = stored_records(data_dir.path(), session.session_id(), "chat");
    assert_eq!(
        records["input:r1"]["selection"]["conversations"]["delegate:helper"]["tools"],
        json!(["beta"]),
        "接纳时固定的是显式层,与视图同形"
    );
}

/// ② 目标声明 beta/gamma、channel 上限 alpha/beta:选项与默认都只到有效面。
#[tokio::test]
async fn a_target_declaration_is_narrowed_to_the_channel_ceiling() {
    let data_dir = tempfile::tempdir().unwrap();
    let declared = define_interactive_channel(chat(
        &["alpha", "beta"],
        Some(child(Some(vec!["beta".into(), "gamma".into()]))),
        Some(json!({"conversations": {
            "delegate:helper": {"tools": ["beta", "gamma"]},
        }})),
    ))
    .unwrap();
    let server = server(
        data_dir.path(),
        vec![declared.into()],
        vec![tool("alpha"), tool("beta"), tool("gamma")],
    );
    let session = create(&server, "chat").await;
    let view = session.configuration().unwrap();
    assert_eq!(option_tools(&view, "delegate:helper"), ["beta"]);
    assert_eq!(value_tools(&view, "delegate:helper"), ["beta"]);

    let branch = branch_of(&view);
    let accepted = session
        .configure(
            &json!({"conversations": {"delegate:helper": {"tools": ["beta"]}}}),
            Some(&branch),
        )
        .unwrap();
    assert_eq!(value_tools(&accepted, "delegate:helper"), ["beta"]);
    // gamma 只在自己的声明里、alpha 只在 channel 上限里:都不在有效面内。
    for rejected in [["gamma"], ["alpha"]] {
        let error = session
            .configure(
                &json!({"conversations": {"delegate:helper": {"tools": rejected}}}),
                Some(&branch),
            )
            .unwrap_err();
        assert_eq!(
            (error.code.as_str(), error.status),
            ("invalid-configuration", 400)
        );
    }
}

/// ③ 省略 `tools` 的命名配置:声明期不投影,装配后选项与默认都是注册面。
#[tokio::test]
async fn a_workflow_configuration_omitting_tools_opens_the_registry() {
    let data_dir = tempfile::tempdir().unwrap();
    let declared = define_workflow_channel(flow(
        Some(json!({"conversations": {"main": {"tools": ["alpha", "beta"]}}})),
        None,
    ))
    .unwrap();
    assert_eq!(
        declared.configuration.as_ref().unwrap()["options"],
        json!({})
    );

    let server = server(
        data_dir.path(),
        vec![declared.into()],
        vec![tool("alpha"), tool("beta")],
    );
    let session = create(&server, "flow").await;
    let view = session.configuration().unwrap();
    assert_eq!(option_tools(&view, "main"), ["alpha", "beta"]);
    assert_eq!(value_tools(&view, "main"), ["alpha", "beta"]);

    let chosen = session
        .configure(
            &json!({"conversations": {"main": {"tools": ["beta"]}}}),
            Some(&branch_of(&view)),
        )
        .unwrap();
    assert_eq!(value_tools(&chosen, "main"), ["beta"]);
}

/// ④ 显式空集合:选项与默认都是空,面外名字仍拒绝且零写入。
#[tokio::test]
async fn an_explicit_empty_declaration_opens_no_user_tools() {
    let data_dir = tempfile::tempdir().unwrap();
    let declared = define_workflow_channel(flow(
        Some(json!({"conversations": {"main": {"tools": []}}})),
        Some(Vec::new()),
    ))
    .unwrap();
    let server = server(
        data_dir.path(),
        vec![declared.into()],
        vec![tool("alpha"), tool("beta")],
    );
    let session = create(&server, "flow").await;
    let view = session.configuration().unwrap();
    assert_eq!(option_tools(&view, "main"), Vec::<String>::new());
    assert_eq!(value_tools(&view, "main"), Vec::<String>::new());

    let before = journal_lines(data_dir.path(), session.session_id(), "flow").len();
    let error = session
        .configure(
            &json!({"conversations": {"main": {"tools": ["alpha"]}}}),
            Some(&branch_of(&view)),
        )
        .unwrap_err();
    assert_eq!(
        (error.code.as_str(), error.status),
        ("invalid-configuration", 400)
    );
    assert_eq!(
        journal_lines(data_dir.path(), session.session_id(), "flow").len(),
        before,
        "形状失败零写入"
    );
}

/// ⑤ 公开面与 deployed 声明的 availableHash 无关:装配重建不移动部署标识。
#[tokio::test]
async fn the_rebuilt_surface_does_not_move_the_implementation_hash() {
    let with_surface_dir = tempfile::tempdir().unwrap();
    let declared = define_workflow_channel(flow(
        Some(json!({"conversations": {"main": {"tools": ["alpha", "beta"]}}})),
        None,
    ))
    .unwrap();
    let with_surface = server(
        with_surface_dir.path(),
        vec![declared.into()],
        vec![tool("alpha"), tool("beta")],
    );
    let opened = create(&with_surface, "flow").await;
    let available = opened.view().unwrap()["implementation"]["availableHash"].clone();
    assert_eq!(
        opened.view().unwrap()["implementation"]["availableHash"],
        available
    );

    // 同一份 channel 声明、不开放配置:重建前后的部署标识相同。
    let plain_dir = tempfile::tempdir().unwrap();
    let plain = server(
        plain_dir.path(),
        vec![define_workflow_channel(flow(None, None)).unwrap().into()],
        vec![tool("alpha"), tool("beta")],
    );
    let bare = create(&plain, "flow").await;
    assert_eq!(
        bare.view().unwrap()["implementation"]["availableHash"],
        available,
        "公开配置面不进入部署标识"
    );
    with_surface.close().await;
    plain.close().await;
}

/// MCP 刷新:注册面变化后只重建其后新建 session 的公开面。
#[cfg(feature = "mcp")]
mod refreshed {
    use std::sync::{Arc, Mutex};

    use futures_util::future::FutureExt;
    use rmcp::model::{
        CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, ListToolsResult,
        PaginatedRequestParams, ServerCapabilities, ServerConfig, Tool,
    };
    use rmcp::service::{RequestContext, RoleServer, ServiceExt};
    use rmcp::{ErrorData, ServerHandler};
    use serde_json::{Map, Value, json};
    use tokio::io::duplex;

    use super::{
        allow_all, branch_of, chat, child, create, flow, journal_lines, option_tools, provider,
        stored_records, value_tools,
    };
    use crate::core::tool::mcp::{client_from_running, seam_guard, set_stdio_transport};
    use crate::{
        AgentServer, Error, ServerOptions, define_interactive_channel, define_mcp_tools,
        define_workflow_channel,
    };

    /// 传输工厂是进程槽:本模块的用例沿 crate 内的同一把锁串行执行。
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
        }
    }

    fn echo_schema() -> Value {
        json!({"type": "object", "properties": {"word": {"type": "string"}},
               "required": ["word"]})
    }

    fn schema_map(value: &Value) -> Arc<Map<String, Value>> {
        Arc::new(value.as_object().cloned().unwrap_or_default())
    }

    struct DemoServer {
        tools: Mutex<Vec<(String, String)>>,
    }

    impl DemoServer {
        fn new(names: &[&str]) -> Arc<Self> {
            Arc::new(Self {
                tools: Mutex::new(
                    names
                        .iter()
                        .map(|name| ((*name).to_owned(), format!("Call {name}.")))
                        .collect(),
                ),
            })
        }

        fn set(&self, names: &[&str]) {
            *self.tools.lock().unwrap() = names
                .iter()
                .map(|name| ((*name).to_owned(), format!("Call {name}.")))
                .collect();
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
        ) -> impl std::future::Future<Output = Result<ListToolsResult, ErrorData>> + Send + '_
        {
            let cursor = request.and_then(|request| request.cursor);
            async move {
                if cursor.is_some() {
                    return Ok(ListToolsResult::default());
                }
                let tools = self
                    .tools
                    .lock()
                    .unwrap()
                    .iter()
                    .map(|(name, description)| {
                        Tool::new(
                            name.clone(),
                            description.clone(),
                            schema_map(&echo_schema()),
                        )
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
            _request: CallToolRequestParams,
            _context: RequestContext<RoleServer>,
        ) -> impl std::future::Future<Output = Result<CallToolResponse, ErrorData>> + Send + '_
        {
            async move { Ok(CallToolResult::success(vec![ContentBlock::text("ok")]).into()) }
        }
    }

    /// 把内存双工装上 stdio 传输槽。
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

    /// 让下一次重连在握手阶段失败:候选面不成立,已提交的面保持。
    fn install_broken() {
        set_stdio_transport(Some(Arc::new(|_source| {
            async move {
                Err(Error::new("invalid-channel", 400)
                    .with_details(json!({"reason": "transport-unavailable"})))
            }
            .boxed()
        })));
    }

    /// 一份同时声明了 workflow 与 interactive 的装配。
    async fn open(
        data_dir: &std::path::Path,
    ) -> (AgentServer, Arc<DemoServer>, Arc<crate::McpToolSource>) {
        let demo = DemoServer::new(&["greet", "farewell"]);
        install(Arc::clone(&demo));
        let source = define_mcp_tools(
            vec!["python".into(), "-m".into(), "mcp_demo".into()],
            None,
            Some("mcp_"),
        )
        .unwrap();
        source.connect().await.unwrap();
        let declared = json!({"conversations": {
            "main": {"tools": ["mcp_greet", "mcp_farewell"]},
        }});
        let server = AgentServer::create(ServerOptions {
            data_dir: data_dir.to_path_buf(),
            channels: vec![
                define_workflow_channel(flow(Some(declared.clone()), None))
                    .unwrap()
                    .into(),
                define_interactive_channel(chat(
                    &["mcp_greet", "mcp_farewell"],
                    Some(child(None)),
                    Some(declared),
                ))
                .unwrap()
                .into(),
            ],
            providers: vec![provider()],
            authorize: allow_all(),
            resolve_credential: Arc::new(
                |_principal: &Value, _reference: &str| Ok("secret".into()),
            ),
            protocol: Some(super::Script::new()),
            mcp_sources: vec![Arc::clone(&source)],
            registered_tools: Vec::new(),
        })
        .unwrap();
        (server, demo, source)
    }

    async fn refresh(
        server: &AgentServer,
        demo: &DemoServer,
        source: &Arc<crate::McpToolSource>,
        names: &[&str],
    ) -> Value {
        demo.set(names);
        server.refresh_mcp_tools(source).await.unwrap()
    }

    /// ⑤ 刷新增删工具:新 session 用新面,旧 session 保持创建快照。
    #[tokio::test]
    async fn a_refresh_rebuilds_only_the_surface_of_new_sessions() {
        let _seam = seam();
        let data_dir = tempfile::tempdir().unwrap();
        let (server, demo, source) = open(data_dir.path()).await;
        let old_flow = create(&server, "flow").await;
        let old_chat = create(&server, "chat").await;
        let before = old_flow.configuration().unwrap();
        let chat_before = old_chat.configuration().unwrap();
        // 面按注册面的名字序给默认值,选项保持宿主声明的顺序。
        assert_eq!(option_tools(&before, "main"), ["mcp_greet", "mcp_farewell"]);
        assert_eq!(value_tools(&before, "main"), ["mcp_farewell", "mcp_greet"]);

        let diff = refresh(&server, &demo, &source, &["greet", "notify"]).await;
        assert_eq!(diff["added"], json!(["mcp_notify"]));
        assert_eq!(diff["removed"], json!(["mcp_farewell"]));

        // 新 session 按刷新后的面重建:默认就是当前注册面,选项只留仍在面内
        // 且宿主声明过的名字。
        let after = create(&server, "flow").await.configuration().unwrap();
        assert_eq!(value_tools(&after, "main"), ["mcp_greet", "mcp_notify"]);
        assert_eq!(option_tools(&after, "main"), ["mcp_greet"]);
        // interactive 的 main 以 channel 声明为上界,刷掉的 farewell 退出。
        let chat_after = create(&server, "chat").await.configuration().unwrap();
        assert_eq!(value_tools(&chat_after, "main"), ["mcp_greet"]);
        assert_eq!(option_tools(&chat_after, "main"), ["mcp_greet"]);

        // 已有 session 保持创建时的快照,不随刷新追溯。
        assert_eq!(old_flow.configuration().unwrap(), before);
        assert_eq!(old_chat.configuration().unwrap(), chat_before);
        server.close().await;
    }

    /// ⑤ 失败的重连保持已提交的面,新 session 仍是刷新后的那一份。
    #[tokio::test]
    async fn a_failed_refresh_keeps_the_committed_surface() {
        let _seam = seam();
        let data_dir = tempfile::tempdir().unwrap();
        let (server, demo, source) = open(data_dir.path()).await;
        refresh(&server, &demo, &source, &["greet", "notify"]).await;
        let committed = create(&server, "flow").await.configuration().unwrap();
        assert_eq!(value_tools(&committed, "main"), ["mcp_greet", "mcp_notify"]);

        install_broken();
        let error = server.refresh_mcp_tools(&source).await.unwrap_err();
        assert_eq!(error.code, "invalid-channel");
        let unchanged = create(&server, "flow").await.configuration().unwrap();
        assert_eq!(unchanged["options"], committed["options"]);
        assert_eq!(unchanged["values"], committed["values"]);
        server.close().await;
    }

    /// ⑤ PUT 跟随刷新后的面:刷掉的名字与未开放的面内名字都拒绝。
    #[tokio::test]
    async fn a_put_follows_the_refreshed_face() {
        let _seam = seam();
        let data_dir = tempfile::tempdir().unwrap();
        let (server, demo, source) = open(data_dir.path()).await;
        refresh(&server, &demo, &source, &["greet", "notify"]).await;

        let session = create(&server, "flow").await;
        let view = session.configuration().unwrap();
        assert_eq!(value_tools(&view, "main"), ["mcp_greet", "mcp_notify"]);
        let branch = branch_of(&view);
        let chosen = session
            .configure(
                &json!({"conversations": {"main": {"tools": ["mcp_greet"]}}}),
                Some(&branch),
            )
            .unwrap();
        assert_eq!(value_tools(&chosen, "main"), ["mcp_greet"]);
        for closed in ["mcp_farewell", "mcp_notify"] {
            let error = session
                .configure(
                    &json!({"conversations": {"main": {"tools": [closed]}}}),
                    Some(&branch),
                )
                .unwrap_err();
            assert_eq!(
                (error.code.as_str(), error.status),
                ("invalid-configuration", 400),
                "{closed}"
            );
        }

        // 默认面在接纳时固定:输入选中当前面并冻结。
        let fresh = create(&server, "flow").await;
        let submission = fresh.submit("r1", "{}").unwrap();
        assert_eq!(submission.wait().await["status"], "completed");
        let records = stored_records(data_dir.path(), fresh.session_id(), "flow");
        assert_eq!(
            records["input:r1"]["selection"]["conversations"]["main"]["tools"],
            json!(["mcp_greet", "mcp_notify"])
        );
        assert!(!journal_lines(data_dir.path(), fresh.session_id(), "flow").is_empty());
        server.close().await;
    }
}
