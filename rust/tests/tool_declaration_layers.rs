//! conversation 级工具声明的三态:省略继承、显式空集合与显式名单。
//!
//! `channel.tools` 是 interactive channel 的用户工具上限;workflow/loop 的命名
//! 配置与委派目标省略 `tools` 时继承可继承面(workflow/loop 是整个注册面,
//! interactive 目标以 channel 已解析工具为上限),`[]` 表示没有用户工具,显式
//! 名单与该面求交。未注册名在装配期 `invalid-channel`;实现标识只取声明名,
//! 并保留省略/显式空集合/名单三态。刷新路径不是公开入口,注册面增删的跟随
//! 由 `server/agent_server.rs` 的单元测试覆盖,这里只经装配与真实请求观察
//! 解析面。

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, Channel, Decision, Delegation, Error, Initial,
    InteractiveChannel, LoopChannel, ModelStream, Protocol, Replay, ResolveCredential, ServerOptions,
    ToolDefinition, WorkflowChannel, WorkflowConfiguration, WorkflowContext, define_delegation,
    define_interactive_channel, define_loop_channel, define_tool, define_workflow_channel,
};
use uuid::Uuid;

const INVESTIGATE: &str = "Investigate.";
const CHILD: &str = "Help the child.";
const PARENT: &str = "Chat briefly.";

fn end_schema() -> Value {
    json!({"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]})
}

fn provider() -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}],
    })
}

fn principal() -> Value {
    json!({"namespace": "test", "id": "alice"})
}

fn secret() -> ResolveCredential {
    Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into()))
}

fn authorize() -> Authorize {
    Arc::new(|_access: &Value| Decision::Allow)
}

fn user_tool(name: &str) -> ToolDefinition {
    define_tool(ToolDefinition {
        name: name.into(),
        description: format!("Tool {name}."),
        parameters: json!({"type": "object", "properties": {}}),
        parse: None,
        execute: Arc::new(|_context: Value| Box::pin(async { Ok(json!({})) })),
        to_model: None,
        sources: Vec::new(),
        replay: Replay::Unsafe,
    })
    .unwrap()
}

fn end_call(answer: &str) -> Value {
    json!({"type": "result", "text": "", "stop": "tools", "toolCalls": [{
        "id": "call_0", "name": "end", "arguments": json!({"answer": answer}).to_string(),
    }]})
}

fn create_call() -> Value {
    json!({"type": "result", "text": "", "stop": "tools", "toolCalls": [{
        "id": "call_0", "name": "conversation_create",
        "arguments": json!({"key": "c", "target": "helper", "material": "m"}).to_string(),
    }]})
}

fn text_result(text: &str) -> Value {
    json!({"type": "result", "text": text, "stop": "stop"})
}

/// 一个真实请求里的用户工具名;系统工具与协调工具单列。
fn user_tools(request: &Value) -> Vec<String> {
    request["payload"]["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|spec| spec["name"].as_str())
        .filter(|name| !matches!(*name, "read_artifact" | "end"))
        .filter(|name| !name.starts_with("conversation_"))
        .map(str::to_owned)
        .collect()
}

/// 一个请求冻结的全部工具名。
fn tool_names(request: &Value) -> Vec<String> {
    request["payload"]["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|spec| spec["name"].as_str())
        .map(str::to_owned)
        .collect()
}

struct Script {
    requests: Mutex<Vec<Value>>,
    results: Mutex<VecDeque<Value>>,
}

impl Script {
    fn new(results: Vec<Value>) -> Arc<Self> {
        Arc::new(Self {
            requests: Mutex::new(Vec::new()),
            results: Mutex::new(results.into_iter().collect()),
        })
    }

    fn requests(&self) -> Vec<Value> {
        self.requests.lock().unwrap().clone()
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
            .unwrap_or_else(|| text_result("done"));
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

/// 按首条消息的指令标记把请求分给不同 lane 的协议替身。
struct Router {
    lanes: Vec<(&'static str, Arc<Script>)>,
}

impl Router {
    fn new(lanes: Vec<(&'static str, Arc<Script>)>) -> Arc<Self> {
        Arc::new(Self { lanes })
    }
}

#[async_trait]
impl Protocol for Router {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let marker = request["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap_or_default();
        let Some((_, lane)) = self
            .lanes
            .iter()
            .find(|(key, _)| marker.contains(*key))
        else {
            return Err(Error::new("unknown-lane", 500));
        };
        lane.requests.lock().unwrap().push(request);
        let result = lane
            .results
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| text_result("done"));
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-tool-layers-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// 一份命名配置;`tools` 原样保留三态。
fn configuration(
    name: &str,
    instructions: &str,
    tools: Option<Vec<String>>,
) -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: name.into(),
        model: "prov/text".into(),
        instructions: instructions.into(),
        tools,
        end: Some(end_schema()),
        ..Default::default()
    }
}

fn names(values: &[&str]) -> Option<Vec<String>> {
    Some(values.iter().map(|value| (*value).to_owned()).collect())
}

fn investigate(advance: Advance) -> (Initial, Advance) {
    let initial: Initial = Arc::new(|_content: &str| Ok(json!({})));
    (initial, advance)
}

fn finish_investigation() -> Advance {
    Arc::new(|_state: Value, context: WorkflowContext| {
        Box::pin(async move {
            let candidate = context.investigate("k", "main", Some("go")).await?;
            context.finish(candidate)?;
            Ok(())
        })
    })
}

fn workflow(configuration: WorkflowConfiguration, delegation: Option<Delegation>) -> Channel {
    let (initial, advance) = investigate(finish_investigation());
    define_workflow_channel(WorkflowChannel {
        knowledge: Default::default(),
        configuration: None,
        configuration_declaration: Default::default(),
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![configuration],
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        initial,
        advance,
        read_output: None,
        delegation,
    })
    .unwrap()
    .into()
}

fn looping(configuration: WorkflowConfiguration) -> Channel {
    let (initial, advance) = investigate(finish_investigation());
    define_loop_channel(LoopChannel {
        knowledge: Default::default(),
        configuration: None,
        configuration_declaration: Default::default(),
        name: "tick".into(),
        version: "1".into(),
        interval_ms: 3_600_000,
        configurations: vec![configuration],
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
    .into()
}

fn delegation(target: WorkflowConfiguration) -> Option<Delegation> {
    Some(
        define_delegation(Delegation {
            max_generation: 1,
            max_children: 2,
            targets: vec![target],
        })
        .unwrap(),
    )
}

fn interactive(parent_tools: Option<Vec<String>>, target: WorkflowConfiguration) -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: PARENT.into(),
        tools: parent_tools,
        delegation: delegation(target),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn assemble(
    data_dir: &Path,
    channels: Vec<Channel>,
    registered: Vec<ToolDefinition>,
    protocol: Arc<dyn Protocol>,
) -> Result<AgentServer, Error> {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_owned(),
        channels,
        providers: vec![provider()],
        authorize: authorize(),
        resolve_credential: secret(),
        protocol: Some(protocol),
        registered_tools: registered,
        mcp_sources: Vec::new(),
    })
}

async fn open(server: &AgentServer, channel: &str) -> Arc<solaris_agent::Session> {
    server
        .create_session(channel, &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap()
}

async fn completed(session: &Arc<solaris_agent::Session>) -> Value {
    session.submit("r1", "{}").unwrap().wait().await
}

fn registered(names: &[&str]) -> Vec<ToolDefinition> {
    names.iter().map(|name| user_tool(name)).collect()
}

#[test]
fn freezing_keeps_omit_empty_and_explicit_distinct() {
    let omitted = configuration("main", INVESTIGATE, None);
    let empty = configuration("main", INVESTIGATE, Some(Vec::new()));
    let chosen = configuration("main", INVESTIGATE, names(&["beta"]));
    assert!(omitted.tools.is_none());
    assert_eq!(empty.tools, Some(Vec::new()));
    assert_eq!(chosen.tools, Some(vec!["beta".to_owned()]));
    // 冻结后的声明拥有自己的名单;调用方的 Vec 在所有权转移后不再与它共享。
    let mut original = vec!["beta".to_owned()];
    let frozen = configuration("main", INVESTIGATE, Some(original.clone()));
    original.push("alpha".to_owned());
    assert_eq!(frozen.tools, Some(vec!["beta".to_owned()]));
}

#[tokio::test]
async fn an_omitted_configuration_inherits_every_registered_tool() {
    let directory = TempDir::new();
    let script = Script::new(vec![end_call("ok")]);
    let server = assemble(
        directory.path(),
        vec![workflow(configuration("main", INVESTIGATE, None), None)],
        registered(&["alpha", "beta"]),
        script.clone(),
    )
    .unwrap();
    let session = open(&server, "flow").await;
    assert_eq!(
        completed(&session).await,
        json!({"status": "completed", "output": {"answer": "ok"}})
    );
    assert_eq!(user_tools(&script.requests()[0]), ["alpha", "beta"]);
    server.close().await;
}

#[tokio::test]
async fn an_explicit_empty_selection_keeps_only_system_tools() {
    let directory = TempDir::new();
    let script = Script::new(vec![end_call("ok")]);
    let server = assemble(
        directory.path(),
        vec![workflow(
            configuration("main", INVESTIGATE, Some(Vec::new())),
            None,
        )],
        registered(&["alpha", "beta"]),
        script.clone(),
    )
    .unwrap();
    let session = open(&server, "flow").await;
    assert_eq!(
        completed(&session).await,
        json!({"status": "completed", "output": {"answer": "ok"}})
    );
    assert_eq!(user_tools(&script.requests()[0]), Vec::<String>::new());
    assert_eq!(tool_names(&script.requests()[0]), ["read_artifact", "end"]);
    server.close().await;
}

#[tokio::test]
async fn an_explicit_list_intersects_the_inheritable_face() {
    let directory = TempDir::new();
    for channel in [
        workflow(
            configuration("main", INVESTIGATE, names(&["beta"])),
            None,
        ),
        looping(configuration("main", INVESTIGATE, names(&["beta"]))),
    ] {
        let name = channel.name().to_owned();
        let script = Script::new(vec![end_call("ok")]);
        let server = assemble(
            directory.path(),
            vec![channel],
            registered(&["alpha", "beta"]),
            script.clone(),
        )
        .unwrap();
        let session = open(&server, &name).await;
        assert_eq!(
            completed(&session).await,
            json!({"status": "completed", "output": {"answer": "ok"}})
        );
        assert_eq!(user_tools(&script.requests()[0]), ["beta"]);
        server.close().await;
    }
}

#[tokio::test]
async fn an_unregistered_explicit_name_is_rejected_at_assembly() {
    let directory = TempDir::new();
    let error = assemble(
        directory.path(),
        vec![workflow(
            configuration("main", INVESTIGATE, names(&["beta", "missing"])),
            None,
        )],
        registered(&["alpha", "beta"]),
        Script::new(Vec::new()),
    )
    .err()
    .expect("unregistered explicit name must refuse assembly");
    assert_eq!(error.code, "invalid-channel");
}

async fn workflow_child_tools(target_tools: Option<Vec<String>>) -> Vec<String> {
    let parent = Script::new(vec![create_call(), end_call("ok")]);
    let child = Script::new(vec![end_call("ok")]);
    let router = Router::new(vec![(INVESTIGATE, parent), (CHILD, child.clone())]);
    let directory = TempDir::new();
    let server = assemble(
        directory.path(),
        vec![workflow(
            configuration("main", INVESTIGATE, None),
            delegation(configuration("helper", CHILD, target_tools)),
        )],
        registered(&["alpha", "beta"]),
        router,
    )
    .unwrap();
    let session = open(&server, "flow").await;
    assert_eq!(
        completed(&session).await,
        json!({"status": "completed", "output": {"answer": "ok"}})
    );
    let request = child.requests()[0].clone();
    server.close().await;
    user_tools(&request)
}

async fn interactive_child_tools(
    parent_tools: Option<Vec<String>>,
    target_tools: Option<Vec<String>>,
) -> Vec<String> {
    let parent = Script::new(vec![create_call(), text_result("done")]);
    let child = Script::new(vec![end_call("ok")]);
    let router = Router::new(vec![(PARENT, parent), (CHILD, child.clone())]);
    let directory = TempDir::new();
    let server = assemble(
        directory.path(),
        vec![interactive(
            parent_tools,
            configuration("helper", CHILD, target_tools),
        )],
        registered(&["alpha", "beta", "gamma"]),
        router,
    )
    .unwrap();
    let session = open(&server, "chat").await;
    assert_eq!(
        completed(&session).await,
        json!({"status": "completed", "output": "done"})
    );
    let request = child.requests()[0].clone();
    server.close().await;
    user_tools(&request)
}

#[tokio::test]
async fn a_delegation_target_uses_the_same_three_states() {
    assert_eq!(workflow_child_tools(None).await, ["alpha", "beta"]);
    assert_eq!(
        workflow_child_tools(Some(Vec::new())).await,
        Vec::<String>::new()
    );
    assert_eq!(workflow_child_tools(names(&["beta"])).await, ["beta"]);

    let directory = TempDir::new();
    let error = assemble(
        directory.path(),
        vec![workflow(
            configuration("main", INVESTIGATE, None),
            delegation(configuration(
                "helper",
                CHILD,
                names(&["beta", "missing"]),
            )),
        )],
        registered(&["alpha", "beta"]),
        Script::new(Vec::new()),
    )
    .err()
    .expect("unregistered target tool must refuse assembly");
    assert_eq!(error.code, "invalid-channel");
}

#[tokio::test]
async fn an_interactive_target_inherits_the_channel_ceiling() {
    assert_eq!(
        interactive_child_tools(Some(vec!["alpha".into(), "beta".into()]), None).await,
        ["alpha", "beta"]
    );
    // gamma 已注册但不在 channel 面上:显式名单只与 channel 面求交,不拒绝。
    assert_eq!(
        interactive_child_tools(
            Some(vec!["alpha".into(), "beta".into()]),
            names(&["beta", "gamma"]),
        )
        .await,
        ["beta"]
    );
}

#[tokio::test]
async fn an_interactive_channel_keeps_its_own_omit_and_empty_semantics() {
    let directory = TempDir::new();
    let script = Script::new(vec![text_result("done")]);
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: PARENT.into(),
        tools: None,
        ..Default::default()
    })
    .unwrap();
    assert!(channel.tools.is_none());
    let server = assemble(
        directory.path(),
        vec![channel.into()],
        registered(&["alpha", "beta"]),
        script.clone(),
    )
    .unwrap();
    let session = open(&server, "chat").await;
    assert_eq!(
        completed(&session).await,
        json!({"status": "completed", "output": "done"})
    );
    assert!(
        script.requests()[0]["payload"].get("tools").is_none(),
        "未声明工具的 interactive channel 请求不带工具"
    );
    server.close().await;

    let empty = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: PARENT.into(),
        tools: Some(Vec::new()),
        ..Default::default()
    });
    assert_eq!(empty.err().unwrap().code, "invalid-channel");
}

async fn available_hash(
    channel: Channel,
    registered_names: &[&str],
    session_channel: &str,
) -> String {
    let directory = TempDir::new();
    let server = assemble(
        directory.path(),
        vec![channel],
        registered(registered_names),
        Script::new(Vec::new()),
    )
    .unwrap();
    let session = open(&server, session_channel).await;
    let hash = session.view().unwrap()["implementation"]["availableHash"]
        .as_str()
        .unwrap()
        .to_owned();
    server.close().await;
    hash
}

#[tokio::test]
async fn the_implementation_hash_keeps_the_three_declaration_states() {
    // 同一注册面:省略"继承可继承面"、显式 `[]`"没有用户工具"与显式名单
    // 是三种部署声明,互不共享哈希。
    let inherited = available_hash(
        workflow(configuration("main", INVESTIGATE, None), None),
        &["alpha", "beta"],
        "flow",
    )
    .await;
    let empty = available_hash(
        workflow(
            configuration("main", INVESTIGATE, Some(Vec::new())),
            None,
        ),
        &["alpha", "beta"],
        "flow",
    )
    .await;
    let named = available_hash(
        workflow(configuration("main", INVESTIGATE, names(&["beta"])), None),
        &["alpha", "beta"],
        "flow",
    )
    .await;
    assert_ne!(inherited, empty);
    assert_ne!(inherited, named);
    assert_ne!(empty, named);

    // 声明不变时注册面增/减只换解析面:省略仍继承、`[]` 仍无用户工具、
    // 名单仍只声明 beta,三者各自保持自己的哈希。
    assert_eq!(
        available_hash(
            workflow(configuration("main", INVESTIGATE, None), None),
            &["beta", "gamma", "alpha"],
            "flow",
        )
        .await,
        inherited
    );
    assert_eq!(
        available_hash(
            workflow(configuration("main", INVESTIGATE, None), None),
            &["beta"],
            "flow",
        )
        .await,
        inherited
    );
    assert_eq!(
        available_hash(
            workflow(
                configuration("main", INVESTIGATE, Some(Vec::new())),
                None,
            ),
            &["alpha"],
            "flow",
        )
        .await,
        empty
    );
    assert_eq!(
        available_hash(
            workflow(
                configuration("main", INVESTIGATE, Some(Vec::new())),
                None,
            ),
            &["alpha", "beta", "gamma"],
            "flow",
        )
        .await,
        empty
    );
    assert_eq!(
        available_hash(
            workflow(configuration("main", INVESTIGATE, names(&["beta"])), None),
            &["beta", "gamma"],
            "flow",
        )
        .await,
        named
    );
    assert_eq!(
        available_hash(
            workflow(configuration("main", INVESTIGATE, names(&["beta"])), None),
            &["alpha", "beta"],
            "flow",
        )
        .await,
        named
    );
}

#[tokio::test]
async fn a_delegation_target_keeps_the_three_declaration_states_in_the_hash() {
    // 委派目标与命名配置同形:继承的 target 不因注册面变化移动哈希,
    // 显式空集合与显式名单各自保持自己的声明。
    let parent = || Some(vec!["alpha".into(), "beta".into()]);
    let target = |tools| interactive(parent(), configuration("helper", CHILD, tools));
    let inherited = available_hash(target(None), &["alpha", "beta"], "chat").await;
    let empty = available_hash(target(Some(Vec::new())), &["alpha", "beta"], "chat").await;
    let named = available_hash(target(names(&["beta"])), &["alpha", "beta"], "chat").await;
    assert_ne!(inherited, empty);
    assert_ne!(inherited, named);
    assert_ne!(empty, named);
    // 注册面加一个名字:继承的 target 仍继承当前 channel 面,哈希不动。
    assert_eq!(
        available_hash(target(None), &["alpha", "beta", "gamma"], "chat").await,
        inherited
    );
    assert_eq!(
        available_hash(target(Some(Vec::new())), &["alpha", "beta", "gamma"], "chat").await,
        empty
    );
    assert_eq!(
        available_hash(target(names(&["beta"])), &["alpha", "beta", "gamma"], "chat").await,
        named
    );
}

#[test]
fn an_omitted_tools_position_defers_the_public_selector_to_assembly() {
    let surface = json!({"conversations": {"main": {"tools": []}}});
    // 省略 `tools` 的位置继承面要等装配:声明期不投影该选项,也不拒绝声明,
    // 由 create_agent_server 按有效面重建(见 configuration_tool_intersection)。
    let deferred = define_workflow_channel(WorkflowChannel {
        knowledge: Default::default(),
        configuration: Some(surface.clone()),
        configuration_declaration: Default::default(),
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![configuration("main", INVESTIGATE, None)],
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        initial: Arc::new(|_content: &str| Ok(json!({}))),
        advance: Arc::new(|_state: Value, _context: WorkflowContext| {
            Box::pin(async { Ok(()) })
        }),
        read_output: None,
        delegation: None,
    })
    .unwrap();
    assert_eq!(
        deferred.configuration.unwrap(),
        json!({"options": {}, "values": {}}),
        "继承面未知时只有空投影,没有 tools 选项"
    );

    let defined = define_workflow_channel(WorkflowChannel {
        knowledge: Default::default(),
        configuration: Some(surface),
        configuration_declaration: Default::default(),
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![configuration(
            "main",
            INVESTIGATE,
            Some(Vec::new()),
        )],
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        initial: Arc::new(|_content: &str| Ok(json!({}))),
        advance: Arc::new(|_state: Value, _context: WorkflowContext| {
            Box::pin(async { Ok(()) })
        }),
        read_output: None,
        delegation: None,
    })
    .unwrap();
    assert_eq!(
        defined.configuration.unwrap()["options"]["conversations"]["main"]["tools"],
        json!([])
    );

    // 委派目标的省略同样留到装配;显式空集合在声明期就能打开并收紧。
    let delegating = |target_tools| WorkflowChannel {
        knowledge: Default::default(),
        configuration: Some(json!({
            "conversations": {"delegate:helper": {"tools": []}},
        })),
        configuration_declaration: Default::default(),
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![configuration("main", INVESTIGATE, None)],
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        initial: Arc::new(|_content: &str| Ok(json!({}))),
        advance: Arc::new(|_state: Value, _context: WorkflowContext| {
            Box::pin(async { Ok(()) })
        }),
        read_output: None,
        delegation: delegation(configuration("helper", CHILD, target_tools)),
    };
    assert_eq!(
        define_workflow_channel(delegating(None))
            .unwrap()
            .configuration
            .unwrap(),
        json!({"options": {}, "values": {}}),
        "目标省略 tools 时同样只有空投影"
    );
    assert_eq!(
        define_workflow_channel(delegating(Some(Vec::new())))
            .unwrap()
            .configuration
            .unwrap()["options"]["conversations"]["delegate:helper"]["tools"],
        json!([]),
        "显式空集合仍可打开 tools 选择器"
    );
}

#[test]
fn an_interactive_main_position_stays_open_with_its_normalized_empty_face() {
    // interactive 的省略在 channel 声明自身归一为"没有用户工具",位置仍可打开。
    let defined = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: PARENT.into(),
        tools: None,
        configuration: Some(json!({"conversations": {"main": {"tools": []}}})),
        ..Default::default()
    })
    .unwrap();
    assert_eq!(
        defined.configuration.unwrap()["options"]["conversations"]["main"]["tools"],
        json!([])
    );
}
