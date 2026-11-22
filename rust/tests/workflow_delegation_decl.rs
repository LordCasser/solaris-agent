//! workflow channel 的委派**声明与装配**(F7b 的第一增量)。
//!
//! 五组场景:合法声明装配成功且现有 workflow 行为不变、未注册的目标工具名按
//! `invalid-channel` 拒绝装配、上限非法按与 interactive 同一个 `invalid-delegation`
//! 拒绝、无委派声明的 workflow 与基准逐项一致、loop 声明与 workflow 同形同码
//! (Rust 的 loop 委派与 workflow 同增量交付)。
//!
//! 语言差异:①声明以结构体字面量书写,`maxGeneration` 的类型错误不可表达,因此
//! 上限场景只覆盖 Rust 能表达的边界值;②声明了委派的 channel 现在把绑定交给
//! session,调查因此获得四个 `conversation_*` 协调工具(执行语义的验收见
//! [`workflow_delegation.rs`](workflow_delegation.rs)),装配层只断言工具面与
//! 其余交付结果不变。

use std::collections::{BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Channel, Decision, Delegation, Error, Execute, Initial,
    InteractiveChannel, LoopChannel, ModelStream, Protocol, Replay, ServerOptions, Session,
    ToolDefinition, WorkflowChannel, WorkflowConfiguration, WorkflowContext,
    define_interactive_channel, define_loop_channel, define_tool, define_workflow_channel,
};
use uuid::Uuid;

const SAFE_INTEGER: u64 = 9_007_199_254_740_991;

fn end_schema() -> Value {
    json!({"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]})
}

fn fetch_schema() -> Value {
    json!({"type": "object", "properties": {"q": {"type": "string"}}, "required": ["q"]})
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

fn text_result(text: &str) -> Value {
    json!({"type": "result", "text": text, "stop": "stop"})
}

/// 一次工具调用结果事件;每项是 (名字, 原始参数字符串)。
fn tool_result(calls: &[(&str, &str)]) -> Value {
    json!({
        "type": "result",
        "text": "",
        "stop": "tools",
        "toolCalls": calls.iter().enumerate().map(|(index, (name, arguments))| json!({
            "id": format!("call_{index}"),
            "name": name,
            "arguments": arguments,
        })).collect::<Vec<_>>(),
    })
}

/// 按脚本次序产出完整 result 事件的协议替身,并记录每次请求的工具名。
struct ScriptProtocol {
    requests: Mutex<Vec<Value>>,
    results: Mutex<VecDeque<Value>>,
}

impl ScriptProtocol {
    fn new(results: &[Value]) -> Arc<Self> {
        Arc::new(Self {
            requests: Mutex::new(Vec::<Value>::new()),
            results: Mutex::new(results.iter().cloned().collect()),
        })
    }

    fn calls(&self) -> usize {
        self.requests.lock().unwrap().len()
    }

    /// 第 `index` 次请求里模型可见的工具名。
    fn tool_names(&self, index: usize) -> Vec<String> {
        self.requests.lock().unwrap()[index]["payload"]["tools"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .iter()
            .filter_map(|spec| spec["name"].as_str().map(str::to_owned))
            .collect()
    }
}

#[async_trait]
impl Protocol for ScriptProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.requests.lock().unwrap().push(request);
        let result = self
            .results
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| text_result("answer"));
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

/// 一次性数据目录,drop 时删除。
struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path =
            std::env::temp_dir().join(format!("solaris-workflow-delegation-{}", Uuid::new_v4()));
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

fn initial() -> Initial {
    Arc::new(|content: &str| {
        serde_json::from_str(content).map_err(|_| Error::new("invalid-input", 400))
    })
}

fn idle_advance() -> Advance {
    Arc::new(|_state: Value, _context: WorkflowContext| Box::pin(async { Ok(()) }))
}

fn configuration(name: &str, tools: Vec<String>) -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: name.into(),
        model: "prov/text".into(),
        instructions: "Probe.".into(),
        tools: Some(tools),
        end: Some(end_schema()),
        ..Default::default()
    }
}

/// 一份委派声明:目标带 `end` schema,工具名单来自 `target_tools`。
fn delegation(targets: Vec<WorkflowConfiguration>) -> Delegation {
    Delegation {
        max_generation: 2,
        max_children: 4,
        targets,
    }
}

fn workflow_channel(
    configurations: Vec<WorkflowConfiguration>,
    delegation: Option<Delegation>,
) -> WorkflowChannel {
    WorkflowChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(),
        version: "1".into(),
        configurations,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        initial: initial(),
        advance: idle_advance(),
        read_output: None,
        delegation,
        timeout_ms: None,
    }
}

fn declared(configurations: Vec<WorkflowConfiguration>, delegation: Option<Delegation>) -> Channel {
    define_workflow_channel(workflow_channel(configurations, delegation))
        .unwrap()
        .into()
}

fn fetch_tool(name: &str) -> ToolDefinition {
    let execute: Execute = Arc::new(|_context: Value| Box::pin(async { Ok(json!({"data": "D"})) }));
    define_tool(ToolDefinition {
        name: name.into(),
        description: "Fetch material.".into(),
        parameters: fetch_schema(),
        parse: None,
        execute,
        to_model: None,
        sources: Vec::new(),
        replay: Replay::Unsafe,
    })
    .unwrap()
}

fn server_options(
    data_dir: &Path,
    channels: Vec<Channel>,
    tools: Vec<ToolDefinition>,
    protocol: Arc<ScriptProtocol>,
) -> ServerOptions {
    ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels,
        providers: vec![provider()],
        authorize: Arc::new(|_access: &Value| Decision::Allow),
        resolve_credential: Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into())),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: tools,
    }
}

/// 装配失败的错误码(`AgentServer` 不带 `Debug`,因此不 `unwrap_err`)。
fn assembly_code(channels: Vec<Channel>, tools: Vec<ToolDefinition>) -> String {
    let data_dir = TempDir::new();
    match AgentServer::create(server_options(
        data_dir.path(),
        channels,
        tools,
        ScriptProtocol::new(&[]),
    )) {
        Ok(_) => panic!("期望装配被拒绝,实际成功"),
        Err(error) => error.code,
    }
}

/// 调查到 `end` 再收尾的 advance:两种声明共用,以证明声明不改变执行路径。
fn investigating_advance() -> Advance {
    Arc::new(|_state: Value, ctx: WorkflowContext| {
        Box::pin(async move {
            let candidate = ctx
                .investigate("lookup", "probe", Some("find the answer"))
                .await?;
            ctx.finish(candidate)?;
            Ok(())
        })
    })
}

fn investigating_channel(delegation: Option<Delegation>) -> Channel {
    define_workflow_channel(WorkflowChannel {
        knowledge: Default::default(),
        configuration: None,
        advance: investigating_advance(),
        ..workflow_channel(
            vec![configuration("probe", vec!["fetch".into()])],
            delegation,
        )
    })
    .unwrap()
    .into()
}

async fn run_once(data_dir: &Path, channel: Channel) -> (Value, Arc<ScriptProtocol>, Vec<String>) {
    let protocol = ScriptProtocol::new(&[
        tool_result(&[("fetch", r#"{"q": "x"}"#)]),
        tool_result(&[("end", r#"{"answer": "found"}"#)]),
    ]);
    let server = AgentServer::create(server_options(
        data_dir,
        vec![channel],
        vec![fetch_tool("fetch")],
        Arc::clone(&protocol),
    ))
    .unwrap();
    let session: Arc<Session> = server
        .create_session("flow", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let output = session.submit("r1", "{}").unwrap().wait().await;
    let tools = protocol.tool_names(0);
    (output, protocol, tools)
}

/// a) 合法委派声明:装配成功、session 可创建、调查照常完成并注入协调工具。
#[tokio::test]
async fn a_declared_delegation_assembles_and_keeps_workflow_running_as_before() {
    let with = TempDir::new();
    let without = TempDir::new();
    let declared = declaring_channel_with_bound_targets();
    let (output, protocol, tools) = run_once(with.path(), declared).await;
    let (baseline, baseline_protocol, baseline_tools) =
        run_once(without.path(), investigating_channel(None)).await;

    assert_eq!(
        output,
        json!({"status": "completed", "output": {"answer": "found"}})
    );
    assert_eq!(output, baseline, "声明委派不改变 workflow 的交付结果");
    assert_eq!(
        protocol.calls(),
        baseline_protocol.calls(),
        "声明委派不改变模型轮次"
    );
    // 声明了委派:调查作为第 0 代父级获得四个协调工具(基数与 interactive 一致)。
    assert_eq!(
        tools,
        vec![
            "fetch".to_owned(),
            "conversation_create".to_owned(),
            "conversation_observe".to_owned(),
            "conversation_cancel".to_owned(),
            "conversation_message".to_owned(),
            "read_artifact".to_owned(),
            "end".to_owned(),
        ]
    );
    // 未声明委派的一侧完全不变:没有 conversation_* 工具。
    assert_eq!(
        baseline_tools,
        vec![
            "fetch".to_owned(),
            "read_artifact".to_owned(),
            "end".to_owned()
        ]
    );
    assert!(
        baseline_tools
            .iter()
            .all(|name| !name.starts_with("conversation_"))
    );
}

/// 声明了目标的名字与限额可读出,并与 interactive 同形。
fn declaring_channel_with_bound_targets() -> Channel {
    investigating_channel(Some(delegation(vec![configuration(
        "helper",
        vec!["fetch".into()],
    )])))
}

/// 声明本身可访问:`WorkflowChannel::delegation` 与 `Channel::delegation`。
#[test]
fn the_channel_exposes_its_delegation_like_an_interactive_one() {
    let channel = declared(
        vec![configuration("probe", vec![])],
        Some(delegation(vec![configuration("helper", vec![])])),
    );
    let declared_delegation = channel
        .delegation()
        .expect("workflow 声明要经统一访问器透出");
    assert_eq!(
        (
            declared_delegation.max_generation,
            declared_delegation.max_children
        ),
        (2, 4)
    );
    assert_eq!(
        declared_delegation.target("helper").unwrap().model,
        "prov/text"
    );
    assert!(declared_delegation.target("nope").is_none());
    assert_eq!(
        channel
            .workflow()
            .unwrap()
            .delegation()
            .unwrap()
            .targets
            .len(),
        1
    );

    let bare = declared(vec![configuration("probe", vec![])], None);
    assert!(bare.delegation().is_none());
    assert!(bare.workflow().unwrap().delegation().is_none());

    let interactive = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        delegation: Some(delegation(vec![configuration("helper", vec![])])),
        ..Default::default()
    })
    .unwrap();
    assert_eq!(
        Channel::from(interactive)
            .delegation()
            .unwrap()
            .targets
            .len(),
        1
    );
}

/// loop 声明与 workflow 同形:统一访问器与流程投影都读得到,未声明仍是 None。
#[test]
fn a_loop_channel_declares_delegation_like_a_flow() {
    let looped = Channel::from(LoopChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "tick".into(),
        version: "1".into(),
        interval_ms: 60_000,
        configurations: vec![configuration("probe", vec![])],
        timeout_ms: None,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        initial: initial(),
        advance: idle_advance(),
        read_output: None,
        delegation: Some(delegation(vec![configuration("helper", vec![])])),
    });
    let declared = looped.delegation().expect("loop 声明要经统一访问器透出");
    assert_eq!((declared.max_generation, declared.max_children), (2, 4));
    // 流程投影带着同一份声明:轮调查经 workflow 执行链读到它。
    let flow = looped.flow().unwrap();
    assert_eq!(
        flow.delegation().unwrap().target("helper").unwrap().model,
        "prov/text"
    );

    // 未声明的 loop 与基准一致:访问器与投影都是 None。
    let bare = Channel::from(LoopChannel {
        knowledge: Default::default(),
        configuration: None,
        delegation: None,
        ..LoopChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: "tick".into(),
            version: "1".into(),
            interval_ms: 60_000,
            configurations: vec![configuration("probe", vec![])],
            timeout_ms: None,
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            progress: None,
            initial: initial(),
            advance: idle_advance(),
            read_output: None,
            delegation: None,
        }
    });
    assert!(bare.delegation().is_none());
    assert!(bare.flow().unwrap().delegation().is_none());
}

/// loop 的非法委派声明与 workflow 同码(同一份 `define_delegation`)。
#[test]
fn a_loop_delegation_rejects_like_the_workflow_one() {
    let code = |bounds: Delegation| {
        define_loop_channel(LoopChannel {
            knowledge: Default::default(),
            configuration: None,
            delegation: Some(bounds),
            ..loop_channel_base()
        })
        .unwrap_err()
        .code
    };
    let bad_bounds = [
        Delegation {
            max_generation: 0,
            max_children: 0,
            targets: Vec::new(),
        },
        Delegation {
            max_generation: 1,
            max_children: SAFE_INTEGER + 1,
            targets: Vec::new(),
        },
    ];
    for bounds in bad_bounds {
        assert_eq!(code(bounds), "invalid-delegation");
    }
    // 目标缺 `end` schema、名字非法、重复:同样复用 workflow 的错误语义。
    assert_eq!(
        code(delegation(vec![WorkflowConfiguration {
            end: None,
            ..configuration("helper", vec![])
        }])),
        "invalid-delegation"
    );
    assert_eq!(
        code(delegation(vec![configuration("bad name", vec![])])),
        "invalid-delegation"
    );
    assert_eq!(
        code(delegation(vec![
            configuration("helper", vec![]),
            configuration("helper", vec![])
        ])),
        "invalid-delegation"
    );
    // 空 targets 合法(不存在合法创建目标),与 workflow/interactive 一致。
    assert!(
        define_loop_channel(LoopChannel {
            knowledge: Default::default(),
            configuration: None,
            delegation: Some(delegation(Vec::new())),
            ..loop_channel_base()
        })
        .is_ok()
    );
}

fn loop_channel_base() -> LoopChannel {
    LoopChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "tick".into(),
        version: "1".into(),
        interval_ms: 60_000,
        configurations: vec![configuration("probe", vec![])],
        timeout_ms: None,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        initial: initial(),
        advance: idle_advance(),
        read_output: None,
        delegation: None,
    }
}

/// b) 未注册的目标工具名 → 装配以 `invalid-channel` 拒绝。
#[test]
fn assembly_rejects_a_delegation_target_tool_that_is_not_registered() {
    // 调查配置自己不带任何用户工具,只有委派目标声明 "fetch":因此
    // `invalid-channel` 只能来自逐 target 的解析,而不是命名配置的解析。
    let only_target_declares_fetch = declared(
        vec![configuration("probe", vec![])],
        Some(delegation(vec![configuration(
            "helper",
            vec!["fetch".into()],
        )])),
    );
    assert_eq!(
        assembly_code(vec![only_target_declares_fetch], Vec::new()),
        "invalid-channel"
    );
    // 目标声明了一个从未注册过的名字(注册表里有 fetch,目标要的是 ghost)。
    assert_eq!(
        assembly_code(
            vec![declared(
                vec![configuration("probe", vec![])],
                Some(delegation(vec![configuration(
                    "helper",
                    vec!["ghost".into()]
                )])),
            )],
            vec![fetch_tool("fetch")],
        ),
        "invalid-channel"
    );
    // 同一份声明的模型身份也按 interactive 的路径逐目标解析:目录里没有就是 unknown-provider。
    let unknown_provider = declared(
        vec![configuration("probe", vec![])],
        Some(delegation(vec![WorkflowConfiguration {
            model: "other/text".into(),
            ..configuration("helper", vec![])
        }])),
    );
    assert_eq!(
        assembly_code(vec![unknown_provider], vec![]),
        "unknown-provider"
    );
    // 名字与目录都对时装配成立(与 a) 的端到端路径互为印证)。
    let data_dir = TempDir::new();
    assert!(
        AgentServer::create(server_options(
            data_dir.path(),
            vec![declaring_channel_with_bound_targets()],
            vec![fetch_tool("fetch")],
            ScriptProtocol::new(&[])
        ))
        .is_ok()
    );
}

/// c) 上限非法 → `invalid-delegation`,与 interactive 同码。
#[test]
fn declaration_bounds_share_the_interactive_error_code() {
    let bad_bounds = [
        Delegation {
            max_generation: 0,
            max_children: 0,
            targets: Vec::new(),
        },
        Delegation {
            max_generation: SAFE_INTEGER + 1,
            max_children: 1,
            targets: Vec::new(),
        },
        Delegation {
            max_generation: 1,
            max_children: SAFE_INTEGER + 1,
            targets: Vec::new(),
        },
    ];
    let workflow_codes: BTreeSet<String> = bad_bounds
        .iter()
        .map(|bounds| {
            define_workflow_channel(workflow_channel(
                vec![configuration("probe", vec![])],
                Some(bounds.clone()),
            ))
            .unwrap_err()
            .code
        })
        .collect();
    let interactive_codes: BTreeSet<String> = bad_bounds
        .iter()
        .map(|bounds| {
            define_interactive_channel(InteractiveChannel {
                name: "chat".into(),
                version: "1".into(),
                model: "prov/text".into(),
                instructions: "Chat briefly.".into(),
                delegation: Some(bounds.clone()),
                ..Default::default()
            })
            .unwrap_err()
            .code
        })
        .collect();
    assert_eq!(
        workflow_codes,
        BTreeSet::from(["invalid-delegation".to_owned()])
    );
    assert_eq!(
        workflow_codes, interactive_codes,
        "两种 kind 用同一个错误码"
    );
}

/// 目标形状错误同样复用 interactive 的同一套规则(不复制规则,调同一个校验)。
#[test]
fn delegation_targets_reuse_the_interactive_validation() {
    let code = |targets: Vec<WorkflowConfiguration>| {
        define_workflow_channel(workflow_channel(
            vec![configuration("probe", vec![])],
            Some(delegation(targets)),
        ))
        .unwrap_err()
        .code
    };
    // child 完成只能来自有效 end 候选:缺 end 是无效委派。
    assert_eq!(
        code(vec![WorkflowConfiguration {
            end: None,
            ..configuration("helper", vec![])
        }]),
        "invalid-delegation"
    );
    assert_eq!(
        code(vec![
            configuration("helper", vec![]),
            configuration("helper", vec![])
        ]),
        "invalid-delegation"
    );
    assert_eq!(
        code(vec![configuration("bad name", vec![])]),
        "invalid-delegation"
    );
    // 目标工具名单的形状仍由共享的配置冻结规则判:非法名 → invalid-channel。
    assert_eq!(
        code(vec![configuration("helper", vec!["bad tool".into()])]),
        "invalid-channel"
    );
    // 空 targets 合法(不存在合法创建目标),与 interactive 一致。
    assert!(
        define_workflow_channel(workflow_channel(
            vec![configuration("probe", vec![])],
            Some(delegation(Vec::new()))
        ))
        .is_ok()
    );
}

/// 声明与配置各自独立校验:命名配置的错误不因委派存在而被改写。
#[test]
fn an_investigation_configuration_error_keeps_its_own_code() {
    let mut bad = configuration("probe", vec![]);
    bad.max_output_tokens = Some(0);
    assert_eq!(
        define_workflow_channel(workflow_channel(
            vec![bad],
            Some(delegation(vec![configuration("helper", vec![])]))
        ))
        .unwrap_err()
        .code,
        "invalid-sampling"
    );
    let duplicated = configuration("probe", vec!["fetch".into(), "fetch".into()]);
    assert_eq!(
        define_workflow_channel(workflow_channel(
            vec![duplicated],
            Some(delegation(vec![configuration("helper", vec![])]))
        ))
        .unwrap_err()
        .code,
        "invalid-channel"
    );
}

/// d) 无委派声明的 workflow:声明校验、装配与 session 视图保持既有形状。
#[tokio::test]
async fn a_workflow_without_delegation_is_unchanged() {
    let data_dir = TempDir::new();
    let (output, _, tools) = run_once(data_dir.path(), investigating_channel(None)).await;
    assert_eq!(
        output,
        json!({"status": "completed", "output": {"answer": "found"}})
    );
    assert_eq!(
        tools,
        vec![
            "fetch".to_owned(),
            "read_artifact".to_owned(),
            "end".to_owned()
        ]
    );

    let bare = declared(vec![configuration("probe", vec![])], None);
    assert_eq!(
        (bare.kind(), bare.is_workflow(), bare.is_interactive()),
        ("workflow", true, false)
    );
    assert!(bare.delegation().is_none());
    assert!(bare.workflow().unwrap().delegation().is_none());
    assert_eq!(
        bare.tool_names(),
        &[] as &[String],
        "流程 kind 的工具仍在各命名配置里"
    );
    assert_eq!(
        (bare.model(), bare.instructions(), bare.timeout_ms()),
        (None, "", None)
    );
}
