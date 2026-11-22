//! 冻结请求的执行归属(A16):每条采样写下的 `origin`/`purpose`/`owner`。
//!
//! 根 `openspec/specs/usage-statistics/spec.md`「冻结请求携带执行归属」要求冻结
//! 的模型请求记录携带执行归属。对齐 `python/tests/test_request_attribution.py`
//! 的写侧部分:`origin` 是哪类执行发起本次采样、`purpose` 是本次采样的角色、
//! `owner` 是发起该请求的业务输入(在 conversation 内采样时附带它的 turn 与
//! 记录键)。读侧投影(F11)未交付,因此这里不驱动任何聚合,只读已提交日志。
//!
//! 语言差异:Python 一个文件覆盖五种执行类与读侧聚合;本树按"采样发生在哪里"
//! 分三组——直接采样(generation / workflow 直接请求 / loop 轮)、conversation
//! 内采样(interactive 主 turn / workflow 调查轮)、以及委派 child 与 ask——每组
//! 都经真实入口跑一遍并读回它落下的记录。

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Channel, Decision, Delegation, Error, GenerationChannel,
    InteractiveChannel, LoopChannel, ModelStream, Protocol, ReadOutput, ServerOptions, Session,
    Submission, WorkflowChannel, WorkflowConfiguration, WorkflowContext, define_delegation,
    define_generation_channel, define_interactive_channel, define_loop_channel,
    define_workflow_channel,
};
use uuid::Uuid;

const PARENT_MARKER: &str = "Chat briefly.";
const CHILD_MARKER: &str = "Probe deeply.";
const REQUEST_PREFIX: &str = "request:";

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

fn uppercase() -> ReadOutput {
    Arc::new(|text: &str, _content: &Value| Ok(json!({"text": text.to_uppercase()})))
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

/// 一个脚本化的回答步骤:固定事件,或按本次请求的历史现场构造。
#[derive(Clone)]
enum Step {
    Fixed(Value),
    Built(Arc<dyn Fn(&Value) -> Value + Send + Sync>),
}

impl Step {
    fn build(&self, request: &Value) -> Value {
        match self {
            Self::Fixed(result) => result.clone(),
            Self::Built(build) => build(request),
        }
    }
}

fn fixed(result: Value) -> Step {
    Step::Fixed(result)
}

fn built(build: impl Fn(&Value) -> Value + Send + Sync + 'static) -> Step {
    Step::Built(Arc::new(build))
}

/// 最近一次创建回执里的 conversationId:后一步据此点名刚建好的 child。
fn last_created_id(request: &Value) -> String {
    let mut found = None;
    for message in request["payload"]["messages"]
        .as_array()
        .into_iter()
        .flatten()
    {
        if message["role"] != json!("tool") {
            continue;
        }
        let Ok(receipt) =
            serde_json::from_str::<Value>(message["content"].as_str().unwrap_or_default())
        else {
            continue;
        };
        if let Some(id) = receipt["conversationId"].as_str() {
            found = Some(id.to_owned());
        }
    }
    found.expect("调用方历史里应有创建回执")
}

/// 按请求的系统前缀把一次采样路由到对应对话的 lane,每 lane 按脚本次序出结果。
///
/// 一份脚本协议无法同时服务多对话:主 turn、child 与 ask 的采样交替发生,
/// 只有按前缀分流才能让每个对话拿到自己的那一步。
struct RouterProtocol {
    lanes: Mutex<Vec<(&'static str, Vec<Step>)>>,
    calls: Mutex<usize>,
}

impl RouterProtocol {
    fn new(lanes: &[(&'static str, Vec<Step>)]) -> Arc<Self> {
        Arc::new(Self {
            lanes: Mutex::new(
                lanes
                    .iter()
                    .map(|(marker, steps)| (*marker, steps.clone()))
                    .collect(),
            ),
            calls: Mutex::new(0),
        })
    }

    fn calls(&self) -> usize {
        *self.calls.lock().unwrap()
    }
}

#[async_trait]
impl Protocol for RouterProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        *self.calls.lock().unwrap() += 1;
        let prefix = request["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        let result = {
            let mut lanes = self.lanes.lock().unwrap();
            let lane = lanes
                .iter_mut()
                .find(|(marker, _)| prefix.contains(marker))
                .ok_or_else(|| Error::new("unknown-lane", 500))?;
            if lane.1.is_empty() {
                return Err(Error::new("script-exhausted", 500));
            }
            lane.1.remove(0).build(&request)
        };
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

/// 一次性数据目录,drop 时删除。
struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let path = std::env::temp_dir().join(format!("solaris-{prefix}-{}", Uuid::new_v4()));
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

fn assemble(data_dir: &Path, channels: Vec<Channel>, protocol: Arc<dyn Protocol>) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels,
        providers: vec![provider()],
        authorize: Arc::new(|_access: &Value| Decision::Allow),
        resolve_credential: Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into())),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    })
    .unwrap()
}

async fn open(server: &AgentServer, channel: &str) -> Arc<Session> {
    server
        .create_session(channel, &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap()
}

/// 一条 session 已提交的全部变更(按写入顺序展平)。
fn changes(data_dir: &Path, channel: &str, session: &Session) -> Vec<Value> {
    let path = data_dir
        .join(channel)
        .join(format!("{}.jsonl", session.session_id()));
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .flat_map(|line| {
            let row: Value = serde_json::from_str(line).unwrap();
            row["changes"].as_array().cloned().unwrap_or_default()
        })
        .collect()
}

/// 前缀匹配记录的最新值,按键有序。
fn records(
    data_dir: &Path,
    channel: &str,
    session: &Session,
    prefix: &str,
) -> Vec<(String, Value)> {
    let mut latest: Vec<(String, Value)> = Vec::new();
    for change in changes(data_dir, channel, session) {
        let id = change["id"].as_str().unwrap_or_default().to_owned();
        if id.starts_with(prefix) {
            latest.retain(|(existing, _)| *existing != id);
            latest.push((id, change["value"].clone()));
        }
    }
    latest.sort_by(|a, b| a.0.cmp(&b.0));
    latest
}

/// 已提交的冻结请求:引用 → 记录。
///
/// 每条冻结请求都必须带齐三个归属字段:缺一即写侧欠账,不是"未知"。
fn requests(data_dir: &Path, channel: &str, session: &Session) -> Vec<(String, Value)> {
    let committed = records(data_dir, channel, session, REQUEST_PREFIX);
    for (reference, record) in &committed {
        assert!(record.get("origin").is_some(), "{reference} 缺 origin");
        assert!(record.get("purpose").is_some(), "{reference} 缺 purpose");
        assert!(record.get("owner").is_some(), "{reference} 缺 owner");
    }
    committed
}

/// 一条记录的 `origin`/`purpose`/`owner` 三元组。
fn attribution_of(record: &Value) -> (Value, Value, Value) {
    (
        record["origin"].clone(),
        record["purpose"].clone(),
        record["owner"].clone(),
    )
}

/// 唯一一条记录的归属;用于"本次只该产出一条请求"的场景。
fn only_attribution(committed: &[(String, Value)]) -> (Value, Value, Value) {
    assert_eq!(committed.len(), 1, "本场景应恰好冻结一条请求");
    attribution_of(&committed[0].1)
}

/// input 记录里的 turn:conversation 内采样的 owner 必须点名它。
fn turn_of(data_dir: &Path, channel: &str, session: &Session, request_id: &str) -> Value {
    records(data_dir, channel, session, &format!("input:{request_id}"))[0].1["turnId"].clone()
}

async fn submit(session: &Arc<Session>, request_id: &str, content: &str) -> Arc<Submission> {
    session.submit(request_id, content).unwrap()
}

async fn completed(session: &Arc<Session>, request_id: &str, content: &str) {
    assert_eq!(
        submit(session, request_id, content).await.wait().await["status"],
        "completed"
    );
}

fn probe_configuration() -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: "probe".into(),
        model: "prov/text".into(),
        instructions: "Probe.".into(),
        end: Some(end_schema()),
        ..Default::default()
    }
}

/// 一次阶段进度:第一阶段做 `first`,第二阶段收尾。
fn two_phase(
    first: impl Fn(WorkflowContext) -> futures_util::future::BoxFuture<'static, Result<(), Error>>
    + Send
    + Sync
    + 'static,
) -> Advance {
    Arc::new(move |checkpoint: Value, ctx: WorkflowContext| {
        let saved = checkpoint["saved"]
            .as_object()
            .map_or(0, serde_json::Map::len);
        if saved > 0 {
            return Box::pin(async move { ctx.finish(json!({"answer": "ok"})) });
        }
        first(ctx)
    })
}

fn workflow_channel(advance: Advance) -> Channel {
    define_workflow_channel(WorkflowChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![probe_configuration()],
        progress: None,
        initial: Arc::new(|content: &str| Ok(json!({"task": content}))),
        advance,
        read_output: None,
        delegation: None,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        timeout_ms: None,
    })
    .unwrap()
    .into()
}

fn loop_channel(advance: Advance) -> Channel {
    define_loop_channel(LoopChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "tick".into(),
        version: "1".into(),
        interval_ms: 3_600_000,
        configurations: vec![WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            instructions: "Probe.".into(),
            ..Default::default()
        }],
        timeout_ms: None,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        initial: Arc::new(|content: &str| Ok(json!({"task": content}))),
        advance,
        read_output: None,
        delegation: None,
    })
    .unwrap()
    .into()
}

/// 请求一次直接采样并保存正文。
fn sample_request() -> Advance {
    two_phase(|ctx: WorkflowContext| {
        Box::pin(async move {
            let text = ctx.request("probe", "probe", Some("hi")).await?;
            ctx.save(json!({"probe": text}))
        })
    })
}

/// 同一条额度声明的 interactive channel,可选委派。
fn interactive(delegation: Option<Delegation>) -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: PARENT_MARKER.into(),
        delegation,
        ..Default::default()
    })
    .unwrap()
    .into()
}

/// 一个只暴露 `probe` 目标的委派声明。
fn delegation() -> Option<Delegation> {
    Some(
        define_delegation(Delegation {
            max_generation: 1,
            max_children: 2,
            targets: vec![WorkflowConfiguration {
                name: "probe".into(),
                model: "prov/text".into(),
                instructions: CHILD_MARKER.into(),
                end: Some(end_schema()),
                ..Default::default()
            }],
        })
        .unwrap(),
    )
}

// ---- 直接采样:没有 conversation 的归属 --------------------------------

/// generation 输入、workflow 直接请求与 loop 轮都在任何 conversation 之外采样:
/// `owner` 只记发起它的业务输入,不带 turn 与 conversation 键。三者共用同一条
/// 请求冻结链路,只有执行类取值不同。
#[tokio::test]
async fn a_direct_sampling_owns_the_input_alone() {
    // (channel 名, 通道声明, 执行类取值)
    let cases: Vec<(&str, Channel, &str)> = vec![
        (
            "gen",
            define_generation_channel(GenerationChannel {
                name: "gen".into(),
                version: "1".into(),
                model: "prov/text".into(),
                instructions: "Answer briefly.".into(),
                read_output: Some(uppercase()),
                ..Default::default()
            })
            .unwrap()
            .into(),
            "generation",
        ),
        ("flow", workflow_channel(sample_request()), "investigation"),
        ("tick", loop_channel(sample_request()), "loop-round"),
    ];
    for (channel, declaration, origin) in cases {
        let data_dir = TempDir::new(&format!("attribution-{channel}"));
        let protocol = RouterProtocol::new(&[("", vec![fixed(text_result("sampled"))])]);
        let server = assemble(data_dir.path(), vec![declaration], protocol);
        let session = open(&server, channel).await;
        completed(&session, "r1", "go").await;
        assert_eq!(
            only_attribution(&requests(data_dir.path(), channel, &session)),
            (
                json!(origin),
                json!("answer"),
                json!({"submissionId": "r1"})
            ),
            "{channel} 的直接采样不带 turn 与 conversation"
        );
    }
}

// ---- conversation 内采样:带上本对话的 turn 与记录键 --------------------

/// interactive 主 turn 与 workflow 调查轮都记自己的 turn 与对话记录键。
///
/// 主 turn 归本输入加主 conversation,两条输入互不串入;调查轮归同一业务输入
/// 但对话键是调查自己的记录 id。
#[tokio::test]
async fn a_conversation_sampling_names_its_turn_and_conversation() {
    let data_dir = TempDir::new("attribution-turn");
    let protocol = RouterProtocol::new(&[(
        "",
        vec![fixed(text_result("one")), fixed(text_result("two"))],
    )]);
    let server = assemble(data_dir.path(), vec![interactive(None)], protocol.clone());
    let session = open(&server, "chat").await;
    completed(&session, "r1", "one").await;
    completed(&session, "r2", "two").await;
    let committed = requests(data_dir.path(), "chat", &session);
    assert_eq!(committed.len(), 2);
    // 请求引用是随机 id,按 owner 认领各自那一条,不依赖提交次序。
    for request_id in ["r1", "r2"] {
        let owned = committed
            .iter()
            .filter(|(_, record)| record["owner"]["submissionId"] == json!(request_id))
            .collect::<Vec<_>>();
        assert_eq!(owned.len(), 1, "{request_id} 应恰好拥有一个请求");
        assert_eq!(
            attribution_of(&owned[0].1),
            (
                json!("interactive-turn"),
                json!("answer"),
                json!({
                    "submissionId": request_id,
                    "turnId": turn_of(data_dir.path(), "chat", &session, request_id),
                    "conversationKey": "conversation:main",
                })
            )
        );
    }
    assert_eq!(protocol.calls(), 2);

    let data_dir = TempDir::new("attribution-investigation");
    let protocol = RouterProtocol::new(&[(
        "",
        vec![fixed(tool_result(&[("end", r#"{"answer": "found"}"#)]))],
    )]);
    let server = assemble(
        data_dir.path(),
        vec![workflow_channel(two_phase(|ctx: WorkflowContext| {
            Box::pin(async move {
                let found = ctx.investigate("lookup", "probe", Some("find it")).await?;
                ctx.save(json!({"found": found}))
            })
        }))],
        protocol,
    );
    let session = open(&server, "flow").await;
    completed(&session, "r1", "go").await;
    let investigation = records(
        data_dir.path(),
        "flow",
        &session,
        "conversation:investigation:",
    );
    assert_eq!(investigation.len(), 1);
    let (key, conversation) = &investigation[0];
    assert_eq!(
        only_attribution(&requests(data_dir.path(), "flow", &session)),
        (
            json!("investigation"),
            json!("answer"),
            json!({
                "submissionId": "r1",
                "turnId": conversation["turnId"],
                "conversationKey": key,
            })
        )
    );
}

// ---- 委派后代:child 自身份与一次问答 -----------------------------------

/// child 的采样沿创建链归父业务输入,执行类带 `child-` 前缀、owner 用 child
/// 自己的 turn 与记录键;`conversation_message` 的 ask 采样用目标模型与目标
/// 历史,但归发送方 input 与发送方 conversation,角色记 `ask`。
#[tokio::test]
async fn a_child_and_an_ask_keep_the_asking_side_attribution() {
    let data_dir = TempDir::new("attribution-delegation");
    let parent = vec![
        fixed(tool_result(&[(
            "conversation_create",
            &json!({"key": "a", "target": "probe", "material": "find it"}).to_string(),
        )])),
        fixed(tool_result(&[(
            "conversation_observe",
            r#"{"wait": true}"#,
        )])),
        // ask 的 conversationId 来自本次请求历史里的创建回执。
        built(|request: &Value| {
            tool_result(&[(
                "conversation_message",
                &json!({
                    "mode": "ask",
                    "conversationId": last_created_id(request),
                    "content": "status?",
                })
                .to_string(),
            )])
        }),
        fixed(text_result("done")),
    ];
    let child = vec![fixed(tool_result(&[("end", r#"{"answer": "found"}"#)]))];
    let protocol = RouterProtocol::new(&[(PARENT_MARKER, parent), (CHILD_MARKER, child)]);
    let server = assemble(
        data_dir.path(),
        vec![interactive(delegation())],
        protocol.clone(),
    );
    let session = open(&server, "chat").await;
    completed(&session, "r1", "go").await;

    let committed = requests(data_dir.path(), "chat", &session);
    let (child_key, child_conversation) =
        records(data_dir.path(), "chat", &session, "conversation:child:")[0].clone();
    let turn_id = turn_of(data_dir.path(), "chat", &session, "r1");
    let main_round = (
        json!("interactive-turn"),
        json!("answer"),
        json!({"submissionId": "r1", "turnId": turn_id, "conversationKey": "conversation:main"}),
    );
    // child 自身份发起的采样只有一条,且沿创建链归同一业务输入。
    assert_eq!(
        committed
            .iter()
            .map(|(_, record)| attribution_of(record))
            .filter(|(origin, _, _)| origin != &json!("interactive-turn"))
            .collect::<Vec<_>>(),
        vec![(
            json!("child-interactive"),
            json!("answer"),
            json!({
                "submissionId": "r1",
                "turnId": child_conversation["turnId"],
                "conversationKey": child_key,
            }),
        )]
    );
    // ask 恰好一条:角色是 ask,归属仍是发送方输入与主 conversation。
    let asks = committed
        .iter()
        .filter(|(_, record)| record["purpose"] == json!("ask"))
        .collect::<Vec<_>>();
    assert_eq!(asks.len(), 1);
    assert_eq!(
        attribution_of(&asks[0].1),
        (
            json!("interactive-turn"),
            json!("ask"),
            json!({"submissionId": "r1", "turnId": turn_id, "conversationKey": "conversation:main"})
        )
    );
    // 其余主 turn 轮次(create / observe / ask 调用的结果 / 收束)都归本输入与
    // 主 conversation。
    let main_rounds = committed
        .iter()
        .filter(|(_, record)| record["origin"] == json!("interactive-turn"))
        .filter(|(_, record)| record["purpose"] == json!("answer"))
        .collect::<Vec<_>>();
    assert_eq!(main_rounds.len(), 4, "主 turn 四轮各冻结一条请求");
    for (_, record) in main_rounds {
        assert_eq!(attribution_of(record), main_round);
    }
    assert_eq!(
        protocol.calls(),
        committed.len(),
        "每次采样恰好一条请求记录"
    );
}
