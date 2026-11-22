//! 实现指纹与显式 rebind(session-service C 项)。
//!
//! 全部经 `AgentServer`/`Session` 的真实公开入口驱动,逐 Scenario 对齐
//! `python/tests/test_session_rebind.py` 的十项:创建即绑定(初始批原子首存)、
//! 视图 `implementation:{boundHash,availableHash,compatible}`、哈希只随本
//! channel 的声明冻结面变化(无关 channel 变化不破坏兼容)、恢复实现门
//! (漂移拒绝续行——settle 段照常收尾,查询与通用取消不受影响)、
//! `rebind_session` 的 configure 三态、`{branchId, head}` 与部署标识确认
//! (stale-branch/implementation-mismatch 409)、静止判据(session-busy 409,
//! 不隐式取消)、interactive-only kind 门、成功后旧事实逐字节不变而新输入用
//! 新绑定,以及同参幂等零追加与冷 session 重绑(不进 registry)。
//!
//! 语言差异:①Rust 的 rebind 入口是 SDK 方法,`implementationHash` 参数类型
//! 已由 `&str` 固定,只保留空串这一种非法形状(None/42 在类型层不可表达);
//! ②registry 是私有的,"冷 rebind 不进 registry" 用它的可观察后果断言
//! (rebind 直接在磁盘日志上成功,不经 open;随后显式 open 正常冷加载);
//! ③忙碌断言用公开投影(find_input/view)代替日志内部字段。

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, CancelOptions, Decision, GenerationChannel,
    InteractiveChannel, LoopChannel, ModelStream, Protocol, ReadOutput, Replay, ServerOptions,
    ToolDefinition, WorkflowChannel, WorkflowConfiguration, WorkflowContext,
    define_generation_channel, define_interactive_channel, define_loop_channel, define_tool,
    define_workflow_channel,
};
use tokio::sync::{Notify, watch};
use uuid::Uuid;

/// 一份与任何部署都不相等的旧绑定哈希:手写漂移日志用。
const OUTDATED: &str = "0000000000000000000000000000000000000000000000000000000000000000";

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

/// 立即完成的协议替身:可配置正文并计数(等同 Python FakeProtocol)。
struct FakeProtocol {
    calls: AtomicUsize,
    text: String,
}

impl FakeProtocol {
    fn new() -> Self {
        Self::with_text("answer")
    }

    fn with_text(text: &str) -> Self {
        Self {
            calls: AtomicUsize::new(0),
            text: text.to_owned(),
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Protocol for FakeProtocol {
    async fn stream(&self, _request: Value) -> Result<ModelStream, solaris_agent::Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let result = json!({"type": "result", "text": self.text, "stop": "stop"});
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

/// 挂起直到测试放行的协议替身(等同 Python PendingProtocol)。
struct PendingProtocol {
    started: Arc<Notify>,
    cancelled: Arc<AtomicBool>,
    release_tx: watch::Sender<bool>,
    release_rx: watch::Receiver<bool>,
}

impl PendingProtocol {
    fn new() -> Arc<Self> {
        let (release_tx, release_rx) = watch::channel(false);
        Arc::new(Self {
            started: Arc::new(Notify::new()),
            cancelled: Arc::new(AtomicBool::new(false)),
            release_tx,
            release_rx,
        })
    }

    fn cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    fn release(&self) {
        let _ = self.release_tx.send(true);
    }

    async fn wait_started(&self) {
        tokio::time::timeout(std::time::Duration::from_secs(5), self.started.notified())
            .await
            .unwrap();
    }
}

#[async_trait]
impl Protocol for PendingProtocol {
    async fn stream(&self, _request: Value) -> Result<ModelStream, solaris_agent::Error> {
        let started = Arc::clone(&self.started);
        let cancelled = Arc::clone(&self.cancelled);
        let mut release = self.release_rx.clone();
        Ok(Box::pin(futures_util::stream::once(async move {
            /// 流被丢弃(取消/期限/关闭)时,provider 即观察到断开。
            struct Disconnected(Arc<AtomicBool>);
            impl Drop for Disconnected {
                fn drop(&mut self) {
                    self.0.store(true, Ordering::SeqCst);
                }
            }
            let _disconnected = Disconnected(cancelled);
            started.notify_one();
            while !*release.borrow_and_update() {
                if release.changed().await.is_err() {
                    break;
                }
            }
            Ok(json!({"type": "result", "text": "late", "stop": "stop"}))
        })))
    }
}

/// 宿主授权裁决的记录:动作序列与按动作的覆写(等同 Python 的 actions/decisions)。
#[derive(Default)]
struct Policy {
    actions: Vec<String>,
    decisions: std::collections::HashMap<String, Decision>,
}

fn policy() -> (Arc<Mutex<Policy>>, Authorize) {
    let state = Arc::new(Mutex::new(Policy::default()));
    let authorize: Authorize = {
        let state = Arc::clone(&state);
        Arc::new(move |access: &Value| {
            let mut policy = state.lock().unwrap();
            policy
                .actions
                .push(access["action"].as_str().unwrap_or_default().to_owned());
            *policy
                .decisions
                .get(access["action"].as_str().unwrap_or_default())
                .unwrap_or(&Decision::Allow)
        })
    };
    (state, authorize)
}

fn actions(state: &Arc<Mutex<Policy>>) -> Vec<String> {
    state.lock().unwrap().actions.clone()
}

fn clear_actions(state: &Arc<Mutex<Policy>>) {
    state.lock().unwrap().actions.clear();
}

fn set_decision(state: &Arc<Mutex<Policy>>, action: &str, decision: Decision) {
    state
        .lock()
        .unwrap()
        .decisions
        .insert(action.to_owned(), decision);
}

fn clear_decision(state: &Arc<Mutex<Policy>>, action: &str) {
    state.lock().unwrap().decisions.remove(action);
}

fn generation_channel(name: &str, instructions: &str) -> GenerationChannel {
    GenerationChannel {
        name: name.into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: instructions.into(),
        read_output: Some(uppercase()),
        ..Default::default()
    }
}

/// 把正文转大写的输出校验(gen 用;chat 与 Python 同形,无输出校验)。
fn uppercase() -> ReadOutput {
    Arc::new(|text: &str, _content: &Value| Ok(json!({"text": text.to_uppercase()})))
}

fn chat_channel(instructions: &str) -> InteractiveChannel {
    InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: instructions.into(),
        ..Default::default()
    }
}

fn options(
    data_dir: &Path,
    channels: Vec<solaris_agent::Channel>,
    protocol: Arc<dyn Protocol>,
    authorize: Authorize,
) -> ServerOptions {
    ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels,
        providers: vec![provider()],
        authorize,
        resolve_credential: Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into())),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    }
}

fn make_server_with(
    data_dir: &Path,
    channels: Vec<solaris_agent::Channel>,
    protocol: Arc<dyn Protocol>,
    authorize: Authorize,
) -> AgentServer {
    AgentServer::create(options(data_dir, channels, protocol, authorize)).unwrap()
}

fn chat_server(data_dir: &Path, protocol: Arc<dyn Protocol>, authorize: Authorize) -> AgentServer {
    make_server_with(
        data_dir,
        vec![
            define_interactive_channel(chat_channel("Chat briefly."))
                .unwrap()
                .into(),
        ],
        protocol,
        authorize,
    )
}

fn probe_tool(name: &str) -> ToolDefinition {
    define_tool(ToolDefinition {
        name: name.into(),
        description: name.into(),
        parameters: json!({"type": "object", "properties": {}}),
        parse: None,
        execute: Arc::new(|_context: Value| {
            Box::pin(async { Ok(json!({})) })
                as BoxFuture<'static, Result<Value, solaris_agent::Error>>
        }),
        to_model: None,
        sources: vec!["probe".into()],
        replay: Replay::Unsafe,
    })
    .unwrap()
}

fn registered_probes() -> Vec<ToolDefinition> {
    vec![probe_tool("alpha"), probe_tool("beta")]
}

fn named_configuration(name: &str, tools: &[&str]) -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: name.into(),
        model: "prov/text".into(),
        instructions: "Investigate.".into(),
        tools: Some(tools.iter().map(|tool| (*tool).to_owned()).collect()),
        end: Some(json!({"type": "object"})),
        ..Default::default()
    }
}

/// interactive、workflow、loop 用同一组声明工具名。后两者的名字在配置上。
fn channels_declaring(tools: &[&str]) -> Vec<solaris_agent::Channel> {
    let initial: solaris_agent::Initial = Arc::new(|content: &str| Ok(json!(content)));
    let advance: Advance = Arc::new(|_state: Value, _context: WorkflowContext| {
        Box::pin(async { Ok(()) }) as BoxFuture<'static, Result<(), solaris_agent::Error>>
    });
    let names: Vec<String> = tools.iter().map(|tool| (*tool).to_owned()).collect();
    vec![
        define_interactive_channel(InteractiveChannel {
            tools: Some(names),
            ..chat_channel("Chat briefly.")
        })
        .unwrap()
        .into(),
        define_workflow_channel(WorkflowChannel {
            recall: None,
            knowledge: Default::default(),
            configuration: None,
            configuration_declaration: Default::default(),
            name: "flow".into(),
            version: "1".into(),
            configurations: vec![named_configuration("main", tools)],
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
            configurations: vec![named_configuration("round", tools)],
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
    ]
}

fn server_declaring(data_dir: &Path, tools: &[&str]) -> AgentServer {
    let mut options = options(
        data_dir,
        channels_declaring(tools),
        Arc::new(FakeProtocol::new()),
        Arc::new(|_| Decision::Allow),
    );
    options.registered_tools = registered_probes();
    AgentServer::create(options).unwrap()
}

fn journal_path(data_dir: &Path, session_id: &str, channel: &str) -> PathBuf {
    data_dir.join(channel).join(format!("{session_id}.jsonl"))
}

fn journal_bytes(data_dir: &Path, session_id: &str, channel: &str) -> Vec<u8> {
    std::fs::read(journal_path(data_dir, session_id, channel)).unwrap()
}

fn journal_lines(data_dir: &Path, session_id: &str, channel: &str) -> Vec<Value> {
    String::from_utf8(journal_bytes(data_dir, session_id, channel))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// 日志里 `binding` 记录的全部已提交 revision:初始快照与每次重绑的追加。
fn binding_versions(data_dir: &Path, session_id: &str, channel: &str) -> Vec<Value> {
    journal_lines(data_dir, session_id, channel)
        .iter()
        .flat_map(|line| line["changes"].as_array().cloned().unwrap_or_default())
        .filter(|change| change["id"] == "binding")
        .map(|change| change["value"].clone())
        .collect()
}

fn saved_stop(data_dir: &Path, session_id: &str, channel: &str) -> Option<Value> {
    journal_lines(data_dir, session_id, channel)
        .iter()
        .flat_map(|line| line["changes"].as_array().cloned().unwrap_or_default())
        .find(|change| change["id"] == "stop")
        .map(|change| change["value"].clone())
}

/// 手写一份崩溃残留的 generation 日志:绑定 OUTDATED,输入已接纳未收尾。
fn write_drifted_interrupted(data_dir: &Path, session_id: &str, deadline: Option<&str>) {
    let path = journal_path(data_dir, session_id, "gen");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let mut input = json!({
        "requestId": "r1",
        "content": "hello",
        "status": "accepted",
        "acceptedAt": "2026-01-01T00:00:01Z",
    });
    if let Some(deadline) = deadline {
        input["deadlineAt"] = json!(deadline);
    }
    let lines = [
        json!({"version": 1, "seq": 1, "changes": [{"id": "session", "value": {
            "sessionId": session_id, "channel": "gen", "kind": "generation",
            "contentVersion": "1", "createdAt": "2026-01-01T00:00:00Z"}}]}),
        json!({"version": 1, "seq": 2, "changes": [{"id": "binding", "value": {
            "boundHash": OUTDATED, "availableHash": OUTDATED,
            "boundAt": "2026-01-01T00:00:00Z"}}]}),
        json!({"version": 1, "seq": 3, "changes": [{"id": "input:r1", "value": input}]}),
    ];
    std::fs::write(
        &path,
        lines
            .iter()
            .map(|line| format!("{}\n", serde_json::to_string(line).unwrap()))
            .collect::<String>(),
    )
    .unwrap();
}

fn expect_error<T>(result: Result<T, solaris_agent::Error>) -> (String, u16) {
    match result {
        Ok(_) => panic!("expected a service error"),
        Err(error) => (error.code, error.status),
    }
}

// ---- 视图三元组、初始批原子首存与哈希重启稳定 -------------------------------

#[tokio::test]
async fn view_triple_and_hash_restart_stability() {
    let data_dir = tempfile::tempdir().unwrap();
    let server = chat_server(
        data_dir.path(),
        Arc::new(FakeProtocol::new()),
        Arc::new(|_| Decision::Allow),
    );
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &sid, principal(), None)
        .await
        .unwrap();
    let implementation = session.view().unwrap()["implementation"].clone();
    // 创建时的绑定:bound 即当时部署,视图三元组恒在且兼容。
    assert_eq!(implementation["boundHash"], implementation["availableHash"]);
    assert_eq!(implementation["compatible"], json!(true));
    let available = implementation["availableHash"].as_str().unwrap().to_owned();
    // 初始批原子首存:binding 记录与 session 身份同一批提交。
    let first_batch = &journal_lines(data_dir.path(), &sid, "chat")[0];
    let saved = first_batch["changes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|change| change["id"] == "binding")
        .unwrap()["value"]
        .clone();
    assert_eq!(saved["boundHash"], available);
    assert_eq!(saved["availableHash"], available);
    assert!(saved["boundAt"].is_string());
    // 同 channel 的两个 session 共享同一部署标识。
    let other = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    assert_eq!(
        other.view().unwrap()["implementation"]["availableHash"],
        available
    );
    server.close().await;

    // 同声明重启:哈希逐字节稳定,冷开仍兼容。
    let server = chat_server(
        data_dir.path(),
        Arc::new(FakeProtocol::new()),
        Arc::new(|_| Decision::Allow),
    );
    let reopened = server
        .open_session("chat", &sid, principal())
        .await
        .unwrap();
    let implementation = reopened.view().unwrap()["implementation"].clone();
    assert_eq!(implementation["availableHash"], available);
    assert_eq!(implementation["boundHash"], available);
    assert_eq!(implementation["compatible"], json!(true));
    server.close().await;

    // 哈希输入随声明变化:改 instructions 即得不同 availableHash。
    let server = make_server_with(
        data_dir.path(),
        vec![
            define_interactive_channel(chat_channel("Chat v2."))
                .unwrap()
                .into(),
        ],
        Arc::new(FakeProtocol::new()),
        Arc::new(|_| Decision::Allow),
    );
    let reopened = server
        .open_session("chat", &sid, principal())
        .await
        .unwrap();
    let implementation = reopened.view().unwrap()["implementation"].clone();
    assert_ne!(implementation["availableHash"], available);
    assert_eq!(implementation["boundHash"], available);
    assert_eq!(implementation["compatible"], json!(false));
    server.close().await;
}

// ---- 其他 channel 的实现发生变化 ---------------------------------------------

#[tokio::test]
async fn unrelated_channel_change_does_not_break_compatibility() {
    let data_dir = tempfile::tempdir().unwrap();
    let channels = || {
        vec![
            define_generation_channel(generation_channel("gen", "Answer."))
                .unwrap()
                .into(),
            define_generation_channel(generation_channel("gen-b", "Answer."))
                .unwrap()
                .into(),
        ]
    };
    let server = make_server_with(
        data_dir.path(),
        channels(),
        Arc::new(FakeProtocol::new()),
        Arc::new(|_| Decision::Allow),
    );
    let kept_id = Uuid::new_v4().to_string();
    let drifted_id = Uuid::new_v4().to_string();
    let kept = server
        .create_session("gen", &kept_id, principal(), None)
        .await
        .unwrap();
    let drifted = server
        .create_session("gen-b", &drifted_id, principal(), None)
        .await
        .unwrap();
    let kept_hash = kept.view().unwrap()["implementation"]["availableHash"].clone();
    let drifted_old = drifted.view().unwrap()["implementation"]["availableHash"].clone();
    server.close().await;

    // 只有 gen-b 的声明变化;gen 与装配其余保持原样。
    let server = make_server_with(
        data_dir.path(),
        vec![
            define_generation_channel(generation_channel("gen", "Answer."))
                .unwrap()
                .into(),
            define_generation_channel(generation_channel("gen-b", "Answer v2."))
                .unwrap()
                .into(),
        ],
        Arc::new(FakeProtocol::new()),
        Arc::new(|_| Decision::Allow),
    );
    let kept = server
        .open_session("gen", &kept_id, principal())
        .await
        .unwrap();
    let drifted = server
        .open_session("gen-b", &drifted_id, principal())
        .await
        .unwrap();
    // 无关 channel 变化不触发:gen 的标识与兼容性不变,恢复照常。
    let implementation = kept.view().unwrap()["implementation"].clone();
    assert_eq!(implementation["availableHash"], kept_hash);
    assert_eq!(implementation["compatible"], json!(true));
    assert!(!kept.recover().unwrap());
    // 依赖实现变化:仅该 channel 自己的 session 判不兼容。
    let implementation = drifted.view().unwrap()["implementation"].clone();
    assert_ne!(implementation["availableHash"], drifted_old);
    assert_eq!(implementation["boundHash"], drifted_old);
    assert_eq!(implementation["compatible"], json!(false));
    let error = expect_error(drifted.recover());
    assert_eq!(
        (error.0.as_str(), error.1),
        ("implementation-incompatible", 409)
    );
    server.close().await;
}

// ---- 漂移下查询/取消照常、恢复拒绝 -------------------------------------------

#[tokio::test]
async fn recovery_refuses_under_drift_query_cancel_work() {
    let data_dir = tempfile::tempdir().unwrap();
    let protocol = Arc::new(FakeProtocol::with_text("must-not-run"));
    let (policy, authorize) = policy();
    let channels = vec![
        define_generation_channel(generation_channel("gen", "Answer."))
            .unwrap()
            .into(),
        define_interactive_channel(chat_channel("Chat briefly."))
            .unwrap()
            .into(),
    ];
    let server = make_server_with(data_dir.path(), channels, protocol.clone(), authorize);
    let probe = server
        .create_session("gen", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let available = probe.view().unwrap()["implementation"]["availableHash"]
        .as_str()
        .unwrap()
        .to_owned();
    let sid = Uuid::new_v4().to_string();
    write_drifted_interrupted(data_dir.path(), &sid, None);
    let session = server.open_session("gen", &sid, principal()).await.unwrap();
    // 查询照常:视图读取不因漂移拒绝,三元组如实反映漂移。
    assert_eq!(
        session.view().unwrap()["implementation"],
        json!({"boundHash": OUTDATED, "availableHash": available, "compatible": false})
    );
    assert_eq!(session.view().unwrap()["status"], "accepted");
    // 通用取消照常:停止决定照常提交,provider 零调用(先于任何恢复尝试)。
    session.cancel(CancelOptions::default()).await.unwrap();
    assert!(saved_stop(data_dir.path(), &sid, "gen").is_some());
    assert_eq!(protocol.calls(), 0);
    // 恢复拒绝:实现门先于 execute 门,零续行;漂移未解除前保持拒绝。
    clear_actions(&policy);
    let error = expect_error(session.recover());
    assert_eq!(
        (error.0.as_str(), error.1),
        ("implementation-incompatible", 409)
    );
    assert!(!actions(&policy).contains(&"execute".to_owned()));
    let error = expect_error(session.recover());
    assert_eq!(error.0, "implementation-incompatible");
    server.close().await;
}

// ---- 恢复先按共享停止顺序收尾到期中断 ---------------------------------------

#[tokio::test]
async fn recovery_settles_expired_interruption_before_refusing() {
    let data_dir = tempfile::tempdir().unwrap();
    let protocol = Arc::new(FakeProtocol::with_text("must-not-run"));
    let (policy, authorize) = policy();
    let server = make_server_with(
        data_dir.path(),
        vec![
            define_generation_channel(generation_channel("gen", "Answer."))
                .unwrap()
                .into(),
        ],
        protocol,
        authorize,
    );
    // 期限远在过去:崩溃前已成立,按 deadline 终态判定(优先序 3)。
    let sid = Uuid::new_v4().to_string();
    write_drifted_interrupted(data_dir.path(), &sid, Some("2020-01-01T00:00:02Z"));
    let session = server.open_session("gen", &sid, principal()).await.unwrap();
    clear_actions(&policy);
    // 幂等命中原句柄(Python 的 _submissions["r1"]);先按共享停止顺序收尾
    // 已到期的中断(deadline 终态),再抛实现门。
    let handle = session.submit("r1", "hello").unwrap();
    let error = expect_error(session.recover());
    assert_eq!(
        (error.0.as_str(), error.1),
        ("implementation-incompatible", 409)
    );
    assert_eq!(
        handle.wait().await,
        json!({"status": "failed", "code": "deadline"})
    );
    assert!(!actions(&policy).contains(&"execute".to_owned()));
    server.close().await;
}

// ---- configure 授权三态 ------------------------------------------------------

#[tokio::test]
async fn rebind_configure_authorization_three_states() {
    let data_dir = tempfile::tempdir().unwrap();
    let (policy, authorize) = policy();
    let server = chat_server(
        data_dir.path(),
        Arc::new(FakeProtocol::new()),
        Arc::clone(&authorize),
    );
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &sid, principal(), None)
        .await
        .unwrap();
    let branch = session.view().unwrap()["branch"].clone();
    server.close().await;
    // 依赖实现变化:新部署产生漂移。
    let server = make_server_with(
        data_dir.path(),
        vec![
            define_interactive_channel(chat_channel("Chat v2."))
                .unwrap()
                .into(),
        ],
        Arc::new(FakeProtocol::new()),
        authorize,
    );
    let session = server
        .open_session("chat", &sid, principal())
        .await
        .unwrap();
    let available = session.view().unwrap()["implementation"]["availableHash"]
        .as_str()
        .unwrap()
        .to_owned();
    for (decision, code, status) in [
        (Decision::Deny, "forbidden", 403u16),
        (Decision::Unknown, "authorization-unavailable", 503),
    ] {
        set_decision(&policy, "configure", decision);
        let before = journal_bytes(data_dir.path(), &sid, "chat");
        let error = expect_error(server.rebind_session("chat", &sid, &branch, &available));
        assert_eq!((error.0.as_str(), error.1), (code, status));
        clear_decision(&policy, "configure");
        // 拒绝/不明零追加,绑定保持漂移。
        assert_eq!(journal_bytes(data_dir.path(), &sid, "chat"), before);
        assert_eq!(
            session.view().unwrap()["implementation"]["compatible"],
            json!(false)
        );
    }
    // 放行:追加绑定快照,视图转为兼容;configure 恰好一次回调。
    clear_actions(&policy);
    let view = server
        .rebind_session("chat", &sid, &branch, &available)
        .unwrap();
    assert_eq!(actions(&policy), ["configure"]);
    assert_eq!(view["implementation"]["compatible"], json!(true));
    assert_eq!(view["implementation"]["boundHash"], available);
    assert_eq!(binding_versions(data_dir.path(), &sid, "chat").len(), 2);
    server.close().await;
}

// ---- 分支头与部署标识确认拒绝 ------------------------------------------------

#[tokio::test]
async fn rebind_head_and_hash_conflicts_refuse() {
    let data_dir = tempfile::tempdir().unwrap();
    let server = chat_server(
        data_dir.path(),
        Arc::new(FakeProtocol::new()),
        Arc::new(|_| Decision::Allow),
    );
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &sid, principal(), None)
        .await
        .unwrap();
    let branch = session.view().unwrap()["branch"].clone();
    server.close().await;
    let server = make_server_with(
        data_dir.path(),
        vec![
            define_interactive_channel(chat_channel("Chat v2."))
                .unwrap()
                .into(),
        ],
        Arc::new(FakeProtocol::new()),
        Arc::new(|_| Decision::Allow),
    );
    let session = server
        .open_session("chat", &sid, principal())
        .await
        .unwrap();
    let available = session.view().unwrap()["implementation"]["availableHash"]
        .as_str()
        .unwrap()
        .to_owned();
    let before = journal_bytes(data_dir.path(), &sid, "chat");
    // 分支头不匹配(过时 head / 未知 branch):409,零追加。
    let stale = json!({"branchId": branch["branchId"], "head": "stale-node"});
    let unknown = json!({"branchId": "no-such-branch", "head": branch["head"]});
    for head in [&stale, &unknown] {
        let error = expect_error(server.rebind_session("chat", &sid, head, &available));
        assert_eq!((error.0.as_str(), error.1), ("stale-branch", 409));
    }
    // 部署标识不匹配:409,零追加。
    let error = expect_error(server.rebind_session("chat", &sid, &branch, "f".repeat(64).as_str()));
    assert_eq!(
        (error.0.as_str(), error.1),
        ("implementation-mismatch", 409)
    );
    // 请求形状非法:400,零追加(空 branchId/head 沿既有身份校验各自的 400 码)。
    let missing_head = json!({"branchId": branch["branchId"]});
    let extra_field = json!({"branchId": branch["branchId"], "head": branch["head"], "extra": 1});
    let empty_branch = json!({"branchId": "", "head": branch["head"]});
    let empty_head = json!({"branchId": branch["branchId"], "head": ""});
    for (bad, code) in [
        (json!(null), "invalid-input"),
        (json!({}), "invalid-input"),
        (missing_head.clone(), "invalid-input"),
        (extra_field.clone(), "invalid-input"),
        (empty_branch.clone(), "invalid-branch-id"),
        (empty_head.clone(), "invalid-head"),
    ] {
        let error = expect_error(server.rebind_session("chat", &sid, &bad, &available));
        assert_eq!((error.0.as_str(), error.1), (code, 400), "{bad}");
    }
    // 部署标识形状非法:400(&str 类型已排除非字符串,只余空串)。
    let error = expect_error(server.rebind_session("chat", &sid, &branch, ""));
    assert_eq!((error.0.as_str(), error.1), ("invalid-input", 400));
    // 全部拒绝零追加,绑定保持漂移。
    assert_eq!(journal_bytes(data_dir.path(), &sid, "chat"), before);
    assert_eq!(
        session.view().unwrap()["implementation"]["compatible"],
        json!(false)
    );
    server.close().await;
}

// ---- 忙碌拒绝且不隐式取消 -----------------------------------------------------

#[tokio::test]
async fn rebind_busy_refuses_without_implicit_cancel() {
    let data_dir = tempfile::tempdir().unwrap();
    let protocol = PendingProtocol::new();
    let server = chat_server(
        data_dir.path(),
        protocol.clone(),
        Arc::new(|_| Decision::Allow),
    );
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &sid, principal(), None)
        .await
        .unwrap();
    let available = session.view().unwrap()["implementation"]["availableHash"]
        .as_str()
        .unwrap()
        .to_owned();
    let owner = session.submit("o1", "q").unwrap();
    protocol.wait_started().await;
    // 接纳批推进了分支头,按当前标记确认。
    let branch = session.view().unwrap()["branch"].clone();
    // 在途 turn:409,不隐式取消、不等待、不迁移。
    let error = expect_error(server.rebind_session("chat", &sid, &branch, &available));
    assert_eq!((error.0.as_str(), error.1), ("session-busy", 409));
    assert!(!protocol.cancelled());
    assert!(saved_stop(data_dir.path(), &sid, "chat").is_none());
    // 公开 status 由开放 turn 派生:在途工作未被 rebind 打扰。
    assert_eq!(session.view().unwrap()["status"], "running");
    // 排队输入同样忙碌(接纳批推进了分支头,按当前标记确认)。
    let queued = session.submit("q1", "hint").unwrap();
    assert_eq!(
        session.find_input("q1").unwrap().unwrap()["delivery"],
        "queued"
    );
    let branch = session.view().unwrap()["branch"].clone();
    let error = expect_error(server.rebind_session("chat", &sid, &branch, &available));
    assert_eq!(error.0, "session-busy");
    assert_eq!(
        session.find_input("q1").unwrap().unwrap()["delivery"],
        "queued"
    );
    protocol.release();
    assert_eq!(
        owner.wait().await,
        json!({"status": "completed", "output": "late"})
    );
    assert_eq!(queued.wait().await["status"], "completed");
    server.close().await;

    // 静止后(换部署产生漂移):同一确认被接受。
    let server = make_server_with(
        data_dir.path(),
        vec![
            define_interactive_channel(chat_channel("Chat v2."))
                .unwrap()
                .into(),
        ],
        Arc::new(FakeProtocol::new()),
        Arc::new(|_| Decision::Allow),
    );
    let session = server
        .open_session("chat", &sid, principal())
        .await
        .unwrap();
    let branch = session.view().unwrap()["branch"].clone();
    let available = session.view().unwrap()["implementation"]["availableHash"]
        .as_str()
        .unwrap()
        .to_owned();
    let view = server
        .rebind_session("chat", &sid, &branch, &available)
        .unwrap();
    assert_eq!(view["implementation"]["compatible"], json!(true));
    server.close().await;
}

// ---- 仅 interactive,其他 kind unsupported -----------------------------------

#[tokio::test]
async fn rebind_only_interactive_other_kinds_unsupported() {
    let data_dir = tempfile::tempdir().unwrap();
    let (initial, advance) = flow_callbacks();
    let configuration = WorkflowConfiguration {
        name: "main".into(),
        model: "prov/text".into(),
        instructions: "Investigate.".into(),
        end: Some(json!({"type": "object"})),
        ..Default::default()
    };
    let channels = vec![
        define_generation_channel(generation_channel("gen", "Answer."))
            .unwrap()
            .into(),
        define_workflow_channel(WorkflowChannel {
            recall: None,
            knowledge: Default::default(),
            configuration: None,
            configuration_declaration: Default::default(),
            name: "flow".into(),
            version: "1".into(),
            configurations: vec![configuration.clone()],
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            progress: None,
            initial: initial.clone(),
            advance: advance.clone(),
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
        .into(),
    ];
    let server = make_server_with(
        data_dir.path(),
        channels,
        Arc::new(FakeProtocol::new()),
        Arc::new(|_| Decision::Allow),
    );
    let any_head = json!({"branchId": "b", "head": "h"});
    for (channel, directory) in [("gen", "gen"), ("flow", "flow"), ("tick", "tick")] {
        let sid = Uuid::new_v4().to_string();
        server
            .create_session(channel, &sid, principal(), None)
            .await
            .unwrap();
        let before = journal_bytes(data_dir.path(), &sid, directory);
        let error =
            expect_error(server.rebind_session(channel, &sid, &any_head, "f".repeat(64).as_str()));
        // kind 门先于授权:unsupported-capability 400,零 configure 回调,零追加。
        assert_eq!((error.0.as_str(), error.1), ("unsupported-capability", 400));
        assert_eq!(journal_bytes(data_dir.path(), &sid, directory), before);
    }
    server.close().await;
}

fn flow_callbacks() -> (solaris_agent::Initial, Advance) {
    let initial: solaris_agent::Initial = Arc::new(|content: &str| Ok(json!(content)));
    let advance: Advance =
        Arc::new(|_state: Value, _context: WorkflowContext| Box::pin(async { Ok(()) }));
    (initial, advance)
}

// ---- 成功重绑:新输入新绑定,旧事实不变 ---------------------------------------

#[tokio::test]
async fn rebind_success_new_binding_new_inputs_old_facts_unchanged() {
    let data_dir = tempfile::tempdir().unwrap();
    let server = chat_server(
        data_dir.path(),
        Arc::new(FakeProtocol::with_text("old")),
        Arc::new(|_| Decision::Allow),
    );
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &sid, principal(), None)
        .await
        .unwrap();
    let old_available = session.view().unwrap()["implementation"]["availableHash"]
        .as_str()
        .unwrap()
        .to_owned();
    let old_binding = binding_versions(data_dir.path(), &sid, "chat");
    let handle = session.submit("q1", "question").unwrap();
    assert_eq!(
        handle.wait().await,
        json!({"status": "completed", "output": "old"})
    );
    let branch = session.view().unwrap()["branch"].clone();
    let old_history = session.messages(super_message_query()).unwrap();
    let prefix = journal_bytes(data_dir.path(), &sid, "chat");
    server.close().await;

    // 依赖实现变化:新部署下视图判不兼容,历史不变。
    let protocol = Arc::new(FakeProtocol::with_text("new"));
    let server = make_server_with(
        data_dir.path(),
        vec![
            define_interactive_channel(chat_channel("Chat v2."))
                .unwrap()
                .into(),
        ],
        protocol.clone(),
        Arc::new(|_| Decision::Allow),
    );
    let session = server
        .open_session("chat", &sid, principal())
        .await
        .unwrap();
    let new_available = session.view().unwrap()["implementation"]["availableHash"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(new_available, old_available);
    assert_eq!(
        session.view().unwrap()["implementation"]["compatible"],
        json!(false)
    );
    assert_eq!(
        session.messages(super_message_query()).unwrap(),
        old_history
    );
    // 显式 rebind:确认原分支头与当前部署标识。
    let view = server
        .rebind_session("chat", &sid, &branch, &new_available)
        .unwrap();
    assert_eq!(
        view["implementation"],
        json!({"boundHash": new_available, "availableHash": new_available, "compatible": true})
    );
    // rebind 不动分支头、不改既有事实:文件只追加,历史逐字节相同。
    assert_eq!(view["branch"], branch);
    assert_eq!(
        session.messages(super_message_query()).unwrap()["messages"],
        old_history["messages"]
    );
    assert!(journal_bytes(data_dir.path(), &sid, "chat").starts_with(&prefix));
    // 初始绑定记录保留,追加当前部署快照。
    let versions = binding_versions(data_dir.path(), &sid, "chat");
    assert_eq!(versions.len(), 2);
    assert_eq!(versions[0], old_binding[0]);
    assert_eq!(versions[1]["boundHash"], new_available);
    // 之后新接纳的输入用新实现;旧输入事实不变。
    let handle = session.submit("q2", "follow-up").unwrap();
    assert_eq!(
        handle.wait().await,
        json!({"status": "completed", "output": "new"})
    );
    assert_eq!(protocol.calls(), 1);
    let history = session.messages(super_message_query()).unwrap()["messages"]
        .as_array()
        .unwrap()
        .clone();
    assert_eq!(
        history
            .iter()
            .map(|message| message["role"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["user", "assistant", "user", "assistant"]
    );
    assert_eq!(history[2]["content"], "follow-up");
    assert_eq!(history[3]["content"], "new");
    server.close().await;
}

fn super_message_query() -> solaris_agent::MessageQuery {
    solaris_agent::MessageQuery::default()
}

// ---- 幂等重复与冷 session 重绑 ------------------------------------------------

#[tokio::test]
async fn rebind_idempotent_repeat_and_cold_persistence() {
    let data_dir = tempfile::tempdir().unwrap();
    let server = chat_server(
        data_dir.path(),
        Arc::new(FakeProtocol::new()),
        Arc::new(|_| Decision::Allow),
    );
    let live = Uuid::new_v4().to_string();
    let cold_id = Uuid::new_v4().to_string();
    let first = server
        .create_session("chat", &live, principal(), None)
        .await
        .unwrap();
    let cold = server
        .create_session("chat", &cold_id, principal(), None)
        .await
        .unwrap();
    let live_branch = first.view().unwrap()["branch"].clone();
    let cold_branch = cold.view().unwrap()["branch"].clone();
    server.close().await;

    // 换部署:live 冷开(进 registry),cold 保持磁盘日志。
    let server = make_server_with(
        data_dir.path(),
        vec![
            define_interactive_channel(chat_channel("Chat v2."))
                .unwrap()
                .into(),
        ],
        Arc::new(FakeProtocol::new()),
        Arc::new(|_| Decision::Allow),
    );
    let session = server
        .open_session("chat", &live, principal())
        .await
        .unwrap();
    let branch = session.view().unwrap()["branch"].clone();
    let available = session.view().unwrap()["implementation"]["availableHash"]
        .as_str()
        .unwrap()
        .to_owned();
    // 冷 rebind:不经 open,直接在磁盘日志上接受新绑定,不进 registry。
    let view = server
        .rebind_session("chat", &cold_id, &cold_branch, &available)
        .unwrap();
    assert_eq!(view["implementation"]["compatible"], json!(true));
    assert_eq!(view["sessionId"], cold_id);
    assert_eq!(binding_versions(data_dir.path(), &cold_id, "chat").len(), 2);
    // 显式 open 后重开对象与冷日志一致(重绑是持久事实,不是进程内标记)。
    let reopened = server
        .open_session("chat", &cold_id, principal())
        .await
        .unwrap();
    assert_eq!(
        reopened.view().unwrap()["implementation"]["compatible"],
        json!(true)
    );
    let view = server
        .rebind_session("chat", &live, &branch, &available)
        .unwrap();
    assert_eq!(view["implementation"]["compatible"], json!(true));
    let lines_before = journal_lines(data_dir.path(), &live, "chat").len();
    // 幂等:同参重复 rebind 成功且零追加。
    let again = server
        .rebind_session("chat", &live, &branch, &available)
        .unwrap();
    assert_eq!(again["implementation"], view["implementation"]);
    assert_eq!(
        journal_lines(data_dir.path(), &live, "chat").len(),
        lines_before
    );
    // 冷重开保持:绑定已持久,重启后仍兼容。
    server.close().await;
    let server = make_server_with(
        data_dir.path(),
        vec![
            define_interactive_channel(chat_channel("Chat v2."))
                .unwrap()
                .into(),
        ],
        Arc::new(FakeProtocol::new()),
        Arc::new(|_| Decision::Allow),
    );
    let session = server
        .open_session("chat", &live, principal())
        .await
        .unwrap();
    let implementation = session.view().unwrap()["implementation"].clone();
    assert_eq!(implementation["compatible"], json!(true));
    assert_eq!(implementation["boundHash"], available);
    assert_eq!(binding_versions(data_dir.path(), &live, "chat").len(), 2);
    server.close().await;
    let _ = &live_branch;
}

/// 声明工具名才是部署标识。顺序无关;名单变化才让空闲 session 不兼容。
/// workflow/loop 的配置工具与 interactive 的 channel.tools 同一口径。
#[tokio::test]
async fn declared_tool_names_move_the_hash_order_does_not() {
    let data_dir = tempfile::tempdir().unwrap();
    let server = server_declaring(data_dir.path(), &["beta", "alpha"]);
    let ids = [
        ("chat", Uuid::new_v4().to_string()),
        ("flow", Uuid::new_v4().to_string()),
        ("tick", Uuid::new_v4().to_string()),
    ];
    let mut hashes = Vec::new();
    for (channel, id) in &ids {
        let session = server
            .create_session(channel, id, principal(), None)
            .await
            .unwrap();
        hashes.push(session.view().unwrap()["implementation"]["availableHash"].clone());
    }
    server.close().await;

    let server = server_declaring(data_dir.path(), &["alpha", "beta"]);
    for ((channel, id), hash) in ids.iter().zip(&hashes) {
        let session = server.open_session(channel, id, principal()).await.unwrap();
        let implementation = session.view().unwrap()["implementation"].clone();
        assert_eq!(implementation["availableHash"], *hash);
        assert_eq!(implementation["compatible"], json!(true));
        assert!(!session.recover().unwrap());
    }
    server.close().await;

    let server = server_declaring(data_dir.path(), &["alpha"]);
    for ((channel, id), hash) in ids.iter().zip(&hashes) {
        let session = server.open_session(channel, id, principal()).await.unwrap();
        let implementation = session.view().unwrap()["implementation"].clone();
        assert_ne!(implementation["availableHash"], *hash);
        assert_eq!(implementation["boundHash"], *hash);
        assert_eq!(implementation["compatible"], json!(false));
        let error = expect_error(session.recover());
        assert_eq!(
            (error.0.as_str(), error.1),
            ("implementation-incompatible", 409)
        );
    }
    server.close().await;
}

// ---- 重绑清空显式配置层(D2) ----------------------------------------------

/// 声明了公开配置面的 interactive channel:显式层因此可以写入。
fn declared_chat(instructions: &str) -> InteractiveChannel {
    InteractiveChannel {
        configuration: Some(json!({"conversations": {"main": {
            "instructions": {"review": {"label": "Review", "value": "PRIVATE"}},
            "model": ["prov/text"],
            "maxOutputTokens": {"min": 1, "max": 128},
        }}})),
        max_output_tokens: Some(128),
        ..chat_channel(instructions)
    }
}

/// 重绑成功时把显式层清空为 `{}`(回到创建快照的宿主默认),且不移动分支头。
#[tokio::test]
async fn rebind_clears_the_explicit_layer() {
    let data_dir = tempfile::tempdir().unwrap();
    let (_, authorize) = policy();
    let server = make_server_with(
        data_dir.path(),
        vec![
            define_interactive_channel(declared_chat("Chat briefly."))
                .unwrap()
                .into(),
        ],
        Arc::new(FakeProtocol::new()),
        Arc::clone(&authorize),
    );
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &sid, principal(), None)
        .await
        .unwrap();
    let defaults = session.configuration().unwrap()["values"].clone();
    let branch_id = session.configuration().unwrap()["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    session
        .configure(
            &json!({"conversations": {"main": {
                "model": "prov/text", "maxOutputTokens": 32,
            }}}),
            Some(&branch_id),
        )
        .unwrap();
    assert_eq!(
        session.configuration().unwrap()["values"]["conversations"]["main"]["maxOutputTokens"],
        32
    );
    server.close().await;

    // 换部署:声明漂移,但创建快照与已保存的显式层都还在。
    let server = make_server_with(
        data_dir.path(),
        vec![
            define_interactive_channel(declared_chat("Chat v2."))
                .unwrap()
                .into(),
        ],
        Arc::new(FakeProtocol::new()),
        authorize,
    );
    let session = server
        .open_session("chat", &sid, principal())
        .await
        .unwrap();
    assert_eq!(
        session.view().unwrap()["implementation"]["compatible"],
        json!(false)
    );
    assert_eq!(
        session.configuration().unwrap()["values"]["conversations"]["main"]["maxOutputTokens"],
        32
    );
    let head = session.view().unwrap()["branch"].clone();
    let available = session.view().unwrap()["implementation"]["availableHash"].clone();
    server
        .rebind_session("chat", &sid, &head, available.as_str().unwrap())
        .unwrap();
    assert_eq!(session.view().unwrap()["branch"], head);
    assert_eq!(session.configuration().unwrap()["values"], defaults);
    let records: std::collections::BTreeMap<String, Value> =
        journal_lines(data_dir.path(), &sid, "chat")
            .iter()
            .flat_map(|line| line["changes"].as_array().cloned().unwrap_or_default())
            .filter_map(|change| Some((change["id"].as_str()?.to_owned(), change["value"].clone())))
            .collect();
    assert_eq!(records["configuration"], json!({}));
    assert_eq!(records[&format!("configuration:{branch_id}")], json!({}));
    let batch = journal_lines(data_dir.path(), &sid, "chat")
        .last()
        .cloned()
        .unwrap();
    let changes = batch["changes"].as_array().cloned().unwrap_or_default();
    let ids: Vec<&str> = changes
        .iter()
        .filter_map(|change| change["id"].as_str())
        .collect();
    assert!(ids.contains(&"binding") && ids.contains(&"configuration"));
    let stored = |id: &str| {
        changes
            .iter()
            .find(|change| change["id"].as_str() == Some(id))
            .map(|change| change["value"].clone())
            .unwrap()
    };
    assert_eq!(stored("configuration"), json!({}));
    assert!(stored("binding").get("values").is_none());

    // 清空不是节点:下一次业务提交把 `{}` 抄进同批,之后从该节点分叉的分支
    // 才继承这次清空,而不是祖先节点上的旧选择。
    let handle = session.submit("after", "hello").unwrap();
    assert_eq!(handle.wait().await["status"], "completed");
    let carried = journal_lines(data_dir.path(), &sid, "chat")
        .into_iter()
        .find(|line| {
            line["changes"]
                .as_array()
                .is_some_and(|changes| changes.iter().any(|change| change["id"] == "input:after"))
        })
        .expect("the admission batch");
    let carried_configuration = carried["changes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|change| change["id"] == "configuration")
        .map(|change| change["value"].clone());
    assert_eq!(carried_configuration, Some(json!({})));
    server.close().await;
}
