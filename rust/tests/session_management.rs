//! 会话管理面:metadata 创建、显式打开、授权列举与静止删除。
//!
//! 全部经 `AgentServer` 的真实公开入口驱动,对齐 `python/tests/test_session_management.py`
//! 的十二项结构:`create_session` 携带可选 JSON object metadata,与 session
//! 身份、归属在首个初始化批内原子保存;幂等重试保留首存值,显式非 object 在
//! 任何持久化之前拒绝。`open_session` 只打开已存在对象——缺失、未初始化、
//! 撕裂或已被移除的日志都以 session-not-found/404 拒绝且零新建——并且从不
//! 调度工作。`list_sessions` 是当前可读 session 的授权只读视图;列举不登记
//! 任何对象,当前 read 被拒或不明的条目停止交付。`delete_session` 检查
//! `delete` 裁决,忙碌时以 session-busy/409 拒绝且不隐式取消,先把 session
//! 移出可见集合(墓碑提交)再清除日志与 artifact 文件,被中断的清理无法让
//! 该 session 经 list、open、recover 或同 ID create 复活。
//!
//! 语言差异:①Rust 的取消在等待点丢弃流,`cancelled` 由替身观察;②忙碌
//! 断言用公开投影(view/find_input/迟到结果仍被采用)代替 Python 的日志
//! 内部字段;③清理中断用真实文件系统注入(channel 目录置为只读,unlink
//! 必失败),不用 mock;④loop 场景用一小时真实间隔的等待定时器,不装假
//! 时钟,因此本文件不按 SERIAL 串行。

use std::collections::{HashMap, HashSet};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, CancelOptions, Decision, GenerationChannel,
    InteractiveChannel, LoopChannel, ModelStream, Protocol, ReadOutput, ServerOptions,
    WorkflowConfiguration, WorkflowContext, define_generation_channel, define_interactive_channel,
    define_loop_channel,
};
use tokio::sync::{Notify, watch};
use uuid::Uuid;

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

fn bob() -> Value {
    json!({"namespace": "test", "id": "bob"})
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
///
/// `started` 在派发后触发;`release` 翻转后所有挂起流一齐完成;流被丢弃
/// (取消/期限/关闭)时 `cancelled` 置位,等同 provider 观察到协作取消。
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

/// 宿主授权裁决的记录:动作序列、按动作的覆写与按 session 的逐项拒绝。
#[derive(Default)]
struct Policy {
    actions: Vec<String>,
    decisions: HashMap<String, Decision>,
    denied_sessions: HashSet<String>,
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
            let denied = access["sessionId"]
                .as_str()
                .is_some_and(|id| policy.denied_sessions.contains(id));
            if denied {
                return Decision::Deny;
            }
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

/// 把正文转大写的输出校验,等同 Python 用例的 read_output。
fn uppercase() -> ReadOutput {
    Arc::new(|text: &str, _content: &Value| Ok(json!({"text": text.to_uppercase()})))
}

fn generation_channel() -> GenerationChannel {
    GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Answer.".into(),
        read_output: Some(uppercase()),
        ..Default::default()
    }
}

fn interactive_channel() -> InteractiveChannel {
    InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat.".into(),
        ..Default::default()
    }
}

/// 一个 loop channel:间隔一小时,`advance` 立即完成本轮。
fn loop_channel() -> LoopChannel {
    let advance: Advance = Arc::new(move |_checkpoint: Value, ctx: WorkflowContext| {
        Box::pin(async move { ctx.finish(json!({"done": true})) })
    });
    LoopChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "tick".into(),
        version: "1".into(),
        interval_ms: 3_600_000,
        configurations: vec![WorkflowConfiguration {
            name: "unused".into(),
            model: "prov/text".into(),
            instructions: "Idle.".into(),
            ..Default::default()
        }],
        timeout_ms: None,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        initial: Arc::new(|content: &str| Ok(json!({"job": content}))),
        advance,
        read_output: None,
        delegation: None,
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

fn make_server(data_dir: &Path, protocol: Arc<dyn Protocol>, authorize: Authorize) -> AgentServer {
    make_server_with(
        data_dir,
        vec![
            define_generation_channel(generation_channel())
                .unwrap()
                .into(),
        ],
        protocol,
        authorize,
    )
}

fn make_server_with(
    data_dir: &Path,
    channels: Vec<solaris_agent::Channel>,
    protocol: Arc<dyn Protocol>,
    authorize: Authorize,
) -> AgentServer {
    AgentServer::create(options(data_dir, channels, protocol, authorize)).unwrap()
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

/// 首批初始化记录里的 `session` 快照。
fn saved_session_record(data_dir: &Path, session_id: &str, channel: &str) -> Value {
    let changes = journal_lines(data_dir, session_id, channel)[0]["changes"]
        .as_array()
        .unwrap()
        .clone();
    changes
        .into_iter()
        .find(|change| change["id"] == "session")
        .unwrap()["value"]
        .clone()
}

/// 手写一份崩溃残留的 generation 输入:已接纳、未收尾。
fn write_interrupted(data_dir: &Path, session_id: &str) {
    let path = journal_path(data_dir, session_id, "gen");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let first = json!({
        "version": 1, "seq": 1,
        "changes": [{"id": "session", "value": {
            "sessionId": session_id, "channel": "gen", "kind": "generation",
            "createdAt": "2026-01-01T00:00:00.000Z"}}]
    });
    let second = json!({
        "version": 1, "seq": 2,
        "changes": [{"id": "input:r1", "value": {
            "requestId": "r1", "content": "hello", "status": "accepted",
            "acceptedAt": "2026-01-01T00:00:01.000Z"}}]
    });
    std::fs::write(
        &path,
        format!(
            "{}\n{}\n",
            serde_json::to_string(&first).unwrap(),
            serde_json::to_string(&second).unwrap()
        ),
    )
    .unwrap();
}

/// 未初始化的孤立日志:只有 input,没有 session 初始化记录。
fn write_orphan(data_dir: &Path, session_id: &str) {
    let path = journal_path(data_dir, session_id, "gen");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let line = json!({
        "version": 1, "seq": 1,
        "changes": [{"id": "input:x", "value": {
            "requestId": "x", "content": "c", "status": "accepted"}}]
    });
    std::fs::write(
        &path,
        format!("{}\n", serde_json::to_string(&line).unwrap()),
    )
    .unwrap();
}

fn error_of(error: &solaris_agent::Error) -> (&str, u16) {
    (&error.code, error.status)
}

/// `Session` 不实现 Debug,取错误用显式 match 而不是 `unwrap_err`。
fn expect_error<T>(result: Result<T, solaris_agent::Error>) -> (String, u16) {
    match result {
        Ok(_) => panic!("expected a service error"),
        Err(error) => (error.code, error.status),
    }
}

// ---- create + metadata --------------------------------------------------

#[tokio::test]
async fn create_metadata_three_states() {
    let data_dir = tempfile::tempdir().unwrap();
    let (policy, authorize) = policy();
    let server = make_server(data_dir.path(), Arc::new(FakeProtocol::new()), authorize);
    let first = Uuid::new_v4().to_string();
    let session = server
        .create_session(
            "gen",
            &first,
            principal(),
            Some(json!({"job": "audit", "n": 1})),
        )
        .await
        .unwrap();
    assert_eq!(
        session.view().unwrap()["metadata"],
        json!({"job": "audit", "n": 1})
    );
    // 原子首存:session 身份、归属与 metadata 在同一初始批持久提交。
    let saved = saved_session_record(data_dir.path(), &first, "gen");
    assert_eq!(saved["metadata"], json!({"job": "audit", "n": 1}));
    assert_eq!(saved["sessionId"], first);
    assert_eq!(saved["owner"], principal());
    // 省略保持缺省:记录与视图都不携带 metadata 键。
    let bare_id = Uuid::new_v4().to_string();
    let bare = server
        .create_session("gen", &bare_id, principal(), None)
        .await
        .unwrap();
    assert!(bare.view().unwrap().get("metadata").is_none());
    assert!(
        saved_session_record(data_dir.path(), &bare_id, "gen")
            .get("metadata")
            .is_none()
    );
    // 显式 JSON null 与省略同形。
    let explicit_id = Uuid::new_v4().to_string();
    let explicit = server
        .create_session("gen", &explicit_id, principal(), Some(Value::Null))
        .await
        .unwrap();
    assert!(explicit.view().unwrap().get("metadata").is_none());
    // 显式非 object:持久化前拒绝,零文件、零 session。
    for bad in [json!("meta"), json!([]), json!(42), json!(true)] {
        let missing = Uuid::new_v4().to_string();
        let result = server
            .create_session("gen", &missing, principal(), Some(bad.clone()))
            .await;
        let error = expect_error(result);
        assert_eq!(
            (error.0.as_str(), error.1),
            ("invalid-metadata", 400),
            "{bad}"
        );
        assert!(!journal_path(data_dir.path(), &missing, "gen").exists());
    }
    // 已存在 session 的幂等重试带非法 metadata 同样拒绝,零追加。
    let before = journal_bytes(data_dir.path(), &first, "gen");
    let result = server
        .create_session("gen", &first, principal(), Some(json!("bad")))
        .await;
    let error = expect_error(result);
    assert_eq!(error.0, "invalid-metadata");
    assert_eq!(journal_bytes(data_dir.path(), &first, "gen"), before);
    let _ = policy;
}

#[tokio::test]
async fn create_idempotent_returns_first_metadata() {
    let data_dir = tempfile::tempdir().unwrap();
    let server = make_server(
        data_dir.path(),
        Arc::new(FakeProtocol::new()),
        Arc::new(|_| Decision::Allow),
    );
    let sid = Uuid::new_v4().to_string();
    let first = server
        .create_session("gen", &sid, principal(), Some(json!({"v": 1})))
        .await
        .unwrap();
    let before = journal_bytes(data_dir.path(), &sid, "gen");
    let again = server
        .create_session("gen", &sid, principal(), Some(json!({"v": 2})))
        .await
        .unwrap();
    assert!(Arc::ptr_eq(&again, &first));
    assert_eq!(again.view().unwrap()["metadata"], json!({"v": 1}));
    assert_eq!(journal_bytes(data_dir.path(), &sid, "gen"), before);
    // 冷重开也返回首存 metadata,重试参数不覆盖。
    server.close().await;
    let reopened_server = make_server(
        data_dir.path(),
        Arc::new(FakeProtocol::new()),
        Arc::new(|_| Decision::Allow),
    );
    let reopened = reopened_server
        .create_session("gen", &sid, principal(), Some(json!({"v": 3})))
        .await
        .unwrap();
    assert_eq!(reopened.view().unwrap()["metadata"], json!({"v": 1}));
    reopened_server.close().await;
}

// ---- open ---------------------------------------------------------------

#[tokio::test]
async fn open_missing_refuses_without_creating() {
    let data_dir = tempfile::tempdir().unwrap();
    let server = make_server(
        data_dir.path(),
        Arc::new(FakeProtocol::new()),
        Arc::new(|_| Decision::Allow),
    );
    let sid = Uuid::new_v4().to_string();
    let result = server.open_session("gen", &sid, principal()).await;
    let error = expect_error(result);
    assert_eq!((error.0.as_str(), error.1), ("session-not-found", 404));
    assert!(!journal_path(data_dir.path(), &sid, "gen").exists());
    assert!(!data_dir.path().join("gen").exists());
    // 创建写入中断:撕裂的初始批不暴露半成品,也不是有效 session。
    let torn = Uuid::new_v4().to_string();
    let path = journal_path(data_dir.path(), &torn, "gen");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let torn_line = serde_json::to_string(&json!({
        "version": 1, "seq": 1,
        "changes": [{"id": "session", "value": {
            "sessionId": torn, "channel": "gen", "kind": "generation",
            "createdAt": "2026-01-01T00:00:00.000Z"}}]
    }))
    .unwrap();
    std::fs::write(&path, &torn_line[..torn_line.len() / 2]).unwrap();
    let result = server.open_session("gen", &torn, principal()).await;
    let error = expect_error(result);
    assert_eq!(error.0, "session-not-found");
    // 撕裂尾修后文件为空:半成品初始化记录从未暴露。
    assert_eq!(std::fs::read(&path).unwrap(), Vec::<u8>::new());
    // 已存在但为空的日志文件同样不是 session,且不新建任何内容。
    let empty = Uuid::new_v4().to_string();
    let empty_path = journal_path(data_dir.path(), &empty, "gen");
    std::fs::create_dir_all(empty_path.parent().unwrap()).unwrap();
    std::fs::write(&empty_path, b"").unwrap();
    let result = server.open_session("gen", &empty, principal()).await;
    let error = expect_error(result);
    assert_eq!(error.0, "session-not-found");
    assert_eq!(std::fs::read(&empty_path).unwrap(), Vec::<u8>::new());
    // 未知 channel 与非法 session id。
    let result = server
        .open_session("nope", &Uuid::new_v4().to_string(), principal())
        .await;
    let error = expect_error(result);
    assert_eq!(error.0, "unknown-channel");
    let result = server.open_session("gen", "not-a-uuid", principal()).await;
    let error = expect_error(result);
    assert_eq!(error.0, "invalid-session-id");
    server.close().await;
}

#[tokio::test]
async fn open_cold_session_does_not_schedule() {
    let data_dir = tempfile::tempdir().unwrap();
    let protocol = Arc::new(FakeProtocol::new());
    let server = make_server(
        data_dir.path(),
        protocol.clone(),
        Arc::new(|_| Decision::Allow),
    );
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("gen", &sid, principal(), None)
        .await
        .unwrap();
    let handle = session.submit("r1", "hello").unwrap();
    assert_eq!(
        handle.wait().await,
        json!({"status": "completed", "output": {"text": "ANSWER"}})
    );
    let before = journal_bytes(data_dir.path(), &sid, "gen");
    server.close().await;

    let protocol = Arc::new(FakeProtocol::with_text("must-not-run"));
    let server = make_server(
        data_dir.path(),
        protocol.clone(),
        Arc::new(|_| Decision::Allow),
    );
    let reopened = server.open_session("gen", &sid, principal()).await.unwrap();
    assert_eq!(reopened.view().unwrap()["status"], "completed");
    assert_eq!(protocol.calls(), 0);
    assert_eq!(journal_bytes(data_dir.path(), &sid, "gen"), before);
    // 活句柄重复 open 返回同一对象。
    let twice = server.open_session("gen", &sid, principal()).await.unwrap();
    assert!(Arc::ptr_eq(&twice, &reopened));
    server.close().await;

    // 有待恢复工作的 session:open 只读取不派发;显式 recover 才收尾。
    let interrupted = Uuid::new_v4().to_string();
    write_interrupted(data_dir.path(), &interrupted);
    let protocol = Arc::new(FakeProtocol::with_text("must-not-run"));
    let server = make_server(
        data_dir.path(),
        protocol.clone(),
        Arc::new(|_| Decision::Allow),
    );
    let pending = server
        .open_session("gen", &interrupted, principal())
        .await
        .unwrap();
    assert_eq!(pending.view().unwrap()["status"], "accepted");
    assert_eq!(protocol.calls(), 0);
    pending.recover().unwrap();
    assert_eq!(protocol.calls(), 0);
    let replay = pending.submit("r1", "hello").unwrap();
    assert_eq!(
        replay.wait().await,
        json!({"status": "failed", "code": "result-unknown"})
    );
    server.close().await;
}

#[tokio::test]
async fn open_authorization_three_states() {
    let data_dir = tempfile::tempdir().unwrap();
    let (policy, authorize) = policy();
    let server = make_server(data_dir.path(), Arc::new(FakeProtocol::new()), authorize);
    let sid = Uuid::new_v4().to_string();
    server
        .create_session("gen", &sid, principal(), None)
        .await
        .unwrap();
    let missing = Uuid::new_v4().to_string();
    // 授权先于存在性:拒绝/不明时未知 ID 与已知 ID 得到同一拒绝。
    for (decision, code, status) in [
        (Decision::Deny, "forbidden", 403),
        (Decision::Unknown, "authorization-unavailable", 503),
    ] {
        set_decision(&policy, "read", decision);
        for target in [&sid, &missing] {
            let result = server.open_session("gen", target, principal()).await;
            let error = expect_error(result);
            assert_eq!((error.0.as_str(), error.1), (code, status), "{target}");
        }
        clear_decision(&policy, "read");
    }
    assert!(!journal_path(data_dir.path(), &missing, "gen").exists());
    {
        let mut policy = policy.lock().unwrap();
        policy.actions.clear();
    }
    let opened = server.open_session("gen", &sid, principal()).await.unwrap();
    assert_eq!(actions(&policy), ["read"]);
    assert_eq!(opened.session_id(), sid);
    server.close().await;
}

// ---- list ---------------------------------------------------------------

#[tokio::test]
async fn list_scopes_authorization_and_stops_revoked_items() {
    let data_dir = tempfile::tempdir().unwrap();
    let (policy, authorize) = policy();
    let server = make_server(data_dir.path(), Arc::new(FakeProtocol::new()), authorize);
    let a = Uuid::new_v4().to_string();
    let b = Uuid::new_v4().to_string();
    server
        .create_session("gen", &a, principal(), Some(json!({"name": "a"})))
        .await
        .unwrap();
    server
        .create_session("gen", &b, principal(), Some(json!({"name": "b"})))
        .await
        .unwrap();
    // 入口三态:拒绝/不明在列举开始前拒绝。
    for (decision, code, status) in [
        (Decision::Deny, "forbidden", 403),
        (Decision::Unknown, "authorization-unavailable", 503),
    ] {
        set_decision(&policy, "read", decision);
        let error = server.list_sessions("gen", &principal()).unwrap_err();
        assert_eq!(error_of(&error), (code, status));
        clear_decision(&policy, "read");
    }
    {
        let mut policy = policy.lock().unwrap();
        policy.actions.clear();
    }
    let listed = server.list_sessions("gen", &principal()).unwrap();
    let ids: Vec<&str> = listed
        .iter()
        .map(|view| view["sessionId"].as_str().unwrap())
        .collect();
    let mut expected = vec![a.as_str(), b.as_str()];
    expected.sort_unstable();
    assert_eq!(ids, expected);
    let by_id: HashMap<&str, &Value> = listed
        .iter()
        .map(|view| (view["sessionId"].as_str().unwrap(), view))
        .collect();
    assert_eq!(by_id[a.as_str()]["metadata"], json!({"name": "a"}));
    assert_eq!(by_id[b.as_str()]["metadata"], json!({"name": "b"}));
    assert_eq!(by_id[a.as_str()]["channel"], "gen");
    assert_eq!(by_id[a.as_str()]["kind"], "generation");
    assert_eq!(by_id[a.as_str()]["status"], "open");
    // 入口 read 一次,每个交付项再各复核一次当前 read。
    assert_eq!(actions(&policy), ["read", "read", "read"]);
    // 枚举期权限变化:受限条目停止交付,其余照常(受限项仍被逐项复核)。
    policy.lock().unwrap().denied_sessions.insert(b.clone());
    {
        let mut policy = policy.lock().unwrap();
        policy.actions.clear();
    }
    let listed = server.list_sessions("gen", &principal()).unwrap();
    let ids: Vec<&str> = listed
        .iter()
        .map(|view| view["sessionId"].as_str().unwrap())
        .collect();
    assert_eq!(ids, [a.as_str()]);
    assert_eq!(actions(&policy), ["read", "read", "read"]);
    policy.lock().unwrap().denied_sessions.remove(&b);
    // 主体隔离:他人 session 不出现,存在性不泄露。
    assert!(server.list_sessions("gen", &bob()).unwrap().is_empty());
    let bob_id = Uuid::new_v4().to_string();
    server
        .create_session("gen", &bob_id, bob(), None)
        .await
        .unwrap();
    let listed = server.list_sessions("gen", &bob()).unwrap();
    let ids: Vec<&str> = listed
        .iter()
        .map(|view| view["sessionId"].as_str().unwrap())
        .collect();
    assert_eq!(ids, [bob_id.as_str()]);
    // 只读:不创建、不恢复、不调度;未知 channel 拒绝。
    let error = server.list_sessions("nope", &principal()).unwrap_err();
    assert_eq!(error.code, "unknown-channel");
    server.close().await;
}

#[tokio::test]
async fn list_reads_cold_sessions_without_registering() {
    let data_dir = tempfile::tempdir().unwrap();
    let server = make_server(
        data_dir.path(),
        Arc::new(FakeProtocol::with_text("answer")),
        Arc::new(|_| Decision::Allow),
    );
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("gen", &sid, principal(), Some(json!({"cold": true})))
        .await
        .unwrap();
    let handle = session.submit("r1", "hello").unwrap();
    handle.wait().await;
    server.close().await;

    let protocol = Arc::new(FakeProtocol::with_text("must-not-run"));
    let server = make_server(
        data_dir.path(),
        protocol.clone(),
        Arc::new(|_| Decision::Allow),
    );
    let listed = server.list_sessions("gen", &principal()).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0]["sessionId"], sid);
    assert_eq!(listed[0]["metadata"], json!({"cold": true}));
    assert_eq!(listed[0]["status"], "completed");
    assert_eq!(protocol.calls(), 0);
    // 未初始化的孤立日志不是 session,跳过;损坏日志如实报告不静默。
    let orphan = Uuid::new_v4().to_string();
    write_orphan(data_dir.path(), &orphan);
    let listed = server.list_sessions("gen", &principal()).unwrap();
    let ids: Vec<&str> = listed
        .iter()
        .map(|view| view["sessionId"].as_str().unwrap())
        .collect();
    assert_eq!(ids, [sid.as_str()]);
    let stray = Uuid::new_v4().to_string();
    std::fs::write(journal_path(data_dir.path(), &stray, "gen"), "not-json\n").unwrap();
    let error = server.list_sessions("gen", &principal()).unwrap_err();
    assert_eq!(error.code, "corrupt-session");
    // 移除注入的损坏残件,下一小节的目录只含合法或可跳过的日志。
    std::fs::remove_file(journal_path(data_dir.path(), &stray, "gen")).unwrap();
    server.close().await;

    // 列举不登记:冷的中断 session 被列后,server.recover() 不得收尾它,
    // 日志字节保持不变;显式 open 之后 recover 才落 result-unknown。
    let interrupted = Uuid::new_v4().to_string();
    write_interrupted(data_dir.path(), &interrupted);
    let server = make_server(
        data_dir.path(),
        protocol.clone(),
        Arc::new(|_| Decision::Allow),
    );
    let listed = server.list_sessions("gen", &principal()).unwrap();
    let ids: Vec<&str> = listed
        .iter()
        .map(|view| view["sessionId"].as_str().unwrap())
        .collect();
    assert!(ids.contains(&interrupted.as_str()));
    let before = journal_bytes(data_dir.path(), &interrupted, "gen");
    server.recover().unwrap();
    assert_eq!(journal_bytes(data_dir.path(), &interrupted, "gen"), before);
    let pending = server
        .open_session("gen", &interrupted, principal())
        .await
        .unwrap();
    pending.recover().unwrap();
    assert_ne!(journal_bytes(data_dir.path(), &interrupted, "gen"), before);
    server.close().await;
}

// ---- delete -------------------------------------------------------------

#[tokio::test]
async fn delete_permission_three_states() {
    let data_dir = tempfile::tempdir().unwrap();
    let (policy, authorize) = policy();
    let server = make_server(data_dir.path(), Arc::new(FakeProtocol::new()), authorize);
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("gen", &sid, principal(), None)
        .await
        .unwrap();
    for (decision, code, status) in [
        (Decision::Deny, "forbidden", 403),
        (Decision::Unknown, "authorization-unavailable", 503),
    ] {
        set_decision(&policy, "delete", decision);
        let error = server.delete_session("gen", &sid).unwrap_err();
        assert_eq!(error_of(&error), (code, status));
        clear_decision(&policy, "delete");
    }
    // 拒绝后对象仍在:同 ID open 返回原句柄,文件保持。
    assert!(Arc::ptr_eq(
        &server.open_session("gen", &sid, principal()).await.unwrap(),
        &session
    ));
    assert!(journal_path(data_dir.path(), &sid, "gen").exists());
    {
        let mut policy = policy.lock().unwrap();
        policy.actions.clear();
    }
    server.delete_session("gen", &sid).unwrap();
    assert_eq!(actions(&policy), ["delete"]);
    assert!(!journal_path(data_dir.path(), &sid, "gen").exists());
    // 不存在:404,且无 delete 授权回调(无归属主体可查)。
    {
        let mut policy = policy.lock().unwrap();
        policy.actions.clear();
    }
    let error = server
        .delete_session("gen", &Uuid::new_v4().to_string())
        .unwrap_err();
    assert_eq!(error_of(&error), ("session-not-found", 404));
    assert!(actions(&policy).is_empty());
    let error = server
        .delete_session("nope", &Uuid::new_v4().to_string())
        .unwrap_err();
    assert_eq!(error.code, "unknown-channel");
    let error = server.delete_session("gen", "not-a-uuid").unwrap_err();
    assert_eq!(error.code, "invalid-session-id");
    server.close().await;
}

#[tokio::test]
async fn delete_busy_refuses_without_implicit_cancel() {
    let data_dir = tempfile::tempdir().unwrap();
    let protocol = PendingProtocol::new();
    let server = make_server(
        data_dir.path(),
        protocol.clone(),
        Arc::new(|_| Decision::Allow),
    );
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("gen", &sid, principal(), None)
        .await
        .unwrap();
    let handle = session.submit("r1", "hello").unwrap();
    protocol.wait_started().await;
    let error = server.delete_session("gen", &sid).unwrap_err();
    assert_eq!(error_of(&error), ("session-busy", 409));
    // 不隐式取消:在途调用未被打扰,无停止决定,session 仍然可见。
    assert!(!protocol.cancelled());
    assert_eq!(session.view().unwrap()["status"], "accepted");
    assert!(Arc::ptr_eq(
        &server.open_session("gen", &sid, principal()).await.unwrap(),
        &session
    ));
    protocol.release();
    assert_eq!(
        handle.wait().await,
        json!({"status": "completed", "output": {"text": "LATE"}})
    );
    server.delete_session("gen", &sid).unwrap();
    assert!(!journal_path(data_dir.path(), &sid, "gen").exists());
    server.close().await;

    // 排队输入同样使 session 忙碌。
    let protocol = PendingProtocol::new();
    let server = make_server_with(
        data_dir.path(),
        vec![
            define_interactive_channel(interactive_channel())
                .unwrap()
                .into(),
        ],
        protocol.clone(),
        Arc::new(|_| Decision::Allow),
    );
    let cid = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &cid, principal(), None)
        .await
        .unwrap();
    let owner = session.submit("o1", "q").unwrap();
    protocol.wait_started().await;
    session.submit("q1", "hint").unwrap();
    // 排队投递的公开形状:status 是接纳词汇,投递位置在 delivery 字段。
    assert_eq!(
        session.find_input("q1").unwrap().unwrap()["delivery"],
        "queued"
    );
    let error = server.delete_session("chat", &cid).unwrap_err();
    assert_eq!(error.code, "session-busy");
    assert_eq!(
        session.find_input("q1").unwrap().unwrap()["delivery"],
        "queued"
    );
    protocol.release();
    assert_eq!(owner.wait().await["status"], "completed");
    let queued = session.submit("q1", "hint").unwrap();
    assert_eq!(queued.wait().await["status"], "completed");
    server.delete_session("chat", &cid).unwrap();
    server.close().await;
}

#[tokio::test]
async fn loop_schedule_blocks_delete_until_stopped() {
    // 活动 loop 调度是忙碌;显式停止未来触发后才可删除(已停止 loop 删除)。
    let data_dir = tempfile::tempdir().unwrap();
    let server = make_server_with(
        data_dir.path(),
        vec![define_loop_channel(loop_channel()).unwrap().into()],
        Arc::new(FakeProtocol::new()),
        Arc::new(|_| Decision::Allow),
    );
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("tick", &sid, principal(), None)
        .await
        .unwrap();
    let handle = session.submit("r1", "daily").unwrap();
    assert_eq!(
        handle.wait().await,
        json!({"status": "completed", "output": {"done": true}})
    );
    // 等待下一时点的 loop 仍持未来触发:busy,不隐式停止调度。
    assert!(session.view().unwrap()["loop"]["active"].is_null());
    let error = server.delete_session("tick", &sid).unwrap_err();
    assert_eq!(error_of(&error), ("session-busy", 409));
    assert!(journal_path(data_dir.path(), &sid, "tick").exists());
    // 显式取消(缺省 scope=session)停止未来触发后,静止 loop 可删除。
    session.cancel(CancelOptions::default()).await.unwrap();
    assert_eq!(session.view().unwrap()["loop"]["status"], "stopped");
    server.delete_session("tick", &sid).unwrap();
    assert!(!journal_path(data_dir.path(), &sid, "tick").exists());
    server.close().await;
}

#[tokio::test]
async fn delete_quiescent_clears_files_and_does_not_revive() {
    let data_dir = tempfile::tempdir().unwrap();
    let server = make_server(
        data_dir.path(),
        Arc::new(FakeProtocol::with_text(&"x".repeat(20000))),
        Arc::new(|_| Decision::Allow),
    );
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("gen", &sid, principal(), Some(json!({"keep": false})))
        .await
        .unwrap();
    let handle = session.submit("r1", "hello").unwrap();
    assert_eq!(
        handle.wait().await,
        json!({"status": "completed", "output": {"text": "X".repeat(20000)}})
    );
    let artifacts = data_dir.path().join("gen").join(format!("{sid}.artifacts"));
    assert!(artifacts.is_dir());
    server.delete_session("gen", &sid).unwrap();
    assert!(!journal_path(data_dir.path(), &sid, "gen").exists());
    assert!(!artifacts.exists());
    let listed = server.list_sessions("gen", &principal()).unwrap();
    assert!(listed.is_empty());
    let error = expect_error(server.open_session("gen", &sid, principal()).await);
    assert_eq!((error.0.as_str(), error.1), ("session-not-found", 404));
    // recover 不复活:registry 里已无此对象,文件不重现。
    server.recover().unwrap();
    assert!(!journal_path(data_dir.path(), &sid, "gen").exists());
    assert!(
        server
            .list_sessions("gen", &principal())
            .unwrap()
            .is_empty()
    );
    // 删除后显式重建同一 ID:全新 session 对象。
    let fresh = server
        .create_session("gen", &sid, principal(), Some(json!({"fresh": true})))
        .await
        .unwrap();
    let lines = journal_lines(data_dir.path(), &sid, "gen");
    assert_eq!(lines.len(), 1);
    assert_eq!(fresh.view().unwrap()["metadata"], json!({"fresh": true}));
    assert_eq!(fresh.view().unwrap()["status"], "open");
    assert!(fresh.find_input("r1").unwrap().is_none());
    assert!(
        !lines[0]["changes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|change| change["id"] == "deleted")
    );
    server.close().await;
}

#[cfg(unix)]
#[tokio::test]
async fn delete_interrupted_cleanup_does_not_revive() {
    let data_dir = tempfile::tempdir().unwrap();
    let server = make_server(
        data_dir.path(),
        Arc::new(FakeProtocol::new()),
        Arc::new(|_| Decision::Allow),
    );
    let sid = Uuid::new_v4().to_string();
    server
        .create_session("gen", &sid, principal(), None)
        .await
        .unwrap();
    // 文件清理中断:可见集合已移除,墓碑已落盘,残件不再有效。用真实文件
    // 系统注入——channel 目录置为只读,unlink 必失败。
    let channel_dir = data_dir.path().join("gen");
    std::fs::set_permissions(&channel_dir, std::fs::Permissions::from_mode(0o555)).unwrap();
    let error = server.delete_session("gen", &sid).unwrap_err();
    assert_eq!(error_of(&error), ("storage-failed", 503));
    std::fs::set_permissions(&channel_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    let path = journal_path(data_dir.path(), &sid, "gen");
    assert!(path.exists());
    let tombstone = &journal_lines(data_dir.path(), &sid, "gen")
        .last()
        .unwrap()
        .clone();
    assert!(
        tombstone["changes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|change| change["id"] == "deleted")
    );
    let error = expect_error(server.open_session("gen", &sid, principal()).await);
    assert_eq!((error.0.as_str(), error.1), ("session-not-found", 404));
    assert!(path.exists(), "open 只读,不代清理");
    assert!(
        server
            .list_sessions("gen", &principal())
            .unwrap()
            .is_empty()
    );
    server.recover().unwrap();
    assert!(path.exists());
    // 重复 delete:补完残件清理,对象以 404 报告。
    let error = server.delete_session("gen", &sid).unwrap_err();
    assert_eq!(error.code, "session-not-found");
    assert!(!path.exists());
    // 同 ID create:补完清理后建立全新对象,墓碑消失。
    let fresh = server
        .create_session("gen", &sid, principal(), None)
        .await
        .unwrap();
    let lines = journal_lines(data_dir.path(), &sid, "gen");
    assert_eq!(lines.len(), 1);
    assert!(
        !lines[0]["changes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|change| change["id"] == "deleted")
    );
    assert_eq!(fresh.view().unwrap()["status"], "open");
    let listed = server.list_sessions("gen", &principal()).unwrap();
    let ids: Vec<&str> = listed
        .iter()
        .map(|view| view["sessionId"].as_str().unwrap())
        .collect();
    assert_eq!(ids, [sid.as_str()]);
    server.close().await;
}
