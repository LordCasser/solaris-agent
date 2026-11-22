//! 会话配置的读取视图(D1)与显式层整体替换(D2)。
//!
//! 全部经 `AgentServer`/`Session` 的真实公开入口驱动,逐 Scenario 对齐
//! `python/tests/test_session_configuration.py` 的二十项:创建快照的公开投影
//! (指令仅 `{label}`、knowledge 仅 ID、私有正文与目录不外泄)、创建后声明变化
//! 不改快照、旧日志无该字段读成空配置面、声明期未知字段 `invalid-configuration`、
//! `read` 三态与零写入、PUT 的完整替换与原子单批(同批时间线节点、显式层原样
//! 落盘、binding 不变、零派发、零业务事实)、`{}` 回默认、形状失败零写入、
//! `configure` 三态先于分支、分支确认(`invalid-branch-id`/`stale-branch`)、
//! generation 无分支(`unsupported-capability`)、同值零追加、所选模型无权限
//! 零写入、同一 head 上的两个 PUT 只有一个提交、以及配置更新不打扰运行中的
//! turn。
//!
//! 语言差异:①Rust 的 `configure(values, expected_branch)` 以参数类型固定
//! `branchId` 的"缺失/字符串"两种形状,Python 的 `1`/`True` 这类非字符串在
//! 类型层不可表达,只保留空串这一种非法形状;②声明与快照按所有权移交,宿主
//! 无法在移交后改写声明对象,因此 Python 的"改原声明对象不影响快照"在 Rust
//! 由所有权保证,这里只验证"重开成另一份声明后视图仍取创建快照";③"无输入时"
//! 的读取不需要额外的队列断言:配置读取不持有输入,也不改变它们。

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, Decision, GenerationChannel, Initial, InteractiveChannel,
    ModelStream, Protocol, Replay, ServerOptions, Session, ToolDefinition, WorkflowChannel,
    WorkflowConfiguration, WorkflowContext, define_generation_channel, define_interactive_channel,
    define_tool, define_workflow_channel,
};
use tokio::sync::{Notify, watch};
use uuid::Uuid;

fn provider() -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [
            {"id": "text", "contextTokens": 8192, "maxOutputTokens": 512},
            {"id": "other", "contextTokens": 8192, "maxOutputTokens": 64},
        ],
    })
}

fn principal() -> Value {
    json!({"namespace": "test", "id": "alice"})
}

/// 目录里一份放不下宿主输出上限的模型:选择它时输出必须一起下调。
fn narrow_provider() -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [
            {"id": "text", "contextTokens": 8192, "maxOutputTokens": 512},
            {"id": "other", "contextTokens": 4096, "maxOutputTokens": 256},
        ],
    })
}

/// 一份完整显式层:`prov/other` 只有在输出下调后才能放得下。
fn selection() -> Value {
    json!({
        "conversations": {"main": {
            "instructions": "review",
            "model": "prov/other",
            "maxOutputTokens": 32,
            "tools": ["read"],
        }},
        "limits": {"timeoutMs": 2000},
        "knowledge": ["software-engineer/archtecture"],
    })
}

const SKILL_BODY: &str = "ARCH_SKILL_PRIVATE";

/// 声明里的 skill 必须真的在目录中,否则新 session 的扫描会拒绝初始化。
fn skill_root() -> &'static str {
    static ROOT: OnceLock<String> = OnceLock::new();
    ROOT.get_or_init(|| {
        let root = tempfile::tempdir().unwrap().keep();
        let skill = root.join("software-engineer").join("archtecture");
        std::fs::create_dir_all(&skill).unwrap();
        std::fs::write(skill.join("SKILL.md"), SKILL_BODY).unwrap();
        root.into_os_string().into_string().unwrap()
    })
}

/// 一份开放全部四节的声明,其私有指令正文与目录不得出现在公开视图里。
fn declared_configuration() -> Value {
    json!({
        "conversations": {
            "main": {
                "instructions": {
                    "review": {"label": "代码审查", "value": "PRIVATE_REVIEW"},
                    "plain": {"value": "PRIVATE_PLAIN"},
                },
                "model": ["prov/text", "prov/other"],
                "maxOutputTokens": {"min": 1, "max": 128},
                "tools": ["read"],
            },
            "delegate:research": {"model": ["prov/text"]},
        },
        "limits": {"timeoutMs": {"min": 1000, "max": 30000}},
        "delegation": {
            "maxGeneration": {"min": 0, "max": 2},
            "maxChildren": {"min": 1, "max": 4},
            "targets": ["research"],
        },
        "knowledge": {
            "directory": skill_root(),
            "ids": ["software-engineer/archtecture"],
        },
    })
}

fn target(name: &str, instructions: &str) -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: name.into(),
        model: "prov/text".into(),
        instructions: instructions.into(),
        end: Some(json!({"type": "object"})),
        ..Default::default()
    }
}

fn chat(configuration: Option<Value>) -> InteractiveChannel {
    InteractiveChannel {
        configuration,
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        max_output_tokens: Some(128),
        timeout_ms: Some(30_000),
        tools: Some(vec!["read".into(), "search".into()]),
        delegation: Some(solaris_agent::Delegation {
            max_generation: 2,
            max_children: 4,
            targets: vec![target("research", "Look."), target("writer", "Write.")],
        }),
        ..Default::default()
    }
}

fn declared_chat() -> InteractiveChannel {
    chat(Some(declared_configuration()))
}

fn declared_server(
    data_dir: &Path,
    protocol: Arc<dyn Protocol>,
    authorize: Authorize,
) -> AgentServer {
    server(data_dir, vec![declared_chat().into()], protocol, authorize)
}

fn server(
    data_dir: &Path,
    channels: Vec<solaris_agent::Channel>,
    protocol: Arc<dyn Protocol>,
    authorize: Authorize,
) -> AgentServer {
    let options = ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels,
        providers: vec![provider()],
        authorize,
        resolve_credential: Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into())),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: vec![tool("read"), tool("search")],
    };
    AgentServer::create(options).unwrap()
}

fn tool(name: &str) -> ToolDefinition {
    define_tool(ToolDefinition {
        name: name.into(),
        description: name.into(),
        parameters: json!({"type": "object", "properties": {}}),
        parse: None,
        execute: Arc::new(|_context: Value| {
            Box::pin(async { Ok(json!({"ok": true})) })
                as BoxFuture<'static, Result<Value, solaris_agent::Error>>
        }),
        to_model: None,
        sources: vec!["probe".into()],
        replay: Replay::Unsafe,
    })
    .unwrap()
}

/// 立即完成的协议替身:可配置正文并计数(等同 Python FakeProtocol)。
struct FakeProtocol {
    calls: AtomicUsize,
    text: String,
}

impl FakeProtocol {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
            text: "answer".to_owned(),
        })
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

/// 宿主授权的记录面:访问描述、按动作与按模型的覆写,以及可重入钩子。
#[derive(Default)]
struct Policy {
    accesses: Vec<Value>,
    decisions: HashMap<String, Decision>,
    models: HashMap<String, Decision>,
    hook: Option<Arc<dyn Fn(&Value) + Send + Sync>>,
}

fn policy() -> (Arc<Mutex<Policy>>, Authorize) {
    let state = Arc::new(Mutex::new(Policy::default()));
    let authorize: Authorize = {
        let state = Arc::clone(&state);
        Arc::new(move |access: &Value| {
            let (hook, decision) = {
                let mut policy = state.lock().unwrap();
                policy.accesses.push(access.clone());
                let action = access["action"].as_str().unwrap_or_default();
                let decision = match access["model"].as_str() {
                    Some(model) => policy.models.get(model).copied(),
                    None => None,
                }
                .unwrap_or_else(|| {
                    policy
                        .decisions
                        .get(action)
                        .copied()
                        .unwrap_or(Decision::Allow)
                });
                (policy.hook.clone(), decision)
            };
            if let Some(hook) = hook {
                hook(access);
            }
            decision
        })
    };
    (state, authorize)
}

fn accesses(state: &Arc<Mutex<Policy>>) -> Vec<Value> {
    state.lock().unwrap().accesses.clone()
}

fn clear_accesses(state: &Arc<Mutex<Policy>>) {
    state.lock().unwrap().accesses.clear();
}

fn set_decision(state: &Arc<Mutex<Policy>>, action: &str, decision: Decision) {
    state
        .lock()
        .unwrap()
        .decisions
        .insert(action.to_owned(), decision);
}

fn set_model_decision(state: &Arc<Mutex<Policy>>, model: &str, decision: Decision) {
    state
        .lock()
        .unwrap()
        .models
        .insert(model.to_owned(), decision);
}

fn clear_decisions(state: &Arc<Mutex<Policy>>) {
    let mut policy = state.lock().unwrap();
    policy.decisions.clear();
    policy.models.clear();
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

/// 最近一批提交的 `changes` 数组。
fn last_batch(data_dir: &Path, session_id: &str, channel: &str) -> Vec<Value> {
    journal_lines(data_dir, session_id, channel)
        .last()
        .expect("a committed batch")
        .get("changes")
        .and_then(Value::as_array)
        .cloned()
        .expect("changes")
}

fn change_ids(changes: &[Value]) -> Vec<String> {
    changes
        .iter()
        .filter_map(|change| change["id"].as_str().map(str::to_owned))
        .collect()
}

fn stored(changes: &[Value], id: &str) -> Option<Value> {
    changes
        .iter()
        .find(|change| change["id"].as_str() == Some(id))
        .map(|change| change["value"].clone())
}

/// 从日志重建当前记录集(后者覆盖前者),用来核对业务事实与显式层。
fn records(data_dir: &Path, session_id: &str, channel: &str) -> BTreeMap<String, Value> {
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

/// 只取业务事实:请求、输入、turn、消息、attempt 与调用。
fn business(records: &BTreeMap<String, Value>) -> BTreeMap<String, Value> {
    records
        .iter()
        .filter(|(id, _)| {
            [
                "request:", "input:", "turn:", "message:", "attempt:", "call:",
            ]
            .iter()
            .any(|prefix| id.starts_with(prefix))
        })
        .map(|(id, value)| (id.clone(), value.clone()))
        .collect()
}

fn binding_versions(data_dir: &Path, session_id: &str, channel: &str) -> Vec<Value> {
    journal_lines(data_dir, session_id, channel)
        .iter()
        .flat_map(|line| line["changes"].as_array().cloned().unwrap_or_default())
        .filter(|change| change["id"] == "binding")
        .map(|change| change["value"].clone())
        .collect()
}

fn expect_error<T>(result: Result<T, solaris_agent::Error>) -> (String, u16) {
    match result {
        Ok(_) => panic!("expected a service error"),
        Err(error) => (error.code, error.status),
    }
}

async fn create(server: &AgentServer, channel: &str) -> Arc<Session> {
    server
        .create_session(channel, &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap()
}

// ---- 创建快照与只读视图 -----------------------------------------------------

/// 未声明配置的 channel 与旧日志都读成空配置面,且不虚构分支。
#[tokio::test]
async fn a_closed_channel_has_an_empty_view() {
    let data_dir = tempfile::tempdir().unwrap();
    let (policy, authorize) = policy();
    let generation = define_generation_channel(GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Answer.".into(),
        ..Default::default()
    })
    .unwrap();
    let server = server(
        data_dir.path(),
        vec![generation.into(), chat(None).into()],
        FakeProtocol::new(),
        authorize,
    );
    let plain = create(&server, "gen").await;
    let view = plain.configuration().unwrap();
    assert_eq!(view["options"], json!({}));
    assert_eq!(view["values"], json!({}));
    assert!(view.get("branchId").is_none());
    assert_eq!(view["sessionId"], plain.session_id());
    assert_eq!(
        journal_lines(data_dir.path(), plain.session_id(), "gen")
            .last()
            .unwrap()["seq"],
        view["commitSeq"]
    );
    let first = journal_lines(data_dir.path(), plain.session_id(), "gen")
        .first()
        .cloned()
        .unwrap();
    let record = stored(first["changes"].as_array().unwrap(), "session").unwrap();
    assert!(record.get("configuration").is_none());

    let branched = create(&server, "chat").await;
    let view = branched.configuration().unwrap();
    assert_eq!(view["options"], json!({}));
    assert_eq!(view["values"], json!({}));
    assert_eq!(
        view["branchId"],
        branched.view().unwrap()["branch"]["branchId"]
    );
    assert_eq!(accesses(&policy).last().unwrap()["action"], "read");
    server.close().await;
}

/// 公开投影只含选择面:指令仅 `{label}`,knowledge 仅 ID,私有正文与目录不出现。
#[tokio::test]
async fn the_declared_projection_hides_private_text() {
    let data_dir = tempfile::tempdir().unwrap();
    let (_, authorize) = policy();
    let server = declared_server(data_dir.path(), FakeProtocol::new(), authorize);
    let session = create(&server, "chat").await;
    let view = session.configuration().unwrap();
    let main = &view["options"]["conversations"]["main"];
    assert_eq!(
        main["instructions"],
        json!({"review": {"label": "代码审查"}, "plain": {"label": "plain"}})
    );
    assert_eq!(main["model"], json!(["prov/text", "prov/other"]));
    assert_eq!(main["maxOutputTokens"], json!({"min": 1, "max": 128}));
    assert_eq!(main["tools"], json!(["read"]));
    assert_eq!(
        view["options"]["limits"],
        json!({"timeoutMs": {"min": 1000, "max": 30000}})
    );
    assert_eq!(
        view["options"]["delegation"]["targets"],
        json!(["research"])
    );
    assert_eq!(
        view["options"]["knowledge"],
        json!(["software-engineer/archtecture"])
    );
    let rendered = serde_json::to_string(&view).unwrap();
    assert!(!rendered.contains("PRIVATE_REVIEW"));
    assert!(!rendered.contains("PRIVATE_PLAIN"));
    assert!(!rendered.contains(skill_root()));
    assert!(!rendered.contains(SKILL_BODY));
    assert!(!rendered.contains("/host/SKILLS"));
    assert!(!rendered.contains("directory"));
    let journal = journal_bytes(data_dir.path(), session.session_id(), "chat");
    let journal = String::from_utf8(journal).unwrap();
    assert!(!journal.contains(SKILL_BODY));
    assert!(!journal.contains(skill_root()));
    assert_eq!(
        view["values"],
        json!({
            "conversations": {
                "main": {"model": "prov/text", "maxOutputTokens": 128,
                         "tools": ["read", "search"]},
                "delegate:research": {"model": "prov/text"},
            },
            "limits": {"timeoutMs": 30000},
            "delegation": {"maxGeneration": 2, "maxChildren": 4,
                           "targets": ["research", "writer"]},
            "knowledge": [],
        })
    );
    server.close().await;
}

/// 默认值随创建快照走:重开成另一份声明后视图仍取创建时的公开面。
#[tokio::test]
async fn defaults_stay_on_the_creation_snapshot() {
    let data_dir = tempfile::tempdir().unwrap();
    let (_, authorize) = policy();
    let server = declared_server(data_dir.path(), FakeProtocol::new(), authorize.clone());
    let session = create(&server, "chat").await;
    let session_id = session.session_id().to_owned();
    let first = session.configuration().unwrap();
    server.close().await;

    let mut narrowed = declared_configuration();
    narrowed["conversations"]["main"]["model"] = json!(["prov/other"]);
    narrowed["limits"]["timeoutMs"] = json!({"min": 1000, "max": 10000});
    let narrowed_channel = InteractiveChannel {
        configuration: Some(narrowed),
        model: "prov/other".into(),
        timeout_ms: Some(10_000),
        ..chat(None)
    };
    let options = ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![define_interactive_channel(narrowed_channel).unwrap().into()],
        providers: vec![narrow_provider()],
        authorize,
        resolve_credential: Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into())),
        protocol: Some(FakeProtocol::new()),
        mcp_sources: Vec::new(),
        registered_tools: vec![tool("read"), tool("search")],
    };
    let server = AgentServer::create(options).unwrap();
    let reopened = server
        .open_session("chat", &session_id, principal())
        .await
        .unwrap();
    let again = reopened.configuration().unwrap();
    assert_eq!(again["values"], first["values"]);
    assert_eq!(again["options"], first["options"]);
    assert_eq!(
        again["values"]["conversations"]["main"]["model"],
        "prov/text"
    );
    assert_eq!(again["values"]["limits"]["timeoutMs"], 30000);
    server.close().await;
}

/// 旧日志没有该字段:即使当前 channel 开放配置也读成空配置面。
#[tokio::test]
async fn an_old_journal_without_the_snapshot_stays_closed() {
    let data_dir = tempfile::tempdir().unwrap();
    let (_, authorize) = policy();
    let generation = define_generation_channel(GenerationChannel {
        configuration: Some(json!({"conversations": {"generate": {
            "model": ["prov/text"],
            "instructions": {"review": {"label": "Review", "value": "PRIVATE"}},
        }}})),
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Answer.".into(),
        ..Default::default()
    })
    .unwrap();
    let server = server(
        data_dir.path(),
        vec![generation.into()],
        FakeProtocol::new(),
        authorize,
    );
    let session_id = Uuid::new_v4().to_string();
    let path = journal_path(data_dir.path(), &session_id, "gen");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let record = json!({
        "sessionId": session_id,
        "channel": "gen",
        "kind": "generation",
        "contentVersion": "1",
        "owner": principal(),
        "createdAt": "2026-01-01T00:00:00Z",
    });
    let line = json!({"version": 1, "seq": 1, "changes": [{"id": "session", "value": record}]});
    std::fs::write(
        &path,
        format!("{}\n", serde_json::to_string(&line).unwrap()),
    )
    .unwrap();
    let opened = server
        .open_session("gen", &session_id, principal())
        .await
        .unwrap();
    let view = opened.configuration().unwrap();
    assert_eq!(view["options"], json!({}));
    assert_eq!(view["values"], json!({}));
    assert!(view.get("branchId").is_none());
    assert!(!serde_json::to_string(&view).unwrap().contains("PRIVATE"));
    server.close().await;
}

/// 声明期的未知字段与未声明选择器都是 `invalid-configuration`/400。
#[tokio::test]
async fn an_unknown_declaration_field_is_rejected() {
    for configuration in [
        json!({"conversations": {"main": {"role": "system"}}}),
        json!({"conversations": {"missing": {"model": ["prov/text"]}}}),
        json!({"limits": {"timeoutMs": {"min": 1, "max": 100}}}),
        json!({"role": "system"}),
    ] {
        let channel = chat(Some(configuration));
        let error = expect_error(define_interactive_channel(channel));
        assert_eq!((error.0.as_str(), error.1), ("invalid-configuration", 400));
    }
    // 声明的范围容纳不下宿主默认值同样拒绝。
    let error = expect_error(define_interactive_channel(chat(Some(json!({
        "conversations": {"main": {"maxOutputTokens": {"min": 1, "max": 64}}},
    })))));
    assert_eq!(error.0, "invalid-configuration");
}

/// 没有用户工具的 channel 仍可被提交 `tools: []`:那是合法的空收紧,不是未知字段。
#[tokio::test]
async fn an_empty_tool_selection_matches_a_channel_without_tools() {
    let data_dir = tempfile::tempdir().unwrap();
    let (_, authorize) = policy();
    let channel = InteractiveChannel {
        configuration: Some(json!({"conversations": {"main": {"tools": []}}})),
        tools: None,
        ..chat(None)
    };
    let server = server(
        data_dir.path(),
        vec![channel.into()],
        FakeProtocol::new(),
        authorize,
    );
    let session = create(&server, "chat").await;
    let view = session.configuration().unwrap();
    assert_eq!(view["options"]["conversations"]["main"]["tools"], json!([]));
    let branch_id = view["branchId"].as_str().unwrap().to_owned();
    let updated = session
        .configure(
            &json!({"conversations": {"main": {"tools": []}}}),
            Some(&branch_id),
        )
        .unwrap();
    assert_eq!(
        updated["values"]["conversations"]["main"]["tools"],
        json!([])
    );
    // 该位置没有可用工具,任何非空选择都是 invalid-configuration。
    let error = expect_error(session.configure(
        &json!({"conversations": {"main": {"tools": ["read"]}}}),
        Some(&branch_id),
    ));
    assert_eq!((error.0.as_str(), error.1), ("invalid-configuration", 400));
    server.close().await;
}

/// workflow 的选择器是它自己的命名配置,宿主默认取该配置的采样声明。
#[tokio::test]
async fn a_workflow_selector_uses_its_own_host_model() {
    let data_dir = tempfile::tempdir().unwrap();
    let (_, authorize) = policy();
    let initial: Initial = Arc::new(|content: &str| Ok(json!(content)));
    let advance: Advance = Arc::new(|_state: Value, _context: WorkflowContext| {
        Box::pin(async { Ok(()) }) as BoxFuture<'static, Result<(), solaris_agent::Error>>
    });
    let channel = define_workflow_channel(WorkflowChannel {
        recall: None,
        knowledge: Default::default(),
        configuration: Some(json!({"conversations": {"investigate": {
            "model": ["prov/text"],
            "maxOutputTokens": {"min": 1, "max": 64},
            "instructions": {"brief": {"value": "PRIVATE_WF"}},
        }}})),
        configuration_declaration: Default::default(),
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![WorkflowConfiguration {
            name: "investigate".into(),
            model: "prov/text".into(),
            instructions: "Look.".into(),
            max_output_tokens: Some(64),
            ..Default::default()
        }],
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        initial,
        advance,
        read_output: None,
        delegation: None,
        timeout_ms: None,
    })
    .unwrap();
    let server = server(
        data_dir.path(),
        vec![channel.into()],
        FakeProtocol::new(),
        authorize,
    );
    let session = create(&server, "flow").await;
    let view = session.configuration().unwrap();
    assert_eq!(
        view["options"]["conversations"]["investigate"]["instructions"],
        json!({"brief": {"label": "brief"}})
    );
    assert_eq!(
        view["values"]["conversations"]["investigate"],
        json!({"model": "prov/text", "maxOutputTokens": 64})
    );
    assert!(view.get("branchId").is_some());
    assert!(!serde_json::to_string(&view).unwrap().contains("PRIVATE_WF"));
    server.close().await;
}

/// 读取只做一次 session 元数据 `read` 三态检查。
#[tokio::test]
async fn the_read_is_three_state_metadata_only() {
    let data_dir = tempfile::tempdir().unwrap();
    let (policy, authorize) = policy();
    let server = declared_server(data_dir.path(), FakeProtocol::new(), authorize);
    let session = create(&server, "chat").await;
    clear_accesses(&policy);
    session.configuration().unwrap();
    let recorded = accesses(&policy);
    assert_eq!(recorded.len(), 1);
    let access = recorded[0].as_object().unwrap();
    assert_eq!(
        access.keys().map(String::as_str).collect::<Vec<_>>(),
        ["action", "channel", "principal", "sessionId"]
    );
    assert_eq!(access["action"], "read");
    assert_eq!(access["sessionId"], session.session_id());

    set_decision(&policy, "read", Decision::Deny);
    let error = expect_error(session.configuration());
    assert_eq!((error.0.as_str(), error.1), ("forbidden", 403));

    set_decision(&policy, "read", Decision::Unknown);
    let error = expect_error(session.configuration());
    assert_eq!(
        (error.0.as_str(), error.1),
        ("authorization-unavailable", 503)
    );
    clear_decisions(&policy);
    server.close().await;
}

/// 读取不写日志、不派发、不推进提交序号。
#[tokio::test]
async fn the_read_does_not_write_or_dispatch() {
    let data_dir = tempfile::tempdir().unwrap();
    let (_, authorize) = policy();
    let protocol = FakeProtocol::new();
    let server = declared_server(
        data_dir.path(),
        Arc::clone(&protocol) as Arc<dyn Protocol>,
        authorize,
    );
    let session = create(&server, "chat").await;
    let before = journal_bytes(data_dir.path(), session.session_id(), "chat");
    let seq = session.configuration().unwrap()["commitSeq"].clone();
    session.configuration().unwrap();
    assert_eq!(
        journal_bytes(data_dir.path(), session.session_id(), "chat"),
        before
    );
    assert_eq!(session.configuration().unwrap()["commitSeq"], seq);
    assert_eq!(protocol.calls(), 0);
    server.close().await;
}

/// 冷开得到同一个视图。
#[tokio::test]
async fn a_cold_open_returns_the_same_view() {
    let data_dir = tempfile::tempdir().unwrap();
    let (_, authorize) = policy();
    let server = declared_server(data_dir.path(), FakeProtocol::new(), authorize.clone());
    let session = create(&server, "chat").await;
    let session_id = session.session_id().to_owned();
    let first = session.configuration().unwrap();
    server.close().await;

    let server = declared_server(data_dir.path(), FakeProtocol::new(), authorize);
    let reopened = server
        .open_session("chat", &session_id, principal())
        .await
        .unwrap();
    assert_eq!(reopened.configuration().unwrap(), first);
    server.close().await;
}

// ---- PUT:完整替换、单批提交与分支确认 --------------------------------------

/// 一次 PUT 完整替换显式层,并与新时间线节点同批提交。
#[tokio::test]
async fn a_put_replaces_the_explicit_layer_in_one_batch() {
    let data_dir = tempfile::tempdir().unwrap();
    let (policy, authorize) = policy();
    let protocol = FakeProtocol::new();
    let server = declared_server(
        data_dir.path(),
        Arc::clone(&protocol) as Arc<dyn Protocol>,
        authorize,
    );
    let session = create(&server, "chat").await;
    let before = session.configuration().unwrap();
    let branch_id = before["branchId"].as_str().unwrap().to_owned();
    let head = session.view().unwrap()["branch"]["head"].clone();
    let lines = journal_lines(data_dir.path(), session.session_id(), "chat").len();
    clear_accesses(&policy);

    let view = session.configure(&selection(), Some(&branch_id)).unwrap();
    assert_eq!(
        view["values"]["conversations"]["main"],
        json!({"model": "prov/other", "maxOutputTokens": 32, "tools": ["read"],
               "instructions": "review"})
    );
    assert_eq!(view["values"]["limits"]["timeoutMs"], 2000);
    assert_eq!(
        view["values"]["knowledge"],
        json!(["software-engineer/archtecture"])
    );
    assert_eq!(view["values"]["delegation"], before["values"]["delegation"]);
    assert_eq!(
        view["values"]["conversations"]["delegate:research"],
        before["values"]["conversations"]["delegate:research"]
    );
    assert_eq!(view["options"], before["options"]);
    assert_eq!(view["branchId"], branch_id);
    assert_eq!(
        journal_lines(data_dir.path(), session.session_id(), "chat").len(),
        lines + 1
    );
    let batch = last_batch(data_dir.path(), session.session_id(), "chat");
    assert_eq!(stored(&batch, "configuration"), Some(selection()));
    assert_eq!(
        stored(&batch, &format!("configuration:{branch_id}")),
        Some(selection())
    );
    let current = records(data_dir.path(), session.session_id(), "chat")["current"].clone();
    assert_ne!(current["head"], head);
    assert_eq!(current["branchId"], branch_id);
    assert_eq!(
        binding_versions(data_dir.path(), session.session_id(), "chat").len(),
        1
    );
    assert_eq!(protocol.calls(), 0);
    let recorded = accesses(&policy);
    assert_eq!(
        recorded
            .iter()
            .map(|access| (
                access["action"].as_str().unwrap_or_default().to_owned(),
                access["model"].as_str().map(str::to_owned),
                access["sources"].clone(),
            ))
            .collect::<Vec<_>>(),
        vec![
            ("configure".to_owned(), None, Value::Null),
            (
                "configure".to_owned(),
                Some("prov/other".to_owned()),
                Value::Null
            ),
            (
                "configure".to_owned(),
                None,
                json!(["skill:software-engineer/archtecture"])
            ),
        ]
    );
    assert!(recorded.iter().all(|access| access.get("tool").is_none()));
    // 配置提交不接纳输入:日志里没有任何 input 记录。
    assert!(
        !records(data_dir.path(), session.session_id(), "chat")
            .keys()
            .any(|id| id.starts_with("input:"))
    );
    server.close().await;
}

/// PUT 的显式层经冷开仍然生效。
#[tokio::test]
async fn a_put_survives_a_cold_open() {
    let data_dir = tempfile::tempdir().unwrap();
    let (_, authorize) = policy();
    let server = declared_server(data_dir.path(), FakeProtocol::new(), authorize.clone());
    let session = create(&server, "chat").await;
    let branch_id = session.configuration().unwrap()["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    let view = session.configure(&selection(), Some(&branch_id)).unwrap();
    let session_id = session.session_id().to_owned();
    server.close().await;

    let server = declared_server(data_dir.path(), FakeProtocol::new(), authorize);
    let reopened = server
        .open_session("chat", &session_id, principal())
        .await
        .unwrap();
    assert_eq!(reopened.configuration().unwrap(), view);
    server.close().await;
}

/// `values: {}` 清空显式层,回到创建快照的宿主默认。
#[tokio::test]
async fn empty_values_restore_the_host_defaults() {
    let data_dir = tempfile::tempdir().unwrap();
    let (_, authorize) = policy();
    let server = declared_server(data_dir.path(), FakeProtocol::new(), authorize);
    let session = create(&server, "chat").await;
    let defaults = session.configuration().unwrap();
    let branch_id = defaults["branchId"].as_str().unwrap().to_owned();
    session.configure(&selection(), Some(&branch_id)).unwrap();
    let lines = journal_lines(data_dir.path(), session.session_id(), "chat").len();
    let restored = session.configure(&json!({}), Some(&branch_id)).unwrap();
    assert_eq!(restored["values"], defaults["values"]);
    assert_eq!(restored["options"], defaults["options"]);
    assert_eq!(
        journal_lines(data_dir.path(), session.session_id(), "chat").len(),
        lines + 1
    );
    let batch = last_batch(data_dir.path(), session.session_id(), "chat");
    assert_eq!(stored(&batch, "configuration"), Some(json!({})));
    server.close().await;
}

/// 形状失败一律零写入、零授权。
#[tokio::test]
async fn shape_failures_write_nothing() {
    let data_dir = tempfile::tempdir().unwrap();
    let (policy, authorize) = policy();
    let server = declared_server(data_dir.path(), FakeProtocol::new(), authorize);
    let session = create(&server, "chat").await;
    let branch_id = session.configuration().unwrap()["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    let before = journal_bytes(data_dir.path(), session.session_id(), "chat");
    for values in [
        json!({"role": "system"}),
        json!({"conversations": {"main": {"role": "system"}}}),
        json!({"conversations": {"main": {"tools": ["read", "read"]}}}),
        json!({"limits": {"timeoutMs": null}}),
        json!({"conversations": {"missing": {"model": "prov/text"}}}),
        json!({"conversations": {"main": {"model": "prov/absent"}}}),
        json!({"limits": {"timeoutMs": true}}),
        json!({"limits": {"timeoutMs": 0}}),
        json!({"conversations": {"main": {"model": "prov/other"}}}),
        json!({"knowledge": [
            "software-engineer/archtecture",
            "software-engineer/archtecture",
        ]}),
    ] {
        clear_accesses(&policy);
        let error = expect_error(session.configure(&values, Some(&branch_id)));
        assert_eq!(
            (error.0.as_str(), error.1),
            ("invalid-configuration", 400),
            "values: {values}"
        );
        assert_eq!(
            journal_bytes(data_dir.path(), session.session_id(), "chat"),
            before
        );
        assert!(accesses(&policy).is_empty(), "values: {values}");
    }
    server.close().await;
}

/// `configure` 三态先于分支确认:拒绝与当前不明都零写入。
#[tokio::test]
async fn the_configure_permission_is_three_state() {
    let data_dir = tempfile::tempdir().unwrap();
    let (policy, authorize) = policy();
    let server = declared_server(data_dir.path(), FakeProtocol::new(), authorize);
    let session = create(&server, "chat").await;
    let branch_id = session.configuration().unwrap()["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    let before = journal_bytes(data_dir.path(), session.session_id(), "chat");
    for (decision, code, status) in [
        (Decision::Deny, "forbidden", 403),
        (Decision::Unknown, "authorization-unavailable", 503),
    ] {
        set_decision(&policy, "configure", decision);
        clear_accesses(&policy);
        let error = expect_error(session.configure(&selection(), Some(&branch_id)));
        assert_eq!((error.0.as_str(), error.1), (code, status));
        assert_eq!(
            journal_bytes(data_dir.path(), session.session_id(), "chat"),
            before
        );
        let models = accesses(&policy)
            .iter()
            .map(|access| access["model"].clone())
            .collect::<Vec<_>>();
        assert_eq!(models, vec![Value::Null]);
    }
    // 形状通过后才问 configure;拒绝必须抢在缺 branchId 之前。
    set_decision(&policy, "configure", Decision::Deny);
    clear_accesses(&policy);
    let error = expect_error(session.configure(&selection(), None));
    assert_eq!(error.0, "forbidden");
    assert_eq!(accesses(&policy)[0]["action"], "configure");
    assert_eq!(
        journal_bytes(data_dir.path(), session.session_id(), "chat"),
        before
    );
    clear_decisions(&policy);
    server.close().await;
}

/// 分支必须携带且等于 current;过期分支是 409。
#[tokio::test]
async fn the_branch_is_required_and_current() {
    let data_dir = tempfile::tempdir().unwrap();
    let (policy, authorize) = policy();
    let server = declared_server(data_dir.path(), FakeProtocol::new(), authorize);
    let session = create(&server, "chat").await;
    let before = journal_bytes(data_dir.path(), session.session_id(), "chat");
    for (branch, code, status) in [
        (None, "invalid-branch-id", 400),
        (Some(""), "invalid-branch-id", 400),
        (Some("expired-branch"), "stale-branch", 409),
    ] {
        clear_accesses(&policy);
        let error = expect_error(session.configure(&selection(), branch));
        assert_eq!((error.0.as_str(), error.1), (code, status));
        let recorded = accesses(&policy);
        assert_eq!(recorded[0]["action"], "configure");
        assert!(recorded[0].get("model").is_none());
    }
    assert_eq!(
        journal_bytes(data_dir.path(), session.session_id(), "chat"),
        before
    );
    server.close().await;
}

/// generation 没有分支:显式给出分支是 `unsupported-capability`,批次只有该记录。
#[tokio::test]
async fn a_generation_configure_has_no_branch() {
    let data_dir = tempfile::tempdir().unwrap();
    let (_, authorize) = policy();
    let generation = define_generation_channel(GenerationChannel {
        configuration: Some(json!({"conversations": {"generate": {
            "model": ["prov/text"],
            "maxOutputTokens": {"min": 1, "max": 64},
        }}})),
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Answer.".into(),
        max_output_tokens: Some(64),
        ..Default::default()
    })
    .unwrap();
    let server = server(
        data_dir.path(),
        vec![generation.into()],
        FakeProtocol::new(),
        authorize,
    );
    let plain = create(&server, "gen").await;
    let view = plain
        .configure(
            &json!({"conversations": {"generate": {"maxOutputTokens": 16}}}),
            None,
        )
        .unwrap();
    assert!(view.get("branchId").is_none());
    assert_eq!(
        view["values"]["conversations"]["generate"],
        json!({"model": "prov/text", "maxOutputTokens": 16})
    );
    assert_eq!(
        change_ids(&last_batch(data_dir.path(), plain.session_id(), "gen")),
        ["configuration"]
    );
    let lines = journal_lines(data_dir.path(), plain.session_id(), "gen").len();
    let error = expect_error(plain.configure(&json!({}), Some("nope")));
    assert_eq!((error.0.as_str(), error.1), ("unsupported-capability", 400));
    assert_eq!(
        journal_lines(data_dir.path(), plain.session_id(), "gen").len(),
        lines
    );
    server.close().await;
}

/// 同值重试零追加、零派发,也不需要新的业务输入。
#[tokio::test]
async fn the_same_explicit_layer_does_not_append() {
    let data_dir = tempfile::tempdir().unwrap();
    let (policy, authorize) = policy();
    let protocol = FakeProtocol::new();
    let server = declared_server(
        data_dir.path(),
        Arc::clone(&protocol) as Arc<dyn Protocol>,
        authorize,
    );
    let session = create(&server, "chat").await;
    let branch_id = session.configuration().unwrap()["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    session.configure(&selection(), Some(&branch_id)).unwrap();
    let seq = session.configuration().unwrap()["commitSeq"].clone();
    let before = journal_bytes(data_dir.path(), session.session_id(), "chat");
    let calls = protocol.calls();
    clear_accesses(&policy);
    let again = session.configure(&selection(), Some(&branch_id)).unwrap();
    assert_eq!(
        again["values"]["conversations"]["main"]["model"],
        "prov/other"
    );
    assert_eq!(session.configuration().unwrap()["commitSeq"], seq);
    assert_eq!(
        journal_bytes(data_dir.path(), session.session_id(), "chat"),
        before
    );
    assert_eq!(protocol.calls(), calls);
    assert_eq!(accesses(&policy)[0]["action"], "configure");
    server.close().await;
}

/// 所选模型当前无权限时零写入,且授权描述里没有 tool。
#[tokio::test]
async fn a_selected_model_without_permission_writes_nothing() {
    let data_dir = tempfile::tempdir().unwrap();
    let (policy, authorize) = policy();
    let server = declared_server(data_dir.path(), FakeProtocol::new(), authorize);
    let session = create(&server, "chat").await;
    let branch_id = session.configuration().unwrap()["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    let before = journal_bytes(data_dir.path(), session.session_id(), "chat");
    for (decision, code, status) in [
        (Decision::Deny, "forbidden", 403),
        (Decision::Unknown, "authorization-unavailable", 503),
    ] {
        set_model_decision(&policy, "prov/other", decision);
        clear_accesses(&policy);
        let error = expect_error(session.configure(&selection(), Some(&branch_id)));
        assert_eq!((error.0.as_str(), error.1), (code, status));
        assert_eq!(
            journal_bytes(data_dir.path(), session.session_id(), "chat"),
            before
        );
        let recorded = accesses(&policy);
        let models = recorded
            .iter()
            .map(|access| access["model"].clone())
            .collect::<Vec<_>>();
        assert_eq!(models, vec![Value::Null, json!("prov/other")]);
        assert!(recorded.iter().all(|access| access.get("tool").is_none()));
    }
    clear_decisions(&policy);
    server.close().await;
}

/// 同一 head 上的两个 PUT 至多一个提交:后一个在锁内复查时看到头已移动。
#[tokio::test]
async fn two_puts_on_one_head_let_only_one_commit() {
    let data_dir = tempfile::tempdir().unwrap();
    let (policy, authorize) = policy();
    let protocol = FakeProtocol::new();
    let server = declared_server(
        data_dir.path(),
        Arc::clone(&protocol) as Arc<dyn Protocol>,
        authorize,
    );
    let session = create(&server, "chat").await;
    let branch_id = session.configuration().unwrap()["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    let head = session.view().unwrap()["branch"]["head"].clone();
    let seq = session.configuration().unwrap()["commitSeq"]
        .as_u64()
        .unwrap();

    let inner: Arc<Mutex<Option<Value>>> = Arc::new(Mutex::new(None));
    let failure: Arc<Mutex<Option<(String, u16)>>> = Arc::new(Mutex::new(None));
    let fired = Arc::new(AtomicBool::new(false));
    {
        let session = Arc::clone(&session);
        let inner = Arc::clone(&inner);
        let failure = Arc::clone(&failure);
        let fired = Arc::clone(&fired);
        let branch_id = branch_id.clone();
        policy.lock().unwrap().hook = Some(Arc::new(move |access: &Value| {
            if access["model"] != "prov/other" || fired.swap(true, Ordering::SeqCst) {
                return;
            }
            match session.configure(&json!({"limits": {"timeoutMs": 1500}}), Some(&branch_id)) {
                Ok(view) => *inner.lock().unwrap() = Some(view),
                Err(error) => *failure.lock().unwrap() = Some((error.code, error.status)),
            }
        }));
    }
    let error = expect_error(session.configure(
        &json!({"conversations": {"main": {
            "model": "prov/other", "maxOutputTokens": 32,
        }}}),
        Some(&branch_id),
    ));
    policy.lock().unwrap().hook = None;
    assert_eq!((error.0.as_str(), error.1), ("stale-branch", 409));
    assert!(failure.lock().unwrap().is_none());
    let inner = inner
        .lock()
        .unwrap()
        .clone()
        .expect("the inner PUT committed");
    assert_eq!(inner["values"]["limits"]["timeoutMs"], 1500);
    assert_eq!(
        inner["values"]["conversations"]["main"]["model"],
        "prov/text"
    );
    assert_eq!(
        session.configuration().unwrap()["commitSeq"]
            .as_u64()
            .unwrap(),
        seq + 1
    );
    assert_ne!(session.view().unwrap()["branch"]["head"], head);
    assert_eq!(
        records(data_dir.path(), session.session_id(), "chat")["configuration"],
        json!({"limits": {"timeoutMs": 1500}})
    );
    assert_eq!(protocol.calls(), 0);
    server.close().await;
}

/// 配置更新不打扰运行中的 turn、不改变队列、不取消任何东西。
#[tokio::test]
async fn a_configure_does_not_touch_a_running_turn() {
    let data_dir = tempfile::tempdir().unwrap();
    let (_, authorize) = policy();
    let protocol = PendingProtocol::new();
    let server = declared_server(
        data_dir.path(),
        Arc::clone(&protocol) as Arc<dyn Protocol>,
        authorize,
    );
    let session = create(&server, "chat").await;
    let owner = session.submit("running", "question").unwrap();
    protocol.wait_started().await;
    session.submit("queued", "later").unwrap();
    let branch_id = session.configuration().unwrap()["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    let frozen = business(&records(data_dir.path(), session.session_id(), "chat"));
    let view = session
        .configure(&json!({"limits": {"timeoutMs": 1500}}), Some(&branch_id))
        .unwrap();
    assert_eq!(view["values"]["limits"]["timeoutMs"], 1500);
    let after = records(data_dir.path(), session.session_id(), "chat");
    assert_eq!(business(&after), frozen);
    assert_eq!(
        session.find_input("queued").unwrap().unwrap()["delivery"],
        "queued"
    );
    assert!(!protocol.cancelled());
    protocol.release();
    assert_eq!(
        owner.wait().await,
        json!({"status": "completed", "output": "late"})
    );
    server.close().await;
}
