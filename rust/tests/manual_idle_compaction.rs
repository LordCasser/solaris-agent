//! 空闲边界手动压缩(`Session::compact`)集成验收:能力位、准入校验、授权与显式选择冻结、
//! 采用投影与 B 波召回衔接、滚动压缩与分支安全点继承、在途互斥与作用域取消隔离、回调重入串行。

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    ActivityQuery, AgentServer, Authorize, CancelOptions, Channel, Decision, Error,
    GenerationChannel, InteractiveChannel, LoopChannel, MessageQuery, ModelStream, Protocol,
    Replay, ServerOptions, Session, ToolDefinition, UsageQuery, WorkflowChannel,
    WorkflowConfiguration, define_generation_channel, define_interactive_channel,
    define_loop_channel, define_tool, define_workflow_channel,
};
use tokio::sync::Notify;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(8);
const NOTE: &str = "此摘要仅描述被替换历史";

fn short_summary() -> String {
    [
        "任务与约束",
        "事实与证据",
        "已完成动作",
        "未决问题",
        "当时的工作位置",
    ]
    .map(|heading| format!("{heading}\n简"))
    .join("\n")
}

fn principal() -> Value {
    json!({"namespace": "test", "id": "alice"})
}

fn provider() -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [
            {"id": "text", "contextTokens": 8192, "maxOutputTokens": 512},
            {"id": "small", "contextTokens": 1800, "maxOutputTokens": 512},
            {"id": "other", "contextTokens": 4096, "maxOutputTokens": 256},
        ],
    })
}

#[derive(Default)]
struct Latch {
    open: AtomicBool,
    changed: Notify,
}

impl Latch {
    fn reset(&self) {
        self.open.store(false, Ordering::SeqCst);
    }

    fn release(&self) {
        self.open.store(true, Ordering::SeqCst);
        self.changed.notify_waiters();
    }

    async fn wait(&self) {
        loop {
            let notified = self.changed.notified();
            if self.open.load(Ordering::SeqCst) {
                return;
            }
            notified.await;
        }
    }
}

struct ManualProtocol {
    requests: Mutex<Vec<Value>>,
    hold_maintenance: AtomicBool,
    hold_business: AtomicBool,
    entered: Arc<Latch>,
    release: Arc<Latch>,
    answer: Mutex<String>,
    candidate: Mutex<String>,
    custom: Mutex<Option<Arc<dyn Fn(&Value) -> Option<Value> + Send + Sync>>>,
}

impl ManualProtocol {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            requests: Mutex::new(Vec::new()),
            hold_maintenance: AtomicBool::new(false),
            hold_business: AtomicBool::new(false),
            entered: Arc::new(Latch::default()),
            release: Arc::new(Latch::default()),
            answer: Mutex::new("original".repeat(1000)),
            candidate: Mutex::new(short_summary()),
            custom: Mutex::new(None),
        })
    }

    fn requests(&self) -> Vec<Value> {
        self.requests.lock().unwrap().clone()
    }

    fn set_answer(&self, text: impl Into<String>) {
        *self.answer.lock().unwrap() = text.into();
    }

    fn set_candidate(&self, text: impl Into<String>) {
        *self.candidate.lock().unwrap() = text.into();
    }
}

fn is_maintenance(request: &Value) -> bool {
    request["payload"]["messages"]
        .as_array()
        .and_then(|messages| messages.get(1))
        .and_then(|m| m["content"].as_str())
        .is_some_and(|text| text.starts_with("Historical source only;"))
}

#[async_trait]
impl Protocol for ManualProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.requests.lock().unwrap().push(request.clone());
        let maintenance = is_maintenance(&request);
        let custom_reply = self
            .custom
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|handler| handler(&request));
        let event = if let Some(reply) = custom_reply {
            reply
        } else {
            let text = if maintenance {
                self.candidate.lock().unwrap().clone()
            } else {
                self.answer.lock().unwrap().clone()
            };
            json!({
                "type": "result",
                "stop": "stop",
                "text": text,
                "usage": {"input": 31, "output": 7},
            })
        };
        let should_hold = (maintenance && self.hold_maintenance.load(Ordering::SeqCst))
            || (!maintenance && self.hold_business.load(Ordering::SeqCst));
        if should_hold {
            let (tx, rx) = tokio::sync::oneshot::channel();
            let entered = Arc::clone(&self.entered);
            let release = Arc::clone(&self.release);
            tokio::spawn(async move {
                entered.release();
                release.wait().await;
                let _ = tx.send(Ok(event));
            });
            return Ok(Box::pin(futures_util::stream::once(async move {
                rx.await.unwrap()
            })));
        }
        Ok(Box::pin(futures_util::stream::iter([Ok(event)])))
    }
}

fn journal_rows(data_dir: &Path, channel: &str, session_id: &str) -> Vec<Value> {
    let path = data_dir.join(channel).join(format!("{session_id}.jsonl"));
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn journal_records(data_dir: &Path, channel: &str, session_id: &str) -> BTreeMap<String, Value> {
    let mut records = BTreeMap::new();
    for row in journal_rows(data_dir, channel, session_id) {
        for change in row["changes"].as_array().unwrap() {
            records.insert(
                change["id"].as_str().unwrap().to_owned(),
                change["value"].clone(),
            );
        }
    }
    records
}

fn journal_versions(
    data_dir: &Path,
    channel: &str,
    session_id: &str,
    record_id: &str,
) -> Vec<Value> {
    let mut out = Vec::new();
    for row in journal_rows(data_dir, channel, session_id) {
        for change in row["changes"].as_array().unwrap() {
            if change["id"] == record_id {
                out.push(change["value"].clone());
            }
        }
    }
    out
}

fn current_head(session: &Session) -> Value {
    session.safe_points(None, None, None).unwrap()["branch"].clone()
}

async fn run_turn(session: &Arc<Session>, id: &str) {
    let outcome = tokio::time::timeout(WAIT, session.submit(id, id).unwrap().wait())
        .await
        .unwrap();
    assert_eq!(outcome["status"], "completed", "{outcome}");
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
}

fn expect_err<T: std::fmt::Debug>(res: Result<T, Error>, code: &str, status: u16) {
    let err = res.expect_err(&format!("expected error {code} ({status})"));
    assert_eq!((err.code.as_str(), err.status), (code, status), "{err:?}");
}

fn chat_channel(instructions: &str) -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: instructions.into(),
        configuration: Some(json!({
            "conversations": {
                "main": {
                    "model": ["prov/text", "prov/small", "prov/other"],
                }
            }
        })),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn make_server(
    data_dir: &Path,
    channels: Vec<Channel>,
    protocol: Arc<ManualProtocol>,
    authorize: Authorize,
    tools: Vec<ToolDefinition>,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels,
        providers: vec![provider()],
        registered_tools: tools,
        mcp_sources: Vec::new(),
        authorize,
        resolve_credential: Arc::new(|_, _| Ok("key".into())),
        protocol: Some(protocol),
    })
    .unwrap()
}

#[tokio::test]
async fn manual_admission_validates_checks_authority_and_records_noops() {
    let dir = tempfile::tempdir().unwrap();
    let protocol = ManualProtocol::new();
    let gate: Arc<Mutex<Arc<dyn Fn(&Value) -> Decision + Send + Sync>>> =
        Arc::new(Mutex::new(Arc::new(|_| Decision::Allow)));
    let gate_c = Arc::clone(&gate);
    let server = make_server(
        dir.path(),
        vec![chat_channel("Chat.")],
        Arc::clone(&protocol),
        Arc::new(move |access| {
            let handler = gate_c.lock().unwrap().clone();
            handler(access)
        }),
        Vec::new(),
    );
    let session_id = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();

    let head = current_head(&session);
    let before = journal_rows(dir.path(), "chat", &session_id).len();

    expect_err(
        session
            .compact(
                "a",
                &json!({"branchId": head["branchId"], "head": head["head"], "extra": true}),
            )
            .await,
        "invalid-input",
        400,
    );
    expect_err(session.compact("/", &head).await, "invalid-request-id", 400);
    expect_err(
        session
            .compact("a", &json!({"branchId": head["branchId"], "head": ""}))
            .await,
        "invalid-head",
        400,
    );
    expect_err(
        session
            .compact("a", &json!({"branchId": head["branchId"], "head": "stale"}))
            .await,
        "stale-branch",
        409,
    );

    // Implementation drift must reject with implementation-incompatible and zero writes.
    server.close().await;
    let drifted = make_server(
        dir.path(),
        vec![chat_channel("Changed instructions.")],
        Arc::clone(&protocol),
        Arc::new(|_| Decision::Allow),
        Vec::new(),
    );
    let drifted_session = drifted
        .open_session("chat", &session_id, principal())
        .await
        .unwrap();
    expect_err(
        drifted_session.compact("a", &head).await,
        "implementation-incompatible",
        409,
    );
    assert_eq!(journal_rows(dir.path(), "chat", &session_id).len(), before);
    drifted.close().await;

    let gate_c = Arc::clone(&gate);
    let server = make_server(
        dir.path(),
        vec![chat_channel("Chat.")],
        Arc::clone(&protocol),
        Arc::new(move |access| {
            let handler = gate_c.lock().unwrap().clone();
            handler(access)
        }),
        Vec::new(),
    );
    let session = server
        .open_session("chat", &session_id, principal())
        .await
        .unwrap();

    for action in ["configure", "execute"] {
        for (decision, code, status) in [
            (Decision::Deny, "forbidden", 403),
            (Decision::Unknown, "authorization-unavailable", 503),
        ] {
            let target_action = action.to_owned();
            *gate.lock().unwrap() = Arc::new(move |access| {
                if access["action"] == target_action {
                    decision
                } else {
                    Decision::Allow
                }
            });
            expect_err(session.compact("a", &head).await, code, status);
        }
    }
    assert_eq!(journal_rows(dir.path(), "chat", &session_id).len(), before);

    *gate.lock().unwrap() = Arc::new(|access| {
        if access["action"] == "read" {
            Decision::Deny
        } else {
            Decision::Allow
        }
    });
    let created = session.compact("a", &head).await.unwrap();
    assert_eq!(created["created"], true);
    assert_eq!(created["status"], "noop");
    assert_eq!(created["reason"], "nothing-to-compact");
    expect_err(session.compact("a", &head).await, "forbidden", 403);
    expect_err(
        session
            .compact("a", &json!({"branchId": "other", "head": head["head"]}))
            .await,
        "compaction-id-conflict",
        409,
    );
    assert_eq!(
        journal_rows(dir.path(), "chat", &session_id).len(),
        before + 1
    );

    *gate.lock().unwrap() = Arc::new(|access| {
        if access["action"] == "read" {
            Decision::Allow
        } else {
            Decision::Deny
        }
    });
    let mut expected_replay = created.clone();
    expected_replay["created"] = json!(false);
    assert_eq!(session.compact("a", &head).await.unwrap(), expected_replay);

    *gate.lock().unwrap() = Arc::new(|_| Decision::Allow);
    protocol.set_answer("short");
    run_turn(&session, "short").await;
    let next_head = current_head(&session);
    assert_eq!(
        session.compact("tail", &next_head).await.unwrap()["status"],
        "noop"
    );
    assert_eq!(protocol.requests().len(), 1);
    server.close().await;
}

#[tokio::test]
async fn non_interactive_channels_reject_compaction_before_body_authority_and_append() {
    let dir = tempfile::tempdir().unwrap();
    let protocol = ManualProtocol::new();
    let actions: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let actions_c = Arc::clone(&actions);

    let generation: Channel = define_generation_channel(GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: String::new(),
        ..Default::default()
    })
    .unwrap()
    .into();
    let wf_cfg = WorkflowConfiguration {
        name: "step".into(),
        model: "prov/text".into(),
        instructions: "step".into(),
        ..Default::default()
    };
    let flow: Channel = define_workflow_channel(WorkflowChannel {
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![wf_cfg.clone()],
        initial: Arc::new(|_| Ok(json!({}))),
        advance: Arc::new(|_, _| Box::pin(async { Ok(()) })),
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        timeout_ms: None,
        progress: None,
        read_output: None,
        delegation: None,
        configuration: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        recall: None,
    })
    .unwrap()
    .into();
    let looped: Channel = define_loop_channel(LoopChannel {
        name: "loop".into(),
        version: "1".into(),
        interval_ms: 1000,
        configurations: vec![wf_cfg],
        initial: Arc::new(|_| Ok(json!({}))),
        advance: Arc::new(|_, _| Box::pin(async { Ok(()) })),
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        timeout_ms: None,
        progress: None,
        read_output: None,
        delegation: None,
        configuration: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        recall: None,
    })
    .unwrap()
    .into();

    let server = make_server(
        dir.path(),
        vec![generation, flow, looped],
        protocol,
        Arc::new(move |access| {
            actions_c
                .lock()
                .unwrap()
                .push(access["action"].as_str().unwrap_or_default().to_owned());
            Decision::Allow
        }),
        Vec::new(),
    );
    for name in ["gen", "flow", "loop"] {
        let sid = Uuid::new_v4().to_string();
        let session = server
            .create_session(name, &sid, principal(), None)
            .await
            .unwrap();
        assert_eq!(
            session.view().unwrap()["capabilities"]["manualCompact"],
            false
        );
        let before = journal_rows(dir.path(), name, &sid).len();
        actions.lock().unwrap().clear();
        expect_err(
            session.compact("", &json!({})).await,
            "unsupported-capability",
            400,
        );
        assert_eq!(journal_rows(dir.path(), name, &sid).len(), before);
        assert!(actions.lock().unwrap().is_empty());
    }
    server.close().await;
}

fn skill_root() -> &'static str {
    static ROOT: OnceLock<String> = OnceLock::new();
    ROOT.get_or_init(|| {
        let root = tempfile::tempdir().unwrap().keep();
        let skill = root.join("software-engineer").join("archtecture");
        std::fs::create_dir_all(&skill).unwrap();
        std::fs::write(skill.join("SKILL.md"), "ARCH_SKILL_PRIVATE").unwrap();
        root.into_os_string().into_string().unwrap()
    })
}

#[tokio::test]
async fn idle_compaction_freezes_main_selection_and_rebind_reenters_selection() {
    let dir = tempfile::tempdir().unwrap();
    let protocol = ManualProtocol::new();
    let actions: Arc<Mutex<Vec<(String, Option<String>)>>> = Arc::new(Mutex::new(Vec::new()));
    let hook: Arc<Mutex<Option<Arc<dyn Fn(&Value) + Send + Sync>>>> = Arc::new(Mutex::new(None));
    let actions_c = Arc::clone(&actions);
    let hook_c = Arc::clone(&hook);

    let read_tool = define_tool(ToolDefinition {
        name: "read".into(),
        description: "read".into(),
        parameters: json!({"type": "object"}),
        parse: None,
        execute: Arc::new(|_| Box::pin(async { Ok(json!("ok")) })),
        to_model: None,
        sources: vec!["probe".into()],
        replay: Replay::Safe,
    })
    .unwrap();
    let channel: Channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat.".into(),
        max_output_tokens: Some(128),
        timeout_ms: Some(30_000),
        tools: Some(vec!["read".into()]),
        configuration: Some(json!({
            "conversations": {
                "main": {
                    "instructions": {"review": {"label": "审查", "value": "PRIV"}},
                    "model": ["prov/text", "prov/other"],
                    "maxOutputTokens": {"min": 1, "max": 128},
                    "tools": ["read"],
                }
            },
            "limits": {"timeoutMs": {"min": 1000, "max": 30000}},
            "knowledge": {
                "directory": skill_root(),
                "ids": ["software-engineer/archtecture"],
            }
        })),
        ..Default::default()
    })
    .unwrap()
    .into();

    let server = Arc::new(make_server(
        dir.path(),
        vec![channel.clone()],
        Arc::clone(&protocol),
        Arc::new(move |access| {
            actions_c.lock().unwrap().push((
                access["action"].as_str().unwrap_or_default().to_owned(),
                access
                    .get("model")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
            ));
            let maybe_hook = hook_c.lock().unwrap().clone();
            if let Some(run) = maybe_hook {
                run(access);
            }
            Decision::Allow
        }),
        vec![read_tool.clone()],
    ));
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &sid, principal(), None)
        .await
        .unwrap();
    let branch_id = current_head(&session)["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    session
        .configure(
            &json!({
                "conversations": {
                    "main": {
                        "instructions": "review",
                        "model": "prov/other",
                        "maxOutputTokens": 32,
                        "tools": ["read"],
                    }
                },
                "limits": {"timeoutMs": 2000},
                "knowledge": ["software-engineer/archtecture"],
            }),
            Some(&branch_id),
        )
        .unwrap();
    let saved_values = session.configuration().unwrap()["values"].clone();
    let expected_head = current_head(&session);
    let available_hash = session.view().unwrap()["implementation"]["availableHash"]
        .as_str()
        .unwrap()
        .to_owned();
    let bound_hash = session.view().unwrap()["implementation"]["boundHash"]
        .as_str()
        .unwrap()
        .to_owned();

    actions.lock().unwrap().clear();
    let receipt = session.compact("selected", &expected_head).await.unwrap();
    assert_eq!(receipt["status"], "noop");
    assert_eq!(
        *actions.lock().unwrap(),
        vec![
            ("configure".to_owned(), None),
            ("execute".to_owned(), Some("prov/other".to_owned())),
        ]
    );
    let records = journal_records(dir.path(), "chat", &sid);
    let frozen = &records["compaction-op:selected"];
    assert_eq!(frozen["model"], "prov/other");
    assert_eq!(frozen["maxOutputTokens"], 32);
    assert_eq!(frozen["timeoutMs"], 2000);
    assert_eq!(frozen["boundHash"], bound_hash);
    assert_eq!(
        frozen["sources"],
        json!(["skill:software-engineer/archtecture"])
    );
    assert_eq!(session.configuration().unwrap()["values"], saved_values);

    // Synchronous rebind inside execute callback clears explicit selection without moving head;
    // admit_manual must re-enter and authorize the newly active default model.
    actions.lock().unwrap().clear();
    {
        let server_c = Arc::clone(&server);
        let hook_inner = Arc::clone(&hook);
        let head_c = expected_head.clone();
        let sid_c = sid.clone();
        *hook.lock().unwrap() = Some(Arc::new(move |access| {
            if access["action"] == "execute"
                && access.get("model").and_then(Value::as_str) == Some("prov/other")
            {
                *hook_inner.lock().unwrap() = None;
                server_c
                    .rebind_session("chat", &sid_c, &head_c, &available_hash)
                    .unwrap();
            }
        }));
    }
    assert_eq!(
        session.compact("rebound", &expected_head).await.unwrap()["status"],
        "noop"
    );
    let executed_models: Vec<String> = actions
        .lock()
        .unwrap()
        .iter()
        .filter(|(act, _)| act == "execute")
        .filter_map(|(_, model)| model.clone())
        .collect();
    assert_eq!(executed_models, vec!["prov/other", "prov/text"]);
    let records = journal_records(dir.path(), "chat", &sid);
    assert_eq!(records["compaction-op:rebound"]["model"], "prov/text");

    if let Ok(owned) = Arc::try_unwrap(server) {
        owned.close().await;
    }
    let cold = make_server(
        dir.path(),
        vec![channel],
        protocol,
        Arc::new(|_| Decision::Allow),
        vec![read_tool],
    );
    let reopened = cold.open_session("chat", &sid, principal()).await.unwrap();
    assert_eq!(
        reopened.view().unwrap()["capabilities"]["manualCompact"],
        true
    );
    let init = &journal_records(dir.path(), "chat", &sid)["session"];
    assert!(init.get("manualCompact").is_none());
    assert!(init.get("capabilities").is_none());
    cold.close().await;
}

#[tokio::test]
async fn manual_adoption_keeps_timeline_charges_session_only_feeds_recall_rolls_and_inherits_by_branch()
 {
    let dir = tempfile::tempdir().unwrap();
    let protocol = ManualProtocol::new();
    let prior_ref: Arc<Mutex<String>> = Arc::new(Mutex::new(String::new()));
    let prior_ref_c = Arc::clone(&prior_ref);

    *protocol.custom.lock().unwrap() = Some(Arc::new(move |request| {
        if is_maintenance(request) {
            return None;
        }
        let messages = request["payload"]["messages"].as_array().unwrap();
        let last = messages.last().unwrap();
        if last["role"] == "user" && last["content"] == "next" {
            return Some(json!({
                "type": "result",
                "stop": "tools",
                "text": "",
                "toolCalls": [{"id": "rc1", "name": "recall", "arguments": "{\"query\":\"original\"}"}],
                "usage": {"input": 10, "output": 5},
            }));
        }
        if last["role"] == "tool"
            && last["content"]
                .as_str()
                .unwrap_or_default()
                .contains("\"evidence\"")
        {
            let parsed: Value = serde_json::from_str(last["content"].as_str().unwrap()).unwrap();
            let found = parsed["evidence"][0]["ref"].as_str().unwrap().to_owned();
            *prior_ref_c.lock().unwrap() = found.clone();
            return Some(json!({
                "type": "result",
                "stop": "tools",
                "text": "",
                "toolCalls": [{
                    "id": "rc2",
                    "name": "recall",
                    "arguments": json!({"ref": found, "offset": 0, "limit": 8}).to_string(),
                }],
                "usage": {"input": 10, "output": 5},
            }));
        }
        if last["role"] == "tool"
            && last["content"]
                .as_str()
                .unwrap_or_default()
                .contains("\"text\":\"original\"")
        {
            return None;
        }
        if last["role"] == "user" && last["content"] == "after-roll" {
            let stale = prior_ref_c.lock().unwrap().clone();
            return Some(json!({
                "type": "result",
                "stop": "tools",
                "text": "",
                "toolCalls": [{"id": "rc-stale", "name": "recall", "arguments": json!({"ref": stale}).to_string()}],
                "usage": {"input": 10, "output": 5},
            }));
        }
        if last["role"] == "tool"
            && last["content"]
                .as_str()
                .unwrap_or_default()
                .contains("recall-not-found")
        {
            return Some(json!({
                "type": "result",
                "stop": "stop",
                "text": "done",
                "usage": {"input": 10, "output": 5},
            }));
        }
        if last["role"] == "user"
            && matches!(
                last["content"].as_str(),
                Some("probe-inherit" | "probe-earlier" | "quota-turn")
            )
        {
            return Some(json!({
                "type": "result",
                "stop": "stop",
                "text": "probed",
                "usage": {"input": 10, "output": 5},
            }));
        }
        None
    }));

    let server = make_server(
        dir.path(),
        vec![chat_channel("Chat.")],
        Arc::clone(&protocol),
        Arc::new(|_| Decision::Allow),
        Vec::new(),
    );
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &sid, principal(), None)
        .await
        .unwrap();

    run_turn(&session, "same").await;
    run_turn(&session, "two").await;
    let points_before = session.safe_points(None, None, None).unwrap();
    let messages_before = session.messages(MessageQuery::default()).unwrap()["messages"].clone();

    let head = current_head(&session);
    let first = session.compact("same", &head).await.unwrap();
    assert_eq!(first["status"], "adopted", "{first}");
    let points_after = session.safe_points(None, None, None).unwrap();
    assert_eq!(points_after["items"], points_before["items"]);
    assert_eq!(points_after["branch"], points_before["branch"]);
    assert_eq!(
        session.messages(MessageQuery::default()).unwrap()["messages"],
        messages_before
    );
    assert_eq!(
        session.compact("covered", &head).await.unwrap()["status"],
        "noop"
    );
    assert_eq!(protocol.requests().len(), 3);

    // Usage & attribution: session totals include manual-compaction; single-input usage does NOT
    // (even when operationId == requestId == "same").
    let usage = session.usage(UsageQuery::default()).unwrap();
    assert_eq!(usage["totals"]["attempts"], 3);
    assert_eq!(usage["byModel"][0]["usage"]["attempts"], 3);
    assert_eq!(
        usage["byOrigin"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["origin"] == "manual-compaction")
            .unwrap()["usage"]["attempts"],
        1
    );
    assert_eq!(
        usage["byPurpose"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["purpose"] == "summary")
            .unwrap()["usage"]["tokens"]["input"]["observed"],
        31
    );
    for req_id in ["same", "two"] {
        let scoped = session
            .usage(UsageQuery {
                request_id: Some(req_id),
                investigation_ref: None,
            })
            .unwrap();
        assert_eq!(scoped["totals"]["attempts"], 1);
    }

    let records = journal_records(dir.path(), "chat", &sid);
    let fact = &records["compaction:manual:same"];
    assert!(fact.get("replacement").is_none());
    assert_eq!(fact["adoptedOp"], "same");
    let summary_ref = fact["summary"].as_str().unwrap();
    let act = session.activity(ActivityQuery::default()).unwrap();
    assert_eq!(
        act["requests"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["requestRef"] == summary_ref)
            .unwrap()["origin"],
        "manual-compaction"
    );
    assert!(session.response(summary_ref).is_ok());
    assert!(session.context(summary_ref).is_ok());

    // Next turn picks up manual summary + recall + read_artifact and reads exact covered slice.
    run_turn(&session, "next").await;
    assert!(!prior_ref.lock().unwrap().is_empty());
    let next_answer_req = protocol
        .requests()
        .into_iter()
        .find(|req| {
            req["payload"]["messages"]
                .as_array()
                .and_then(|m| m.last())
                .is_some_and(|m| m["role"] == "user" && m["content"] == "next")
        })
        .unwrap();
    assert!(
        next_answer_req["payload"]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| {
                let c = m["content"].as_str().unwrap_or_default();
                c.contains(NOTE) && c.contains(&short_summary())
            })
    );
    for tool_name in ["recall", "read_artifact"] {
        assert!(
            next_answer_req["payload"]["tools"]
                .as_array()
                .unwrap()
                .iter()
                .any(|t| t["name"] == tool_name)
        );
    }

    let p_next = session.safe_points(None, None, None).unwrap()["items"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    // Rolling manual compaction builds on manual:same and invalidates prior_ref on next turn.
    let second = session
        .compact("rolling", &current_head(&session))
        .await
        .unwrap();
    assert_eq!(second["status"], "adopted", "{second}");
    let records = journal_records(dir.path(), "chat", &sid);
    let rolled = &records["compaction:manual:rolling"];
    assert_eq!(rolled["previous"], fact["source"]);
    assert_eq!(rolled["from"], fact["from"]);
    assert!(rolled["to"].as_u64().unwrap() > fact["to"].as_u64().unwrap());
    let rolling_summary_req = protocol.requests().pop().unwrap();
    assert!(
        rolling_summary_req["payload"]["messages"][1]["content"]
            .as_str()
            .unwrap()
            .contains(NOTE)
    );

    run_turn(&session, "after-roll").await;
    let records = journal_records(dir.path(), "chat", &sid);
    assert!(records.iter().any(|(k, v)| {
        k.starts_with("call:")
            && v["name"] == "recall"
            && v["status"] == "failed"
            && v["error"]["code"] == "recall-not-found"
    }));

    // Logical model calls for submission "same" stays 1 (not polluted by operationId == "same").
    let same_logical = records
        .iter()
        .filter(|(k, v)| {
            k.starts_with("request:")
                && v.get("replaces").is_none()
                && v["owner"]["submissionId"] == "same"
        })
        .count();
    assert_eq!(same_logical, 1);

    // Rewind to p_next (after "next") MUST inherit manual:same (and NOT manual:rolling).
    let cur = current_head(&session);
    session
        .rewind(
            "inherit",
            &p_next,
            cur["branchId"].as_str().unwrap(),
            cur["head"].as_str().unwrap(),
        )
        .unwrap();
    run_turn(&session, "probe-inherit").await;
    let inherit_req = protocol.requests().pop().unwrap();
    assert!(
        inherit_req["payload"]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["content"].as_str().unwrap_or_default().contains(NOTE))
    );
    assert!(
        inherit_req["payload"]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["role"] == "user" && m["content"] == "next")
    );

    // Rewind to p2 (the fork point BEFORE manual:same was run on the original branch) MUST NOT inherit manual:same!
    let p2 = points_before["items"].as_array().unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    let cur = current_head(&session);
    session
        .rewind(
            "earlier",
            &p2,
            cur["branchId"].as_str().unwrap(),
            cur["head"].as_str().unwrap(),
        )
        .unwrap();
    run_turn(&session, "probe-earlier").await;
    let earlier_req = protocol.requests().pop().unwrap();
    assert!(
        !earlier_req["payload"]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["content"].as_str().unwrap_or_default().contains(NOTE))
    );
    assert!(
        earlier_req["payload"]
            .get("tools")
            .and_then(Value::as_array)
            .is_none_or(|tools| !tools.iter().any(|t| t["name"] == "recall"))
    );
    server.close().await;
}

#[tokio::test]
async fn configuration_change_during_inflight_manual_summary_applies_only_to_next_admission() {
    let dir = tempfile::tempdir().unwrap();
    let protocol = ManualProtocol::new();
    let server = make_server(
        dir.path(),
        vec![chat_channel("Chat.")],
        Arc::clone(&protocol),
        Arc::new(|_| Decision::Allow),
        Vec::new(),
    );
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &sid, principal(), None)
        .await
        .unwrap();

    run_turn(&session, "one").await;
    run_turn(&session, "two").await;

    protocol.hold_maintenance.store(true, Ordering::SeqCst);
    let head = current_head(&session);
    let branch_id = head["branchId"].as_str().unwrap().to_owned();
    let session_c = Arc::clone(&session);
    let head_c = head.clone();
    let running = tokio::spawn(async move { session_c.compact("freeze", &head_c).await });
    tokio::time::timeout(WAIT, protocol.entered.wait())
        .await
        .unwrap();

    session
        .configure(
            &json!({"conversations": {"main": {"model": "prov/small"}}}),
            Some(&branch_id),
        )
        .unwrap();
    protocol.release.release();
    let outcome = running.await.unwrap().unwrap();
    assert_eq!(outcome["status"], "adopted");

    let records = journal_records(dir.path(), "chat", &sid);
    let summary_ref = records["compaction:manual:freeze"]["summary"]
        .as_str()
        .unwrap();
    assert_eq!(
        records[&format!("request:{summary_ref}")]["model"],
        "prov/text"
    );

    protocol.hold_maintenance.store(false, Ordering::SeqCst);
    session
        .compact("new-default", &current_head(&session))
        .await
        .unwrap();
    let records = journal_records(dir.path(), "chat", &sid);
    assert_eq!(records["compaction-op:new-default"]["model"], "prov/small");
    server.close().await;
}

#[tokio::test]
async fn oversize_source_fails_without_send_and_invalid_or_non_shortening_candidates_spend_one_attempt()
 {
    let dir = tempfile::tempdir().unwrap();
    let protocol = ManualProtocol::new();
    let server = make_server(
        dir.path(),
        vec![chat_channel("Chat.")],
        Arc::clone(&protocol),
        Arc::new(|_| Decision::Allow),
        Vec::new(),
    );
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &sid, principal(), None)
        .await
        .unwrap();

    run_turn(&session, "one").await;
    run_turn(&session, "two").await;
    let branch_id = current_head(&session)["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    session
        .configure(
            &json!({"conversations": {"main": {"model": "prov/small"}}}),
            Some(&branch_id),
        )
        .unwrap();

    let failed = session
        .compact("oversize", &current_head(&session))
        .await
        .unwrap();
    assert_eq!(failed["status"], "failed");
    assert_eq!(failed["reason"], "context-budget");
    assert_eq!(protocol.requests().len(), 2);

    session.configure(&json!({}), Some(&branch_id)).unwrap();
    for (id, candidate) in [
        ("invalid", "plain".to_owned()),
        ("reference", format!("{}\n[ref:absent]", short_summary())),
        ("long", format!("{}{}", short_summary(), "x".repeat(9000))),
    ] {
        protocol.set_candidate(candidate);
        let before_calls = protocol.requests().len();
        let res = session.compact(id, &current_head(&session)).await.unwrap();
        assert_eq!(res["status"], "failed", "{id}: {res}");
        assert_eq!(res["reason"], "compaction-rejected", "{id}: {res}");
        assert_eq!(protocol.requests().len(), before_calls + 1, "{id}");
        let records = journal_records(dir.path(), "chat", &sid);
        assert!(
            !records
                .iter()
                .any(|(k, v)| k.starts_with("compaction:") && v.get("adoptedOp").is_some())
        );
    }
    server.close().await;
}

#[tokio::test]
async fn pending_maintenance_excludes_writes_joins_when_idle_and_scoped_cancel_isolates_next_input()
{
    let dir = tempfile::tempdir().unwrap();
    let protocol = ManualProtocol::new();
    let server = make_server(
        dir.path(),
        vec![chat_channel("Chat.")],
        Arc::clone(&protocol),
        Arc::new(|_| Decision::Allow),
        Vec::new(),
    );
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &sid, principal(), None)
        .await
        .unwrap();

    run_turn(&session, "one").await;
    run_turn(&session, "two").await;

    protocol.hold_maintenance.store(true, Ordering::SeqCst);
    let head = current_head(&session);
    let point_id = session.safe_points(None, None, None).unwrap()["items"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    let available_hash = session.view().unwrap()["implementation"]["availableHash"]
        .as_str()
        .unwrap()
        .to_owned();

    let session_c = Arc::clone(&session);
    let head_c = head.clone();
    let running = tokio::spawn(async move { session_c.compact("later", &head_c).await });
    tokio::time::timeout(WAIT, protocol.entered.wait())
        .await
        .unwrap();

    let rows_in_flight = journal_rows(dir.path(), "chat", &sid).len();
    let replay = session.compact("later", &head).await.unwrap();
    assert_eq!(replay["created"], false);
    assert_eq!(replay["status"], "pending");

    expect_err(
        session
            .compact(
                "later",
                &json!({"branchId": head["branchId"], "head": "other"}),
            )
            .await,
        "compaction-id-conflict",
        409,
    );
    expect_err(
        session.compact("other", &head).await,
        "compaction-busy",
        409,
    );
    expect_err(session.submit("new", "q"), "compaction-busy", 409);
    expect_err(session.steer("new", "q"), "compaction-busy", 409);
    expect_err(
        session
            .interrupt_and_send("new", "q", CancelOptions::default(), None)
            .await,
        "compaction-busy",
        409,
    );
    expect_err(
        session.rewind(
            "rw",
            &point_id,
            head["branchId"].as_str().unwrap(),
            head["head"].as_str().unwrap(),
        ),
        "rewind-busy",
        409,
    );
    expect_err(
        server.rebind_session("chat", &sid, &head, &available_hash),
        "session-busy",
        409,
    );
    expect_err(
        session
            .cancel_turn("unknown-turn", CancelOptions::default())
            .await,
        "nothing-to-cancel",
        409,
    );
    assert_eq!(journal_rows(dir.path(), "chat", &sid).len(), rows_in_flight);

    let idle_done = Arc::new(AtomicBool::new(false));
    let idle_done_c = Arc::clone(&idle_done);
    let session_idle = Arc::clone(&session);
    let waiting = tokio::spawn(async move {
        session_idle.when_idle().await.unwrap();
        idle_done_c.store(true, Ordering::SeqCst);
    });
    tokio::task::yield_now().await;
    assert!(!idle_done.load(Ordering::SeqCst));

    let cancel_fut = session.cancel(CancelOptions::default());
    protocol.release.release();
    let cancel_receipt = tokio::time::timeout(WAIT, cancel_fut)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cancel_receipt["status"], "stopped");
    tokio::time::timeout(WAIT, waiting).await.unwrap().unwrap();
    assert!(idle_done.load(Ordering::SeqCst));
    assert_eq!(running.await.unwrap().unwrap()["status"], "cancelled");

    let records = journal_records(dir.path(), "chat", &sid);
    assert!(
        !records
            .iter()
            .any(|(k, v)| k.starts_with("compaction:") && v.get("adoptedOp").is_some())
    );
    assert_eq!(records["stop"]["operationId"], "later");

    // Next input with the exact same ID "later" must NOT be affected by stop.operationId!
    protocol.hold_maintenance.store(false, Ordering::SeqCst);
    protocol.set_answer("after");
    run_turn(&session, "later").await;
    server.close().await;
}

#[tokio::test]
async fn active_or_queued_business_turn_refuses_fresh_compaction_without_journal_revision() {
    let dir = tempfile::tempdir().unwrap();
    let protocol = ManualProtocol::new();
    protocol.hold_business.store(true, Ordering::SeqCst);
    let server = make_server(
        dir.path(),
        vec![chat_channel("Chat.")],
        Arc::clone(&protocol),
        Arc::new(|_| Decision::Allow),
        Vec::new(),
    );
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &sid, principal(), None)
        .await
        .unwrap();

    let first = session.submit("running", "first").unwrap();
    tokio::time::timeout(WAIT, protocol.entered.wait())
        .await
        .unwrap();
    let queued = session.submit("queued", "second").unwrap();
    let _steer = session.steer("steered", "later").unwrap();
    let records = journal_records(dir.path(), "chat", &sid);
    assert_eq!(records["input:steered"]["delivery"], "next-step");
    let head = current_head(&session);
    let before = journal_rows(dir.path(), "chat", &sid).len();

    expect_err(session.compact("busy", &head).await, "compaction-busy", 409);
    assert_eq!(journal_rows(dir.path(), "chat", &sid).len(), before);
    assert!(!journal_records(dir.path(), "chat", &sid).contains_key("compaction-op:busy"));

    protocol.hold_business.store(false, Ordering::SeqCst);
    protocol.release.release();
    assert_eq!(
        tokio::time::timeout(WAIT, first.wait()).await.unwrap()["status"],
        "completed"
    );
    assert_eq!(
        tokio::time::timeout(WAIT, queued.wait()).await.unwrap()["status"],
        "completed"
    );
    server.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn synchronous_authorization_callbacks_serialize_compact_with_competing_compact_and_submit() {
    let dir = tempfile::tempdir().unwrap();
    let protocol = ManualProtocol::new();
    let gate: Arc<Mutex<Arc<dyn Fn(&Value) -> Decision + Send + Sync>>> =
        Arc::new(Mutex::new(Arc::new(|_| Decision::Allow)));
    let gate_c = Arc::clone(&gate);
    let server = make_server(
        dir.path(),
        vec![chat_channel("Chat.")],
        Arc::clone(&protocol),
        Arc::new(move |access| {
            let handler = gate_c.lock().unwrap().clone();
            handler(access)
        }),
        Vec::new(),
    );
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &sid, principal(), None)
        .await
        .unwrap();

    // 1. Same operationId re-entering inside configure callback resolves idempotently with 1 version.
    let winner_head = current_head(&session);
    {
        let gate_inner = Arc::clone(&gate);
        let session_inner = Arc::clone(&session);
        let head_inner = winner_head.clone();
        *gate.lock().unwrap() = Arc::new(move |access| {
            if access["action"] == "configure" {
                *gate_inner.lock().unwrap() = Arc::new(|_| Decision::Allow);
                let s = Arc::clone(&session_inner);
                let h = head_inner.clone();
                tokio::task::block_in_place(|| {
                    let res = tokio::runtime::Handle::current()
                        .block_on(async move { s.compact("winner", &h).await.unwrap() });
                    assert_eq!(res["created"], true);
                });
            }
            Decision::Allow
        });
    }
    let replay = session.compact("winner", &winner_head).await.unwrap();
    assert_eq!(replay["created"], false);
    assert_eq!(
        journal_versions(dir.path(), "chat", &sid, "compaction-op:winner").len(),
        1
    );

    // 2. Synchronous submit inside execute callback advances head -> outer compact gets stale-branch.
    let loser_head = current_head(&session);
    {
        let gate_inner = Arc::clone(&gate);
        let session_inner = Arc::clone(&session);
        *gate.lock().unwrap() = Arc::new(move |access| {
            if access["action"] == "execute" {
                *gate_inner.lock().unwrap() = Arc::new(|_| Decision::Allow);
                let _ = session_inner.submit("input", "q").unwrap();
            }
            Decision::Allow
        });
    }
    expect_err(
        session.compact("loser", &loser_head).await,
        "stale-branch",
        409,
    );
    assert!(!journal_records(dir.path(), "chat", &sid).contains_key("compaction-op:loser"));
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();

    // 3. Competing compact admitted while submit is in its submit callback -> outer submit gets compaction-busy.
    run_turn(&session, "two").await;
    protocol.entered.reset();
    protocol.release.reset();
    protocol.hold_maintenance.store(true, Ordering::SeqCst);
    let inner_head = current_head(&session);
    let inner_task: Arc<Mutex<Option<tokio::task::JoinHandle<Result<Value, Error>>>>> =
        Arc::new(Mutex::new(None));
    {
        let gate_inner = Arc::clone(&gate);
        let session_inner = Arc::clone(&session);
        let protocol_inner = Arc::clone(&protocol);
        let inner_task_c = Arc::clone(&inner_task);
        let head_inner = inner_head.clone();
        *gate.lock().unwrap() = Arc::new(move |access| {
            if access["action"] == "submit" {
                *gate_inner.lock().unwrap() = Arc::new(|_| Decision::Allow);
                let s = Arc::clone(&session_inner);
                let h = head_inner.clone();
                let p = Arc::clone(&protocol_inner);
                tokio::task::block_in_place(|| {
                    let handle = tokio::runtime::Handle::current();
                    let spawned = handle.spawn(async move { s.compact("inner", &h).await });
                    handle.block_on(async {
                        tokio::time::timeout(WAIT, p.entered.wait()).await.unwrap();
                    });
                    *inner_task_c.lock().unwrap() = Some(spawned);
                });
            }
            Decision::Allow
        });
    }
    expect_err(session.submit("outer", "q"), "compaction-busy", 409);
    assert!(!journal_records(dir.path(), "chat", &sid).contains_key("input:outer"));
    protocol.release.release();
    let inner_res = inner_task
        .lock()
        .unwrap()
        .take()
        .unwrap()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(inner_res["status"], "adopted");
    server.close().await;
}
