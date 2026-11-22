//! 模型输入预算计入 session 快照里的 skill 正文。
//!
//! 公开 SDK 反例:4096 窗口配 25 KiB 快照正文。旧实现只估算未附正文的冻结请求,
//! 协议替身因此看得到一次发送;修后这条请求按 `context-budget` 收尾且零发送。
//! 另覆盖拟合时冻结估值与实际投影一致、冷恢复仍用快照、权限与停止/期限优先,
//! 以及 workflow 直接请求已判定失败不因重新估算变成新请求。
//!
//! 自带替身与临时目录,不与其他集成测试二进制共享代码。

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::{Map, Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, CancelOptions, Channel, Clock, Decision, Error,
    GenerationChannel, Initial, ModelStream, Protocol, ServerOptions, Session, WorkflowChannel,
    WorkflowConfiguration, define_generation_channel, define_workflow_channel, use_clock,
};
use uuid::Uuid;

const SKILL_ID: &str = "budget";
const WINDOW: u64 = 4096;
const OUTPUT: u64 = 64;
const SKILL_BYTES: usize = 25 * 1024;
const SNAPSHOT_MARK: &str = "SKILLBODY_SNAPSHOT_7f3a";
const REDEPLOYED: &str = "SKILLBODY_REDEPLOYED_91c2";
const FIT_MARK: &str = "SKILLBODY_FIT_aa01";
const START: &str = "2026-01-01T10:00:00.000Z";
const WAIT: Duration = Duration::from_secs(8);

static LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn principal() -> Value {
    json!({"namespace": "test", "id": "alice"})
}

fn provider(window: u64) -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": window, "maxOutputTokens": 256}],
    })
}

fn skill_body(mark: &str, bytes: usize) -> String {
    let mut body = String::with_capacity(bytes.max(mark.len()));
    body.push_str(mark);
    body.push('\n');
    while body.len() < bytes {
        body.push('S');
    }
    body.truncate(bytes.max(mark.len()));
    body
}

fn write_skill(root: &Path, text: &str) {
    let directory = root.join(SKILL_ID);
    std::fs::create_dir_all(&directory).unwrap();
    std::fs::write(directory.join("SKILL.md"), text).unwrap();
}

fn knowledge(root: &Path) -> Value {
    json!({"directory": root.to_str().unwrap(), "ids": [SKILL_ID]})
}

fn generation(root: &Path, timeout_ms: Option<u64>) -> Channel {
    define_generation_channel(GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Answer briefly.".into(),
        max_output_tokens: Some(OUTPUT),
        timeout_ms,
        configuration: Some(json!({"knowledge": knowledge(root)})),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn direct_advance() -> Advance {
    Arc::new(|_checkpoint: Value, ctx: solaris_agent::WorkflowContext| {
        Box::pin(async move {
            let answer = ctx.request("one", "ask", Some("material")).await?;
            ctx.finish(json!(answer))
        })
    })
}

fn flow(root: &Path) -> Channel {
    define_workflow_channel(WorkflowChannel {
        recall: None,
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![WorkflowConfiguration {
            name: "ask".into(),
            model: "prov/text".into(),
            instructions: "Ask once.".into(),
            max_output_tokens: Some(OUTPUT),
            tools: Some(vec![]),
            deferred_tools: None,
            end: Some(json!({
                "type": "object",
                "properties": {"answer": {"type": "string"}},
                "required": ["answer"],
            })),
        }],
        initial: Arc::new(|content: &str| Ok(json!(content))) as Initial,
        progress: None,
        advance: direct_advance(),
        read_output: None,
        delegation: None,
        configuration: Some(json!({"knowledge": knowledge(root)})),
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        timeout_ms: None,
    })
    .unwrap()
    .into()
}

struct SkillGate {
    reads: AtomicUsize,
    /// 第一次 `skill:` 读取是接纳;其后是发送前复核。
    later: Mutex<Decision>,
}

impl SkillGate {
    fn allow() -> Arc<Self> {
        Arc::new(Self {
            reads: AtomicUsize::new(0),
            later: Mutex::new(Decision::Allow),
        })
    }

    fn later(decision: Decision) -> Arc<Self> {
        Arc::new(Self {
            reads: AtomicUsize::new(0),
            later: Mutex::new(decision),
        })
    }

    fn set(&self, decision: Decision) {
        *self.later.lock().unwrap() = decision;
    }

    fn authorize(self: &Arc<Self>) -> Authorize {
        let gate = Arc::clone(self);
        Arc::new(move |access: &Value| {
            let skill = access["action"] == "read"
                && access
                    .get("sources")
                    .and_then(Value::as_array)
                    .is_some_and(|sources| {
                        sources.iter().any(|source| {
                            source
                                .as_str()
                                .is_some_and(|source| source.starts_with("skill:"))
                        })
                    });
            if !skill {
                return Decision::Allow;
            }
            if gate.reads.fetch_add(1, Ordering::SeqCst) == 0 {
                return Decision::Allow;
            }
            *gate.later.lock().unwrap()
        })
    }
}

struct Recorder {
    calls: AtomicUsize,
    requests: Mutex<Vec<Value>>,
    outcome: Mutex<Option<Result<Value, Error>>>,
}

impl Recorder {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
            outcome: Mutex::new(None),
        })
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn payload(&self) -> Value {
        self.requests.lock().unwrap().last().unwrap()["payload"].clone()
    }

    fn fail(&self, error: Error) {
        *self.outcome.lock().unwrap() = Some(Err(error));
    }
}

#[async_trait]
impl Protocol for Recorder {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.requests.lock().unwrap().push(request);
        let outcome = self
            .outcome
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| Ok(json!({"type": "result", "text": "ok", "stop": "stop"})));
        match outcome {
            Ok(event) => Ok(Box::pin(futures_util::stream::once(
                async move { Ok(event) },
            ))),
            Err(error) => Err(error),
        }
    }
}

fn serve(
    data_dir: &Path,
    channel: Channel,
    window: u64,
    protocol: Arc<Recorder>,
    authorize: Authorize,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![channel],
        providers: vec![provider(window)],
        authorize,
        resolve_credential: Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into())),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    })
    .unwrap()
}

async fn open(server: &AgentServer, channel: &str, id: &str) -> Arc<Session> {
    server
        .create_session(channel, id, principal(), None)
        .await
        .unwrap()
}

fn select_skill(session: &Session) {
    let branch = session
        .configuration()
        .unwrap()
        .get("branchId")
        .and_then(Value::as_str)
        .map(str::to_owned);
    session
        .configure(&json!({"knowledge": [SKILL_ID]}), branch.as_deref())
        .unwrap();
}

async fn settled(session: &Arc<Session>, request_id: &str, content: &str) -> Value {
    let submission = session.submit(request_id, content).unwrap();
    tokio::time::timeout(WAIT, submission.wait())
        .await
        .expect("终态")
}

fn journal(dir: &Path, channel: &str, id: &str) -> PathBuf {
    dir.join(channel).join(format!("{id}.jsonl"))
}

fn snapshot(dir: &Path, channel: &str, id: &str) -> PathBuf {
    dir.join(channel).join(format!("{id}.skills"))
}

fn rows(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn write_rows(path: &Path, rows: Vec<Value>) {
    std::fs::write(
        path,
        rows.into_iter()
            .map(|row| format!("{row}\n"))
            .collect::<String>(),
    )
    .unwrap();
}

fn changes(dir: &Path, channel: &str, id: &str) -> Vec<Value> {
    rows(&journal(dir, channel, id))
        .into_iter()
        .flat_map(|row| row["changes"].as_array().cloned().unwrap_or_default())
        .collect()
}

fn request_ref(changes: &[Value]) -> String {
    let mut refs: Vec<&str> = changes
        .iter()
        .filter_map(|change| change["id"].as_str())
        .filter_map(|id| id.strip_prefix("request:"))
        .collect();
    refs.sort_unstable();
    refs.dedup();
    assert_eq!(refs.len(), 1, "应只有一条逻辑请求, got {refs:?}");
    refs[0].to_owned()
}

fn latest<'a>(changes: &'a [Value], id: &str) -> &'a Value {
    &changes
        .iter()
        .rev()
        .find(|change| change["id"] == id)
        .unwrap_or_else(|| panic!("missing {id}"))["value"]
}

/// 与 `llm/chat_completions` 的 wire 输入同一口径:只数消息和工具,不数模型、
/// 密钥、地址或预算字段。
fn wire_estimate(payload: &Value) -> u64 {
    let messages = payload["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|message| match message["role"].as_str() {
            Some("tool") => json!({
                "role": "tool",
                "tool_call_id": message.get("callId"),
                "content": message.get("content"),
            }),
            Some("assistant")
                if message["toolCalls"]
                    .as_array()
                    .is_some_and(|calls| !calls.is_empty()) =>
            {
                json!({
                    "role": "assistant",
                    "content": message.get("content"),
                    "tool_calls": message["toolCalls"].as_array().unwrap().iter().map(|call| json!({
                        "id": call.get("id"),
                        "type": "function",
                        "function": {"name": call.get("name"), "arguments": call.get("arguments")},
                    })).collect::<Vec<_>>(),
                })
            }
            _ => json!({"role": message.get("role"), "content": message.get("content")}),
        })
        .collect::<Vec<_>>();
    let mut input = Map::new();
    input.insert("messages".into(), json!(messages));
    if let Some(tools) = payload.get("tools").and_then(Value::as_array) {
        input.insert(
            "tools".into(),
            json!(
                tools
                    .iter()
                    .map(|tool| json!({
                        "type": "function",
                        "function": {
                            "name": tool.get("name"),
                            "description": tool.get("description"),
                            "parameters": tool.get("parameters"),
                        },
                    }))
                    .collect::<Vec<_>>()
            ),
        );
    }
    let bytes = serde_json::to_vec(&Value::Object(input)).unwrap().len();
    ((bytes + 2) / 3) as u64
}

fn without_skill_messages(payload: &Value) -> Value {
    let mut copy = payload.clone();
    let messages = copy["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| {
            !message["content"]
                .as_str()
                .is_some_and(|text| text.starts_with("skill:"))
        })
        .cloned()
        .collect::<Vec<_>>();
    copy["messages"] = json!(messages);
    copy
}

fn truncate_failed_input(path: &Path, input_id: &str) {
    let mut journal = rows(path);
    let index = journal
        .iter()
        .rposition(|row| {
            row["changes"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|change| change["id"] == input_id && change["value"]["status"] == "failed")
        })
        .unwrap_or_else(|| panic!("no failed terminal for {input_id}"));
    journal.truncate(index);
    write_rows(path, journal);
}

fn patch_estimate(path: &Path, tokens: u64) {
    let mut journal = rows(path);
    let mut patched = 0;
    for row in &mut journal {
        for change in row["changes"].as_array_mut().unwrap() {
            if change["id"]
                .as_str()
                .unwrap_or_default()
                .starts_with("request:")
            {
                change["value"]["contextBudget"]["estimatedInputTokens"] = json!(tokens);
                patched += 1;
            }
        }
    }
    assert!(patched > 0, "没有可改写的冻结估值");
    write_rows(path, journal);
}

fn freeze(dir: &Path, channel: &str, id: &str) -> tempfile::TempDir {
    let frozen = tempfile::tempdir().unwrap();
    let target = frozen.path().join(channel);
    std::fs::create_dir_all(&target).unwrap();
    std::fs::copy(
        journal(dir, channel, id),
        journal(frozen.path(), channel, id),
    )
    .unwrap();
    std::fs::copy(
        snapshot(dir, channel, id),
        snapshot(frozen.path(), channel, id),
    )
    .unwrap();
    frozen
}

struct RestoreClock(Arc<Clock>);

impl Drop for RestoreClock {
    fn drop(&mut self) {
        use_clock(Arc::clone(&self.0));
    }
}

struct FakeClock {
    current: AtomicI64,
}

impl FakeClock {
    fn install(instant: &str) -> (Arc<Self>, RestoreClock) {
        let clock = Arc::new(Self {
            current: AtomicI64::new(millis(instant)),
        });
        let reads = Arc::clone(&clock);
        let previous = use_clock(Arc::new(Clock::new(
            move || reads.current.load(Ordering::SeqCst),
            |_delay, _wake| Box::new(|| {}),
        )));
        (clock, RestoreClock(previous))
    }

    fn at(&self, instant: &str) {
        self.current.store(millis(instant), Ordering::SeqCst);
    }
}

fn millis(instant: &str) -> i64 {
    DateTime::parse_from_rfc3339(instant)
        .unwrap()
        .with_timezone(&Utc)
        .timestamp_millis()
}

#[tokio::test]
async fn snapshot_skill_over_4096_is_context_budget_with_zero_sends() {
    let _lock = LOCK.lock().await;
    let root = tempfile::tempdir().unwrap();
    let skills = root.path().join("skills");
    write_skill(&skills, &skill_body(SNAPSHOT_MARK, SKILL_BYTES));
    let protocol = Recorder::new();
    let server = serve(
        root.path(),
        generation(&skills, None),
        WINDOW,
        protocol.clone(),
        SkillGate::allow().authorize(),
    );
    let id = Uuid::new_v4().to_string();
    let session = open(&server, "gen", &id).await;
    select_skill(&session);
    let outcome = settled(&session, "r1", "question").await;
    assert_eq!(
        outcome,
        json!({"status": "failed", "code": "context-budget", "retryable": false}),
        "25KiB 快照正文使 4096 窗口超预算"
    );
    assert_eq!(protocol.calls(), 0, "超预算请求零发送");
    let saved = changes(root.path(), "gen", &id);
    let reference = request_ref(&saved);
    let frozen = &latest(&saved, &format!("request:{reference}"));
    assert_eq!(frozen["sources"], json!([format!("skill:{SKILL_ID}")]));
    assert!(
        !serde_json::to_string(frozen)
            .unwrap()
            .contains(SNAPSHOT_MARK),
        "冻结消息不保存技能正文"
    );
    server.close().await;
}

#[tokio::test]
async fn frozen_estimate_matches_the_sent_skill_projection() {
    let _lock = LOCK.lock().await;
    let root = tempfile::tempdir().unwrap();
    let skills = root.path().join("skills");
    let body = skill_body(FIT_MARK, 2_000);
    write_skill(&skills, &body);
    let protocol = Recorder::new();
    let server = serve(
        root.path(),
        generation(&skills, None),
        8_192,
        protocol.clone(),
        SkillGate::allow().authorize(),
    );
    let id = Uuid::new_v4().to_string();
    let session = open(&server, "gen", &id).await;
    select_skill(&session);
    assert_eq!(
        settled(&session, "r1", "question").await,
        json!({"status": "completed", "output": "ok"})
    );
    let payload = protocol.payload();
    let sent = serde_json::to_string(&payload["messages"]).unwrap();
    assert!(sent.contains(FIT_MARK), "协议副本带上快照正文");
    assert!(wire_estimate(&payload) > wire_estimate(&without_skill_messages(&payload)));
    let reference = request_ref(&changes(root.path(), "gen", &id));
    let view = session.context(&reference).unwrap();
    assert_eq!(
        view["estimatedInputTokens"],
        json!(wire_estimate(&payload)),
        "冻结估值必须等于实际发送投影,而不是未附正文的请求"
    );
    write_skill(&skills, REDEPLOYED);
    assert_eq!(
        session.context(&reference).unwrap()["estimatedInputTokens"],
        view["estimatedInputTokens"],
        "历史读取保留当时的估值"
    );
    let journal = std::fs::read(journal(root.path(), "gen", &id)).unwrap();
    assert!(
        !journal
            .windows(FIT_MARK.len())
            .any(|window| window == FIT_MARK.as_bytes()),
        "日志不写入技能正文"
    );
    server.close().await;
}

#[tokio::test]
async fn cold_resume_budgets_the_snapshot_not_the_redeployed_file() {
    let _lock = LOCK.lock().await;
    let root = tempfile::tempdir().unwrap();
    let skills = root.path().join("skills");
    let body = skill_body(SNAPSHOT_MARK, SKILL_BYTES);
    write_skill(&skills, &body);
    let gate = SkillGate::later(Decision::Unknown);
    let protocol = Recorder::new();
    let server = serve(
        root.path(),
        generation(&skills, None),
        WINDOW,
        protocol.clone(),
        gate.authorize(),
    );
    let id = Uuid::new_v4().to_string();
    let session = open(&server, "gen", &id).await;
    select_skill(&session);
    assert_eq!(
        settled(&session, "r1", "question").await,
        json!({"status": "blocked", "code": "authorization-unavailable"})
    );
    assert_eq!(protocol.calls(), 0);
    let reference = request_ref(&changes(root.path(), "gen", &id));
    let frozen_estimate = session.context(&reference).unwrap()["estimatedInputTokens"].clone();
    server.close().await;

    write_skill(&skills, REDEPLOYED);
    let cold_protocol = Recorder::new();
    let cold = serve(
        root.path(),
        generation(&skills, None),
        WINDOW,
        cold_protocol.clone(),
        SkillGate::allow().authorize(),
    );
    let restored = cold.open_session("gen", &id, principal()).await.unwrap();
    let submission = restored.submit("r1", "ignored").unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait())
            .await
            .expect("blocked")["status"],
        "blocked"
    );
    assert!(restored.recover().unwrap());
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait())
            .await
            .expect("resumed"),
        json!({"status": "failed", "code": "context-budget", "retryable": false})
    );
    assert_eq!(cold_protocol.calls(), 0, "恢复按快照投影拒绝,不发送");
    assert_eq!(
        restored.context(&reference).unwrap()["estimatedInputTokens"],
        frozen_estimate,
        "恢复不改写当时的估值"
    );
    let kept = std::fs::read_to_string(snapshot(root.path(), "gen", &id)).unwrap();
    assert!(kept.contains(SNAPSHOT_MARK) && !kept.contains(REDEPLOYED));
    cold.close().await;
}

#[tokio::test]
async fn revoked_skill_read_is_forbidden_before_the_budget_branch() {
    let _lock = LOCK.lock().await;
    let root = tempfile::tempdir().unwrap();
    let skills = root.path().join("skills");
    write_skill(&skills, &skill_body(SNAPSHOT_MARK, SKILL_BYTES));
    let protocol = Recorder::new();
    let server = serve(
        root.path(),
        generation(&skills, None),
        WINDOW,
        protocol.clone(),
        SkillGate::later(Decision::Deny).authorize(),
    );
    let session = open(&server, "gen", &Uuid::new_v4().to_string()).await;
    select_skill(&session);
    assert_eq!(
        settled(&session, "r1", "question").await,
        json!({"status": "failed", "code": "forbidden"})
    );
    assert_eq!(protocol.calls(), 0, "撤权先于技能预算");
    server.close().await;
}

#[tokio::test]
async fn saved_stop_wins_over_the_skill_budget() {
    let _lock = LOCK.lock().await;
    let root = tempfile::tempdir().unwrap();
    let skills = root.path().join("skills");
    write_skill(&skills, &skill_body(SNAPSHOT_MARK, SKILL_BYTES));
    let gate = SkillGate::later(Decision::Unknown);
    let protocol = Recorder::new();
    let server = serve(
        root.path(),
        generation(&skills, None),
        WINDOW,
        protocol.clone(),
        gate.authorize(),
    );
    let session = open(&server, "gen", &Uuid::new_v4().to_string()).await;
    select_skill(&session);
    assert_eq!(
        settled(&session, "r1", "question").await["status"],
        "blocked"
    );
    assert_eq!(
        session.cancel(CancelOptions::default()).await.unwrap()["status"],
        "cancelled"
    );
    gate.set(Decision::Allow);
    assert!(!session.recover().unwrap());
    assert_eq!(session.view().unwrap()["status"], "cancelled");
    assert_eq!(protocol.calls(), 0);
    server.close().await;
}

#[tokio::test]
async fn deadline_wins_over_the_skill_budget() {
    let _lock = LOCK.lock().await;
    let (_clock, _restore) = FakeClock::install(START);
    let root = tempfile::tempdir().unwrap();
    let skills = root.path().join("skills");
    write_skill(&skills, &skill_body(SNAPSHOT_MARK, SKILL_BYTES));
    let protocol = Recorder::new();
    let server = serve(
        root.path(),
        generation(&skills, Some(60_000)),
        WINDOW,
        protocol.clone(),
        SkillGate::later(Decision::Unknown).authorize(),
    );
    let id = Uuid::new_v4().to_string();
    let session = open(&server, "gen", &id).await;
    select_skill(&session);
    assert_eq!(
        settled(&session, "r1", "question").await,
        json!({"status": "blocked", "code": "authorization-unavailable"})
    );
    _clock.at("2026-01-01T10:02:00.000Z");
    session.recover().unwrap();
    let saved = changes(root.path(), "gen", &id);
    let input = latest(&saved, "input:r1");
    assert_eq!(input["status"], "failed");
    assert_eq!(input["code"], "deadline");
    assert_eq!(protocol.calls(), 0, "期限先于技能预算");
    server.close().await;
}

#[tokio::test]
async fn judged_direct_failure_is_not_reestimated_into_a_new_request() {
    let _lock = LOCK.lock().await;
    let root = tempfile::tempdir().unwrap();
    let skills = root.path().join("skills");
    write_skill(&skills, FIT_MARK);
    let hot_protocol = Recorder::new();
    hot_protocol.fail(Error::model("model-error", false).with_details(json!({
        "upstream": {"type": "api_error"}
    })));
    let server = serve(
        root.path(),
        flow(&skills),
        100_000,
        hot_protocol.clone(),
        SkillGate::allow().authorize(),
    );
    let id = Uuid::new_v4().to_string();
    let session = open(&server, "flow", &id).await;
    select_skill(&session);
    let outcome = settled(&session, "r1", "hello").await;
    assert_eq!(
        outcome,
        json!({
            "status": "failed",
            "code": "model-error",
            "details": {"upstream": {"type": "api_error"}},
            "retryable": false,
        })
    );
    assert_eq!(hot_protocol.calls(), 1);
    server.close().await;

    let frozen = freeze(root.path(), "flow", &id);
    truncate_failed_input(&journal(frozen.path(), "flow", &id), "input:r1");
    // 旧记录的估值不含快照正文。重放必须仍按原逻辑输入命中这次判定。
    patch_estimate(&journal(frozen.path(), "flow", &id), 1);
    let cold_protocol = Recorder::new();
    let cold = serve(
        frozen.path(),
        flow(&skills),
        100_000,
        cold_protocol.clone(),
        SkillGate::allow().authorize(),
    );
    let restored = open(&cold, "flow", &id).await;
    let submission = restored.submit("r1", "ignored").unwrap();
    cold.recover().unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait())
            .await
            .expect("replay"),
        outcome
    );
    assert_eq!(cold_protocol.calls(), 0, "已判定失败零发送");
    assert_eq!(
        changes(frozen.path(), "flow", &id)
            .iter()
            .filter(|change| change["id"]
                .as_str()
                .unwrap_or_default()
                .starts_with("request:"))
            .map(|change| change["id"].as_str().unwrap())
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        1,
        "重新估算不得另冻一条请求"
    );
    cold.close().await;
}
