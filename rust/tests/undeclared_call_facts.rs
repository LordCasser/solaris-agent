//! 串行批里尚未写下 call 记录的兄弟，冷开公开事实必须是 not-executed。
//!
//! 缺席不等于未执行。声明还在 assistant 消息里、派发事实还没跨过自己的线性化点时，
//! 事实页要补出这条投影；Journal 不回写。显式恢复仍由收尾批写下真实回执。

use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    ActivityQuery, AgentServer, Decision, Error, Execute, InteractiveChannel, ModelStream,
    Protocol, Replay, ServerOptions, Session, ToolDefinition, ToolFactsQuery,
    define_interactive_channel,
};
use tokio::sync::Notify;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(10);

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

fn channel(tools: &[&str], concurrent: Option<u64>) -> solaris_agent::Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        tools: Some(tools.iter().map(|name| (*name).to_owned()).collect()),
        max_concurrent_tools: concurrent,
        ..Default::default()
    })
    .unwrap()
    .into()
}

struct Script {
    events: Mutex<Vec<Value>>,
    calls: AtomicUsize,
}

impl Script {
    fn new(events: Vec<Value>) -> Arc<Self> {
        Arc::new(Self {
            events: Mutex::new(events),
            calls: AtomicUsize::new(0),
        })
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let event = self
            .events
            .lock()
            .unwrap()
            .pop()
            .unwrap_or_else(|| json!({"type": "result", "text": "done", "stop": "stop"}));
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(event) },
        )))
    }
}

fn batch(calls: &[(&str, &str)]) -> Value {
    let calls: Vec<Value> = calls
        .iter()
        .enumerate()
        .map(|(index, (name, arguments))| {
            json!({"id": format!("call_{index}"), "name": name, "arguments": arguments})
        })
        .collect();
    json!({"type": "result", "text": "", "stop": "tools", "toolCalls": calls})
}

/// 进入 execute 就挂起。计数只证明外部动作发生过几次。
struct Hold {
    entered: Notify,
    hold: Notify,
    executed: Arc<AtomicUsize>,
}

impl Hold {
    fn new(executed: Arc<AtomicUsize>) -> Arc<Self> {
        Arc::new(Self {
            entered: Notify::new(),
            hold: Notify::new(),
            executed,
        })
    }

    fn execute(self: &Arc<Self>) -> Execute {
        let hold = Arc::clone(self);
        Arc::new(move |context| {
            hold.executed.fetch_add(1, Ordering::SeqCst);
            let hold = Arc::clone(&hold);
            Box::pin(async move {
                hold.entered.notify_one();
                hold.hold.notified().await;
                Ok(context["arguments"].clone())
            })
        })
    }

    async fn entered(&self, count: usize) {
        tokio::time::timeout(WAIT, async {
            loop {
                if self.executed.load(Ordering::SeqCst) >= count {
                    break;
                }
                self.entered.notified().await;
            }
        })
        .await
        .expect("the dispatched calls must reach execute");
    }
}

fn tool(name: &str, replay: Replay, execute: Execute) -> ToolDefinition {
    ToolDefinition {
        name: name.into(),
        description: "Read one resource.".into(),
        parameters: json!({
            "type": "object",
            "properties": {"resource": {"type": "string"}},
            "required": ["resource"],
        }),
        parse: None,
        execute,
        to_model: None,
        sources: vec![format!("{name}-source")],
        replay,
    }
}

struct Reads(Arc<Mutex<Vec<Value>>>);

impl Reads {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(Vec::new())))
    }

    fn authorize(&self) -> solaris_agent::Authorize {
        let reads = Arc::clone(&self.0);
        Arc::new(move |access| {
            if access["action"] == "read" {
                reads.lock().unwrap().push(access.clone());
            }
            Decision::Allow
        })
    }

    fn clear(&self) {
        self.0.lock().unwrap().clear();
    }

    fn tool_names(&self) -> Vec<String> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter_map(|access| access["tool"]["name"].as_str().map(str::to_owned))
            .collect()
    }
}

fn server(
    directory: &Path,
    protocol: Arc<Script>,
    tools: Vec<ToolDefinition>,
    concurrent: Option<u64>,
    reads: &Reads,
) -> AgentServer {
    let names: Vec<&str> = tools.iter().map(|tool| tool.name.as_str()).collect();
    AgentServer::create(ServerOptions {
        data_dir: directory.to_path_buf(),
        channels: vec![channel(&names, concurrent)],
        providers: vec![provider()],
        authorize: reads.authorize(),
        resolve_credential: Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into())),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: tools,
    })
    .unwrap()
}

async fn session(server: &AgentServer, id: &str) -> Arc<Session> {
    server
        .create_session("chat", id, principal(), None)
        .await
        .unwrap()
}

fn conversation(session: &Session) -> String {
    session.activity(ActivityQuery::default()).unwrap()["conversations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["parentConversationId"].is_null())
        .unwrap()["conversationId"]
        .as_str()
        .unwrap()
        .into()
}

fn facts(session: &Session, conversation: &str) -> Vec<Value> {
    session
        .tool_facts(ToolFactsQuery {
            request_id: "r1",
            conversation_id: Some(conversation),
            ..Default::default()
        })
        .unwrap()["items"]
        .as_array()
        .cloned()
        .unwrap_or_default()
}

fn journal(directory: &Path, id: &str) -> Vec<u8> {
    std::fs::read(directory.join("chat").join(format!("{id}.jsonl"))).unwrap()
}

fn call_records(directory: &Path, id: &str) -> Vec<Value> {
    let mut order = Vec::new();
    let mut latest = std::collections::BTreeMap::new();
    for row in std::fs::read_to_string(directory.join("chat").join(format!("{id}.jsonl")))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
    {
        for change in row["changes"].as_array().cloned().unwrap_or_default() {
            let key = change["id"].as_str().unwrap_or_default();
            if !key.starts_with("call:") {
                continue;
            }
            let reference = change["value"]["callRef"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            if latest
                .insert(reference.clone(), change["value"].clone())
                .is_none()
            {
                order.push(reference);
            }
        }
    }
    order
        .into_iter()
        .map(|reference| latest.remove(&reference).unwrap())
        .collect()
}

fn by_name<'a>(items: &'a [Value], name: &str) -> &'a Value {
    items
        .iter()
        .find(|item| item["name"] == name)
        .unwrap_or_else(|| panic!("missing fact {name}"))
}

fn metadata_only(item: &Value) {
    assert_eq!(item["status"], "not-executed");
    assert!(item.get("prepared").is_none());
    assert!(item.get("sources").is_none());
    assert!(item.get("evidence").is_none());
    assert!(item.get("code").is_none());
    assert!(item["turnId"].as_str().is_some_and(|turn| !turn.is_empty()));
    assert!(
        item["callRef"]
            .as_str()
            .is_some_and(|reference| !reference.is_empty())
    );
}

struct Cold {
    directory: tempfile::TempDir,
    id: String,
    conversation: String,
    cold_server: AgentServer,
    cold_session: Arc<Session>,
    cold_protocol: Arc<Script>,
    reads: Reads,
}

async fn crash_serial(next_replay: Replay) -> Cold {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let executed = Arc::new(AtomicUsize::new(0));
    let hold = Hold::new(Arc::clone(&executed));
    let reads = Reads::new();
    let first = server(
        directory.path(),
        Script::new(vec![batch(&[
            ("hold", "{\"resource\":\"rates\"}"),
            ("next", "{\"resource\":\"rates\"}"),
        ])]),
        vec![
            tool("hold", Replay::Unsafe, hold.execute()),
            tool("next", next_replay, hold.execute()),
        ],
        None,
        &reads,
    );
    let started = session(&first, &id).await;
    let conversation = conversation(&started);
    started.submit("r1", "question").unwrap();
    hold.entered(1).await;
    let written = call_records(directory.path(), &id);
    assert_eq!(written.len(), 1, "the sibling has no call record yet");
    assert_eq!(written[0]["name"], "hold");
    assert_eq!(written[0]["status"], "running");
    tokio::time::timeout(WAIT, first.close())
        .await
        .expect("close drops the in-flight dispatch");
    assert_eq!(
        call_records(directory.path(), &id).len(),
        1,
        "close does not backfill the sibling"
    );

    let cold_protocol = Script::new(Vec::new());
    let cold_hold = Hold::new(Arc::new(AtomicUsize::new(0)));
    let reads = Reads::new();
    let cold_server = server(
        directory.path(),
        Arc::clone(&cold_protocol),
        vec![
            tool("hold", Replay::Unsafe, cold_hold.execute()),
            tool("next", next_replay, cold_hold.execute()),
        ],
        None,
        &reads,
    );
    let cold_session = session(&cold_server, &id).await;
    Cold {
        directory,
        id,
        conversation,
        cold_server,
        cold_session,
        cold_protocol,
        reads,
    }
}

#[tokio::test]
async fn cold_serial_unsafe_then_safe_projects_the_unstarted_sibling() {
    let cold = crash_serial(Replay::Safe).await;
    let before = journal(cold.directory.path(), &cold.id);
    cold.reads.clear();
    let items = facts(&cold.cold_session, &cold.conversation);
    assert_eq!(journal(cold.directory.path(), &cold.id), before);
    assert_eq!(items.len(), 2);
    assert_eq!(by_name(&items, "hold")["status"], "unknown");
    metadata_only(by_name(&items, "next"));
    assert_eq!(
        by_name(&items, "hold")["turnId"],
        by_name(&items, "next")["turnId"]
    );
    assert!(!cold.reads.tool_names().iter().any(|name| name == "next"));
    assert!(cold.reads.tool_names().iter().any(|name| name == "hold"));
    assert_eq!(cold.cold_protocol.calls(), 0);
    cold.cold_server.close().await;
}

#[tokio::test]
async fn cold_serial_unsafe_then_unsafe_projects_the_unstarted_sibling() {
    let cold = crash_serial(Replay::Unsafe).await;
    let before = journal(cold.directory.path(), &cold.id);
    let items = facts(&cold.cold_session, &cold.conversation);
    assert_eq!(journal(cold.directory.path(), &cold.id), before);
    assert_eq!(items.len(), 2);
    assert_eq!(by_name(&items, "hold")["status"], "unknown");
    metadata_only(by_name(&items, "next"));
    assert_eq!(cold.cold_protocol.calls(), 0);
    cold.cold_server.close().await;
}

#[tokio::test]
async fn cold_parallel_group_keeps_dispatched_unknown_and_later_not_executed() {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let executed = Arc::new(AtomicUsize::new(0));
    let hold = Hold::new(Arc::clone(&executed));
    let reads = Reads::new();
    let calls = [
        ("echo", "{\"resource\":\"rates\"}"),
        ("echo", "{\"resource\":\"rates\"}"),
        ("echo", "{\"resource\":\"rates\"}"),
        ("echo", "{\"resource\":\"rates\"}"),
    ];
    let first = server(
        directory.path(),
        Script::new(vec![batch(&calls)]),
        vec![tool("echo", Replay::Unsafe, hold.execute())],
        Some(2),
        &reads,
    );
    let started = session(&first, &id).await;
    let conversation = conversation(&started);
    started.submit("r1", "question").unwrap();
    hold.entered(2).await;
    tokio::time::timeout(WAIT, first.close())
        .await
        .expect("close drops the in-flight group");
    let records = call_records(directory.path(), &id);
    let dispatched: Vec<&Value> = records
        .iter()
        .filter(|record| record["dispatchStarted"] == true)
        .collect();
    let later: Vec<&Value> = records
        .iter()
        .filter(|record| record["dispatchStarted"] == false)
        .collect();
    assert_eq!(dispatched.len(), 2);
    assert_eq!(later.len(), 2);

    let cold_hold = Hold::new(Arc::new(AtomicUsize::new(0)));
    let reads = Reads::new();
    let second = server(
        directory.path(),
        Script::new(Vec::new()),
        vec![tool("echo", Replay::Unsafe, cold_hold.execute())],
        Some(2),
        &reads,
    );
    let reopened = session(&second, &id).await;
    let before = journal(directory.path(), &id);
    let items = facts(&reopened, &conversation);
    assert_eq!(journal(directory.path(), &id), before);
    assert_eq!(items.len(), 4);
    for record in dispatched {
        let item = items
            .iter()
            .find(|item| item["callRef"] == record["callRef"])
            .unwrap();
        assert_eq!(item["status"], "unknown");
    }
    for record in later {
        let item = items
            .iter()
            .find(|item| item["callRef"] == record["callRef"])
            .unwrap();
        assert_eq!(item["status"], "not-executed");
        assert!(item.get("prepared").is_none());
        assert!(item.get("evidence").is_none());
    }
    second.close().await;
}

#[tokio::test]
async fn recovery_writes_the_real_not_executed_receipt() {
    let cold = crash_serial(Replay::Unsafe).await;
    let cold_items = facts(&cold.cold_session, &cold.conversation);
    metadata_only(by_name(&cold_items, "next"));
    assert!(cold.cold_session.recover().unwrap());
    let items = facts(&cold.cold_session, &cold.conversation);
    let next = by_name(&items, "next");
    assert_eq!(next["status"], "not-executed");
    assert_eq!(next["code"], "result-unknown");
    assert!(next.get("prepared").is_none());
    assert!(next.get("evidence").is_none());
    assert_eq!(by_name(&items, "hold")["status"], "unknown");
    assert_eq!(by_name(&items, "hold")["code"], "result-unknown");
    let settled = call_records(cold.directory.path(), &cold.id);
    let record = settled
        .iter()
        .find(|record| record["name"] == "next")
        .expect("recovery persists the sibling");
    assert_eq!(record["status"], "not-executed");
    assert_eq!(record["error"]["code"], "result-unknown");
    assert!(record.get("sources").is_none());
    assert_eq!(record["callRef"], next["callRef"]);
    assert_eq!(cold.cold_protocol.calls(), 0);
    cold.cold_server.close().await;
}

#[tokio::test]
async fn a_completed_round_projects_only_recorded_calls() {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let reads = Reads::new();
    let execute: Execute =
        Arc::new(|context| Box::pin(async move { Ok(context["arguments"].clone()) }));
    let protocol = Script::new(vec![
        json!({"type": "result", "text": "done", "stop": "stop"}),
        batch(&[("fetch", "{\"resource\":\"rates\"}")]),
    ]);
    let server = server(
        directory.path(),
        Arc::clone(&protocol),
        vec![tool("fetch", Replay::Unsafe, execute)],
        None,
        &reads,
    );
    let session = session(&server, &id).await;
    let conversation = conversation(&session);
    let submission = session.submit("r1", "question").unwrap();
    let view = tokio::time::timeout(WAIT, submission.wait())
        .await
        .expect("the round finishes");
    assert_eq!(view["status"], "completed");
    let items = facts(&session, &conversation);
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["name"], "fetch");
    assert_eq!(items[0]["status"], "completed");
    assert_eq!(
        items[0]["prepared"],
        json!({"value": {"resource": "rates"}})
    );
    assert_eq!(items[0]["evidence"]["ref"]["field"], "evidence");
    assert!(items[0].get("code").is_none());
    assert!(items[0].get("sources").is_none());
    let records = call_records(directory.path(), &id);
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["callRef"], items[0]["callRef"]);
    assert_eq!(records[0]["status"], "succeeded");
    server.close().await;
}
