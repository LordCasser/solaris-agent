//! 等待图的解除口径:单调解除整组删边,可撤销的可读消息不参与构边。
//!
//! 一次已接纳的 `observe(wait)` 是一整组边。目标列表为空,或任一 wait-any
//! 目标已经离开 working,这次等待就不再贡献任何边——包括仍 working 的其余
//! 目标。调用方此刻读得到的消息依赖当前授权,只能决定这次调用能否返回。
//!
//! ① 陈旧边:A 已接纳 wait-any(B, C),C 的终态已提交,A 还没写完成回执。
//!    卡住的是 A 对一条来源 read 的复查,图遍历本身不问这封信。B 再等 A
//!    不得是 `wait-deadlock`,图里不能留下 A→B。
//! ② 可撤销解除:A 等着 B,并有一封来源此刻不可读的 pending。图遍历若去问
//!    这封信,窗口里恰好允许,前后都拒绝。B 等 A 仍须 `wait-deadlock`,
//!    不能留下两个永久 running 的等待。
//! ③ 解除都不成立的真环仍拒绝,details 形状不变。

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, Decision, Delegation, Error, InteractiveChannel, ModelStream, Protocol,
    Replay, ServerOptions, Submission, ToolDefinition, WorkflowConfiguration, define_delegation,
    define_interactive_channel,
};
use tokio::sync::Notify;
use uuid::Uuid;

const PARENT_MARKER: &str = "Chat briefly.";
const CHILD_MARKER: &str = "Probe deeply.";
const HIDDEN: &str = "source:hidden";
const WAIT: Duration = Duration::from_secs(8);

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

fn secret() -> solaris_agent::ResolveCredential {
    Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into()))
}

fn text_result(text: &str) -> Value {
    json!({"type": "result", "text": text, "stop": "stop"})
}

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

fn create_call(key: &str, material: &str) -> Value {
    tool_result(&[(
        "conversation_create",
        &json!({"key": key, "target": "probe", "material": material}).to_string(),
    )])
}

fn observe_call(ids: &[String]) -> Value {
    tool_result(&[(
        "conversation_observe",
        &json!({"conversationIds": ids, "wait": true}).to_string(),
    )])
}

fn end_call() -> Value {
    tool_result(&[("end", r#"{"answer":"ok"}"#)])
}

fn query_call() -> Value {
    tool_result(&[("query", "{}")])
}

fn send_call(id: &str) -> Value {
    tool_result(&[(
        "conversation_message",
        &json!({"mode": "send", "conversationId": id, "content": "not readable yet"}).to_string(),
    )])
}

fn delegation() -> Option<Delegation> {
    Some(
        define_delegation(Delegation {
            max_generation: 2,
            max_children: 4,
            targets: vec![WorkflowConfiguration {
                name: "probe".into(),
                model: "prov/text".into(),
                instructions: CHILD_MARKER.into(),
                end: Some(json!({
                    "type": "object",
                    "properties": {"answer": {"type": "string"}},
                    "required": ["answer"],
                })),
                ..Default::default()
            }],
        })
        .unwrap(),
    )
}

fn query_tool() -> ToolDefinition {
    ToolDefinition {
        name: "query".into(),
        description: "Look one record up".into(),
        parameters: json!({"type": "object"}),
        parse: None,
        execute: Arc::new(|_| Box::pin(async { Ok(json!({"found": "hidden"})) })),
        to_model: None,
        sources: vec![HIDDEN.into()],
        replay: Replay::Safe,
    }
}

/// 收件来源复查:没有 `tool` 字段。历史里的工具读带 `tool`,不能混进这扇门。
fn hidden_inbox(access: &Value) -> bool {
    access["action"] == "read"
        && access.get("tool").is_none()
        && access["sources"]
            .as_array()
            .is_some_and(|sources| sources.iter().any(|source| source == HIDDEN))
}

/// 一次性闩锁:释放后保持释放,登记前的 `open` 不会丢。
#[derive(Default)]
struct Latch {
    open: std::sync::atomic::AtomicBool,
    notify: Notify,
}

impl Latch {
    fn open(&self) {
        self.open.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    async fn wait(&self) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.open.load(Ordering::SeqCst) {
                return;
            }
            notified.await;
        }
    }
}

enum Builder {
    Fixed(Value),
    Built(Arc<dyn Fn(&Value) -> Value + Send + Sync>),
}

struct Item {
    gate: Option<Arc<Latch>>,
    result: Builder,
}

fn plain(result: Value) -> Item {
    Item {
        gate: None,
        result: Builder::Fixed(result),
    }
}

fn gated(gate: Arc<Latch>, result: Value) -> Item {
    Item {
        gate: Some(gate),
        result: Builder::Fixed(result),
    }
}

fn dynamic(build: impl Fn(&Value) -> Value + Send + Sync + 'static) -> Item {
    Item {
        gate: None,
        result: Builder::Built(Arc::new(build)),
    }
}

struct Lane {
    items: Mutex<VecDeque<Item>>,
}

impl Lane {
    fn new(items: Vec<Item>) -> Arc<Self> {
        Arc::new(Self {
            items: Mutex::new(items.into_iter().collect()),
        })
    }

    fn next(&self, request: &Value) -> (Option<Arc<Latch>>, Value) {
        let item = self
            .items
            .lock()
            .unwrap()
            .pop_front()
            .expect("scripted lane exhausted");
        let result = match &item.result {
            Builder::Fixed(result) => result.clone(),
            Builder::Built(build) => build(request),
        };
        (item.gate, result)
    }
}

/// 子对话按开口材料分流:A 等兄弟,B 等测试放行后再等 A,C 等测试放行后结束。
struct Children {
    a_id: Mutex<String>,
    b_observe: Arc<Latch>,
    b_after: Arc<Latch>,
    c_release: Arc<Latch>,
}

impl Children {
    async fn answer(&self, request: &Value) -> Value {
        let material = first_user(request);
        let answered = has_tool(request);
        if material.starts_with("role=c") {
            self.c_release.wait().await;
            return end_call();
        }
        if material.starts_with("role=b") {
            if answered {
                self.b_after.wait().await;
                return end_call();
            }
            self.b_observe.wait().await;
            let id = self.a_id.lock().unwrap().clone();
            assert!(!id.is_empty(), "A's id must be published before B observes");
            return observe_call(&[id]);
        }
        if answered {
            return end_call();
        }
        let ids = ids_after(material, "role=a");
        assert!(
            !ids.is_empty(),
            "A must be told who to wait for: {material}"
        );
        observe_call(&ids)
    }
}

struct Harness {
    parent: Arc<Lane>,
    children: Arc<Children>,
}

#[async_trait]
impl Protocol for Harness {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let marker = request["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap_or_default();
        if marker.contains(PARENT_MARKER) {
            let parent = Arc::clone(&self.parent);
            return Ok(Box::pin(futures_util::stream::once(async move {
                let (gate, result) = parent.next(&request);
                if let Some(gate) = gate {
                    gate.wait().await;
                }
                Ok(result)
            })));
        }
        if marker.contains(CHILD_MARKER) {
            let children = Arc::clone(&self.children);
            return Ok(Box::pin(futures_util::stream::once(async move {
                Ok(children.answer(&request).await)
            })));
        }
        Err(Error::new("unknown-lane", 500))
    }
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-wait-graph-{}", Uuid::new_v4()));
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

fn first_user(request: &Value) -> &str {
    request["payload"]["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|message| message["role"] == "user")
        .and_then(|message| message["content"].as_str())
        .unwrap_or("")
}

fn has_tool(request: &Value) -> bool {
    request["payload"]["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|message| message["role"] == "tool")
}

fn ids_after(material: &str, role: &str) -> Vec<String> {
    let Some(rest) = material.strip_prefix(role) else {
        return Vec::new();
    };
    rest.split_whitespace()
        .take_while(|token| token.len() == 36)
        .map(str::to_owned)
        .collect()
}

fn created_ids(request: &Value) -> Vec<String> {
    let mut ids = Vec::new();
    for message in request["payload"]["messages"]
        .as_array()
        .into_iter()
        .flatten()
    {
        if message["role"] != "tool" {
            continue;
        }
        let Ok(parsed) = serde_json::from_str::<Value>(message["content"].as_str().unwrap_or(""))
        else {
            continue;
        };
        if let Some(id) = parsed["conversationId"].as_str() {
            ids.push(id.to_owned());
        }
    }
    ids
}

fn journal_rows(data_dir: &Path, session_id: &str) -> Vec<(u64, Vec<Value>)> {
    let path = data_dir.join("chat").join(format!("{session_id}.jsonl"));
    let Ok(text) = std::fs::read_to_string(path) else {
        return Vec::new();
    };
    text.lines()
        .map(|line| {
            let row: Value = serde_json::from_str(line).unwrap();
            (
                row["seq"].as_u64().unwrap(),
                row["changes"].as_array().cloned().unwrap_or_default(),
            )
        })
        .collect()
}

fn latest(data_dir: &Path, session_id: &str, prefix: &str) -> Vec<Value> {
    let mut rows: Vec<(String, Value)> = Vec::new();
    for (_, changes) in journal_rows(data_dir, session_id) {
        for change in changes {
            let id = change["id"].as_str().unwrap_or_default().to_owned();
            if id.starts_with(prefix) {
                rows.retain(|(existing, _)| *existing != id);
                rows.push((id, change["value"].clone()));
            }
        }
    }
    rows.into_iter().map(|(_, value)| value).collect()
}

fn child<'a>(children: &'a [Value], key: &str) -> &'a Value {
    children
        .iter()
        .find(|child| child["delegationKey"] == key)
        .unwrap_or_else(|| panic!("missing child {key}: {children:?}"))
}

fn observe_on<'a>(calls: &'a [Value], target_id: &str) -> Option<&'a Value> {
    calls.iter().find(|call| {
        call["name"] == "conversation_observe"
            && call["rawArguments"]
                .as_str()
                .is_some_and(|raw| raw.contains(target_id))
    })
}

#[derive(Debug)]
struct Facts {
    calls: Vec<Value>,
    children: Vec<Value>,
}

fn facts(data_dir: &Path, session_id: &str) -> Facts {
    Facts {
        calls: latest(data_dir, session_id, "call:"),
        children: latest(data_dir, session_id, "conversation:child:"),
    }
}

async fn until(
    label: &str,
    data_dir: &Path,
    session_id: &str,
    mut ready: impl FnMut(&Facts) -> bool,
) {
    let start = std::time::Instant::now();
    loop {
        let current = facts(data_dir, session_id);
        if ready(&current) {
            return;
        }
        if start.elapsed() > WAIT {
            panic!(
                "{label}\ncalls={:?}\nchildren={:?}",
                current.calls, current.children
            );
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
}

fn assemble(data_dir: &Path, protocol: Arc<dyn Protocol>, authorize: Authorize) -> AgentServer {
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: PARENT_MARKER.into(),
        tools: Some(vec!["query".into()]),
        delegation: delegation(),
        ..Default::default()
    })
    .unwrap();
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![provider()],
        authorize,
        resolve_credential: secret(),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: vec![query_tool()],
    })
    .unwrap()
}

fn allow_all() -> Authorize {
    Arc::new(|_access: &Value| Decision::Allow)
}

struct SessionRun {
    server: AgentServer,
    submission: Arc<Submission>,
    session_id: String,
}

async fn start(data_dir: &Path, protocol: Arc<dyn Protocol>, authorize: Authorize) -> SessionRun {
    let session_id = Uuid::new_v4().to_string();
    let server = assemble(data_dir, protocol, authorize);
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let submission = session.submit("r1", "go").unwrap();
    SessionRun {
        server,
        submission,
        session_id,
    }
}

async fn finish(run: SessionRun, b_after: &Latch) {
    b_after.open();
    let completed = tokio::time::timeout(Duration::from_secs(10), run.submission.wait()).await;
    run.server.close().await;
    assert_eq!(
        completed.expect("submission did not finish"),
        json!({"status": "completed", "output": "done"})
    );
}

/// A 的完成回执停在来源复查里:C 可以先提交终态,调用记录仍是 running。
struct Freeze {
    state: Mutex<FreezeGate>,
    cv: Condvar,
    open: AtomicBool,
}

enum FreezeGate {
    Admit,
    Block,
    Waiting,
    Released,
}

impl Freeze {
    fn decide(&self, access: &Value) -> Decision {
        if !hidden_inbox(access) || self.open.load(Ordering::SeqCst) {
            return Decision::Allow;
        }
        let mut guard = self.state.lock().unwrap();
        match *guard {
            FreezeGate::Admit => {
                *guard = FreezeGate::Block;
                Decision::Allow
            }
            FreezeGate::Block => {
                *guard = FreezeGate::Waiting;
                while !self.open.load(Ordering::SeqCst) {
                    let (next, timeout) = self
                        .cv
                        .wait_timeout(guard, Duration::from_secs(20))
                        .unwrap();
                    guard = next;
                    if timeout.timed_out() && !self.open.load(Ordering::SeqCst) {
                        return Decision::Deny;
                    }
                }
                *guard = FreezeGate::Released;
                Decision::Allow
            }
            FreezeGate::Waiting | FreezeGate::Released => Decision::Deny,
        }
    }

    fn is_waiting(&self) -> bool {
        matches!(*self.state.lock().unwrap(), FreezeGate::Waiting)
    }

    fn release(&self) {
        self.open.store(true, Ordering::SeqCst);
        self.cv.notify_all();
    }
}

struct Unblock(Arc<Freeze>);

impl Drop for Unblock {
    fn drop(&mut self) {
        self.0.release();
    }
}

/// 图遍历窗口里的那一次读可以允许;其余收件复查拒绝。
struct Mail {
    phase: Mutex<MailPhase>,
    denials: AtomicUsize,
}

enum MailPhase {
    Admit,
    Deny,
    Armed,
    Open,
}

impl Mail {
    fn decide(&self, access: &Value) -> Decision {
        if !hidden_inbox(access) {
            return Decision::Allow;
        }
        let mut phase = self.phase.lock().unwrap();
        match *phase {
            MailPhase::Admit => {
                *phase = MailPhase::Deny;
                Decision::Allow
            }
            MailPhase::Deny => {
                self.denials.fetch_add(1, Ordering::SeqCst);
                Decision::Deny
            }
            MailPhase::Armed => {
                *phase = MailPhase::Deny;
                Decision::Allow
            }
            MailPhase::Open => Decision::Allow,
        }
    }

    fn arm(&self) {
        *self.phase.lock().unwrap() = MailPhase::Armed;
    }

    fn open(&self) {
        *self.phase.lock().unwrap() = MailPhase::Open;
    }
}

fn harness(parent: Vec<Item>, children: Arc<Children>) -> Arc<Harness> {
    Arc::new(Harness {
        parent: Lane::new(parent),
        children,
    })
}

fn children_of(b_observe: Arc<Latch>, b_after: Arc<Latch>, c_release: Arc<Latch>) -> Arc<Children> {
    Arc::new(Children {
        a_id: Mutex::new(String::new()),
        b_observe,
        b_after,
        c_release,
    })
}

fn publish_a(children: &Children, facts: &Facts) {
    *children.a_id.lock().unwrap() = child(&facts.children, "a")["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
}

fn cycle_details(caller: &str, target: &str) -> Value {
    json!({
        "constraint": "wait-cycle",
        "conversationId": caller,
        "targetConversationId": target,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stale_wait_any_edge_does_not_reject_the_sibling() {
    let directory = TempDir::new();
    let parent_send = Arc::new(Latch::default());
    let b_observe = Arc::new(Latch::default());
    let b_after = Arc::new(Latch::default());
    let c_release = Arc::new(Latch::default());
    let children = children_of(
        Arc::clone(&b_observe),
        Arc::clone(&b_after),
        Arc::clone(&c_release),
    );
    let parent = harness(
        vec![
            plain(create_call("b", "role=b")),
            plain(create_call("c", "role=c")),
            dynamic(|request| {
                let ids = created_ids(request);
                assert!(ids.len() >= 2, "B and C must already be created: {ids:?}");
                create_call("a", &format!("role=a {} {}", ids[0], ids[1]))
            }),
            gated(Arc::clone(&parent_send), query_call()),
            dynamic(|request| {
                let ids = created_ids(request);
                send_call(ids.last().expect("A was created"))
            }),
            plain(text_result("done")),
        ],
        Arc::clone(&children),
    );
    let freeze = Arc::new(Freeze {
        state: Mutex::new(FreezeGate::Admit),
        cv: Condvar::new(),
        open: AtomicBool::new(false),
    });
    let _unblock = Unblock(Arc::clone(&freeze));
    let authorize = {
        let freeze = Arc::clone(&freeze);
        Arc::new(move |access: &Value| freeze.decide(access)) as Authorize
    };
    let run = start(directory.path(), parent, authorize).await;
    until(
        "A admits wait-any(B, C)",
        directory.path(),
        &run.session_id,
        |facts| {
            let children = &facts.children;
            children.iter().any(|child| child["delegationKey"] == "a")
                && observe_on(
                    &facts.calls,
                    child(children, "b")["conversationId"].as_str().unwrap(),
                )
                .is_some_and(|call| call["status"] == "running")
        },
    )
    .await;
    publish_a(&children, &facts(directory.path(), &run.session_id));
    parent_send.open();
    let start = std::time::Instant::now();
    while !freeze.is_waiting() {
        if start.elapsed() > WAIT {
            panic!(
                "A never rechecked the hidden source\n{:?}",
                facts(directory.path(), &run.session_id).calls
            );
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    c_release.open();
    until(
        "C is terminal while A's observe receipt is still running",
        directory.path(),
        &run.session_id,
        |facts| {
            let b_id = child(&facts.children, "b")["conversationId"]
                .as_str()
                .unwrap();
            child(&facts.children, "c")["status"] == "completed"
                && observe_on(&facts.calls, b_id).is_some_and(|call| call["status"] == "running")
        },
    )
    .await;
    b_observe.open();
    until(
        "B's observe of A is decided while A's receipt is still running",
        directory.path(),
        &run.session_id,
        |facts| {
            let a_id = child(&facts.children, "a")["conversationId"]
                .as_str()
                .unwrap();
            observe_on(&facts.calls, a_id)
                .is_some_and(|call| call["status"] == "running" || call["status"] == "failed")
        },
    )
    .await;
    let current = facts(directory.path(), &run.session_id);
    let a_id = child(&current.children, "a")["conversationId"]
        .as_str()
        .unwrap();
    let b_id = child(&current.children, "b")["conversationId"]
        .as_str()
        .unwrap();
    let c_id = child(&current.children, "c")["conversationId"]
        .as_str()
        .unwrap();
    let a_wait = observe_on(&current.calls, b_id).expect("A's wait");
    let b_wait = observe_on(&current.calls, a_id).expect("B's wait");
    let mut problems = Vec::new();
    if child(&current.children, "c")["status"] != "completed" {
        problems.push(format!(
            "C is not terminal: {}",
            child(&current.children, "c")
        ));
    }
    if a_wait["status"] != "running" {
        problems.push(format!("A already rewrote its receipt: {a_wait}"));
    }
    if !a_wait["rawArguments"]
        .as_str()
        .is_some_and(|raw| raw.contains(b_id) && raw.contains(c_id))
    {
        problems.push(format!("A is not waiting on B and C: {a_wait}"));
    }
    // B 被接纳,说明从 A 走不到 B:仍 working 的 B 没有留下陈旧边。
    if b_wait["status"] != "running" {
        problems.push(format!(
            "stale A→B edge rejected B: {}",
            serde_json::to_string(b_wait).unwrap_or_default()
        ));
    }
    if current
        .calls
        .iter()
        .any(|call| call["error"]["code"] == "wait-deadlock")
    {
        problems.push("graph still contains a wait-cycle".to_owned());
    }
    drop(_unblock);
    b_after.open();
    let completed = tokio::time::timeout(Duration::from_secs(10), run.submission.wait()).await;
    run.server.close().await;
    assert!(
        problems.is_empty(),
        "{problems:#?}\ncalls={:?}\nchildren={:?}",
        current.calls,
        current.children
    );
    assert_eq!(
        completed.expect("submission did not finish"),
        json!({"status": "completed", "output": "done"})
    );
}

#[tokio::test(flavor = "current_thread")]
async fn revocable_message_read_does_not_drop_the_cycle() {
    let directory = TempDir::new();
    let parent_send = Arc::new(Latch::default());
    let b_observe = Arc::new(Latch::default());
    let b_after = Arc::new(Latch::default());
    let children = children_of(
        Arc::clone(&b_observe),
        Arc::clone(&b_after),
        Arc::new(Latch::default()),
    );
    let parent = harness(
        vec![
            plain(create_call("b", "role=b")),
            dynamic(|request| {
                let ids = created_ids(request);
                create_call("a", &format!("role=a {}", ids[0]))
            }),
            gated(Arc::clone(&parent_send), query_call()),
            dynamic(|request| {
                let ids = created_ids(request);
                send_call(ids.last().expect("A was created"))
            }),
            plain(text_result("done")),
        ],
        Arc::clone(&children),
    );
    let mail = Arc::new(Mail {
        phase: Mutex::new(MailPhase::Admit),
        denials: AtomicUsize::new(0),
    });
    let authorize = {
        let mail = Arc::clone(&mail);
        Arc::new(move |access: &Value| mail.decide(access)) as Authorize
    };
    let run = start(directory.path(), parent, authorize).await;
    until(
        "A admits a wait on B",
        directory.path(),
        &run.session_id,
        |facts| {
            facts
                .children
                .iter()
                .any(|child| child["delegationKey"] == "b")
                && observe_on(
                    &facts.calls,
                    child(&facts.children, "b")["conversationId"]
                        .as_str()
                        .unwrap(),
                )
                .is_some_and(|call| call["status"] == "running")
        },
    )
    .await;
    publish_a(&children, &facts(directory.path(), &run.session_id));
    parent_send.open();
    until(
        "A's hidden mail was denied and the wait stayed running",
        directory.path(),
        &run.session_id,
        |facts| {
            mail.denials.load(Ordering::SeqCst) >= 1
                && observe_on(
                    &facts.calls,
                    child(&facts.children, "b")["conversationId"]
                        .as_str()
                        .unwrap(),
                )
                .is_some_and(|call| call["status"] == "running")
        },
    )
    .await;
    // 只在 B 的环检测期间把这封信读成允许。正确的构边不会去问。
    mail.arm();
    b_observe.open();
    until(
        "B's observe of A is rejected",
        directory.path(),
        &run.session_id,
        |facts| {
            let a_id = child(&facts.children, "a")["conversationId"]
                .as_str()
                .unwrap();
            observe_on(&facts.calls, a_id).is_some_and(|call| call["status"] == "failed")
        },
    )
    .await;
    let current = facts(directory.path(), &run.session_id);
    let a_id = child(&current.children, "a")["conversationId"]
        .as_str()
        .unwrap();
    let b_id = child(&current.children, "b")["conversationId"]
        .as_str()
        .unwrap();
    let blocked = observe_on(&current.calls, a_id).expect("B's observe");
    let kept = observe_on(&current.calls, b_id).expect("A's observe");
    let mut problems = Vec::new();
    if blocked["status"] != "failed" || blocked["error"]["code"] != "wait-deadlock" {
        problems.push(format!("B was not rejected: {blocked}"));
    }
    if blocked["error"]["details"] != cycle_details(b_id, a_id) {
        problems.push(format!("details changed: {}", blocked["error"]["details"]));
    }
    if kept["status"] != "running" {
        problems.push(format!("A's wait was dropped: {kept}"));
    }
    if kept["status"] == "running" && blocked["status"] == "running" {
        problems.push("two permanent waits".to_owned());
    }
    mail.open();
    drop(mail);
    finish(run, &b_after).await;
    assert!(
        problems.is_empty(),
        "{problems:#?}\ncalls={:?}\nchildren={:?}",
        current.calls,
        current.children
    );
}

#[tokio::test]
async fn open_cycle_without_release_is_wait_deadlock() {
    let directory = TempDir::new();
    let b_observe = Arc::new(Latch::default());
    let b_after = Arc::new(Latch::default());
    let children = children_of(
        Arc::clone(&b_observe),
        Arc::clone(&b_after),
        Arc::new(Latch::default()),
    );
    let parent = harness(
        vec![
            plain(create_call("b", "role=b")),
            dynamic(|request| {
                let ids = created_ids(request);
                create_call("a", &format!("role=a {}", ids[0]))
            }),
            plain(text_result("done")),
        ],
        Arc::clone(&children),
    );
    let run = start(directory.path(), parent, allow_all()).await;
    until(
        "A admits a wait on B",
        directory.path(),
        &run.session_id,
        |facts| {
            facts
                .children
                .iter()
                .any(|child| child["delegationKey"] == "b")
                && observe_on(
                    &facts.calls,
                    child(&facts.children, "b")["conversationId"]
                        .as_str()
                        .unwrap(),
                )
                .is_some_and(|call| call["status"] == "running")
        },
    )
    .await;
    publish_a(&children, &facts(directory.path(), &run.session_id));
    b_observe.open();
    until(
        "B's observe of A is rejected",
        directory.path(),
        &run.session_id,
        |facts| {
            let a_id = child(&facts.children, "a")["conversationId"]
                .as_str()
                .unwrap();
            observe_on(&facts.calls, a_id).is_some_and(|call| call["status"] == "failed")
        },
    )
    .await;
    let current = facts(directory.path(), &run.session_id);
    let a_id = child(&current.children, "a")["conversationId"]
        .as_str()
        .unwrap();
    let b_id = child(&current.children, "b")["conversationId"]
        .as_str()
        .unwrap();
    let blocked = observe_on(&current.calls, a_id).expect("B's observe");
    assert_eq!(blocked["error"]["code"], "wait-deadlock");
    assert_eq!(blocked["error"]["details"], cycle_details(b_id, a_id));
    assert_eq!(child(&current.children, "a")["status"], "working");
    assert_eq!(child(&current.children, "b")["status"], "working");
    assert!(
        observe_on(&current.calls, b_id).is_some_and(|call| call["status"] == "running"),
        "A's wait must still be the admitted edge: {current:?}"
    );
    finish(run, &b_after).await;
}
