//! 等待图的边只随该等待自己的结束事实消失。
//!
//! 目标已经离开 working、目标列表为空、调用方此刻有可投递消息,都只说明这次
//! 等待可以完成。接纳下一次阻塞等待时,先把这些已经能返回的等待结算成配对
//! 回执,再按最新提交事实构图。结算不了的等待仍占着到仍可解析目标的边。
//! 可读消息的授权能被收回,不能靠它把边删掉却不写回执。
//!
//! ① 陈旧边:A 已接纳 wait-any(B, C),C 已终结,A 自己的回执还卡在来源复查里。
//!    B 申请等 A 时先提交 A 的完成回执,再接纳 B。回执的日志 seq 早于 B 的接纳。
//! ② 边不复活:见 `wait_graph` 的同模块测试——回执已提交后,目标写回 working
//!    也不会让该 callRef 再贡献边。
//! ③ 已满足但无法结算:完成回执写不下去时,B 等 A 仍是 `wait-deadlock`。
//! ④ 可撤销解除:来源读只在图检查的窗口里允许一次。没有提交回执就不能删边,
//!    B 仍被拒绝,不能留下两个永久 running 的等待。
//! ⑤ 解除都不成立的真环仍拒绝,details 形状不变。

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

/// 该 call 的成功回执第一次落盘的 seq,以及回执正文。
fn committed_receipt(rows: &[(u64, Vec<Value>)], call_ref: &str) -> Option<(u64, Value)> {
    let record_id = format!("call:{call_ref}");
    for (seq, changes) in rows {
        let succeeded = changes
            .iter()
            .any(|change| change["id"] == record_id && change["value"]["status"] == "succeeded");
        if !succeeded {
            continue;
        }
        let body = changes.iter().find_map(|change| {
            let message = &change["value"];
            if message["role"] == "tool" && message["callRef"] == call_ref {
                serde_json::from_str(message["content"].as_str().unwrap_or("")).ok()
            } else {
                None
            }
        })?;
        return Some((*seq, body));
    }
    None
}

/// 该 call 第一次被接纳为真实等待(running,且不是未派发占位)的 seq。
fn admitted_running(rows: &[(u64, Vec<Value>)], call_ref: &str) -> Option<u64> {
    let record_id = format!("call:{call_ref}");
    rows.iter().find_map(|(seq, changes)| {
        changes
            .iter()
            .any(|change| {
                change["id"] == record_id
                    && change["value"]["status"] == "running"
                    && change["value"]["dispatchStarted"].as_bool() != Some(false)
            })
            .then_some(*seq)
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
        "B's observe of A is admitted after A's receipt is committed",
        directory.path(),
        &run.session_id,
        |facts| {
            let a_id = child(&facts.children, "a")["conversationId"]
                .as_str()
                .unwrap();
            let b_id = child(&facts.children, "b")["conversationId"]
                .as_str()
                .unwrap();
            observe_on(&facts.calls, b_id).is_some_and(|call| call["status"] == "succeeded")
                && observe_on(&facts.calls, a_id).is_some_and(|call| call["status"] == "running")
        },
    )
    .await;
    let current = facts(directory.path(), &run.session_id);
    let rows = journal_rows(directory.path(), &run.session_id);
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
    let a_ref = a_wait["callRef"].as_str().unwrap_or_default();
    let b_ref = b_wait["callRef"].as_str().unwrap_or_default();
    let receipt = committed_receipt(&rows, a_ref);
    let admitted = admitted_running(&rows, b_ref);
    let mut problems = Vec::new();
    if child(&current.children, "c")["status"] != "completed" {
        problems.push(format!(
            "C is not terminal: {}",
            child(&current.children, "c")
        ));
    }
    if a_wait["status"] != "succeeded" {
        problems.push(format!("A was not settled before B: {a_wait}"));
    }
    if !a_wait["rawArguments"]
        .as_str()
        .is_some_and(|raw| raw.contains(b_id) && raw.contains(c_id))
    {
        problems.push(format!("A is not the wait-any on B and C: {a_wait}"));
    }
    match &receipt {
        Some((_, body)) if body["reason"] == "completed" => {}
        Some((_, body)) => problems.push(format!("A's receipt reason is not completed: {body}")),
        None => problems.push("A's completion receipt was not committed".to_owned()),
    }
    // 回执先落盘,B 随后才被接纳:不能先把 A 的边拿掉再补写回执。
    match (receipt.as_ref().map(|(seq, _)| *seq), admitted) {
        (Some(receipt_seq), Some(admitted_seq)) if receipt_seq < admitted_seq => {}
        (receipt_seq, admitted_seq) => problems.push(format!(
            "A's receipt seq {receipt_seq:?} is not strictly before B's admission {admitted_seq:?}"
        )),
    }
    if b_wait["status"] != "running" {
        problems.push(format!(
            "settled A still rejected B: {}",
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

/// 返回条件已经成立,但完成回执的历史读无法确认:不得当成已经结束。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn satisfied_wait_that_cannot_settle_still_rejects_the_sibling() {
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
    let block_receipt = Arc::new(AtomicBool::new(false));
    let _unblock = Unblock(Arc::clone(&freeze));
    let authorize = {
        let freeze = Arc::clone(&freeze);
        let block_receipt = Arc::clone(&block_receipt);
        Arc::new(move |access: &Value| {
            // 完成回执要读目标历史上的工具调用。这里无法确认时,结算必须停手。
            if block_receipt.load(Ordering::SeqCst)
                && access["action"] == "read"
                && access.get("tool").is_some()
            {
                return Decision::Unknown;
            }
            freeze.decide(access)
        }) as Authorize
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
    block_receipt.store(true, Ordering::SeqCst);
    b_observe.open();
    until(
        "B's observe of A is rejected while A's receipt stays running",
        directory.path(),
        &run.session_id,
        |facts| {
            let a_id = child(&facts.children, "a")["conversationId"]
                .as_str()
                .unwrap();
            let b_id = child(&facts.children, "b")["conversationId"]
                .as_str()
                .unwrap();
            observe_on(&facts.calls, b_id).is_some_and(|call| call["status"] == "running")
                && observe_on(&facts.calls, a_id).is_some_and(|call| call["status"] == "failed")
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
    let kept = observe_on(&current.calls, b_id).expect("A's wait");
    let blocked = observe_on(&current.calls, a_id).expect("B's wait");
    let mut problems = Vec::new();
    if kept["status"] != "running" {
        problems.push(format!("unsettled A lost its edge: {kept}"));
    }
    if blocked["status"] != "failed" || blocked["error"]["code"] != "wait-deadlock" {
        problems.push(format!("B was not rejected: {blocked}"));
    }
    if blocked["error"]["details"] != cycle_details(b_id, a_id) {
        problems.push(format!("details changed: {}", blocked["error"]["details"]));
    }
    block_receipt.store(false, Ordering::SeqCst);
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
    // 只在 B 申请等待的窗口里把这封信读成允许一次。结算可以看见它,
    // 但提交前它已经收回:没有完成回执就不能删掉 A 的边。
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
