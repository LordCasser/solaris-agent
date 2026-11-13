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
//! ⑥ 代结算已满足的等待时,按该 observe 的原调用重问当前 `execute`。
//!    拒绝或无法确认都留边:A 保持 running,没有成功回执,B 仍是
//!    `wait-deadlock`,且这次复核回调确实发生。允许才提交 A 并接纳 B。
//! ⑦ 同 id 的新 Session 复用接纳槽位后仍然互斥。旧 Session 建槽后被释放,
//!    新 Session 沿用同一 id;它的第一路接纳停在临界区里时,另一个 id 的接纳
//!    会做清理。两路不能同时进入临界区。

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, Decision, Delegation, Error, InteractiveChannel, ModelStream, Protocol,
    Replay, ServerOptions, Session, Submission, ToolDefinition, WorkflowConfiguration,
    define_delegation, define_interactive_channel,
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
    observe_result(ids, false)
}

/// 70KiB 前导空白让序列化后的原文超过 64KiB 内联上限，持久化只留 argumentsRef 标记。
fn observe_arguments(ids: &[String], oversized: bool) -> String {
    let body = json!({"conversationIds": ids, "wait": true}).to_string();
    if oversized {
        format!("{}{body}", " ".repeat(70 * 1024))
    } else {
        body
    }
}

fn observe_result(ids: &[String], oversized: bool) -> Value {
    tool_result(&[("conversation_observe", &observe_arguments(ids, oversized))])
}

fn is_arguments_marker(raw: &str) -> bool {
    serde_json::from_str::<Value>(raw)
        .ok()
        .and_then(|value| value.as_object().cloned())
        .is_some_and(|fields| {
            fields.len() == 2
                && fields.get("argumentsRef").and_then(Value::as_str).is_some()
                && fields.contains_key("bytes")
        })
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
    oversized: bool,
    /// 实际发给模型的 observe 原文，按回答顺序。超限用例用它核对授权看到的字符串。
    sent: Mutex<Vec<String>>,
}

impl Children {
    fn observe(&self, ids: &[String]) -> Value {
        let arguments = observe_arguments(ids, self.oversized);
        self.sent.lock().unwrap().push(arguments.clone());
        tool_result(&[("conversation_observe", &arguments)])
    }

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
            return self.observe(&[id]);
        }
        if answered {
            return end_call();
        }
        let ids = ids_after(material, "role=a");
        assert!(
            !ids.is_empty(),
            "A must be told who to wait for: {material}"
        );
        self.observe(&ids)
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

/// 超限原文持久化后不再含目标 id，只能按该 child 自己的 turn 对上那次 observe。
fn observe_by_child<'a>(facts: &'a Facts, key: &str) -> Option<&'a Value> {
    let record = facts
        .children
        .iter()
        .find(|child| child["delegationKey"] == key)?;
    let turn = record["turnId"].as_str()?;
    facts.calls.iter().find(|call| {
        call["name"] == "conversation_observe" && call["turnId"].as_str() == Some(turn)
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
    children_configured(b_observe, b_after, c_release, false)
}

fn children_configured(
    b_observe: Arc<Latch>,
    b_after: Arc<Latch>,
    c_release: Arc<Latch>,
    oversized: bool,
) -> Arc<Children> {
    Arc::new(Children {
        a_id: Mutex::new(String::new()),
        b_observe,
        b_after,
        c_release,
        oversized,
        sent: Mutex::new(Vec::new()),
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

/// 代结算碰到的那一次 `execute` 复核,以及当时的边。
struct Recheck {
    matched: usize,
    hits: Vec<Value>,
    a_call: Value,
    b_call: Value,
    receipt: Option<Value>,
    cycle: Value,
}

/// A 的 wait-any 已经满足,但自己的回执停在来源复查里。B 等 A 时才会代结算。
///
/// `matched` 只数武装之后、参数与 A 已接纳原文一致的 `execute`。原文派发那次
/// 授权发生在武装之前,不算这次复核。
async fn recheck_settlement(decision: Decision, oversized: bool) -> Recheck {
    let directory = TempDir::new();
    let parent_send = Arc::new(Latch::default());
    let b_observe = Arc::new(Latch::default());
    let b_after = Arc::new(Latch::default());
    let c_release = Arc::new(Latch::default());
    let children = children_configured(
        Arc::clone(&b_observe),
        Arc::clone(&b_after),
        Arc::clone(&c_release),
        oversized,
    );
    let locate = move |facts: &Facts, waiter: &str, target_id: &str| -> Option<Value> {
        let call = if oversized {
            observe_by_child(facts, waiter)
        } else {
            observe_on(&facts.calls, target_id)
        }?;
        Some(call.clone())
    };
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
    let armed = Arc::new(AtomicBool::new(false));
    let expected = Arc::new(Mutex::new(String::new()));
    let matched = Arc::new(AtomicUsize::new(0));
    let hits = Arc::new(Mutex::new(Vec::new()));
    let _unblock = Unblock(Arc::clone(&freeze));
    let authorize = {
        let freeze = Arc::clone(&freeze);
        let armed = Arc::clone(&armed);
        let expected = Arc::clone(&expected);
        let matched = Arc::clone(&matched);
        let hits = Arc::clone(&hits);
        Arc::new(move |access: &Value| {
            if armed.load(Ordering::SeqCst)
                && access["action"] == "execute"
                && access["tool"]["name"] == "conversation_observe"
            {
                hits.lock().unwrap().push(json!({
                    "tool": access["tool"].clone(),
                    "sources": access["sources"].clone(),
                }));
                let raw = expected.lock().unwrap().clone();
                if access["tool"]["arguments"].as_str() == Some(raw.as_str())
                    && access["sources"]
                        .as_array()
                        .is_some_and(|sources| sources.is_empty())
                {
                    matched.fetch_add(1, Ordering::SeqCst);
                    return decision;
                }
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
            let Some(b_id) = facts
                .children
                .iter()
                .find(|child| child["delegationKey"] == "b")
                .and_then(|child| child["conversationId"].as_str())
            else {
                return false;
            };
            facts
                .children
                .iter()
                .any(|child| child["delegationKey"] == "a")
                && locate(facts, "a", b_id).is_some_and(|call| call["status"] == "running")
        },
    )
    .await;
    let admitted = facts(directory.path(), &run.session_id);
    let b_id = child(&admitted.children, "b")["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    let raw = locate(&admitted, "a", &b_id).expect("A's admitted observe")["rawArguments"]
        .as_str()
        .expect("A's raw arguments")
        .to_owned();
    if oversized {
        assert!(
            is_arguments_marker(&raw),
            "oversized rawArguments must be stored as a marker, got {raw}"
        );
        let sent = children.sent.lock().unwrap().clone();
        *expected.lock().unwrap() = sent
            .first()
            .expect("A must have sent the original observe text")
            .clone();
    } else {
        *expected.lock().unwrap() = raw;
    }
    publish_a(&children, &admitted);
    parent_send.open();
    let start_freeze = std::time::Instant::now();
    while !freeze.is_waiting() {
        if start_freeze.elapsed() > WAIT {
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
            child(&facts.children, "c")["status"] == "completed"
                && locate(facts, "a", &b_id).is_some_and(|call| call["status"] == "running")
        },
    )
    .await;
    armed.store(true, Ordering::SeqCst);
    b_observe.open();
    until(
        "B's admission has either settled A or been rejected",
        directory.path(),
        &run.session_id,
        |facts| {
            let a_id = child(&facts.children, "a")["conversationId"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            let a_done =
                locate(facts, "a", &b_id).is_some_and(|call| call["status"] == "succeeded");
            let b_call = locate(facts, "b", &a_id);
            let b_rejected = b_call
                .as_ref()
                .is_some_and(|call| call["status"] == "failed");
            b_call.is_some() && (a_done || b_rejected)
        },
    )
    .await;
    let current = facts(directory.path(), &run.session_id);
    let rows = journal_rows(directory.path(), &run.session_id);
    let a_id = child(&current.children, "a")["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    let a_call = locate(&current, "a", &b_id).expect("A's wait");
    let b_call = locate(&current, "b", &a_id).expect("B's wait");
    let a_ref = a_call["callRef"].as_str().unwrap_or_default().to_owned();
    let seen = Recheck {
        matched: matched.load(Ordering::SeqCst),
        hits: hits.lock().unwrap().clone(),
        receipt: committed_receipt(&rows, &a_ref).map(|(_, body)| body),
        cycle: cycle_details(&b_id, &a_id),
        a_call,
        b_call,
    };
    drop(_unblock);
    b_after.open();
    let completed = tokio::time::timeout(Duration::from_secs(10), run.submission.wait()).await;
    run.server.close().await;
    assert_eq!(
        completed.expect("submission did not finish"),
        json!({"status": "completed", "output": "done"})
    );
    seen
}

fn assert_edge_kept(seen: &Recheck) {
    let mut problems = Vec::new();
    if seen.matched == 0 {
        problems.push(format!(
            "execute recheck was not called; observe executes after arm: {:?}",
            seen.hits
        ));
    }
    if seen.a_call["status"] != "running" {
        problems.push(format!("unsettled A lost its edge: {}", seen.a_call));
    }
    if seen.receipt.is_some() {
        problems.push(format!(
            "A's success receipt was committed: {:?}",
            seen.receipt
        ));
    }
    if seen.b_call["status"] != "failed" || seen.b_call["error"]["code"] != "wait-deadlock" {
        problems.push(format!("B was not rejected: {}", seen.b_call));
    }
    if seen.b_call["error"]["details"] != seen.cycle {
        problems.push(format!(
            "details changed: {}",
            seen.b_call["error"]["details"]
        ));
    }
    assert!(
        problems.is_empty(),
        "{problems:#?}\nA={}\nB={}",
        seen.a_call,
        seen.b_call
    );
}

fn assert_edge_settled(seen: &Recheck) {
    let mut problems = Vec::new();
    if seen.matched == 0 {
        problems.push(format!(
            "execute recheck was not called; observe executes after arm: {:?}",
            seen.hits
        ));
    }
    if seen.a_call["status"] != "succeeded" {
        problems.push(format!("A was not settled: {}", seen.a_call));
    }
    match &seen.receipt {
        Some(body) if body["reason"] == "completed" => {}
        Some(body) => problems.push(format!("A's receipt reason is not completed: {body}")),
        None => problems.push("A's completion receipt was not committed".to_owned()),
    }
    if seen.b_call["status"] != "running" {
        problems.push(format!("B was not admitted: {}", seen.b_call));
    }
    if seen.b_call["error"]["code"] == "wait-deadlock" {
        problems.push(format!(
            "allowed settlement still rejected B: {}",
            seen.b_call
        ));
    }
    assert!(
        problems.is_empty(),
        "{problems:#?}\nA={}\nB={}",
        seen.a_call,
        seen.b_call
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn denied_execute_keeps_the_satisfied_wait_edge() {
    assert_edge_kept(&recheck_settlement(Decision::Deny, false).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unknown_execute_keeps_the_satisfied_wait_edge() {
    assert_edge_kept(&recheck_settlement(Decision::Unknown, false).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn allowed_execute_settles_the_satisfied_wait() {
    assert_edge_settled(&recheck_settlement(Decision::Allow, false).await);
}

/// 超限原文只留下 argumentsRef。代结算重问 execute 时，授权看到的仍是模型原文。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oversized_execute_recheck_authorizes_the_original_text() {
    let seen = recheck_settlement(Decision::Allow, true).await;
    let raw = seen.a_call["rawArguments"]
        .as_str()
        .expect("persisted raw arguments");
    assert!(
        is_arguments_marker(raw),
        "the call record must keep the marker, not the restored text: {raw}"
    );
    assert_edge_settled(&seen);
    let original = seen
        .hits
        .iter()
        .find(|hit| {
            hit["tool"]["arguments"].as_str().is_some_and(|arguments| {
                arguments.len() > 64 * 1024 && !is_arguments_marker(arguments)
            })
        })
        .expect("recheck must receive the original text, not the marker");
    assert!(
        original["tool"]["arguments"]
            .as_str()
            .unwrap()
            .trim_start()
            .starts_with('{'),
        "authorization saw a marker or a non-argument: {original}"
    );
}

/// A 的已接纳等待指向 B，B 再等 A。原文超限时图仍须看见这条边。
async fn oversized_mutual(delete_artifact: bool) -> (Value, Value, Value) {
    let directory = TempDir::new();
    let b_observe = Arc::new(Latch::default());
    let b_after = Arc::new(Latch::default());
    let children = children_configured(
        Arc::clone(&b_observe),
        Arc::clone(&b_after),
        Arc::new(Latch::default()),
        true,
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
                && observe_by_child(facts, "a").is_some_and(|call| call["status"] == "running")
        },
    )
    .await;
    let admitted = facts(directory.path(), &run.session_id);
    let raw = observe_by_child(&admitted, "a").expect("A's admitted observe")["rawArguments"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    assert!(
        is_arguments_marker(&raw),
        "A's rawArguments must be a marker before B is admitted: {raw}"
    );
    if delete_artifact {
        let artifacts = directory
            .path()
            .join("chat")
            .join(format!("{}.artifacts", run.session_id));
        let removed = std::fs::read_dir(&artifacts)
            .unwrap_or_else(|_| panic!("missing artifact dir {artifacts:?}"))
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
            .inspect(|path| std::fs::remove_file(path).unwrap())
            .count();
        assert!(
            removed > 0,
            "no arguments artifact to delete in {artifacts:?}"
        );
    }
    publish_a(&children, &admitted);
    b_observe.open();
    until(
        if delete_artifact {
            "missing arguments artifact fails the session instead of admitting B"
        } else {
            "B's observe of A is rejected"
        },
        directory.path(),
        &run.session_id,
        |facts| {
            let b = child(&facts.children, "b");
            if delete_artifact {
                if b["status"] == "failed" && b["code"] == "corrupt-session" {
                    return true;
                }
                if observe_by_child(facts, "b").is_some_and(|call| call["status"] == "running") {
                    panic!(
                        "B was admitted from the marker instead of failing corrupt-session: {facts:?}"
                    );
                }
                return false;
            }
            observe_by_child(facts, "b").is_some_and(|call| call["status"] == "failed")
        },
    )
    .await;
    let current = facts(directory.path(), &run.session_id);
    let a_child = child(&current.children, "a").clone();
    let b_child = child(&current.children, "b").clone();
    let b_wait = observe_by_child(&current, "b")
        .cloned()
        .unwrap_or(Value::Null);
    b_after.open();
    if !delete_artifact {
        finish(run, &b_after).await;
    } else {
        let _ = tokio::time::timeout(Duration::from_secs(10), run.submission.wait()).await;
        run.server.close().await;
    }
    (a_child, b_child, b_wait)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oversized_mutual_wait_is_still_a_deadlock() {
    let (a_child, b_child, b_wait) = oversized_mutual(false).await;
    assert_eq!(b_wait["error"]["code"], "wait-deadlock", "B={b_wait}");
    assert_eq!(
        b_wait["error"]["details"],
        cycle_details(
            b_child["conversationId"].as_str().unwrap(),
            a_child["conversationId"].as_str().unwrap(),
        )
    );
    assert_eq!(a_child["status"], "working");
    assert_eq!(b_child["status"], "working");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn missing_arguments_artifact_is_corrupt_session() {
    let (a_child, b_child, b_wait) = oversized_mutual(true).await;
    assert_eq!(b_child["status"], "failed", "B child={b_child}");
    assert_eq!(b_child["code"], "corrupt-session");
    assert_ne!(
        b_wait["status"], "running",
        "a missing artifact must not admit B from the marker: {b_wait}"
    );
    assert_ne!(a_child["code"], "corrupt-session");
}

/// 双方都在对方提交前走到 `open_running`（判环已经结束、running 尚未落盘）。
///
/// 闸门挡在会话锁之前。改动前两个 child 都能到达这里，放行后两边都写成
/// running。串行接纳之后第二方进不了这道闸，只能在第一方提交后看到环。
struct Arrival {
    count: AtomicUsize,
    release: AtomicBool,
    lock: Mutex<()>,
    cv: Condvar,
}

impl Arrival {
    fn enter(&self) {
        self.count.fetch_add(1, Ordering::SeqCst);
        self.cv.notify_all();
        let mut guard = self.lock.lock().unwrap();
        let start = std::time::Instant::now();
        while !self.release.load(Ordering::SeqCst) {
            let (next, timeout) = self
                .cv
                .wait_timeout(guard, Duration::from_secs(20))
                .unwrap();
            guard = next;
            if timeout.timed_out() && start.elapsed() >= Duration::from_secs(20) {
                break;
            }
        }
    }

    fn release(&self) {
        self.release.store(true, Ordering::SeqCst);
        self.cv.notify_all();
    }
}

struct Disarm(String);

impl Drop for Disarm {
    fn drop(&mut self) {
        Session::arm_open_running_gate(&self.0, None);
    }
}

/// A 与 B 互相等待。`start` 同时放行两次 observe；`after` 挡住结束后的 end，
/// 让接纳结果停在 running / failed 上。
struct Mutual {
    ids: Mutex<(String, String)>,
    start: Arc<Latch>,
    after: Arc<Latch>,
}

impl Mutual {
    async fn answer(&self, request: &Value) -> Value {
        if has_tool(request) {
            self.after.wait().await;
            return end_call();
        }
        self.start.wait().await;
        let (a_id, b_id) = self.ids.lock().unwrap().clone();
        let material = first_user(request);
        if material.starts_with("role=a") {
            assert!(
                !b_id.is_empty(),
                "B's id must be published before A observes"
            );
            return observe_call(&[b_id]);
        }
        if material.starts_with("role=b") {
            assert!(
                !a_id.is_empty(),
                "A's id must be published before B observes"
            );
            return observe_call(&[a_id]);
        }
        panic!("unexpected child material: {material}");
    }
}

struct MutualHarness {
    parent: Arc<Lane>,
    mutual: Arc<Mutual>,
}

#[async_trait]
impl Protocol for MutualHarness {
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
            let mutual = Arc::clone(&self.mutual);
            return Ok(Box::pin(futures_util::stream::once(async move {
                Ok(mutual.answer(&request).await)
            })));
        }
        Err(Error::new("unknown-lane", 500))
    }
}

/// 多线程上交错两次阻塞接纳：至多一方 running，另一方 wait-deadlock。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_mutual_waits_admit_at_most_one() {
    let directory = TempDir::new();
    let release_observes = Arc::new(Latch::default());
    let after = Arc::new(Latch::default());
    let done = Arc::new(Latch::default());
    let mutual = Arc::new(Mutual {
        ids: Mutex::new((String::new(), String::new())),
        start: Arc::clone(&release_observes),
        after: Arc::clone(&after),
    });
    let parent = Arc::new(MutualHarness {
        parent: Lane::new(vec![
            plain(create_call("a", "role=a")),
            plain(create_call("b", "role=b")),
            gated(Arc::clone(&done), text_result("done")),
        ]),
        mutual: Arc::clone(&mutual),
    });
    let run = start(directory.path(), parent, allow_all()).await;
    until(
        "A and B both exist before either observes",
        directory.path(),
        &run.session_id,
        |facts| {
            facts
                .children
                .iter()
                .any(|child| child["delegationKey"] == "a")
                && facts
                    .children
                    .iter()
                    .any(|child| child["delegationKey"] == "b")
        },
    )
    .await;
    let current = facts(directory.path(), &run.session_id);
    let a_id = child(&current.children, "a")["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    let b_id = child(&current.children, "b")["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    *mutual.ids.lock().unwrap() = (a_id.clone(), b_id.clone());

    let arrival = Arc::new(Arrival {
        count: AtomicUsize::new(0),
        release: AtomicBool::new(false),
        lock: Mutex::new(()),
        cv: Condvar::new(),
    });
    let _disarm = Disarm(run.session_id.clone());
    Session::arm_open_running_gate(
        &run.session_id,
        Some(Arc::new({
            let arrival = Arc::clone(&arrival);
            move || arrival.enter()
        })),
    );
    release_observes.open();

    let began = std::time::Instant::now();
    while arrival.count.load(Ordering::SeqCst) < 2 && began.elapsed() < Duration::from_secs(2) {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let arrivals = arrival.count.load(Ordering::SeqCst);
    arrival.release();

    until(
        "both mutual observes have left the admission window",
        directory.path(),
        &run.session_id,
        |facts| {
            let a_wait = observe_on(&facts.calls, &b_id);
            let b_wait = observe_on(&facts.calls, &a_id);
            let settled = |call: &Value| call["status"] == "running" || call["status"] == "failed";
            a_wait.is_some_and(settled) && b_wait.is_some_and(settled)
        },
    )
    .await;
    let current = facts(directory.path(), &run.session_id);
    let a_wait = observe_on(&current.calls, &b_id).expect("A waits for B");
    let b_wait = observe_on(&current.calls, &a_id).expect("B waits for A");
    let mut running = 0;
    let mut rejected = 0;
    let mut problems = Vec::new();
    for (caller, target, call) in [(&a_id, &b_id, a_wait), (&b_id, &a_id, b_wait)] {
        if call["status"] == "running" {
            running += 1;
            continue;
        }
        if call["status"] == "failed" && call["error"]["code"] == "wait-deadlock" {
            rejected += 1;
            if call["error"]["details"] != cycle_details(caller, target) {
                problems.push(format!(
                    "details changed for {caller}: {}",
                    call["error"]["details"]
                ));
            }
            continue;
        }
        problems.push(format!("observe left the admission window as {call}"));
    }
    if running > 1 {
        problems.push(format!(
            "both waits were admitted (arrivals at open_running before either commit: {arrivals})"
        ));
    }
    if rejected != 1 || running != 1 {
        problems.push(format!(
            "expected one running and one wait-deadlock, got running={running} rejected={rejected} arrivals={arrivals}"
        ));
    }
    after.open();
    done.open();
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

/// 父级创建一名保持 working 的 child,再对它阻塞观察,从而走进接纳锁。
struct OneWait {
    hold: Arc<Latch>,
}

impl OneWait {
    async fn answer(&self, request: &Value) -> Value {
        let material = first_user(request);
        assert!(
            material.starts_with("role=hold"),
            "unexpected child material: {material}"
        );
        self.hold.wait().await;
        end_call()
    }
}

struct OneHarness {
    parent: Arc<Lane>,
    child: Arc<OneWait>,
}

#[async_trait]
impl Protocol for OneHarness {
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
            let child = Arc::clone(&self.child);
            return Ok(Box::pin(futures_util::stream::once(async move {
                Ok(child.answer(&request).await)
            })));
        }
        Err(Error::new("unknown-lane", 500))
    }
}

fn one_wait(hold: Arc<Latch>) -> Arc<OneHarness> {
    Arc::new(OneHarness {
        parent: Lane::new(vec![
            plain(create_call("t", "role=hold")),
            dynamic(|request| observe_call(&created_ids(request))),
            plain(text_result("done")),
        ]),
        child: Arc::new(OneWait { hold }),
    })
}

async fn open_run(data_dir: &Path, session_id: &str, protocol: Arc<dyn Protocol>) -> SessionRun {
    let server = assemble(data_dir, protocol, allow_all());
    let session = server
        .create_session("chat", session_id, principal(), None)
        .await
        .unwrap();
    let submission = session.submit("r1", "go").unwrap();
    drop(session);
    SessionRun {
        server,
        submission,
        session_id: session_id.to_owned(),
    }
}

fn observe_running(facts: &Facts) -> bool {
    facts
        .calls
        .iter()
        .any(|call| call["name"] == "conversation_observe" && call["status"] == "running")
}

/// 两名观察者分别等两个不会回等的兄弟,所以两路都应该能被接纳。
struct PairWait {
    first: Arc<Latch>,
    second: Arc<Latch>,
    hold: Arc<Latch>,
    issued: Arc<AtomicBool>,
}

impl PairWait {
    async fn answer(&self, request: &Value) -> Value {
        let material = first_user(request);
        if has_tool(request) {
            return end_call();
        }
        if material.starts_with("role=hold") {
            self.hold.wait().await;
            return end_call();
        }
        if material.starts_with("role=first") {
            self.first.wait().await;
            return observe_call(&ids_after(material, "role=first"));
        }
        if material.starts_with("role=second") {
            self.second.wait().await;
            self.issued.store(true, Ordering::SeqCst);
            return observe_call(&ids_after(material, "role=second"));
        }
        panic!("unexpected child material: {material}");
    }
}

struct PairHarness {
    parent: Arc<Lane>,
    pair: Arc<PairWait>,
}

#[async_trait]
impl Protocol for PairHarness {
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
            let pair = Arc::clone(&self.pair);
            return Ok(Box::pin(futures_util::stream::once(async move {
                Ok(pair.answer(&request).await)
            })));
        }
        Err(Error::new("unknown-lane", 500))
    }
}

struct ReleaseAdmission {
    arrival: Arc<Arrival>,
    latches: Vec<Arc<Latch>>,
    session_id: String,
}

impl Drop for ReleaseAdmission {
    fn drop(&mut self) {
        self.arrival.release();
        for latch in &self.latches {
            latch.open();
        }
        Session::arm_open_running_gate(&self.session_id, None);
    }
}

/// S1(id=X) 建槽后释放;S2 复用 X,并在持锁期间让 Y 触发清理。
///
/// 改动前:S2 复用槽位却不更新弱引用,Y 的清理把这只死弱引用删掉,S2 的第二路
/// 另建一把锁,两路同时进入 `open_running`。改动后同一活 Session 只有一把锁,
/// 第二路要等第一路离开临界区。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reused_session_id_keeps_one_admission_gate() {
    let session_id = Uuid::new_v4().to_string();
    let planted = TempDir::new();
    let plant_hold = Arc::new(Latch::default());
    let planted_run = open_run(
        planted.path(),
        &session_id,
        one_wait(Arc::clone(&plant_hold)),
    )
    .await;
    until(
        "S1 admits a blocking observe and plants the slot",
        planted.path(),
        &session_id,
        observe_running,
    )
    .await;
    plant_hold.open();
    let planted_done =
        tokio::time::timeout(Duration::from_secs(10), planted_run.submission.wait()).await;
    planted_run.server.close().await;
    assert_eq!(
        planted_done.expect("S1 did not finish"),
        json!({"status": "completed", "output": "done"})
    );

    let directory = TempDir::new();
    let first = Arc::new(Latch::default());
    let second = Arc::new(Latch::default());
    let hold = Arc::new(Latch::default());
    let done = Arc::new(Latch::default());
    let issued = Arc::new(AtomicBool::new(false));
    let pair = Arc::new(PairWait {
        first: Arc::clone(&first),
        second: Arc::clone(&second),
        hold: Arc::clone(&hold),
        issued: Arc::clone(&issued),
    });
    let parent = Arc::new(PairHarness {
        parent: Lane::new(vec![
            plain(create_call("t1", "role=hold")),
            plain(create_call("t2", "role=hold")),
            dynamic(|request| {
                let ids = created_ids(request);
                assert!(
                    ids.len() >= 2,
                    "both targets exist before observers: {ids:?}"
                );
                create_call("p1", &format!("role=first {}", ids[0]))
            }),
            dynamic(|request| {
                let ids = created_ids(request);
                assert!(
                    ids.len() >= 2,
                    "both targets exist before observers: {ids:?}"
                );
                create_call("p2", &format!("role=second {}", ids[1]))
            }),
            gated(Arc::clone(&done), text_result("done")),
        ]),
        pair,
    });
    let run = open_run(directory.path(), &session_id, parent).await;
    until(
        "S2 has two targets and two observers before either waits",
        directory.path(),
        &session_id,
        |facts| {
            ["t1", "t2", "p1", "p2"].iter().all(|key| {
                facts
                    .children
                    .iter()
                    .any(|child| child["delegationKey"] == *key)
            })
        },
    )
    .await;

    let arrival = Arc::new(Arrival {
        count: AtomicUsize::new(0),
        release: AtomicBool::new(false),
        lock: Mutex::new(()),
        cv: Condvar::new(),
    });
    let _release = ReleaseAdmission {
        arrival: Arc::clone(&arrival),
        latches: vec![
            Arc::clone(&first),
            Arc::clone(&second),
            Arc::clone(&hold),
            Arc::clone(&done),
        ],
        session_id: session_id.clone(),
    };
    Session::arm_open_running_gate(
        &session_id,
        Some(Arc::new({
            let arrival = Arc::clone(&arrival);
            move || arrival.enter()
        })),
    );
    first.open();
    let began = std::time::Instant::now();
    while arrival.count.load(Ordering::SeqCst) < 1 && began.elapsed() < Duration::from_secs(8) {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        arrival.count.load(Ordering::SeqCst),
        1,
        "S2's first admission never entered the critical section"
    );

    let cleaner = TempDir::new();
    let cleaner_hold = Arc::new(Latch::default());
    let cleaner_id = Uuid::new_v4().to_string();
    let cleaner_run = open_run(
        cleaner.path(),
        &cleaner_id,
        one_wait(Arc::clone(&cleaner_hold)),
    )
    .await;
    until(
        "another session's admission sweeps the registry",
        cleaner.path(),
        &cleaner_id,
        observe_running,
    )
    .await;

    second.open();
    let issued_at = std::time::Instant::now();
    while !issued.load(Ordering::SeqCst) {
        if issued_at.elapsed() > Duration::from_secs(8) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        issued.load(Ordering::SeqCst),
        "S2's second observe was not issued"
    );
    let overlap_wait = std::time::Instant::now();
    while overlap_wait.elapsed() < Duration::from_secs(1) {
        if arrival.count.load(Ordering::SeqCst) >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let overlapped = arrival.count.load(Ordering::SeqCst);
    arrival.release();
    cleaner_hold.open();
    let _cleaner_done =
        tokio::time::timeout(Duration::from_secs(10), cleaner_run.submission.wait()).await;
    cleaner_run.server.close().await;

    until(
        "both of S2's observes leave the admission window",
        directory.path(),
        &session_id,
        |facts| {
            facts
                .calls
                .iter()
                .filter(|call| {
                    call["name"] == "conversation_observe" && call["status"] == "running"
                })
                .count()
                >= 2
        },
    )
    .await;
    hold.open();
    done.open();
    let completed = tokio::time::timeout(Duration::from_secs(10), run.submission.wait()).await;
    run.server.close().await;
    assert_eq!(
        overlapped, 1,
        "S2's two blocking admissions both entered the critical section (count={overlapped})"
    );
    assert_eq!(
        completed.expect("S2 did not finish"),
        json!({"status": "completed", "output": "done"})
    );
}

/// 父级已接纳的 observe(wait) 只指向 B。A 没有等待，冷恢复时被收成
/// `result-unknown`；B 自己还等着 C，C 收束后 B 停在下一轮模型上，因此仍 working。
///
/// 当前接纳会把 prepared 内联保存，`resume` 不读 raw。旧串行没有这份对象，
/// 只能沿 `rawArguments` 续等。超限时那份原文是 `argumentsRef` 标记：不还原就
/// 解析成「省略 conversationIds」，把已经失败的 A 也算进目标，等待立刻完成。
struct ColdChild {
    idle: Arc<Latch>,
    release: Arc<Latch>,
    reached: Arc<AtomicBool>,
}

impl ColdChild {
    async fn answer(&self, request: &Value) -> Value {
        let material = first_user(request);
        if material.starts_with("role=a") || material.starts_with("role=c") {
            self.idle.wait().await;
            return end_call();
        }
        if material.starts_with("role=b") {
            let tools = request["payload"]["messages"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|message| message["role"] == "tool")
                .count();
            if tools == 0 {
                return create_call("c", "role=c");
            }
            if tools == 1 {
                return observe_call(&created_ids(request));
            }
            self.reached.store(true, Ordering::SeqCst);
            self.release.wait().await;
            return end_call();
        }
        panic!("unexpected child material: {material}");
    }
}

struct ColdHarness {
    parent: Arc<Lane>,
    child: Arc<ColdChild>,
}

#[async_trait]
impl Protocol for ColdHarness {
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
            let child = Arc::clone(&self.child);
            return Ok(Box::pin(futures_util::stream::once(async move {
                Ok(child.answer(&request).await)
            })));
        }
        Err(Error::new("unknown-lane", 500))
    }
}

struct OpenLatches(Vec<Arc<Latch>>);

impl Drop for OpenLatches {
    fn drop(&mut self) {
        for latch in &self.0 {
            latch.open();
        }
    }
}

struct AdmittedParent {
    directory: TempDir,
    session_id: String,
    b_id: String,
    a_id: String,
    call_ref: String,
}

fn main_observe<'a>(facts: &'a Facts) -> Option<&'a Value> {
    facts.calls.iter().find(|call| {
        call["name"] == "conversation_observe"
            && facts
                .children
                .iter()
                .all(|child| child["turnId"] != call["turnId"])
    })
}

fn call_by_ref<'a>(facts: &'a Facts, call_ref: &str) -> Option<&'a Value> {
    facts
        .calls
        .iter()
        .find(|call| call["callRef"].as_str() == Some(call_ref))
}

/// 把已接纳调用改回旧串行形状：prepared 为空，且没有 dispatchStarted。
/// 标记原文和 artifact 不动。
fn rewrite_as_old_serial(data_dir: &Path, session_id: &str, call_ref: &str) {
    let path = data_dir.join("chat").join(format!("{session_id}.jsonl"));
    let text = std::fs::read_to_string(&path).unwrap();
    let mut lines: Vec<Value> = text
        .lines()
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let id = format!("call:{call_ref}");
    let mut found = false;
    for line in lines.iter_mut().rev() {
        let Some(changes) = line["changes"].as_array_mut() else {
            continue;
        };
        for change in changes.iter_mut().rev() {
            if change["id"] != id {
                continue;
            }
            let value = change["value"]
                .as_object_mut()
                .expect("call value is an object");
            value.insert("prepared".to_owned(), Value::Null);
            value.remove("dispatchStarted");
            found = true;
            break;
        }
        if found {
            break;
        }
    }
    assert!(found, "missing call record {id}");
    let rewritten = lines
        .iter()
        .map(|line| serde_json::to_string(line).unwrap())
        .collect::<Vec<_>>()
        .join("\n")
        + "\n";
    std::fs::write(path, rewritten).unwrap();
}

fn resume_harness(release: Arc<Latch>, reached: Arc<AtomicBool>) -> Arc<ColdHarness> {
    Arc::new(ColdHarness {
        parent: Lane::new(vec![plain(text_result("done"))]),
        child: Arc::new(ColdChild {
            idle: Arc::new(Latch::default()),
            release,
            reached,
        }),
    })
}

async fn admit_parent_wait(oversized: bool) -> AdmittedParent {
    let directory = TempDir::new();
    let idle = Arc::new(Latch::default());
    let release = Arc::new(Latch::default());
    let _open = OpenLatches(vec![Arc::clone(&idle), Arc::clone(&release)]);
    let protocol = Arc::new(ColdHarness {
        parent: Lane::new(vec![
            plain(create_call("b", "role=b")),
            plain(create_call("a", "role=a")),
            dynamic(move |request| {
                let ids = created_ids(request);
                assert!(ids.len() >= 2, "B and A must already exist: {ids:?}");
                observe_result(std::slice::from_ref(&ids[0]), oversized)
            }),
        ]),
        child: Arc::new(ColdChild {
            idle,
            release,
            reached: Arc::new(AtomicBool::new(false)),
        }),
    });
    let run = start(directory.path(), protocol, allow_all()).await;
    until(
        "parent admits an oversized-or-inline wait on B, and B waits on C",
        directory.path(),
        &run.session_id,
        |facts| {
            main_observe(facts).is_some_and(|call| call["status"] == "running")
                && observe_by_child(facts, "b").is_some_and(|call| call["status"] == "running")
                && facts
                    .children
                    .iter()
                    .any(|child| child["delegationKey"] == "a")
        },
    )
    .await;
    let current = facts(directory.path(), &run.session_id);
    let parent = main_observe(&current).expect("parent observe").clone();
    let b_id = child(&current.children, "b")["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    let a_id = child(&current.children, "a")["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        parent["prepared"]["conversationIds"],
        json!([b_id]),
        "admission must remember target B, not every direct child"
    );
    assert_eq!(parent["prepared"]["wait"], true);
    let raw = parent["rawArguments"].as_str().unwrap_or_default();
    if oversized {
        assert!(
            is_arguments_marker(raw),
            "oversized rawArguments must be a marker, got {raw}"
        );
    } else {
        assert!(
            !is_arguments_marker(raw) && raw.contains(&b_id),
            "inline rawArguments must still name B, got {raw}"
        );
    }
    let call_ref = parent["callRef"].as_str().unwrap().to_owned();
    let session_id = run.session_id.clone();
    run.server.close().await;
    AdmittedParent {
        directory,
        session_id,
        b_id,
        a_id,
        call_ref,
    }
}

async fn reopen_parent(
    admitted: &AdmittedParent,
    release: Arc<Latch>,
    reached: Arc<AtomicBool>,
) -> (AgentServer, Arc<Session>) {
    let server = assemble(
        admitted.directory.path(),
        resume_harness(release, reached),
        allow_all(),
    );
    let session = server
        .create_session("chat", &admitted.session_id, principal(), None)
        .await
        .unwrap();
    (server, session)
}

/// 旧串行超限等待冷恢复后仍只续等 B。A 已经失败也不能把这次等待提前完成。
async fn resume_old_parent(oversized: bool) {
    let admitted = admit_parent_wait(oversized).await;
    rewrite_as_old_serial(
        admitted.directory.path(),
        &admitted.session_id,
        &admitted.call_ref,
    );
    let rewritten = facts(admitted.directory.path(), &admitted.session_id);
    let old = call_by_ref(&rewritten, &admitted.call_ref).expect("rewritten call");
    assert!(
        old["prepared"].is_null(),
        "old serial prepared is null: {old}"
    );
    assert!(old.get("dispatchStarted").is_none(), "{old}");
    let release = Arc::new(Latch::default());
    let reached = Arc::new(AtomicBool::new(false));
    let _open = OpenLatches(vec![Arc::clone(&release)]);
    let (server, session) =
        reopen_parent(&admitted, Arc::clone(&release), Arc::clone(&reached)).await;
    assert!(
        session.recover().unwrap(),
        "the admitted wait must be resumed"
    );
    let submission = session.submit("r1", "go").unwrap();
    until(
        "resumed wait is still running once B is held, or it already left running",
        admitted.directory.path(),
        &admitted.session_id,
        |facts| {
            let left = call_by_ref(facts, &admitted.call_ref)
                .is_some_and(|call| call["status"] != "running");
            let held = reached.load(Ordering::SeqCst)
                && child(&facts.children, "a")["status"] == "failed"
                && child(&facts.children, "b")["status"] == "working";
            left || held
        },
    )
    .await;
    let current = facts(admitted.directory.path(), &admitted.session_id);
    let waiting = call_by_ref(&current, &admitted.call_ref).expect("parent wait");
    assert_eq!(
        waiting["status"], "running",
        "resume must keep waiting for B, not complete because A is already failed: {waiting}"
    );
    assert_eq!(child(&current.children, "a")["status"], "failed");
    assert_eq!(
        child(&current.children, "a")["conversationId"],
        admitted.a_id
    );
    assert_eq!(child(&current.children, "b")["status"], "working");
    assert!(
        reached.load(Ordering::SeqCst),
        "B must still be alive after C is closed"
    );
    release.open();
    let completed = tokio::time::timeout(Duration::from_secs(10), submission.wait()).await;
    server.close().await;
    assert_eq!(
        completed.expect("submission did not finish"),
        json!({"status": "completed", "output": "done"})
    );
    let body = committed_receipt(
        &journal_rows(admitted.directory.path(), &admitted.session_id),
        &admitted.call_ref,
    )
    .map(|(_, body)| body)
    .expect("parent observe receipt");
    assert_eq!(body["reason"], "completed");
    let targets: Vec<&str> = body["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["conversationId"].as_str().unwrap())
        .collect();
    assert_eq!(
        targets,
        vec![admitted.b_id.as_str()],
        "the resumed wait must receipt only B, not A: {body}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cold_resume_of_old_oversized_wait_keeps_target_b() {
    resume_old_parent(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cold_resume_of_old_inline_wait_keeps_target_b() {
    resume_old_parent(false).await;
}

/// 已保存的 prepared 仍是冷恢复的首选，不依赖把标记读回来。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cold_resume_with_saved_prepared_keeps_target_b() {
    let admitted = admit_parent_wait(true).await;
    let release = Arc::new(Latch::default());
    let reached = Arc::new(AtomicBool::new(false));
    let _open = OpenLatches(vec![Arc::clone(&release)]);
    let (server, session) =
        reopen_parent(&admitted, Arc::clone(&release), Arc::clone(&reached)).await;
    assert!(session.recover().unwrap());
    let submission = session.submit("r1", "go").unwrap();
    until(
        "saved prepared still resumes the wait on B",
        admitted.directory.path(),
        &admitted.session_id,
        |facts| {
            reached.load(Ordering::SeqCst)
                && call_by_ref(facts, &admitted.call_ref)
                    .is_some_and(|call| call["status"] == "running")
                && child(&facts.children, "b")["status"] == "working"
        },
    )
    .await;
    release.open();
    let completed = tokio::time::timeout(Duration::from_secs(10), submission.wait()).await;
    server.close().await;
    assert_eq!(
        completed.expect("submission did not finish"),
        json!({"status": "completed", "output": "done"})
    );
    let body = committed_receipt(
        &journal_rows(admitted.directory.path(), &admitted.session_id),
        &admitted.call_ref,
    )
    .map(|(_, body)| body)
    .expect("parent observe receipt");
    let targets: Vec<&str> = body["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["conversationId"].as_str().unwrap())
        .collect();
    assert_eq!(targets, vec![admitted.b_id.as_str()]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cold_resume_missing_arguments_artifact_is_corrupt_session() {
    let admitted = admit_parent_wait(true).await;
    rewrite_as_old_serial(
        admitted.directory.path(),
        &admitted.session_id,
        &admitted.call_ref,
    );
    let artifacts = admitted
        .directory
        .path()
        .join("chat")
        .join(format!("{}.artifacts", admitted.session_id));
    let removed = std::fs::read_dir(&artifacts)
        .unwrap_or_else(|_| panic!("missing artifact dir {artifacts:?}"))
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
        .inspect(|path| std::fs::remove_file(path).unwrap())
        .count();
    assert!(
        removed > 0,
        "no arguments artifact to delete in {artifacts:?}"
    );
    let release = Arc::new(Latch::default());
    let _open = OpenLatches(vec![Arc::clone(&release)]);
    let (server, session) = reopen_parent(
        &admitted,
        Arc::clone(&release),
        Arc::new(AtomicBool::new(false)),
    )
    .await;
    // 不还原时等待会被错误完成，父级随后要等 B 收束。先放开 B，避免那条错路把
    // 断言卡死；还原失败则输入先以 corrupt-session 收场，不再把标记当成目标。
    release.open();
    assert!(session.recover().unwrap());
    let completed = tokio::time::timeout(
        Duration::from_secs(10),
        session.submit("r1", "go").unwrap().wait(),
    )
    .await;
    server.close().await;
    assert_eq!(
        completed.expect("submission did not finish"),
        json!({"status": "failed", "code": "corrupt-session"})
    );
    let current = facts(admitted.directory.path(), &admitted.session_id);
    let waiting = call_by_ref(&current, &admitted.call_ref).expect("parent wait");
    assert_ne!(
        waiting["status"], "succeeded",
        "a missing artifact must not complete the wait from the marker: {waiting}"
    );
}
