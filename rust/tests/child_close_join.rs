//! Public child cleanup: join within the local budget, detach only after trying.

use std::collections::BTreeMap;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::{Stream, stream};
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Channel, Decision, Delegation, Error, InteractiveChannel, ModelStream, Protocol,
    ServerOptions, UsageQuery, WorkflowChannel, WorkflowConfiguration, WorkflowContext,
    define_delegation, define_interactive_channel, define_workflow_channel,
};
use tokio::sync::Notify;

const WAIT: Duration = Duration::from_secs(4);
const ID: &str = "00000000-0000-4000-8000-000000000027";
const CHILD: &str = "CHILD_CLOSE_JOIN_PROBE";

#[derive(Default)]
struct Flag {
    set: AtomicBool,
    notify: Notify,
}
impl Flag {
    fn set(&self) {
        self.set.store(true, Ordering::SeqCst);
        self.notify.notify_one();
    }
    fn get(&self) -> bool {
        self.set.load(Ordering::SeqCst)
    }
    async fn wait(&self) {
        tokio::time::timeout(WAIT, async {
            loop {
                let notified = self.notify.notified();
                if self.get() {
                    return;
                }
                notified.await;
            }
        })
        .await
        .expect("child handshake must complete");
    }
}

#[derive(Default)]
struct Probe {
    entered: Flag,
    exited: Flag,
    dropped: Flag,
    gate: (Mutex<bool>, Condvar),
    expired: AtomicBool,
    parent_calls: AtomicU64,
    child_calls: AtomicU64,
}
impl Probe {
    fn release(&self) {
        *self.gate.0.lock().unwrap() = true;
        self.gate.1.notify_all();
    }
}
struct FinallyRelease(Arc<Probe>);
impl Drop for FinallyRelease {
    fn drop(&mut self) {
        self.0.release();
    }
}
struct DropProbe(Arc<Probe>);
impl Drop for DropProbe {
    fn drop(&mut self) {
        self.0.dropped.set();
    }
}
struct ProbeStream {
    probe: Arc<Probe>,
    _drop: DropProbe,
    synchronous: bool,
    sent: bool,
}
impl Stream for ProbeStream {
    type Item = Result<Value, Error>;
    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.probe.entered.set();
        if !self.synchronous {
            return Poll::Pending;
        }
        if self.sent {
            return Poll::Ready(None);
        }
        let released = self.probe.gate.0.lock().unwrap();
        let (released, timeout) = self
            .probe
            .gate
            .1
            .wait_timeout_while(released, WAIT, |released| !*released)
            .unwrap();
        if timeout.timed_out() && !*released {
            self.probe.expired.store(true, Ordering::SeqCst);
        }
        drop(released);
        self.probe.exited.set();
        self.sent = true;
        Poll::Ready(Some(Ok(tool("end", json!({"answer":"late-child-value"})))))
    }
}
fn tool(name: &str, arguments: Value) -> Value {
    json!({"type":"result","text":"","stop":"tools",
        "toolCalls":[{"id":"one","name":name,"arguments":arguments.to_string()}]})
}
struct Router {
    probe: Arc<Probe>,
    synchronous: bool,
}
#[async_trait]
impl Protocol for Router {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        if request["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap()
            .contains(CHILD)
        {
            self.probe.child_calls.fetch_add(1, Ordering::SeqCst);
            return Ok(Box::pin(ProbeStream {
                probe: self.probe.clone(),
                _drop: DropProbe(self.probe.clone()),
                synchronous: self.synchronous,
                sent: false,
            }));
        }
        if self.probe.parent_calls.fetch_add(1, Ordering::SeqCst) == 0 {
            return Ok(Box::pin(stream::once(async {
                Ok(tool(
                    "conversation_create",
                    json!({"key":"child","target":"probe","material":"bounded-probe"}),
                ))
            })));
        }
        Ok(Box::pin(stream::pending()))
    }
}
fn configuration(name: &str, instructions: &str) -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: name.into(),
        instructions: instructions.into(),
        model: "prov/text".into(),
        end: Some(json!({"type":"object"})),
        ..Default::default()
    }
}
fn channel(flow: bool) -> Channel {
    let delegation = Some(
        define_delegation(Delegation {
            max_generation: 1,
            max_children: 2,
            targets: vec![configuration("probe", CHILD)],
        })
        .unwrap(),
    );
    if flow {
        define_workflow_channel(WorkflowChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: "flow".into(),
            version: "1".into(),
            configurations: vec![configuration("scout", "PARENT_CLOSE_JOIN_PROBE")],
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            progress: None,
            initial: Arc::new(|_: &str| Ok(json!({}))),
            advance: Arc::new(|_: Value, ctx: WorkflowContext| {
                Box::pin(async move {
                    let value = ctx.investigate("scout", "scout", Some("material")).await?;
                    ctx.finish(value)?;
                    Ok(())
                })
            }),
            read_output: None,
            delegation,
            timeout_ms: None,
        })
        .unwrap()
        .into()
    } else {
        define_interactive_channel(InteractiveChannel {
            name: "chat".into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "PARENT_CLOSE_JOIN_PROBE".into(),
            delegation,
            ..Default::default()
        })
        .unwrap()
        .into()
    }
}
fn server(directory: &Path, flow: bool, protocol: Arc<dyn Protocol>) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: directory.into(),
        channels: vec![channel(flow)],
        providers: vec![
            json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1",
            "auth":{"scheme":"bearer","credentialRef":"key"},
            "models":[{"id":"text","contextTokens":8192,"maxOutputTokens":512}]}),
        ],
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(|_, _| Ok("unused".into())),
        mcp_sources: Vec::new(),
        registered_tools: vec![],
        protocol: Some(protocol),
    })
    .unwrap()
}
fn principal() -> Value {
    json!({"namespace":"test","id":"owner"})
}
fn records(bytes: &[u8]) -> BTreeMap<String, Value> {
    let mut records = BTreeMap::new();
    for line in std::str::from_utf8(bytes).unwrap().lines() {
        let row: Value = serde_json::from_str(line).unwrap();
        for change in row["changes"].as_array().unwrap() {
            records.insert(
                change["id"].as_str().unwrap().into(),
                change["value"].clone(),
            );
        }
    }
    records
}
#[derive(Clone, Copy)]
enum Release {
    WithinBudget,
    AfterClose,
    AsyncPending,
}
async fn trial(flow: bool, release: Release) {
    let directory = tempfile::tempdir().unwrap();
    let probe = Arc::new(Probe::default());
    let _finally = FinallyRelease(probe.clone());
    let protocol: Arc<dyn Protocol> = Arc::new(Router {
        probe: probe.clone(),
        synchronous: !matches!(release, Release::AsyncPending),
    });
    let name = if flow { "flow" } else { "chat" };
    let owner = server(directory.path(), flow, protocol.clone());
    let session = owner
        .create_session(name, ID, principal(), None)
        .await
        .unwrap();
    let _submission = session.submit("input-1", "material").unwrap();
    probe.entered.wait().await;
    let path = directory.path().join(name).join(format!("{ID}.jsonl"));
    let live = records(&std::fs::read(&path).unwrap());
    let mut close = tokio::spawn(owner.close());
    // Observe the actual public close gate; child poll is held by a separate worker.
    tokio::time::timeout(WAIT, async {
        loop {
            match session.usage(UsageQuery::default()) {
                Err(error) if error.code == "session-closed" => break,
                Ok(_) => tokio::task::yield_now().await,
                Err(error) => panic!("unexpected usage failure: {error:?}"),
            }
        }
    })
    .await
    .expect("public close must begin");
    if matches!(release, Release::WithinBudget) {
        // A controlled observation window inside the existing 100ms budget. The
        // callback cannot finish until this test releases it, independent of scheduling.
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut close)
                .await
                .is_err(),
            "close returned without joining the still-held child"
        );
        assert!(!probe.dropped.get());
        probe.release();
    }
    tokio::time::timeout(Duration::from_secs(1), &mut close)
        .await
        .expect("child cleanup must remain bounded")
        .unwrap();
    if matches!(release, Release::AfterClose) {
        assert!(
            !probe.exited.get(),
            "callback remains held past the cleanup budget"
        );
        assert!(!probe.dropped.get());
    } else {
        assert!(
            probe.dropped.get(),
            "joined child must be destroyed before close returns"
        );
    }
    let before = std::fs::read(&path).unwrap();
    let before_records = records(&before);
    // Volume can be reopened while an over-budget callback is still held. Cold
    // loading must not execute anything or replace the recoverable working facts.
    let calls = (
        probe.parent_calls.load(Ordering::SeqCst),
        probe.child_calls.load(Ordering::SeqCst),
    );
    let next = server(directory.path(), flow, protocol);
    let loaded = next
        .create_session(name, ID, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        calls,
        (
            probe.parent_calls.load(Ordering::SeqCst),
            probe.child_calls.load(Ordering::SeqCst)
        )
    );
    assert_eq!(calls.1, 1);
    assert_eq!(std::fs::read(&path).unwrap(), before);
    probe.release();
    if !matches!(release, Release::AsyncPending) {
        probe.exited.wait().await;
    }
    probe.dropped.wait().await;
    let weak = Arc::downgrade(&session);
    drop(session);
    tokio::time::timeout(WAIT, async {
        while weak.strong_count() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("original Session must be reclaimed after callback release");
    assert_eq!(
        std::fs::read(&path).unwrap(),
        before,
        "late child must not append Journal bytes"
    );
    assert!(
        !probe.expired.load(Ordering::SeqCst),
        "test gate must not release itself"
    );
    assert_eq!(before_records["input:input-1"]["status"], "accepted");
    let children: Vec<_> = before_records
        .iter()
        .filter(|(id, _)| id.starts_with("conversation:child:"))
        .collect();
    assert_eq!(children.len(), 1);
    assert_eq!(children[0].1["status"], "working");
    assert!(
        before_records.iter().all(|(id, value)| {
            !id.starts_with("request:")
                || !value["origin"]
                    .as_str()
                    .is_some_and(|origin| origin.starts_with("child-"))
                || value.get("result").is_none()
        }),
        "late child request result must remain absent"
    );
    assert!(
        !before_records.contains_key("stop"),
        "close must not become business cancellation"
    );
    let pending: Vec<_> = live
        .iter()
        .filter(|(id, value)| id.starts_with("attempt:") && value["status"] == "pending")
        .collect();
    assert!(!pending.is_empty());
    for (id, original) in pending {
        let settled = &before_records[id];
        assert_eq!(settled["status"], "failed");
        assert_eq!(settled["error"]["code"], "stop-unknown");
        assert_eq!(settled["startedAt"], original["startedAt"]);
    }
    assert_eq!(before_records["input:input-1"], live["input:input-1"]);
    assert_eq!(children[0].1, &live[children[0].0]);
    if flow {
        assert_eq!(
            before_records["workflow"], live["workflow"],
            "original workflow checkpoint must survive close"
        );
        assert_eq!(
            before_records["workflow"]["investigations"]["scout"]["status"],
            "active"
        );
    }
    drop(loaded);
    next.close().await;
    assert_eq!(
        std::fs::read(&path).unwrap(),
        before,
        "repeated cold close must not change settled attempts"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn main_child_close_joins_callback_released_within_budget() {
    trial(false, Release::WithinBudget).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workflow_child_close_joins_callback_released_within_budget() {
    trial(true, Release::WithinBudget).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn main_child_close_detaches_only_after_bounded_join_and_rejects_late_adoption() {
    trial(false, Release::AfterClose).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workflow_child_close_detaches_only_after_bounded_join_and_rejects_late_adoption() {
    trial(true, Release::AfterClose).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn main_async_pending_child_is_dropped_at_close() {
    trial(false, Release::AsyncPending).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workflow_async_pending_child_is_dropped_at_close() {
    trial(true, Release::AsyncPending).await;
}
