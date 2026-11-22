//! S3 rewind authorizes the fixed target history before its final commit.

use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex, Weak, mpsc};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, Channel, Decision, Error, InteractiveChannel, ModelStream,
    Protocol, Replay, ServerOptions, Session, ToolDefinition, WorkflowChannel,
    WorkflowConfiguration, define_interactive_channel, define_tool, define_workflow_channel,
};
use tokio::sync::Notify;

const WAIT: Duration = Duration::from_secs(5);

#[derive(Default)]
struct Script {
    calls: AtomicUsize,
    responses: Mutex<VecDeque<Value>>,
    started: Notify,
}

impl Script {
    fn push(&self, response: Value) {
        self.responses.lock().unwrap().push_back(response);
    }
}

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, _: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let response = self
            .responses
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected model call");
        if response["type"] == "wait" {
            self.started.notify_one();
            return Ok(Box::pin(futures_util::stream::pending()));
        }
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(response) },
        )))
    }
}

#[derive(Default)]
struct Policy {
    action: Mutex<String>,
    resource: Mutex<String>,
    decision: AtomicUsize,
    reads: Mutex<Vec<Value>>,
}

impl Policy {
    fn authorize(self: &Arc<Self>) -> Authorize {
        let policy = Arc::clone(self);
        Arc::new(move |access| {
            if access["action"] == "read" {
                policy.reads.lock().unwrap().push(access.clone());
            }
            let action = policy.action.lock().unwrap();
            let resource = policy.resource.lock().unwrap();
            if access["action"].as_str() == Some(action.as_str())
                && (resource.is_empty()
                    || access["tool"]["arguments"]["resource"].as_str() == Some(resource.as_str()))
            {
                match policy.decision.load(Ordering::SeqCst) {
                    1 => Decision::Deny,
                    2 => Decision::Unknown,
                    _ => Decision::Allow,
                }
            } else {
                Decision::Allow
            }
        })
    }

    fn set(&self, action: &str, resource: &str, decision: usize) {
        *self.action.lock().unwrap() = action.into();
        *self.resource.lock().unwrap() = resource.into();
        self.decision.store(decision, Ordering::SeqCst);
        self.reads.lock().unwrap().clear();
    }

    fn tool_reads(&self) -> Vec<Value> {
        self.reads
            .lock()
            .unwrap()
            .iter()
            .filter(|access| access["tool"].is_object())
            .cloned()
            .collect()
    }
}

fn fetch(name: &str, source: &str, large: bool) -> ToolDefinition {
    define_tool(ToolDefinition {
        name: name.into(), description: "Fetch one resource".into(),
        parameters: json!({"type": "object", "properties": {"resource": {"type": "string"}}, "required": ["resource"]}),
        parse: Some(Arc::new(move |arguments| {
            let mut prepared = arguments.clone();
            prepared["normalized"] = json!(true);
            if large { prepared["padding"] = json!("p".repeat(70_000)); }
            Ok(prepared)
        })),
        execute: Arc::new(|context| Box::pin(async move {
            Ok(json!({"resource": context["arguments"]["resource"], "data": "evidence"}))
        })),
        to_model: None, sources: vec![source.into()], replay: Replay::Safe,
    }).unwrap()
}

fn chat() -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat".into(),
        tools: Some(vec!["prefix_fetch".into(), "sibling_fetch".into()]),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn server(path: &Path, channel: Channel, script: Arc<Script>, authorize: Authorize) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: path.into(), channels: vec![channel],
        mcp_sources: Vec::new(), registered_tools: vec![fetch("prefix_fetch", "prefix-documents", true), fetch("sibling_fetch", "sibling-documents", false)],
        providers: vec![json!({"id": "prov", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id": "text", "contextTokens": 200000, "maxOutputTokens": 512}]})],
        authorize, resolve_credential: Arc::new(|_, _| Ok("secret".into())), protocol: Some(script),
    }).unwrap()
}

async fn open(owner: &AgentServer, channel: &str) -> Arc<Session> {
    tokio::time::timeout(
        WAIT,
        owner.create_session(
            channel,
            &uuid::Uuid::new_v4().to_string(),
            json!({"namespace": "test", "id": "alice"}),
            None,
        ),
    )
    .await
    .unwrap()
    .unwrap()
}

async fn turn(session: &Arc<Session>, id: &str) {
    let submission = session.submit(id, id).unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
        "completed"
    );
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
}

fn text(value: &str) -> Value {
    json!({"type": "result", "text": value, "stop": "stop"})
}
fn tool(name: &str, arguments: Value) -> Value {
    json!({"type": "result", "text": "", "stop": "tools", "toolCalls": [
        {"id": "provider-call", "name": name, "arguments": arguments.to_string()}
    ]})
}

fn journal(path: &Path, channel: &str, session: &Session) -> Vec<u8> {
    std::fs::read(
        path.join(channel)
            .join(format!("{}.jsonl", session.session_id())),
    )
    .unwrap()
}

fn rows(bytes: &[u8]) -> Vec<Value> {
    std::str::from_utf8(bytes)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn records(bytes: &[u8]) -> BTreeMap<String, Value> {
    let mut records = BTreeMap::new();
    for row in rows(bytes) {
        for change in row["changes"].as_array().unwrap() {
            records.insert(
                change["id"].as_str().unwrap().to_owned(),
                change["value"].clone(),
            );
        }
    }
    records
}

fn rewind(
    session: &Session,
    operation: &str,
    point: &str,
    expected: &Value,
) -> Result<Value, Error> {
    session.rewind(
        operation,
        point,
        expected["branchId"].as_str().unwrap(),
        expected["head"].as_str().unwrap(),
    )
}

fn assert_prefix_reads(policy: &Policy) {
    let reads = policy.tool_reads();
    let resources: Vec<_> = reads
        .iter()
        .filter(|access| {
            access["sources"]
                .as_array()
                .is_some_and(|sources| !sources.is_empty())
        })
        .collect();
    assert_eq!(resources.len(), 1);
    assert_eq!(
        resources[0]["tool"],
        json!({"name": "prefix_fetch", "arguments": {
            "resource": "A3", "normalized": true, "padding": "p".repeat(70_000)
        }})
    );
    assert_eq!(resources[0]["sources"], json!(["prefix-documents"]));
    assert!(reads.iter().all(|access| matches!(
        access["tool"]["name"].as_str(),
        Some("prefix_fetch" | "end")
    )));
}

#[tokio::test]
async fn interactive_rewind_and_receipt_replay_recheck_only_original_target_resources() {
    let directory = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let owner = server(
        directory.path(),
        chat(),
        Arc::clone(&script),
        policy.authorize(),
    );
    let session = open(&owner, "chat").await;
    for label in ["A1", "A2"] {
        script.push(text(label));
        turn(&session, label).await;
    }
    script.push(tool("prefix_fetch", json!({"resource": "A3"})));
    script.push(text("A3 answer"));
    turn(&session, "A3").await;
    let points = session.safe_points(None, None, Some(200)).unwrap();
    let at = points["items"].as_array().unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    script.push(tool("sibling_fetch", json!({"resource": "A4"})));
    script.push(text("A4 answer"));
    turn(&session, "A4").await;
    let before = journal(directory.path(), "chat", &session);
    let old = records(&before);
    let expected = old["current"].clone();
    let original = old
        .values()
        .find(|record| record["name"] == "prefix_fetch" && record["prepared"].is_object())
        .unwrap();
    let reference = original["prepared"]["preparedRef"].as_str().unwrap();
    assert!(original["prepared"]["bytes"].as_u64().unwrap() > 70_000);
    let prepared: Value = serde_json::from_slice(
        &std::fs::read(
            directory
                .path()
                .join("chat")
                .join(format!("{}.artifacts", session.session_id()))
                .join(format!("{reference}.json")),
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(prepared["padding"].as_str().unwrap().len(), 70_000);
    let sampled = script.calls.load(Ordering::SeqCst);
    for (decision, code, status) in [(1, "forbidden", 403), (2, "authorization-unavailable", 503)] {
        policy.set("read", "A3", decision);
        let error = rewind(&session, "fork", &at, &expected).unwrap_err();
        assert_eq!((error.code.as_str(), error.status), (code, status));
        assert_prefix_reads(&policy);
        assert_eq!(journal(directory.path(), "chat", &session), before);
        assert_eq!(script.calls.load(Ordering::SeqCst), sampled);
    }
    policy.set("read", "A4", 1);
    let first = rewind(&session, "fork", &at, &expected).unwrap();
    assert_prefix_reads(&policy);
    assert_eq!(first["created"], true);
    assert_eq!(first["branch"]["head"], points["branch"]["head"]);
    let after = journal(directory.path(), "chat", &session);
    assert_eq!(rows(&after).len(), rows(&before).len() + 1);
    let control = rows(&after).pop().unwrap();
    assert_eq!(control["changes"].as_array().unwrap().len(), 4);
    assert!(
        !control["changes"].as_array().unwrap().iter().any(|change| {
            let id = change["id"].as_str().unwrap();
            id.starts_with("node:") || id.starts_with("input:")
        })
    );
    assert_eq!(script.calls.load(Ordering::SeqCst), sampled);

    script.push(text("B4 answer"));
    turn(&session, "B4").await;
    let b4 = records(&journal(directory.path(), "chat", &session))["current"].clone();
    let start = points["items"].as_array().unwrap().first().unwrap()["pointId"]
        .as_str()
        .unwrap();
    let later = rewind(&session, "later", start, &b4).unwrap();
    let current = later["branch"].clone();
    let stable = journal(directory.path(), "chat", &session);
    let sampled = script.calls.load(Ordering::SeqCst);
    policy.set("read", "A4", 1);
    let replay = rewind(&session, "fork", &at, &expected).unwrap();
    assert_prefix_reads(&policy);
    assert_eq!(replay["created"], false);
    for field in ["pointId", "from", "branch", "commitSeq"] {
        assert_eq!(replay[field], first[field]);
    }
    assert_ne!(
        replay["branch"], current,
        "the old receipt never becomes the new current"
    );
    assert_eq!(journal(directory.path(), "chat", &session), stable);

    for (decision, code, status) in [(1, "forbidden", 403), (2, "authorization-unavailable", 503)] {
        policy.set("read", "A3", decision);
        for (operation, expected) in [("denied-new", &current), ("fork", &expected)] {
            policy.reads.lock().unwrap().clear();
            let error = rewind(&session, operation, &at, expected).unwrap_err();
            assert_eq!((error.code.as_str(), error.status), (code, status));
            assert_prefix_reads(&policy);
            assert_eq!(journal(directory.path(), "chat", &session), stable);
            assert_eq!(records(&stable)["current"], current);
            assert_eq!(script.calls.load(Ordering::SeqCst), sampled);
        }
        for action in ["rewind", "read"] {
            policy.set(action, "", decision);
            let error = rewind(&session, "fork", &at, &expected).unwrap_err();
            assert_eq!((error.code.as_str(), error.status), (code, status));
            assert!(policy.tool_reads().is_empty());
            assert_eq!(journal(directory.path(), "chat", &session), stable);
        }
    }
    policy.set("read", "", 1);
    assert_eq!(
        rewind(&session, "fork", start, &expected).unwrap_err().code,
        "rewind-id-conflict"
    );
    assert!(
        policy.reads.lock().unwrap().is_empty(),
        "parameter conflict precedes material authorization"
    );
    assert_eq!(journal(directory.path(), "chat", &session), stable);
    policy.set("read", "A4", 1);
    let new = rewind(&session, "back-to-a3", &at, &current).unwrap();
    assert_prefix_reads(&policy);
    assert_eq!(new["branch"]["head"], first["branch"]["head"]);
    assert_eq!(script.calls.load(Ordering::SeqCst), sampled);
    tokio::time::timeout(WAIT, owner.close()).await.unwrap();
}

fn workflow(initial_calls: Arc<AtomicUsize>) -> Channel {
    let advance: Advance = Arc::new(|workflow, context| {
        Box::pin(async move {
            if workflow["saved"].as_object().unwrap().is_empty() {
                context.save(context.investigate("adopted", "probe", Some("A3")).await?)?;
            } else if workflow.get("scope").is_none() {
                context.finish(context.investigate("suffix", "probe", Some("A4")).await?)?;
            } else {
                let inherited = context
                    .investigate("adopted", "probe", Some("never rerun"))
                    .await?;
                assert_eq!(inherited, json!({"answer": "A3"}));
                context.finish(inherited)?;
            }
            Ok(())
        })
    });
    define_workflow_channel(WorkflowChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(), version: "1".into(),
        configurations: vec![WorkflowConfiguration {
            name: "probe".into(), model: "prov/text".into(), instructions: "Probe".into(),
            tools: Some(vec!["prefix_fetch".into(), "sibling_fetch".into()]),
            end: Some(json!({"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]})),
            ..Default::default()
        }],
        progress: None,
        initial: Arc::new(move |content| {
            initial_calls.fetch_add(1, Ordering::SeqCst);
            Ok(json!({"body": content}))
        }),
        advance, read_output: None, delegation: None, max_model_calls: None, max_tool_calls: None,
        max_concurrent_tools: None,
        timeout_ms: None,
    }).unwrap().into()
}

#[tokio::test]
async fn workflow_rewind_uses_saved_investigation_identity_and_checks_empty_start_reads() {
    let directory = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let initial_calls = Arc::new(AtomicUsize::new(0));
    for (name, arguments) in [
        ("prefix_fetch", json!({"resource": "A3"})),
        ("end", json!({"answer": "A3"})),
        ("sibling_fetch", json!({"resource": "A4"})),
        ("end", json!({"answer": "A4"})),
    ] {
        script.push(tool(name, arguments));
    }
    let owner = server(
        directory.path(),
        workflow(Arc::clone(&initial_calls)),
        Arc::clone(&script),
        policy.authorize(),
    );
    let session = open(&owner, "flow").await;
    let original = session.submit("A", "original input").unwrap();
    let original_result = tokio::time::timeout(WAIT, original.wait()).await.unwrap();
    assert_eq!(
        original_result,
        json!({"status": "completed", "output": {"answer": "A4"}})
    );
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
    let points = session.safe_points(None, None, Some(200)).unwrap();
    let items = points["items"].as_array().unwrap();
    let at = items
        .iter()
        .find(|point| point["kind"] == "workflow-checkpoint")
        .unwrap()["pointId"]
        .as_str()
        .unwrap();
    let start = items
        .iter()
        .find(|point| point["kind"] == "workflow-start")
        .unwrap()["pointId"]
        .as_str()
        .unwrap();
    let before = journal(directory.path(), "flow", &session);
    let old = records(&before);
    let expected = old["current"].clone();
    let identity = old["workflow"]["investigations"]["adopted"]["conversationKey"]
        .as_str()
        .unwrap();
    assert_eq!(identity, "conversation:investigation:adopted");
    for (decision, code) in [(1, "forbidden"), (2, "authorization-unavailable")] {
        policy.set("read", "", decision);
        assert_eq!(
            rewind(&session, "empty-start", start, &expected)
                .unwrap_err()
                .code,
            code
        );
        assert!(policy.tool_reads().is_empty());
        assert_eq!(journal(directory.path(), "flow", &session), before);
        policy.set("read", "A3", decision);
        assert_eq!(
            rewind(&session, "fork-save", at, &expected)
                .unwrap_err()
                .code,
            code
        );
        assert_prefix_reads(&policy);
        assert_eq!(journal(directory.path(), "flow", &session), before);
        assert_eq!(script.calls.load(Ordering::SeqCst), 4);
    }
    policy.set("read", "A4", 1);
    let first = rewind(&session, "fork-save", at, &expected).unwrap();
    assert_prefix_reads(&policy);
    assert_eq!(first["created"], true);
    let after = journal(directory.path(), "flow", &session);
    assert_eq!(rows(&after).len(), rows(&before).len() + 1);
    assert_eq!(script.calls.load(Ordering::SeqCst), 4);
    for (decision, code) in [(1, "forbidden"), (2, "authorization-unavailable")] {
        policy.set("read", "A3", decision);
        assert_eq!(
            rewind(&session, "fork-save", at, &expected)
                .unwrap_err()
                .code,
            code
        );
        assert_prefix_reads(&policy);
        assert_eq!(journal(directory.path(), "flow", &session), after);
    }
    policy.set("read", "A4", 1);
    let continued = session
        .continue_workflow("B", first["branch"]["branchId"].as_str().unwrap())
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, continued.wait()).await.unwrap(),
        json!({"status": "completed", "output": {"answer": "A3"}})
    );
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
    let inherited = records(&journal(directory.path(), "flow", &session));
    assert_eq!(
        inherited["workflow"]["investigations"]["adopted"],
        old["workflow"]["investigations"]["adopted"]
    );
    assert!(
        inherited["workflow"]["investigations"]
            .get("suffix")
            .is_none()
    );
    assert_eq!(inherited[identity], old[identity]);
    for (id, record) in old
        .iter()
        .filter(|(id, _)| id.starts_with("call:") || id.starts_with("turn:"))
    {
        assert_eq!(&inherited[id], record);
    }
    assert_eq!(inherited["input:B"]["continuation"]["requestId"], "A");
    assert_eq!(
        tokio::time::timeout(WAIT, original.wait()).await.unwrap(),
        original_result
    );
    assert_eq!(initial_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        script.calls.load(Ordering::SeqCst),
        4,
        "inherited investigation is a cache hit with its original identity"
    );
    policy.set("read", "A4", 1);
    let stable = journal(directory.path(), "flow", &session);
    let replay = rewind(&session, "fork-save", at, &expected).unwrap();
    assert_prefix_reads(&policy);
    assert_eq!(replay["branch"], first["branch"]);
    assert_eq!(replay["created"], false);
    assert_eq!(journal(directory.path(), "flow", &session), stable);
    policy.set("read", "A4", 1);
    assert_eq!(
        rewind(&session, "empty-start", start, &inherited["current"]).unwrap()["created"],
        true
    );
    assert!(
        policy.tool_reads().is_empty(),
        "start checkpoint contains no adopted investigations"
    );
    assert!(
        policy
            .reads
            .lock()
            .unwrap()
            .iter()
            .any(|access| access["action"] == "read")
    );
    assert_eq!(initial_calls.load(Ordering::SeqCst), 1);
    assert_eq!(script.calls.load(Ordering::SeqCst), 4);
    tokio::time::timeout(WAIT, owner.close()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn read_callbacks_are_unlocked_and_final_commit_rechecks_current_work_and_operation_id() {
    for mode in ["switch", "admit", "same-operation", "conflicting-operation"] {
        let directory = tempfile::tempdir().unwrap();
        let script = Arc::new(Script::default());
        let armed = Arc::new(AtomicBool::new(false));
        let slot = Arc::new(Mutex::new(Weak::<Session>::new()));
        let barrier = Arc::new(Barrier::new(2));
        let (ready_send, ready_receive) = mpsc::sync_channel(1);
        let (release_send, release_receive) = mpsc::sync_channel(1);
        let authorize: Authorize = {
            let armed = Arc::clone(&armed);
            let slot = Arc::clone(&slot);
            let barrier = Arc::clone(&barrier);
            let release_receive = Mutex::new(release_receive);
            Arc::new(move |access| {
                if access["action"] == "read" && armed.swap(false, Ordering::SeqCst) {
                    slot.lock().unwrap().upgrade().unwrap().view().unwrap();
                    ready_send.send(std::thread::current().id()).unwrap();
                    barrier.wait();
                    release_receive.lock().unwrap().recv_timeout(WAIT).unwrap();
                }
                Decision::Allow
            })
        };
        let owner = server(directory.path(), chat(), Arc::clone(&script), authorize);
        let session = open(&owner, "chat").await;
        *slot.lock().unwrap() = Arc::downgrade(&session);
        script.push(text("A1 answer"));
        turn(&session, "A1").await;
        let points = session.safe_points(None, None, Some(200)).unwrap();
        let items = points["items"].as_array().unwrap();
        let at = items.last().unwrap()["pointId"]
            .as_str()
            .unwrap()
            .to_owned();
        let start = items.first().unwrap()["pointId"]
            .as_str()
            .unwrap()
            .to_owned();
        assert_ne!(at, start);
        let expected = points["branch"].clone();
        let (done_send, done_receive) = mpsc::sync_channel(1);
        armed.store(true, Ordering::SeqCst);
        let pending = {
            let session = Arc::clone(&session);
            let at = at.clone();
            let expected = expected.clone();
            std::thread::spawn(move || {
                done_send
                    .send(rewind(&session, "outer", &at, &expected))
                    .unwrap();
            })
        };
        let callback_thread = ready_receive.recv_timeout(WAIT).unwrap();
        assert_ne!(callback_thread, std::thread::current().id());
        barrier.wait();
        script.push(json!({"type": "wait"}));
        let (winner_send, winner_receive) = mpsc::sync_channel(1);
        let winner = {
            let session = Arc::clone(&session);
            let runtime = tokio::runtime::Handle::current();
            let expected = expected.clone();
            std::thread::spawn(move || {
                assert_ne!(std::thread::current().id(), callback_thread);
                let _entered = runtime.enter();
                let receipt = match mode {
                    "admit" => None,
                    "same-operation" => Some(rewind(&session, "outer", &at, &expected).unwrap()),
                    "conflicting-operation" => {
                        Some(rewind(&session, "outer", &start, &expected).unwrap())
                    }
                    _ => Some(rewind(&session, "inner", &at, &expected).unwrap()),
                };
                let branch = receipt
                    .as_ref()
                    .map_or(&expected, |receipt| &receipt["branch"]);
                let submission = session
                    .submit_on_branch(
                        "winner-input",
                        "new current input",
                        branch["branchId"].as_str().unwrap(),
                    )
                    .unwrap();
                winner_send.send((receipt, submission)).unwrap();
            })
        };
        let (receipt, submission) = winner_receive.recv_timeout(WAIT).unwrap();
        winner.join().unwrap();
        tokio::time::timeout(WAIT, script.started.notified())
            .await
            .unwrap();
        let stable = journal(directory.path(), "chat", &session);
        let current = records(&stable);
        let turn_id = current["input:winner-input"]["turnId"].as_str().unwrap();
        assert_eq!(current[&format!("turn:{turn_id}")]["status"], "running");
        release_send.send(()).unwrap();
        let result = done_receive.recv_timeout(WAIT).unwrap();
        pending.join().unwrap();
        match mode {
            "same-operation" => {
                let replay = result.unwrap();
                assert_eq!(replay["created"], false);
                let receipt = receipt.unwrap();
                for field in ["operationId", "pointId", "from", "branch", "commitSeq"] {
                    assert_eq!(replay[field], receipt[field]);
                }
                assert_ne!(replay["branch"]["head"], current["current"]["head"]);
            }
            "conflicting-operation" => assert_eq!(result.unwrap_err().code, "rewind-id-conflict"),
            // 同分支 head 被在途接纳推进，且存在未结工作：先于 head 漂移报 rewind-busy。
            "admit" => assert_eq!(result.unwrap_err().code, "rewind-busy"),
            // 内层 rewind 已经换到另一条分支，未结工作不把 stale-branch 改写成 rewind-busy。
            "switch" => assert_eq!(result.unwrap_err().code, "stale-branch"),
            _ => unreachable!("{mode}"),
        }
        assert_eq!(
            journal(directory.path(), "chat", &session),
            stable,
            "{mode}: outer call never overwrites the winner"
        );
        assert_eq!(script.calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            current["input:winner-input"]["branchId"],
            current["current"]["branchId"]
        );
        assert!(!current.contains_key("input:outer"));
        assert_eq!(submission.request_id, "winner-input");
        tokio::time::timeout(WAIT, owner.close()).await.unwrap();
    }
}
