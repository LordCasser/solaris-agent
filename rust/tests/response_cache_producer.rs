//! Actual direct requests produce stable explicit response references in their original batch.
//! All contexts originate in public advance; physical inspection never supplies producer identity.
use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use solaris_agent::{
    ActivityQuery, Advance, AgentServer, Authorize, Channel, Clock, Decision, Error, LoopChannel,
    ModelStream, Protocol, ServerOptions, Session, Submission, WorkflowChannel,
    WorkflowConfiguration, WorkflowContext, use_clock,
};
use tokio::sync::{Mutex as AsyncMutex, Semaphore};

const WAIT: Duration = Duration::from_secs(5);
const ID: &str = "00000000-0000-4000-8000-000000000039";
const START: i64 = 1_767_261_600_000;
static SERIAL: AsyncMutex<()> = AsyncMutex::const_new(());
type Hook = Box<dyn FnOnce() + Send>;
type Trap = Arc<Mutex<Option<(usize, Hook)>>>;
type Wake = Box<dyn FnOnce() + Send>;

fn blocks(text: &str) -> Value {
    json!([{"type":"reasoning","text":"思考🙂\n\"\\"}, {"type":"text","text":""},
        {"type":"text","text":text}, {"type":"reasoning","text":""}, {"type":"text","text":""}])
}
fn event(text: &str) -> Value {
    json!({"type":"result","text":text,"blocks":blocks(text),"stop":"stop",
        "responseRef":"provider-forged-reference"})
}
struct Probe {
    entered: Semaphore,
    release: Semaphore,
    seen: Mutex<Vec<(Value, WorkflowContext)>>,
    calls: AtomicU64,
    progress: AtomicU64,
    results: Mutex<VecDeque<Value>>,
    started: Semaphore,
    model_release: Semaphore,
    held: AtomicBool,
    hook: Mutex<Option<Hook>>,
}
impl Probe {
    fn new(events: Vec<Value>) -> Arc<Self> {
        Arc::new(Self {
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
            seen: Mutex::new(vec![]),
            calls: AtomicU64::new(0),
            progress: AtomicU64::new(0),
            results: Mutex::new(events.into()),
            started: Semaphore::new(0),
            model_release: Semaphore::new(0),
            held: AtomicBool::new(false),
            hook: Mutex::new(None),
        })
    }
    fn advance(self: &Arc<Self>) -> Advance {
        let probe = self.clone();
        Arc::new(move |workflow, context| {
            let probe = probe.clone();
            Box::pin(async move {
                probe.seen.lock().unwrap().push((workflow, context));
                probe.entered.add_permits(1);
                permit(&probe.release).await;
                Ok(())
            })
        })
    }
    async fn next(&self) -> (Value, WorkflowContext) {
        permit(&self.entered).await;
        self.seen.lock().unwrap().last().unwrap().clone()
    }
}
#[async_trait::async_trait]
impl Protocol for Probe {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        assert!(request["payload"].get("tools").is_none());
        let result = self
            .results
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected dispatch");
        self.started.add_permits(1);
        if self.held.load(Ordering::SeqCst) {
            permit(&self.model_release).await;
        }
        let hook = self.hook.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
        Ok(Box::pin(async_stream::stream! {
            yield Ok(json!({"type":"usage","usage":{"input":7,"output":2},"finalFields":["input","output"]}));
            yield Ok(result);
        }))
    }
}
async fn permit(semaphore: &Semaphore) {
    tokio::time::timeout(WAIT, semaphore.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
}
async fn idle(session: &Arc<Session>) {
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
}
async fn wait(submission: &Submission) -> Value {
    tokio::time::timeout(WAIT, submission.wait()).await.unwrap()
}
async fn request(context: &WorkflowContext, key: &str) -> Result<String, Error> {
    tokio::time::timeout(WAIT, context.request(key, "probe", Some("host material")))
        .await
        .unwrap()
}
fn channel(probe: &Arc<Probe>, looped: bool) -> Channel {
    let counted = probe.clone();
    let flow = WorkflowChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            instructions: "Answer".into(),
            ..Default::default()
        }],
        initial: Arc::new(|content| Ok(json!({"body":content}))),
        advance: probe.advance(),
        progress: Some(Arc::new(move |workflow| {
            counted.progress.fetch_add(1, Ordering::SeqCst);
            Ok(json!({"saved":workflow["saved"].as_object().unwrap().len()}))
        })),
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        read_output: None,
        delegation: None,
        timeout_ms: None,
    };
    if looped {
        LoopChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: flow.name,
            version: flow.version,
            configurations: flow.configurations,
            initial: flow.initial,
            advance: flow.advance,
            progress: flow.progress,
            interval_ms: 3_600_000,
            timeout_ms: None,
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            read_output: None,
            delegation: None,
        }
        .into()
    } else {
        flow.into()
    }
}
fn server(path: &Path, probe: &Arc<Probe>, looped: bool, authorize: Authorize) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: path.into(),
        channels: vec![channel(probe, looped)],
        mcp_sources: Vec::new(),
        registered_tools: vec![],
        providers: vec![
            json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1",
            "auth":{"scheme":"bearer","credentialRef":"key"},
            "models":[{"id":"text","contextTokens":200_000,"maxOutputTokens":512}]}),
        ],
        authorize,
        resolve_credential: Arc::new(|_, _| Ok("key".into())),
        protocol: Some(probe.clone()),
    })
    .unwrap()
}
fn allow() -> Authorize {
    Arc::new(|_| Decision::Allow)
}
async fn open(owner: &AgentServer) -> Arc<Session> {
    owner
        .create_session("flow", ID, json!({"namespace":"test","id":"owner"}), None)
        .await
        .unwrap()
}
async fn close(owner: AgentServer) {
    tokio::time::timeout(WAIT, owner.close()).await.unwrap();
}
fn file(path: &Path) -> PathBuf {
    path.join("flow").join(format!("{ID}.jsonl"))
}
fn artifacts(path: &Path) -> PathBuf {
    path.join("flow").join(format!("{ID}.artifacts"))
}
fn bytes(path: &Path) -> Vec<u8> {
    std::fs::read(file(path)).unwrap()
}
fn rows(path: &Path) -> Vec<Value> {
    std::str::from_utf8(&bytes(path))
        .unwrap()
        .lines()
        .map(|line| {
            assert!(line.len() + 1 <= 1_048_576);
            serde_json::from_str(line).unwrap()
        })
        .collect()
}
fn records(path: &Path) -> BTreeMap<String, Value> {
    rows(path)
        .into_iter()
        .flat_map(|row| row["changes"].as_array().unwrap().clone())
        .map(|change| {
            (
                change["id"].as_str().unwrap().into(),
                change["value"].clone(),
            )
        })
        .collect()
}
fn workflow(path: &Path) -> Value {
    records(path)["workflow"].clone()
}
fn reference(path: &Path, key: &str) -> String {
    workflow(path)["requests"][key]["responseRef"]
        .as_str()
        .expect("actual producer ref")
        .into()
}
fn count_requests(path: &Path) -> usize {
    records(path)
        .keys()
        .filter(|id| id.starts_with("request:"))
        .count()
}
async fn revision(
    probe: &Probe,
    context: &WorkflowContext,
    value: Value,
) -> (Value, WorkflowContext) {
    context.save(value).unwrap();
    probe.release.add_permits(1);
    probe.next().await
}
async fn finish(
    probe: &Probe,
    session: &Arc<Session>,
    context: &WorkflowContext,
    submission: &Submission,
) {
    context.finish(json!({"done":true})).unwrap();
    probe.release.add_permits(1);
    assert_eq!(wait(submission).await["status"], "completed");
    idle(session).await;
}
fn fork(session: &Session, operation: &str, last: bool) -> String {
    let page = session.safe_points(None, None, Some(200)).unwrap();
    let points: Vec<_> = page["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|point| point["kind"] == "workflow-checkpoint")
        .collect();
    let point = if last {
        points.last().unwrap()
    } else {
        points.first().unwrap()
    };
    session
        .rewind(
            operation,
            point["pointId"].as_str().unwrap(),
            page["branch"]["branchId"].as_str().unwrap(),
            page["branch"]["head"].as_str().unwrap(),
        )
        .unwrap()["branch"]["branchId"]
        .as_str()
        .unwrap()
        .into()
}
fn assert_adopted(path: &Path, key: &str, input: &str, text: &str, looped: bool) -> String {
    let reference = reference(path, key);
    assert_ne!(reference, "provider-forged-reference");
    let row = rows(path)
        .into_iter()
        .find(|row| {
            row["changes"].as_array().unwrap().iter().any(|change| {
                change["id"] == format!("attempt:{reference}:1")
                    && change["value"]["status"] == "succeeded"
            })
        })
        .unwrap();
    let changes = row["changes"].as_array().unwrap();
    let find =
        |id: &str| changes.iter().find(|change| change["id"] == id).unwrap()["value"].clone();
    let checkpoint = find("workflow");
    assert_eq!(checkpoint["inputRef"], input);
    assert_eq!(
        checkpoint["requests"][key],
        json!({"status":"completed","responseRef":reference})
    );
    let attempt = find(&format!("attempt:{reference}:1"));
    assert_eq!(attempt["responseRef"], reference);
    assert!(attempt.get("text").is_none() && attempt.get("blocks").is_none());
    let frozen = find(&format!("request:{reference}"));
    assert_eq!(frozen["owner"], json!({"submissionId":input}));
    assert_eq!(frozen["purpose"], "answer");
    assert_eq!(
        frozen["origin"],
        if looped {
            "loop-round"
        } else {
            "investigation"
        }
    );
    assert!(frozen["result"].get("text").is_none());
    assert_eq!(frozen["result"]["stop"], "stop");
    if text.len() < 100 {
        assert_eq!(frozen["result"]["blocks"], blocks(text));
    }
    reference
}

#[tokio::test]
async fn actual_reference_same_batch_logical_text_and_public_activity_response() {
    let _serial = SERIAL.lock().await;
    for looped in [false, true] {
        for text in ["答🙂\n\"\\", ""] {
            let dir = tempfile::tempdir().unwrap();
            let probe = Probe::new(vec![event(text)]);
            let owner = server(dir.path(), &probe, looped, allow());
            let session = open(&owner).await;
            let a = session.submit("canonical-A", "input").unwrap();
            let (initial, context) = probe.next().await;
            assert!(initial.get("inputRef").is_none());
            assert_eq!(request(&context, "stable").await.unwrap(), text);
            let reference = assert_adopted(dir.path(), "stable", "canonical-A", text, looped);
            let before = bytes(dir.path());
            assert_eq!(request(&context, "stable").await.unwrap(), text);
            assert_eq!(bytes(dir.path()), before);
            assert_eq!(probe.calls.load(Ordering::SeqCst), 1);
            assert_eq!(probe.progress.load(Ordering::SeqCst), 1);
            let activity = session.activity(ActivityQuery::default()).unwrap();
            assert_eq!(activity["requests"][0]["requestRef"], reference);
            let response = session
                .response(activity["requests"][0]["requestRef"].as_str().unwrap())
                .unwrap();
            assert_eq!(response["text"], text);
            assert_eq!(response["blocks"], blocks(text));
            let (logical, next) = revision(&probe, &context, json!(1)).await;
            assert_eq!(logical["inputRef"], "canonical-A");
            assert_eq!(
                logical["requests"]["stable"],
                json!({"status":"completed","text":text,"responseRef":reference})
            );
            assert_eq!(probe.progress.load(Ordering::SeqCst), 2);
            finish(&probe, &session, &next, &a).await;
            assert_eq!(probe.progress.load(Ordering::SeqCst), 2);
            close(owner).await;
        }
    }
}

#[tokio::test]
async fn large_unicode_revisions_exact_head_nested_continuation_and_cold_queries_share_one_body() {
    let _serial = SERIAL.lock().await;
    let text = "汉🙂\n\"\\".repeat(35_000);
    assert!(text.len() >= 300_000);
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::new(vec![event(&text), event(&text), event(&text)]);
    let owner = server(dir.path(), &probe, false, allow());
    let session = open(&owner).await;
    let a = session.submit("z-source", "input").unwrap();
    let (_, context) = probe.next().await;
    assert_eq!(request(&context, "stable").await.unwrap(), text);
    let original = assert_adopted(dir.path(), "stable", "z-source", &text, false);
    let (a3, context) = revision(&probe, &context, json!("A3")).await;
    assert_eq!(request(&context, "suffix").await.unwrap(), text);
    let (_, context) = revision(&probe, &context, json!("A4")).await;
    finish(&probe, &session, &context, &a).await;
    let branch = fork(&session, "B-fork", false);
    let b = session.continue_workflow("B", &branch).unwrap();
    let (view_b, context_b) = probe.next().await;
    assert_eq!(view_b["inputRef"], "B");
    assert_eq!(view_b["requests"], a3["requests"]);
    assert!(view_b["requests"].get("suffix").is_none());
    let before = bytes(dir.path());
    assert_eq!(request(&context_b, "stable").await.unwrap(), text);
    assert_eq!(bytes(dir.path()), before);
    assert_eq!(view_b["requests"]["stable"]["responseRef"], original);
    assert_eq!(request(&context_b, "branch").await.unwrap(), text);
    let fresh = assert_adopted(dir.path(), "branch", "B", &text, false);
    assert_ne!(fresh, original);
    let (b3, context_b) = revision(&probe, &context_b, json!("B3")).await;
    finish(&probe, &session, &context_b, &b).await;
    let branch_c = fork(&session, "C-fork", true);
    let c = session.continue_workflow("C", &branch_c).unwrap();
    let (view_c, context_c) = probe.next().await;
    assert_eq!(view_c["inputRef"], "C");
    assert_eq!(view_c["requests"], b3["requests"]);
    assert_eq!(view_c["requests"]["stable"], a3["requests"]["stable"]);
    assert_eq!(view_c["requests"]["branch"]["responseRef"], fresh);
    assert_eq!(request(&context_c, "stable").await.unwrap(), text);
    finish(&probe, &session, &context_c, &c).await;
    assert_eq!(probe.calls.load(Ordering::SeqCst), 3);
    assert_eq!(std::fs::read_dir(artifacts(dir.path())).unwrap().count(), 1);
    close(owner).await;
    let before = bytes(dir.path());
    let cold_probe = Probe::new(vec![]);
    let cold = server(dir.path(), &cold_probe, false, allow());
    let reopened = open(&cold).await;
    let hidden = dir.path().join("body-held");
    std::fs::rename(artifacts(dir.path()), &hidden).unwrap();
    for reference in [&original, &fresh] {
        let response = reopened.response(reference).unwrap();
        assert_eq!(response["text"], text);
        assert_eq!(response["blocks"], blocks(&text));
    }
    assert!(reopened.find_input("C").unwrap().is_some());
    assert_eq!(bytes(dir.path()), before);
    assert_eq!(cold_probe.calls.load(Ordering::SeqCst), 0);
    assert_eq!(cold_probe.progress.load(Ordering::SeqCst), 0);
    std::fs::rename(&hidden, artifacts(dir.path())).unwrap();
    close(cold).await;
}

#[tokio::test]
async fn accepted_cache_prefix_cold_recovery_hits_without_dispatch_or_request_append() {
    let _serial = SERIAL.lock().await;
    let source = tempfile::tempdir().unwrap();
    let probe = Probe::new(vec![event("cached")]);
    let owner = server(source.path(), &probe, false, allow());
    let session = open(&owner).await;
    let a = session.submit("A", "input").unwrap();
    let (_, context) = probe.next().await;
    request(&context, "stable").await.unwrap();
    let prefix = bytes(source.path());
    let reference = reference(source.path(), "stable");
    finish(&probe, &session, &context, &a).await;
    close(owner).await;
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("flow")).unwrap();
    std::fs::write(file(dir.path()), &prefix).unwrap();
    let cold_probe = Probe::new(vec![]);
    let cold = server(dir.path(), &cold_probe, false, allow());
    let reopened = open(&cold).await;
    assert_eq!(bytes(dir.path()), prefix);
    assert!(reopened.recover().unwrap());
    let (logical, context) = cold_probe.next().await;
    assert_eq!(
        logical["requests"]["stable"],
        json!({"status":"completed","text":"cached","responseRef":reference})
    );
    let before = bytes(dir.path());
    let count = count_requests(dir.path());
    assert_eq!(request(&context, "stable").await.unwrap(), "cached");
    assert_eq!(bytes(dir.path()), before);
    assert_eq!(count_requests(dir.path()), count);
    assert_eq!(cold_probe.calls.load(Ordering::SeqCst), 0);
    assert_eq!(cold_probe.progress.load(Ordering::SeqCst), 0);
    let a = reopened.submit("A", "ignored").unwrap();
    finish(&cold_probe, &reopened, &context, &a).await;
    close(cold).await;
}

struct Time {
    millis: Arc<AtomicI64>,
    wakes: Arc<Mutex<Vec<(Arc<AtomicBool>, Wake)>>>,
    previous: Arc<Clock>,
    trap: Trap,
}
impl Time {
    fn install() -> Self {
        let millis = Arc::new(AtomicI64::new(START));
        let wakes: Arc<Mutex<Vec<(Arc<AtomicBool>, Wake)>>> = Arc::default();
        let trap: Trap = Arc::default();
        let (read, timers, trapped) = (millis.clone(), wakes.clone(), trap.clone());
        let previous = use_clock(Arc::new(Clock::new(
            move || {
                let callback = {
                    let mut pending = trapped.lock().unwrap();
                    match pending.as_mut() {
                        Some((0, _)) => pending.take().map(|(_, hook)| hook),
                        Some((skip, _)) => {
                            *skip -= 1;
                            None
                        }
                        None => None,
                    }
                };
                if let Some(callback) = callback {
                    callback();
                }
                read.load(Ordering::SeqCst)
            },
            move |_, wake| {
                let cancelled = Arc::new(AtomicBool::new(false));
                timers.lock().unwrap().push((cancelled.clone(), wake));
                Box::new(move || cancelled.store(true, Ordering::SeqCst))
            },
        )));
        Self {
            millis,
            wakes,
            previous,
            trap,
        }
    }
    fn due(&self) {
        self.millis.store(START + 3_600_000, Ordering::SeqCst);
        let wake = {
            let mut wakes = self.wakes.lock().unwrap();
            let index = wakes
                .iter()
                .rposition(|(cancelled, _)| !cancelled.load(Ordering::SeqCst))
                .unwrap();
            wakes.remove(index).1
        };
        wake();
    }
}
impl Drop for Time {
    fn drop(&mut self) {
        use_clock(self.previous.clone());
    }
}

#[tokio::test]
async fn two_loop_rounds_use_fresh_maps_and_distinct_original_input_refs() {
    let _serial = SERIAL.lock().await;
    let clock = Time::install();
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::new(vec![event("first"), event("second")]);
    let owner = server(dir.path(), &probe, true, allow());
    let session = open(&owner).await;
    let a = session.submit("external", "input").unwrap();
    let (_, context) = probe.next().await;
    assert_eq!(request(&context, "stable").await.unwrap(), "first");
    let first = assert_adopted(dir.path(), "stable", "external", "first", true);
    finish(&probe, &session, &context, &a).await;
    clock.due();
    let (second, context2) = probe.next().await;
    assert_eq!(second["round"], 2);
    assert!(second.get("inputRef").is_none());
    for field in ["saved", "requests", "investigations"] {
        assert_eq!(second[field], json!({}));
    }
    assert_eq!(request(&context2, "stable").await.unwrap(), "second");
    let next_id = format!("loop-{}", START + 3_600_000);
    let next = assert_adopted(dir.path(), "stable", &next_id, "second", true);
    assert_ne!(first, next);
    assert_eq!(
        workflow(dir.path())["round"],
        records(dir.path())[&format!("input:{next_id}")]["round"]
    );
    let b = session.submit(&next_id, "ignored").unwrap();
    finish(&probe, &session, &context2, &b).await;
    assert_eq!(probe.calls.load(Ordering::SeqCst), 2);
    close(owner).await;
}

#[tokio::test]
async fn business_length_and_tools_reject_cache_but_keep_original_adopted_result() {
    let _serial = SERIAL.lock().await;
    for (stop, code) in [
        ("length", "truncated-output"),
        ("tools", "unexpected-tool-call"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut result = event("rejected");
        result["stop"] = json!(stop);
        if stop == "tools" {
            result["toolCalls"] = json!([{"id":"call","name":"fetch","arguments":"{}"}]);
        }
        let probe = Probe::new(vec![result]);
        let owner = server(dir.path(), &probe, false, allow());
        let session = open(&owner).await;
        let a = session.submit("A", "input").unwrap();
        let (_, context) = probe.next().await;
        assert_eq!(request(&context, "stable").await.unwrap_err().code, code);
        assert_eq!(workflow(dir.path())["requests"], json!({}));
        assert!(workflow(dir.path()).get("inputRef").is_none());
        let held = records(dir.path());
        let (id, attempt) = held
            .iter()
            .find(|(id, value)| id.starts_with("attempt:") && value["status"] == "succeeded")
            .unwrap();
        let reference = attempt["responseRef"].as_str().unwrap();
        assert_eq!(id, &format!("attempt:{reference}:1"));
        let response = session.response(reference).unwrap();
        assert_eq!(response["stop"], stop);
        assert_eq!(response["blocks"], blocks("rejected"));
        assert_eq!(probe.progress.load(Ordering::SeqCst), 1);
        finish(&probe, &session, &context, &a).await;
        close(owner).await;
    }
}

#[tokio::test]
async fn late_cancel_close_and_expired_invocation_leave_no_cache_reference_or_writes() {
    let _serial = SERIAL.lock().await;
    for mode in ["cancel", "close", "invocation"] {
        let dir = tempfile::tempdir().unwrap();
        let probe = Probe::new(vec![event("late")]);
        probe.held.store(true, Ordering::SeqCst);
        let mut owner = Some(server(dir.path(), &probe, false, allow()));
        let session = open(owner.as_ref().unwrap()).await;
        let a = session.submit("A", "input").unwrap();
        let (_, context) = probe.next().await;
        let late = context.clone();
        let task = tokio::spawn(async move { request(&late, "late").await });
        permit(&probe.started).await;
        match mode {
            "cancel" => {
                session
                    .cancel(solaris_agent::CancelOptions::default())
                    .await
                    .unwrap();
                assert_eq!(wait(&a).await["status"], "cancelled");
            }
            "close" => close(owner.take().unwrap()).await,
            _ => {
                let (_, next) = revision(&probe, &context, json!(1)).await;
                finish(&probe, &session, &next, &a).await;
            }
        }
        let before = bytes(dir.path());
        let snapshot = records(dir.path());
        probe.model_release.add_permits(1);
        assert_eq!(
            tokio::time::timeout(WAIT, task)
                .await
                .unwrap()
                .unwrap()
                .unwrap_err()
                .code,
            "invalid-workflow-call"
        );
        assert_eq!(bytes(dir.path()), before);
        assert_eq!(records(dir.path()), snapshot);
        assert_eq!(workflow(dir.path())["requests"], json!({}));
        assert!(workflow(dir.path()).get("inputRef").is_none());
        assert!(
            !snapshot
                .iter()
                .any(|(id, value)| id.starts_with("request:") && value.get("result").is_some())
        );
        if let Some(owner) = owner {
            close(owner).await;
        }
    }
}

#[tokio::test]
async fn body_failure_and_real_nonbody_row_cap_do_not_adopt_ghost_cache() {
    let _serial = SERIAL.lock().await;
    for mode in ["body", "cap"] {
        let dir = tempfile::tempdir().unwrap();
        let probe = Probe::new(vec![event(&"大🙂".repeat(3000))]);
        let owner = server(dir.path(), &probe, false, allow());
        let session = open(&owner).await;
        let a = session.submit("A", "input").unwrap();
        let (_, context) = probe.next().await;
        let before = Arc::new(Mutex::new(None));
        *probe.hook.lock().unwrap() = Some(Box::new({
            let path = dir.path().to_owned();
            let context = context.clone();
            let before = before.clone();
            move || {
                if mode == "body" {
                    std::fs::write(artifacts(&path), b"not a directory").unwrap();
                } else {
                    context.save(json!("p".repeat(1_030_000))).unwrap();
                }
                *before.lock().unwrap() = Some((bytes(&path), records(&path)));
            }
        }));
        let error = context
            .request("stable", "probe", Some(&"m".repeat(30_000)))
            .await
            .unwrap_err();
        assert_eq!(
            error.code,
            if mode == "body" {
                "storage-failed"
            } else {
                "record-too-large"
            }
        );
        let held = records(dir.path());
        assert_eq!(held["workflow"]["requests"], json!({}));
        assert!(held["workflow"].get("inputRef").is_none());
        for (id, value) in &held {
            if id.starts_with("request:") {
                assert!(value.get("result").is_none());
            }
            if id.starts_with("attempt:") {
                assert_ne!(value["status"], "succeeded");
                assert!(value.get("responseRef").is_none());
                if mode == "body" {
                    assert_eq!(value["error"]["code"], "storage-failed");
                }
            }
        }
        if mode == "cap" {
            let before = before.lock().unwrap().take().unwrap();
            assert_eq!(bytes(dir.path()), before.0);
            assert_eq!(held, before.1);
            assert_eq!(std::fs::read_dir(artifacts(dir.path())).unwrap().count(), 1);
        }
        finish(&probe, &session, &context, &a).await;
        close(owner).await;
    }
}

fn unlocked(hook: Hook) {
    let runtime = tokio::runtime::Handle::current();
    let (sent, received) = std::sync::mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let _entered = runtime.enter();
        hook();
        sent.send(()).unwrap();
    });
    received
        .recv_timeout(WAIT)
        .expect("clock callback held a submit lock");
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn success_clocks_merge_latest_save_and_reverse_completion_merges_distinct_keys() {
    let _serial = SERIAL.lock().await;
    for skip in [0, 1] {
        let clock = Time::install();
        let dir = tempfile::tempdir().unwrap();
        let probe = Probe::new(vec![event("answer")]);
        let owner = server(dir.path(), &probe, false, allow());
        let session = open(&owner).await;
        let a = session.submit("A", "input").unwrap();
        let (_, context) = probe.next().await;
        let ran = Arc::new(AtomicBool::new(false));
        *probe.hook.lock().unwrap() = Some(Box::new({
            let trap = clock.trap.clone();
            let saved = context.clone();
            let ran = ran.clone();
            move || {
                *trap.lock().unwrap() = Some((
                    skip,
                    Box::new(move || {
                        unlocked(Box::new(move || {
                            saved.save(json!({"clock":skip})).unwrap();
                            ran.store(true, Ordering::SeqCst);
                        }))
                    }),
                ));
            }
        }));
        request(&context, "stable").await.unwrap();
        assert!(ran.load(Ordering::SeqCst));
        let reference = assert_adopted(dir.path(), "stable", "A", "answer", false);
        let (logical, next) = revision(&probe, &context, json!("next")).await;
        assert_eq!(logical["saved"]["1"], json!({"clock":skip}));
        assert_eq!(logical["requests"]["stable"]["responseRef"], reference);
        assert_eq!(probe.progress.load(Ordering::SeqCst), 3);
        finish(&probe, &session, &next, &a).await;
        close(owner).await;
    }
    let dir = tempfile::tempdir().unwrap();
    let probe = Probe::new(vec![event("slow"), event("fast")]);
    probe.held.store(true, Ordering::SeqCst);
    let owner = server(dir.path(), &probe, false, allow());
    let session = open(&owner).await;
    let a = session.submit("A", "input").unwrap();
    let (_, context) = probe.next().await;
    let slow = context.clone();
    let pending = tokio::spawn(async move { request(&slow, "slow").await });
    permit(&probe.started).await;
    probe.held.store(false, Ordering::SeqCst);
    assert_eq!(request(&context, "fast").await.unwrap(), "fast");
    context.save(json!("between")).unwrap();
    probe.model_release.add_permits(1);
    assert_eq!(pending.await.unwrap().unwrap(), "slow");
    let slow = assert_adopted(dir.path(), "slow", "A", "slow", false);
    let fast = assert_adopted(dir.path(), "fast", "A", "fast", false);
    assert_ne!(slow, fast);
    let (logical, next) = revision(&probe, &context, json!("last")).await;
    assert_eq!(logical["saved"]["1"], "between");
    assert_eq!(logical["requests"].as_object().unwrap().len(), 2);
    assert_eq!(logical["requests"]["slow"]["text"], "slow");
    assert_eq!(logical["requests"]["fast"]["text"], "fast");
    finish(&probe, &session, &next, &a).await;
    close(owner).await;
}
