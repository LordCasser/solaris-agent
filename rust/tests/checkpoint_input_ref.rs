//! Checkpoint ownership metadata through public workflow/loop and continuation boundaries.
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, Channel, Clock, Decision, Error, LoopChannel, ModelStream,
    Protocol, ServerOptions, Session, Submission, WorkflowChannel, WorkflowConfiguration,
    WorkflowContext, use_clock,
};
use tokio::sync::{Mutex as AsyncMutex, Semaphore};

const WAIT: Duration = Duration::from_secs(5);
const ID: &str = "00000000-0000-4000-8000-000000000031";
const START: i64 = 1_767_261_600_000;
static SERIAL: AsyncMutex<()> = AsyncMutex::const_new(());
type Hook = Box<dyn FnOnce() + Send>;
type Trap = Arc<Mutex<Option<(usize, Hook)>>>;
type Wake = Box<dyn FnOnce() + Send>;

struct Probe {
    entered: Semaphore,
    release: Semaphore,
    seen: Mutex<Vec<(Value, WorkflowContext)>>,
    calls: AtomicUsize,
    progress: AtomicUsize,
    model_started: Semaphore,
    model_release: Semaphore,
    held: AtomicBool,
    text: Mutex<String>,
    result_hook: Mutex<Option<Hook>>,
}
impl Default for Probe {
    fn default() -> Self {
        Self {
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
            seen: Mutex::new(vec![]),
            calls: AtomicUsize::new(0),
            progress: AtomicUsize::new(0),
            model_started: Semaphore::new(0),
            model_release: Semaphore::new(0),
            held: AtomicBool::new(false),
            text: Mutex::new("answer".into()),
            result_hook: Mutex::new(None),
        }
    }
}
impl Probe {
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
    async fn stream(&self, _: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.model_started.add_permits(1);
        if self.held.load(Ordering::SeqCst) {
            permit(&self.model_release).await;
        }
        let hook = self.result_hook.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
        let text = self.text.lock().unwrap().clone();
        Ok(Box::pin(futures_util::stream::once(async move {
            Ok(json!({"type":"result","text":text,"stop":"stop"}))
        })))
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
    tokio::time::timeout(WAIT, context.request(key, "probe", Some("material")))
        .await
        .unwrap()
}
fn channel(probe: &Arc<Probe>, looped: bool, projected: bool) -> Channel {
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
        progress: projected.then(|| {
            Arc::new(move |workflow: &Value| {
                counted.progress.fetch_add(1, Ordering::SeqCst);
                Ok(json!({"saved":workflow["saved"]}))
            }) as solaris_agent::Progress
        }),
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
            interval_ms: 3_600_000,
            timeout_ms: None,
            initial: flow.initial,
            advance: flow.advance,
            progress: flow.progress,
            read_output: None,
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            delegation: None,
        }
        .into()
    } else {
        flow.into()
    }
}
fn server(
    path: &Path,
    probe: &Arc<Probe>,
    looped: bool,
    projected: bool,
    auth: Authorize,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: path.into(),
        channels: vec![channel(probe, looped, projected)],
        mcp_sources: Vec::new(),
        registered_tools: vec![],
        providers: vec![
            json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1",
            "auth":{"scheme":"bearer","credentialRef":"key"},
            "models":[{"id":"text","contextTokens":8192,"maxOutputTokens":512}]}),
        ],
        authorize: auth,
        resolve_credential: Arc::new(|_, _| Ok("key".into())),
        protocol: Some(probe.clone()),
    })
    .unwrap()
}
fn allow() -> Authorize {
    Arc::new(|_| Decision::Allow)
}
async fn open(owner: &AgentServer) -> Arc<Session> {
    tokio::time::timeout(
        WAIT,
        owner.create_session("flow", ID, json!({"namespace":"test","id":"owner"}), None),
    )
    .await
    .unwrap()
    .unwrap()
}
async fn close(owner: AgentServer) {
    tokio::time::timeout(WAIT, owner.close()).await.unwrap();
}
fn file(path: &Path) -> std::path::PathBuf {
    path.join("flow").join(format!("{ID}.jsonl"))
}
fn bytes(path: &Path) -> Vec<u8> {
    std::fs::read(file(path)).unwrap()
}
fn rows(path: &Path) -> Vec<Value> {
    std::str::from_utf8(&bytes(path))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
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
fn logical_checkpoint(session: &Session, mut checkpoint: Value) -> Value {
    if let Some(requests) = checkpoint["requests"].as_object_mut() {
        for cached in requests.values_mut() {
            if let Some(reference) = cached.get("responseRef").and_then(Value::as_str) {
                let response = session.response(reference).unwrap();
                cached["text"] = response["text"].clone();
            }
        }
    }
    checkpoint
}
async fn finish(
    probe: &Probe,
    session: &Arc<Session>,
    context: &WorkflowContext,
    submission: &Submission,
) {
    context.finish(json!("done")).unwrap();
    probe.release.add_permits(1);
    assert_eq!(wait(submission).await["status"], "completed");
    idle(session).await;
}
fn fork(session: &Session, operation: &str, last: bool) -> String {
    let page = session.safe_points(None, None, None).unwrap();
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
fn owned(workflow: &Value, request: &str) {
    assert_eq!(workflow["inputRef"], request);
    assert!(workflow.get("revision").is_none());
}

#[tokio::test]
async fn direct_success_stamps_original_batch_and_save_finish_cache_cold_preserve_it() {
    let _serial = SERIAL.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let probe = Arc::new(Probe::default());
    let owner = server(dir.path(), &probe, false, true, allow());
    let session = open(&owner).await;
    let a = session.submit("canonical-A", "body").unwrap();
    let (initial, context) = probe.next().await;
    assert!(initial.get("inputRef").is_none());
    assert_eq!(request(&context, "first").await.unwrap(), "answer");
    owned(&workflow(dir.path()), "canonical-A");
    let adopted = rows(dir.path())
        .into_iter()
        .find(|row| {
            row["changes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c["id"] == "workflow" && c["value"]["requests"].get("first").is_some())
        })
        .unwrap();
    let changes = adopted["changes"].as_array().unwrap();
    let attempt = changes
        .iter()
        .find(|c| c["id"].as_str().unwrap().starts_with("attempt:"))
        .unwrap();
    assert_eq!(attempt["value"]["status"], "succeeded");
    let reference = attempt["value"]["responseRef"].as_str().unwrap();
    let frozen = changes
        .iter()
        .find(|c| c["id"] == format!("request:{reference}"))
        .unwrap();
    let committed_workflow = changes.iter().find(|c| c["id"] == "workflow").unwrap();
    assert_eq!(committed_workflow["value"]["inputRef"], "canonical-A");
    assert_eq!(
        committed_workflow["value"]["requests"]["first"]["status"],
        "completed"
    );
    assert_eq!(
        committed_workflow["value"]["requests"]["first"]["responseRef"],
        reference
    );
    assert!(
        committed_workflow["value"]["requests"]["first"]
            .get("text")
            .is_none()
    );
    assert_eq!(
        frozen["value"]["owner"],
        json!({"submissionId":"canonical-A"})
    );
    assert_eq!(frozen["value"]["result"]["stop"], "stop");
    let before = bytes(dir.path());
    assert_eq!(request(&context, "first").await.unwrap(), "answer");
    assert_eq!(bytes(dir.path()), before);
    let logical = logical_checkpoint(&session, workflow(dir.path()));
    let reference = logical["requests"]["first"]["responseRef"]
        .as_str()
        .unwrap();
    assert_eq!(
        logical["requests"]["first"],
        json!({"status":"completed","text":"answer","responseRef":reference})
    );
    let physical = workflow(dir.path());
    assert_eq!(physical["requests"]["first"]["status"], "completed");
    assert_eq!(physical["requests"]["first"]["responseRef"], reference);
    assert!(physical["requests"]["first"].get("text").is_none());
    assert_eq!(probe.progress.load(Ordering::SeqCst), 1);
    context.save(json!({"phase":1})).unwrap();
    let saved = workflow(dir.path());
    owned(&saved, "canonical-A");
    assert_eq!(
        logical_checkpoint(&session, saved.clone())["requests"]["first"],
        logical["requests"]["first"]
    );
    assert_eq!(probe.progress.load(Ordering::SeqCst), 2);
    finish(&probe, &session, &context, &a).await;
    assert_eq!(workflow(dir.path()), saved);
    close(owner).await;
    let before = bytes(dir.path());
    let cold = server(dir.path(), &probe, false, true, allow());
    let reopened = open(&cold).await;
    assert!(!reopened.recover().unwrap());
    assert_eq!(
        wait(&reopened.submit("canonical-A", "ignored").unwrap()).await["status"],
        "completed"
    );
    assert!(reopened.find_input("canonical-A").unwrap().is_some());
    assert_eq!(bytes(dir.path()), before);
    assert_eq!(probe.calls.load(Ordering::SeqCst), 1);
    assert_eq!(probe.progress.load(Ordering::SeqCst), 2);
    close(cold).await;
}

#[tokio::test]
async fn exact_old_head_and_nested_continuation_keep_entries_and_current_owner() {
    let _serial = SERIAL.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let probe = Arc::new(Probe::default());
    let owner = server(dir.path(), &probe, false, false, allow());
    let session = open(&owner).await;
    let a = session.submit("z-source", "original").unwrap();
    let (_, context) = probe.next().await;
    request(&context, "A3").await.unwrap();
    context.save(json!("A3")).unwrap();
    let physical_a3 = workflow(dir.path());
    assert_eq!(physical_a3["requests"]["A3"]["status"], "completed");
    assert!(physical_a3["requests"]["A3"]["responseRef"].is_string());
    assert!(physical_a3["requests"]["A3"].get("text").is_none());
    let a3 = logical_checkpoint(&session, physical_a3);
    request(&context, "A4").await.unwrap();
    context.save(json!("A4")).unwrap();
    finish(&probe, &session, &context, &a).await;
    let branch = fork(&session, "fork-B", false);
    let b = session.continue_workflow("B", &branch).unwrap();
    let (view_b, context_b) = probe.next().await;
    owned(&view_b, "B");
    assert_eq!(view_b["requests"], a3["requests"]);
    assert_eq!(view_b["saved"], a3["saved"]);
    assert!(view_b["requests"].get("A4").is_none());
    let before = bytes(dir.path());
    request(&context_b, "A3").await.unwrap();
    assert_eq!(bytes(dir.path()), before);
    context_b.save(json!("B checkpoint")).unwrap();
    let b_checkpoint_physical = workflow(dir.path());
    assert_eq!(
        b_checkpoint_physical["requests"]["A3"]["status"],
        "completed"
    );
    assert!(b_checkpoint_physical["requests"]["A3"]["responseRef"].is_string());
    assert!(
        b_checkpoint_physical["requests"]["A3"]
            .get("text")
            .is_none()
    );
    let b_checkpoint = logical_checkpoint(&session, b_checkpoint_physical);
    finish(&probe, &session, &context_b, &b).await;
    let branch_c = fork(&session, "fork-C", true);
    let c = session.continue_workflow("C", &branch_c).unwrap();
    let (view_c, context_c) = probe.next().await;
    owned(&view_c, "C");
    assert_eq!(view_c["requests"], b_checkpoint["requests"]);
    assert_eq!(view_c["saved"], b_checkpoint["saved"]);
    let held = records(dir.path());
    assert_eq!(held["input:C"]["continuation"]["requestId"], "B");
    assert_eq!(held["input:C"]["content"], "original");
    let mut expected = b_checkpoint.clone();
    expected["inputRef"] = json!("C");
    expected["scope"] = view_c["scope"].clone();
    assert_eq!(view_c, expected);
    assert_eq!(probe.calls.load(Ordering::SeqCst), 2);
    finish(&probe, &session, &context_c, &c).await;
    close(owner).await;
}

// Generated, closed test journals are rewritten only to exercise legacy/corrupt replay.
fn revise_journal(path: &Path, mut revise: impl FnMut(&mut Value)) {
    let mut rewritten = String::new();
    for mut row in rows(path) {
        for change in row["changes"].as_array_mut().unwrap() {
            if change["id"] == "workflow" {
                revise(&mut change["value"]);
            }
        }
        rewritten.push_str(&serde_json::to_string(&row).unwrap());
        rewritten.push('\n');
    }
    std::fs::write(file(path), rewritten).unwrap();
}

#[tokio::test]
async fn legacy_cold_continuation_and_cache_hit_keep_missing_owner_and_unknown_metadata() {
    let _serial = SERIAL.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let probe = Arc::new(Probe::default());
    let owner = server(dir.path(), &probe, false, true, allow());
    let session = open(&owner).await;
    let a = session.submit("A", "body").unwrap();
    let (_, context) = probe.next().await;
    request(&context, "legacy").await.unwrap();
    context.save(json!(1)).unwrap();
    finish(&probe, &session, &context, &a).await;
    let mut legacy_texts = BTreeMap::new();
    for row in rows(dir.path()) {
        for change in row["changes"].as_array().unwrap() {
            if change["id"] != "workflow" {
                continue;
            }
            if let Some(requests) = change["value"]["requests"].as_object() {
                for cached in requests.values() {
                    if let Some(reference) = cached.get("responseRef").and_then(Value::as_str) {
                        legacy_texts.insert(
                            reference.to_string(),
                            session.response(reference).unwrap()["text"].clone(),
                        );
                    }
                }
            }
        }
    }
    close(owner).await;
    revise_journal(dir.path(), |workflow| {
        workflow.as_object_mut().unwrap().remove("inputRef");
        workflow["unknown"] = json!({"nested":[null,false,42]});
        if let Some(requests) = workflow["requests"].as_object_mut() {
            for cached in requests.values_mut() {
                if let Some(reference) = cached
                    .get("responseRef")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                {
                    cached["text"] = legacy_texts[&reference].clone();
                    cached.as_object_mut().unwrap().remove("responseRef");
                }
            }
        }
        if let Some(cached) = workflow["requests"].get_mut("legacy") {
            cached["future"] = json!({"keep":"all"});
        }
    });
    let before = bytes(dir.path());
    let cold = server(dir.path(), &probe, false, true, allow());
    let reopened = open(&cold).await;
    assert!(!reopened.recover().unwrap());
    assert_eq!(bytes(dir.path()), before);
    assert_eq!(probe.progress.load(Ordering::SeqCst), 2);
    let branch = fork(&reopened, "legacy-B", true);
    let b = reopened.continue_workflow("B", &branch).unwrap();
    let (view, context_b) = probe.next().await;
    assert!(view.get("inputRef").is_none());
    assert_eq!(view["unknown"], json!({"nested":[null,false,42]}));
    assert_eq!(
        view["requests"]["legacy"],
        json!({"status":"completed","text":"answer","future":{"keep":"all"}})
    );
    assert!(view["requests"]["legacy"].get("responseRef").is_none());
    let physical_legacy = workflow(dir.path())["requests"]["legacy"].clone();
    assert_eq!(physical_legacy["text"], "answer");
    assert!(physical_legacy.get("responseRef").is_none());
    let before = bytes(dir.path());
    request(&context_b, "legacy").await.unwrap();
    assert_eq!(bytes(dir.path()), before);
    assert!(workflow(dir.path()).get("inputRef").is_none());
    context_b.save(json!(2)).unwrap();
    assert!(workflow(dir.path()).get("inputRef").is_none());
    finish(&probe, &reopened, &context_b, &b).await;
    assert!(workflow(dir.path()).get("inputRef").is_none());
    assert_eq!(probe.calls.load(Ordering::SeqCst), 1);
    assert_eq!(probe.progress.load(Ordering::SeqCst), 3);
    close(cold).await;
}

// Host clock reentry runs on another thread and has a bounded synchronous handshake.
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
        .expect("clock reentry held a lock");
}

#[tokio::test]
async fn continuation_read_denial_and_reentrant_winner_leave_no_ghost_owner() {
    let _serial = SERIAL.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let probe = Arc::new(Probe::default());
    let mode = Arc::new(AtomicUsize::new(0));
    let hook: Arc<Mutex<Option<Hook>>> = Arc::default();
    let auth: Authorize = {
        let mode = mode.clone();
        let hook = hook.clone();
        Arc::new(move |access| {
            if access["action"] == "read" {
                let callback = hook.lock().unwrap().take();
                if let Some(callback) = callback {
                    callback();
                }
                return match mode.load(Ordering::SeqCst) {
                    1 => Decision::Deny,
                    2 => Decision::Unknown,
                    _ => Decision::Allow,
                };
            }
            Decision::Allow
        })
    };
    let owner = server(dir.path(), &probe, false, false, auth);
    let session = open(&owner).await;
    let a = session.submit("A", "body").unwrap();
    let (_, context) = probe.next().await;
    request(&context, "direct").await.unwrap();
    context.save(json!(1)).unwrap();
    finish(&probe, &session, &context, &a).await;
    let branch = fork(&session, "fork", true);
    for (value, code) in [(1, "forbidden"), (2, "authorization-unavailable")] {
        mode.store(value, Ordering::SeqCst);
        let before = bytes(dir.path());
        assert_eq!(
            session
                .continue_workflow("rejected", &branch)
                .err()
                .unwrap()
                .code,
            code
        );
        assert_eq!(bytes(dir.path()), before);
        owned(&workflow(dir.path()), "A");
    }
    mode.store(0, Ordering::SeqCst);
    let winner = Arc::new(Mutex::new(None));
    *hook.lock().unwrap() = Some(Box::new({
        let session = session.clone();
        let branch = branch.clone();
        let winner = winner.clone();
        move || {
            *winner.lock().unwrap() = Some(session.continue_workflow("B", &branch).unwrap());
        }
    }));
    assert_eq!(
        session
            .continue_workflow("loser", &branch)
            .err()
            .unwrap()
            .code,
        "input-limit"
    );
    let (_, context_b) = probe.next().await;
    owned(&workflow(dir.path()), "B");
    assert!(!records(dir.path()).contains_key("input:loser"));
    let b = winner.lock().unwrap().take().unwrap();
    let before = bytes(dir.path());
    assert!(Arc::ptr_eq(
        &b,
        &session.continue_workflow("B", "ignored").unwrap()
    ));
    assert_eq!(bytes(dir.path()), before);
    finish(&probe, &session, &context_b, &b).await;
    close(owner).await;
}

#[tokio::test]
async fn original_journal_limits_reject_direct_and_continuation_without_ghost_binding() {
    let _serial = SERIAL.lock().await;
    // A large non-body checkpoint plus a direct request exceeds the original row cap.
    let dir = tempfile::tempdir().unwrap();
    let probe = Arc::new(Probe::default());
    *probe.text.lock().unwrap() = "x".repeat(1_048_576);
    let owner = server(dir.path(), &probe, false, false, allow());
    let session = open(&owner).await;
    let a = session.submit("A", "body").unwrap();
    let (_, context) = probe.next().await;
    context.save(json!("s".repeat(1_040_000))).unwrap();
    let material = "m".repeat(10_000);
    assert_eq!(
        context
            .request("large", "probe", Some(&material))
            .await
            .unwrap_err()
            .code,
        "record-too-large"
    );
    assert!(workflow(dir.path()).get("inputRef").is_none());
    assert_eq!(workflow(dir.path())["requests"], json!({}));
    finish(&probe, &session, &context, &a).await;
    close(owner).await;

    let dir = tempfile::tempdir().unwrap();
    let probe = Arc::new(Probe::default());
    let owner = server(dir.path(), &probe, false, false, allow());
    let session = open(&owner).await;
    let a = session.submit("A", &"i".repeat(400_000)).unwrap();
    let (_, context) = probe.next().await;
    request(&context, "small").await.unwrap();
    context.save(json!("small-checkpoint")).unwrap();
    context.save(json!("s".repeat(500_000))).unwrap();
    finish(&probe, &session, &context, &a).await;
    let branch = fork(&session, "large", true);
    let before = bytes(dir.path());
    let points = session.safe_points(None, None, None).unwrap();
    for _ in 0..2 {
        assert_eq!(
            session.continue_workflow("B", &branch).err().unwrap().code,
            "record-too-large"
        );
        assert_eq!(bytes(dir.path()), before);
        assert_eq!(session.safe_points(None, None, None).unwrap(), points);
        assert!(!records(dir.path()).contains_key("input:B"));
        owned(&workflow(dir.path()), "A");
    }
    let small_branch = fork(&session, "small", false);
    let b = session.continue_workflow("B", &small_branch).unwrap();
    let (_, context_b) = probe.next().await;
    owned(&workflow(dir.path()), "B");
    finish(&probe, &session, &context_b, &b).await;
    close(owner).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finished_at_and_final_qualification_clock_saves_are_merged_from_latest_checkpoint() {
    let _serial = SERIAL.lock().await;
    // The first clock after result constructs finishedAt; the second enters final qualification.
    for skip in [0, 1] {
        let clock = Time::install();
        let dir = tempfile::tempdir().unwrap();
        let probe = Arc::new(Probe::default());
        let owner = server(dir.path(), &probe, false, true, allow());
        let session = open(&owner).await;
        let a = session.submit("A", "body").unwrap();
        let (_, context) = probe.next().await;
        let ran = Arc::new(AtomicBool::new(false));
        let trap = clock.trap.clone();
        let saved = context.clone();
        let observed = ran.clone();
        *probe.result_hook.lock().unwrap() = Some(Box::new(move || {
            *trap.lock().unwrap() = Some((
                skip,
                Box::new(move || {
                    unlocked(Box::new(move || {
                        saved.save(json!({"clock":skip})).unwrap();
                        observed.store(true, Ordering::SeqCst);
                    }))
                }),
            ));
        }));
        request(&context, "direct").await.unwrap();
        assert!(ran.load(Ordering::SeqCst));
        let adopted = workflow(dir.path());
        owned(&adopted, "A");
        assert_eq!(adopted["saved"]["1"], json!({"clock":skip}));
        assert_eq!(adopted["progress"], json!({"saved":{"1":{"clock":skip}}}));
        let physical_cache = adopted["requests"]["direct"].clone();
        assert_eq!(physical_cache["status"], "completed");
        assert!(physical_cache["responseRef"].is_string());
        assert!(physical_cache.get("text").is_none());
        let logical_cache =
            logical_checkpoint(&session, adopted.clone())["requests"]["direct"].clone();
        assert_eq!(logical_cache["status"], "completed");
        assert_eq!(logical_cache["text"], "answer");
        assert_eq!(logical_cache["responseRef"], physical_cache["responseRef"]);
        assert_eq!(probe.progress.load(Ordering::SeqCst), 2);
        finish(&probe, &session, &context, &a).await;
        close(owner).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_success_after_cancel_close_or_invocation_end_never_stamps() {
    let _serial = SERIAL.lock().await;
    for mode in ["cancel", "close", "invocation"] {
        let dir = tempfile::tempdir().unwrap();
        let probe = Arc::new(Probe::default());
        probe.held.store(true, Ordering::SeqCst);
        let mut owner = Some(server(dir.path(), &probe, false, false, allow()));
        let session = open(owner.as_ref().unwrap()).await;
        let a = session.submit("A", "body").unwrap();
        let (_, context) = probe.next().await;
        let late = context.clone();
        let task = tokio::spawn(async move { request(&late, "late").await });
        permit(&probe.model_started).await;
        match mode {
            "cancel" => {
                tokio::time::timeout(
                    WAIT,
                    session.cancel(solaris_agent::CancelOptions::default()),
                )
                .await
                .unwrap()
                .unwrap();
                assert_eq!(wait(&a).await["status"], "cancelled");
            }
            "close" => {
                close(owner.take().unwrap()).await;
            }
            _ => {
                context.save(json!("new-phase")).unwrap();
                probe.release.add_permits(1);
                let (_, next_context) = probe.next().await;
                assert!(request(&context, "stale").await.is_err());
                next_context.finish(json!("done")).unwrap();
                probe.release.add_permits(1);
                idle(&session).await;
            }
        }
        let before = bytes(dir.path());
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
        let checkpoint = workflow(dir.path());
        assert!(checkpoint.get("inputRef").is_none());
        assert_eq!(checkpoint["requests"], json!({}));
        assert!(
            !records(dir.path())
                .iter()
                .any(|(id, value)| id.starts_with("attempt:") && value["status"] == "succeeded")
        );
        if let Some(owner) = owner {
            close(owner).await;
        }
    }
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
async fn loop_new_round_has_empty_maps_and_stamps_its_own_canonical_input() {
    let _serial = SERIAL.lock().await;
    let clock = Time::install();
    let dir = tempfile::tempdir().unwrap();
    let probe = Arc::new(Probe::default());
    let owner = server(dir.path(), &probe, true, true, allow());
    let session = open(&owner).await;
    let first = session.submit("external-first", "body").unwrap();
    let (view, context) = probe.next().await;
    assert!(view.get("inputRef").is_none());
    request(&context, "same-key").await.unwrap();
    owned(&workflow(dir.path()), "external-first");
    context.save(json!("old-save")).unwrap();
    finish(&probe, &session, &context, &first).await;
    clock.due();
    let (second, context2) = probe.next().await;
    assert_eq!(second["round"], 2);
    assert!(second.get("inputRef").is_none());
    for map in ["requests", "saved", "investigations"] {
        assert_eq!(second[map], json!({}));
    }
    request(&context2, "same-key").await.unwrap();
    let next_id = format!("loop-{}", START + 3_600_000);
    owned(&workflow(dir.path()), &next_id);
    let held = records(dir.path());
    assert_eq!(held[&format!("input:{next_id}")]["round"], 2);
    let owners: Vec<_> = held
        .iter()
        .filter(|(key, _)| key.starts_with("request:"))
        .map(|(_, record)| record["owner"]["submissionId"].clone())
        .collect();
    assert!(owners.contains(&json!("external-first")) && owners.contains(&json!(next_id)));
    context2.finish(json!("done")).unwrap();
    probe.release.add_permits(1);
    idle(&session).await;
    assert_eq!(probe.calls.load(Ordering::SeqCst), 2);
    assert_eq!(probe.progress.load(Ordering::SeqCst), 3);
    assert_eq!(
        session.find_input("external-first").unwrap().unwrap()["requestId"],
        "external-first"
    );
    close(owner).await;
}

#[tokio::test]
async fn malformed_owner_is_503_on_cold_open_and_mismatch_rejects_continuation_without_writes() {
    let _serial = SERIAL.lock().await;
    for invalid in [
        json!(null),
        json!(""),
        json!(false),
        json!(17),
        json!([]),
        json!({}),
        json!("another-input"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let probe = Arc::new(Probe::default());
        let owner = server(dir.path(), &probe, false, false, allow());
        let session = open(&owner).await;
        let a = session.submit("A", "body").unwrap();
        let (_, context) = probe.next().await;
        request(&context, "direct").await.unwrap();
        context.save(json!(1)).unwrap();
        let cached = workflow(dir.path())["requests"]["direct"].clone();
        let legacy_text = session
            .response(cached["responseRef"].as_str().unwrap())
            .unwrap()["text"]
            .clone();
        finish(&probe, &session, &context, &a).await;
        close(owner).await;
        revise_journal(dir.path(), |workflow| {
            workflow["inputRef"] = invalid.clone();
        });
        let before = bytes(dir.path());
        let cold = server(dir.path(), &probe, false, false, allow());
        let restored = tokio::time::timeout(
            WAIT,
            cold.create_session("flow", ID, json!({"namespace":"test","id":"owner"}), None),
        )
        .await
        .unwrap();
        if invalid == "another-input" {
            let error = restored.err().unwrap();
            assert_eq!(
                (error.code.as_str(), error.status),
                ("corrupt-session", 503)
            );
            assert_eq!(bytes(dir.path()), before);
            close(cold).await;

            revise_journal(dir.path(), |workflow| {
                workflow["inputRef"] = json!("another-input");
                if let Some(cached) = workflow["requests"].get_mut("direct") {
                    cached["text"] = legacy_text.clone();
                    cached.as_object_mut().unwrap().remove("responseRef");
                }
            });
            let legacy_before = bytes(dir.path());
            let legacy_server = server(dir.path(), &probe, false, false, allow());
            let legacy = tokio::time::timeout(
                WAIT,
                legacy_server.create_session(
                    "flow",
                    ID,
                    json!({"namespace":"test","id":"owner"}),
                    None,
                ),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(bytes(dir.path()), legacy_before);
            let branch = fork(&legacy, "bad-owner", true);
            let before_continue = bytes(dir.path());
            let error = legacy.continue_workflow("B", &branch).err().unwrap();
            assert_eq!(
                (error.code.as_str(), error.status),
                ("corrupt-session", 503)
            );
            assert_eq!(bytes(dir.path()), before_continue);
            assert!(legacy.find_input("B").unwrap().is_none());
            assert_eq!(probe.calls.load(Ordering::SeqCst), 1);
            close(legacy_server).await;
        } else {
            let error = restored.err().unwrap();
            assert_eq!(
                (error.code.as_str(), error.status),
                ("corrupt-session", 503)
            );
            assert_eq!(bytes(dir.path()), before);
            close(cold).await;
        }
    }
}
