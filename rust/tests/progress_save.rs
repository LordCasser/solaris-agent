//! Explicit save evaluates progress outside both locks and adopts only its original record version.
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, Channel, Clock, Decision, Error, InputQuery, LoopChannel,
    ModelStream, Progress, Protocol, ServerOptions, Session, WorkflowChannel,
    WorkflowConfiguration, WorkflowContext, use_clock,
};
use tokio::sync::{Mutex as AsyncMutex, Semaphore};

const ID: &str = "00000000-0000-4000-8000-000000000017";
const START: i64 = 1_767_261_600_000;
const WAIT: Duration = Duration::from_secs(5);
static SERIAL: AsyncMutex<()> = AsyncMutex::const_new(());
type Hook = Box<dyn FnOnce() + Send>;

struct Probe {
    context: Mutex<Option<WorkflowContext>>,
    session: Mutex<Weak<Session>>,
    entered: Semaphore,
    return_advance: Semaphore,
    progress_calls: AtomicUsize,
    execute_calls: AtomicUsize,
    mode: AtomicUsize,
    hook: Mutex<Option<Hook>>,
    views: Mutex<Vec<Value>>,
    model_started: Semaphore,
    model_release: Semaphore,
    held_model: AtomicUsize,
    model_calls: AtomicUsize,
}
impl Default for Probe {
    fn default() -> Self {
        Self {
            context: Mutex::new(None),
            session: Mutex::new(Weak::new()),
            entered: Semaphore::new(0),
            return_advance: Semaphore::new(0),
            progress_calls: AtomicUsize::new(0),
            execute_calls: AtomicUsize::new(0),
            mode: AtomicUsize::new(0),
            hook: Mutex::new(None),
            views: Mutex::new(vec![]),
            model_started: Semaphore::new(0),
            model_release: Semaphore::new(0),
            held_model: AtomicUsize::new(0),
            model_calls: AtomicUsize::new(0),
        }
    }
}
impl Probe {
    fn context(&self) -> WorkflowContext {
        self.context.lock().unwrap().as_ref().unwrap().clone()
    }
    fn session(&self) -> Arc<Session> {
        self.session.lock().unwrap().upgrade().unwrap()
    }
    fn run_hook(&self) {
        let hook = self.hook.lock().unwrap().take();
        if let Some(hook) = hook {
            unlocked(hook);
        }
    }
    fn progress(self: &Arc<Self>) -> Progress {
        let probe = self.clone();
        Arc::new(move |checkpoint| {
            probe.progress_calls.fetch_add(1, Ordering::SeqCst);
            assert!(checkpoint.get("progress").is_none());
            probe.views.lock().unwrap().push(checkpoint.clone());
            probe.run_hook();
            match probe.mode.load(Ordering::SeqCst) {
                1 => Err(Error::new("host-progress", 422)),
                2 => panic!("progress panic"),
                3 => Ok(json!("x".repeat(1_048_576))),
                4 => Ok(Value::Null),
                5 => Ok(json!(false)),
                6 => Ok(json!(0)),
                _ => Ok(json!({"saved":checkpoint["saved"]})),
            }
        })
    }
    fn advance(self: &Arc<Self>) -> Advance {
        let probe = self.clone();
        Arc::new(move |checkpoint, context| {
            assert!(checkpoint.get("progress").is_none());
            let probe = probe.clone();
            Box::pin(async move {
                *probe.context.lock().unwrap() = Some(context);
                probe.entered.add_permits(1);
                probe.return_advance.acquire().await.unwrap().forget();
                Ok(())
            })
        })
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
        .expect("host callback reentry held a lock or failed");
}
async fn permit(semaphore: &Semaphore) {
    tokio::time::timeout(WAIT, semaphore.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
}
#[async_trait::async_trait]
impl Protocol for Probe {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.model_calls.fetch_add(1, Ordering::SeqCst);
        self.model_started.add_permits(1);
        if self.held_model.load(Ordering::SeqCst) != 0 {
            self.model_release.acquire().await.unwrap().forget();
        }
        let end = request["payload"]["tools"]
            .as_array()
            .is_some_and(|tools| tools.iter().any(|tool| tool["name"] == "end"));
        let result = if end {
            json!({"type":"result","text":"","stop":"tools","toolCalls":[
                {"id":"end","name":"end","arguments":"{\"candidate\":true}"}]})
        } else {
            json!({"type":"result","text":"answer","stop":"stop"})
        };
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}
fn channel(probe: &Arc<Probe>, looped: bool, declared: bool) -> Channel {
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
            end: Some(json!({"type":"object"})),
            ..Default::default()
        }],
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        initial: Arc::new(|_| Ok(json!({"initial":true}))),
        progress: declared.then(|| probe.progress()),
        advance: probe.advance(),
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
            timeout_ms: Some(60_000),
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            initial: flow.initial,
            progress: flow.progress,
            advance: flow.advance,
            read_output: None,
            delegation: None,
        }
        .into()
    } else {
        flow.into()
    }
}
fn server(path: &Path, probe: &Arc<Probe>, looped: bool, declared: bool) -> AgentServer {
    let counted = probe.clone();
    let authorize: Authorize = Arc::new(move |access| {
        if access["action"] == "execute" {
            counted.execute_calls.fetch_add(1, Ordering::SeqCst);
        }
        Decision::Allow
    });
    AgentServer::create(ServerOptions {
        data_dir: path.into(),
        channels: vec![channel(probe, looped, declared)],
        mcp_sources: Vec::new(),
        registered_tools: vec![],
        providers: vec![
            json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1",
            "auth":{"scheme":"bearer","credentialRef":"key"},
            "models":[{"id":"text","contextTokens":8192,"maxOutputTokens":512}]}),
        ],
        authorize,
        resolve_credential: Arc::new(|_, _| Ok("key".into())),
        protocol: Some(probe.clone()),
    })
    .unwrap()
}
async fn open(owner: &AgentServer, probe: &Arc<Probe>) -> Arc<Session> {
    let session = owner
        .create_session("flow", ID, json!({"namespace":"test","id":"owner"}), None)
        .await
        .unwrap();
    *probe.session.lock().unwrap() = Arc::downgrade(&session);
    session
}
async fn start(owner: &AgentServer, probe: &Arc<Probe>) -> Arc<Session> {
    let session = open(owner, probe).await;
    session.submit("first", "body").unwrap();
    permit(&probe.entered).await;
    session
}
fn rows(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path.join("flow").join(format!("{ID}.jsonl")))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}
fn records(path: &Path) -> BTreeMap<String, Value> {
    rows(path)
        .into_iter()
        .flat_map(|row| row["changes"].as_array().unwrap().clone())
        .map(|c| (c["id"].as_str().unwrap().to_owned(), c["value"].clone()))
        .collect()
}
fn workflow(path: &Path) -> Value {
    records(path)["workflow"].clone()
}
/// Fold physically deduplicated direct-cache entries back to their logical value.
///
/// A `responseRef` entry stores no `text`: the canonical
/// `request.result` already carries it (design「物理 workflow.requests 的显式引用项
/// 只省 text」). Reading the physical row directly therefore sees an absent field,
/// while Session keeps delivering the complete logical entry to hosts.
fn logical(saved: &BTreeMap<String, Value>, checkpoint: &Value) -> Value {
    let mut checkpoint = checkpoint.clone();
    for entry in checkpoint["requests"]
        .as_object_mut()
        .into_iter()
        .flat_map(|requests| requests.values_mut())
    {
        let Some(reference) = entry.get("responseRef").and_then(Value::as_str) else {
            continue;
        };
        let result = &saved[&format!("request:{reference}")]["result"];
        let text: String = match result.get("text").and_then(Value::as_str) {
            Some(text) => text.to_owned(),
            None => result["blocks"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|block| block["type"] == "text")
                .filter_map(|block| block["text"].as_str())
                .collect(),
        };
        entry["text"] = json!(text);
    }
    checkpoint
}
fn rejected(result: Result<(), Error>) {
    assert_eq!(result.unwrap_err().code, "invalid-workflow-call");
}
async fn closed(owner: AgentServer, probe: &Probe) {
    tokio::time::timeout(WAIT, owner.close()).await.unwrap();
    probe.context.lock().unwrap().take();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prospective_saved_cache_candidate_and_json_scalars_commit_in_the_same_point_batch() {
    let _serial = SERIAL.lock().await;
    for looped in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let probe = Arc::new(Probe::default());
        let owner = server(dir.path(), &probe, looped, true);
        let session = start(&owner, &probe).await;
        let context = probe.context();
        assert_eq!(
            context
                .request("direct", "probe", Some("question"))
                .await
                .unwrap(),
            "answer"
        );
        assert_eq!(
            context
                .investigate("i", "probe", Some("question"))
                .await
                .unwrap(),
            json!({"candidate":true})
        );
        assert_eq!(
            probe.progress_calls.load(Ordering::SeqCst),
            1,
            "cache/candidate do not evaluate"
        );
        for (index, mode, projected) in
            [(1, 4, Value::Null), (2, 5, json!(false)), (3, 6, json!(0))]
        {
            probe.mode.store(mode, Ordering::SeqCst);
            let before = rows(dir.path()).len();
            let auth = probe.execute_calls.load(Ordering::SeqCst);
            context.save(json!({"phase":index})).unwrap();
            assert_eq!(probe.execute_calls.load(Ordering::SeqCst), auth + 1);
            let after = rows(dir.path());
            assert_eq!(after.len(), before + 1);
            let last = after.last().unwrap();
            let changes = last["changes"].as_array().unwrap();
            let checkpoint = &changes.iter().find(|c| c["id"] == "workflow").unwrap()["value"];
            assert_eq!(checkpoint["progress"], projected);
            assert_eq!(
                checkpoint["saved"][index.to_string()],
                json!({"phase":index})
            );
            let mut ordinary = checkpoint.clone();
            ordinary.as_object_mut().unwrap().remove("progress");
            // The host receives the complete logical checkpoint, so the direct cache keeps
            // its text even though the physical row omits it behind the explicit reference.
            let restored = logical(&records(dir.path()), &ordinary);
            assert_eq!(probe.views.lock().unwrap().last().unwrap(), &restored);
            assert!(ordinary["requests"]["direct"].get("text").is_none());
            assert_eq!(restored["requests"]["direct"]["text"], "answer");
            assert_eq!(
                restored["investigations"]["i"]["candidate"],
                json!({"candidate":true})
            );
            assert_eq!(
                changes
                    .iter()
                    .filter(|c| c["id"].as_str().unwrap().starts_with("point:"))
                    .count(),
                usize::from(!looped)
            );
            assert_eq!(
                session.find_input("first").unwrap().unwrap()["progress"]["details"],
                projected
            );
            assert_eq!(
                session.list_inputs(InputQuery::default()).unwrap()["items"][0]["progress"]["details"],
                projected
            );
        }
        context.finish(json!("done")).unwrap();
        assert_eq!(probe.progress_calls.load(Ordering::SeqCst), 4);
        closed(owner, &probe).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nested_save_wins_and_outer_never_overwrites_or_retries_the_projection() {
    let _serial = SERIAL.lock().await;
    for looped in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let probe = Arc::new(Probe::default());
        let owner = server(dir.path(), &probe, looped, true);
        let session = start(&owner, &probe).await;
        let context = probe.context();
        let inner = context.clone();
        let p = probe.clone();
        let path = dir.path().to_owned();
        *probe.hook.lock().unwrap() = Some(Box::new(move || {
            p.session().view().unwrap();
            p.session().find_input("first").unwrap();
            inner.save(json!("inner")).unwrap();
            assert_eq!(workflow(&path)["saved"], json!({"1":"inner"}));
        }));
        let before = rows(dir.path()).len();
        rejected(context.save(json!("outer")));
        assert_eq!(rows(dir.path()).len(), before + 1);
        assert_eq!(workflow(dir.path())["saved"], json!({"1":"inner"}));
        assert_eq!(
            workflow(dir.path())["progress"],
            json!({"saved":{"1":"inner"}})
        );
        assert_eq!(probe.progress_calls.load(Ordering::SeqCst), 3);
        context.finish(json!("done")).unwrap();
        assert_eq!(
            session.find_input("first").unwrap().unwrap()["progress"]["details"],
            json!({"saved":{"1":"inner"}})
        );
        closed(owner, &probe).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn errors_panic_and_real_journal_rejection_leave_no_half_checkpoint_or_changed_flag() {
    let _serial = SERIAL.lock().await;
    for looped in [false, true] {
        for (mode, code, status) in [
            (1, "host-progress", 422),
            (2, "invalid-progress", 400),
            (3, "record-too-large", 413),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let probe = Arc::new(Probe::default());
            let owner = server(dir.path(), &probe, looped, true);
            let _session = start(&owner, &probe).await;
            let context = probe.context();
            let before = rows(dir.path());
            let basis = workflow(dir.path());
            probe.mode.store(mode, Ordering::SeqCst);
            let error = context.save(json!("rejected")).unwrap_err();
            assert_eq!((error.code.as_str(), error.status), (code, status));
            assert_eq!(rows(dir.path()), before);
            assert_eq!(workflow(dir.path()), basis);
            probe.mode.store(0, Ordering::SeqCst);
            context.save(json!("small")).unwrap();
            assert_eq!(workflow(dir.path())["saved"], json!({"1":"small"}));
            context.finish(json!("done")).unwrap();
            closed(owner, &probe).await;
            // An invocation containing only a rejected save still has no changed phase.
            let dir = tempfile::tempdir().unwrap();
            let probe = Arc::new(Probe::default());
            let owner = server(dir.path(), &probe, looped, true);
            let session = start(&owner, &probe).await;
            probe.mode.store(mode, Ordering::SeqCst);
            probe.context().save(json!("rejected")).unwrap_err();
            probe.return_advance.add_permits(1);
            let result =
                tokio::time::timeout(WAIT, session.submit("first", "body").unwrap().wait())
                    .await
                    .unwrap();
            assert_eq!(
                result,
                json!({"status":"failed","code":"workflow-no-progress"})
            );
            closed(owner, &probe).await;
            drop(session);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finish_cancel_close_and_investigation_reentry_revoke_outer_save() {
    let _serial = SERIAL.lock().await;
    for action in ["finish", "cancel", "close", "investigate"] {
        let dir = tempfile::tempdir().unwrap();
        let probe = Arc::new(Probe::default());
        let owner = Arc::new(Mutex::new(Some(server(dir.path(), &probe, false, true))));
        let session = start(owner.lock().unwrap().as_ref().unwrap(), &probe).await;
        let closing = owner.clone();
        let context = probe.context();
        let inner = context.clone();
        let s = session.clone();
        let p = probe.clone();
        let captured = Arc::new(Mutex::new(vec![]));
        let saved = captured.clone();
        let path = dir.path().to_owned();
        *probe.hook.lock().unwrap() = Some(Box::new(move || {
            match action {
                "finish" => inner.finish(json!("callback")).unwrap(),
                "cancel" => {
                    tokio::runtime::Handle::current()
                        .block_on(s.cancel(Default::default()))
                        .unwrap();
                }
                "close" => {
                    tokio::runtime::Handle::current()
                        .block_on(closing.lock().unwrap().take().unwrap().close());
                }
                "investigate" => {
                    p.held_model.store(1, Ordering::SeqCst);
                    tokio::spawn(async move {
                        inner.investigate("pending", "probe", Some("held")).await
                    });
                    tokio::runtime::Handle::current().block_on(permit(&p.model_started));
                    let auth = p.execute_calls.load(Ordering::SeqCst);
                    rejected(p.context().save(json!("active")));
                    assert_eq!(
                        p.execute_calls.load(Ordering::SeqCst),
                        auth,
                        "initial gate rejects before execute"
                    );
                }
                _ => unreachable!(),
            }
            *saved.lock().unwrap() = rows(&path);
        }));
        rejected(context.save(json!("outer")));
        assert_eq!(rows(dir.path()), *captured.lock().unwrap());
        assert_eq!(workflow(dir.path())["saved"], json!({}));
        let owner = owner.lock().unwrap().take();
        if let Some(owner) = owner {
            closed(owner, &probe).await;
        } else {
            probe.context.lock().unwrap().take();
        }
    }
}

struct Time {
    now: Arc<AtomicI64>,
    trap: Arc<Mutex<Option<Hook>>>,
    skip: Arc<AtomicUsize>,
    previous: Arc<Clock>,
    timers: Arc<Mutex<Vec<(Arc<AtomicBool>, Hook)>>>,
}
impl Time {
    fn install() -> Self {
        let now = Arc::new(AtomicI64::new(START));
        let trap: Arc<Mutex<Option<Hook>>> = Arc::default();
        let read = now.clone();
        let hooks = trap.clone();
        let skip = Arc::new(AtomicUsize::new(0));
        let countdown = skip.clone();
        let timers: Arc<Mutex<Vec<(Arc<AtomicBool>, Hook)>>> = Arc::default();
        let armed = timers.clone();
        let previous = use_clock(Arc::new(Clock::new(
            move || {
                let hook = {
                    let mut hook = hooks.lock().unwrap();
                    if hook.is_some() && countdown.load(Ordering::SeqCst) > 0 {
                        countdown.fetch_sub(1, Ordering::SeqCst);
                        None
                    } else {
                        hook.take()
                    }
                };
                if let Some(hook) = hook {
                    unlocked(hook);
                }
                read.load(Ordering::SeqCst)
            },
            move |_, wake| {
                let cancelled = Arc::new(AtomicBool::new(false));
                armed.lock().unwrap().push((cancelled.clone(), wake));
                Box::new(move || cancelled.store(true, Ordering::SeqCst))
            },
        )));
        Self {
            now,
            trap,
            skip,
            previous,
            timers,
        }
    }
    fn take(&self) -> Hook {
        let mut timers = self.timers.lock().unwrap();
        let position = timers
            .iter()
            .rposition(|(cancelled, _)| !cancelled.load(Ordering::SeqCst))
            .unwrap();
        timers.remove(position).1
    }
}
impl Drop for Time {
    fn drop(&mut self) {
        use_clock(self.previous.clone());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deadline_and_final_clock_reentry_are_checked_after_progress_with_both_locks_released() {
    let _serial = SERIAL.lock().await;
    for deadline in [false, true] {
        let clock = Time::install();
        let dir = tempfile::tempdir().unwrap();
        let probe = Arc::new(Probe::default());
        let owner = server(dir.path(), &probe, deadline, true);
        start(&owner, &probe).await;
        let context = probe.context();
        let trap = clock.trap.clone();
        let inner = context.clone();
        let at = clock.now.clone();
        *probe.hook.lock().unwrap() = Some(Box::new(move || {
            if deadline {
                at.store(START + 60_001, Ordering::SeqCst);
            } else {
                *trap.lock().unwrap() =
                    Some(Box::new(move || inner.save(json!("clock inner")).unwrap()));
            }
        }));
        let before = rows(dir.path()).len();
        let error = context.save(json!("outer")).unwrap_err();
        assert_eq!(
            error.code,
            if deadline {
                "deadline"
            } else {
                "invalid-workflow-call"
            }
        );
        assert_eq!(rows(dir.path()).len(), before + usize::from(!deadline));
        assert_eq!(
            workflow(dir.path())["saved"],
            if deadline {
                json!({})
            } else {
                json!({"1":"clock inner"})
            }
        );
        closed(owner, &probe).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unrelated_pending_direct_request_batches_do_not_invalidate_the_workflow_basis() {
    let _serial = SERIAL.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let probe = Arc::new(Probe::default());
    let owner = server(dir.path(), &probe, false, true);
    start(&owner, &probe).await;
    let context = probe.context();
    let inner = context.clone();
    let p = probe.clone();
    let request = Arc::new(Mutex::new(None));
    let task = request.clone();
    *probe.hook.lock().unwrap() = Some(Box::new(move || {
        p.held_model.store(1, Ordering::SeqCst);
        *task.lock().unwrap() = Some(tokio::spawn(async move {
            inner.request("pending", "probe", Some("held")).await
        }));
        tokio::runtime::Handle::current().block_on(permit(&p.model_started));
    }));
    let before = rows(dir.path()).len();
    context.save(json!("outer")).unwrap();
    assert!(
        rows(dir.path()).len() > before + 1,
        "request and pending attempt really appended"
    );
    assert_eq!(workflow(dir.path())["saved"], json!({"1":"outer"}));
    probe.model_release.add_permits(1);
    let task = request.lock().unwrap().take().unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, task)
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        "answer"
    );
    assert_eq!(
        workflow(dir.path())["progress"],
        json!({"saved":{"1":"outer"}})
    );
    context.finish(json!("done")).unwrap();
    closed(owner, &probe).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_cache_commit_rejects_the_old_projection_instead_of_overwriting_it() {
    let _serial = SERIAL.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let probe = Arc::new(Probe::default());
    let owner = server(dir.path(), &probe, false, true);
    start(&owner, &probe).await;
    let context = probe.context();
    let request_context = context.clone();
    probe.held_model.store(1, Ordering::SeqCst);
    let request =
        tokio::spawn(async move { request_context.request("new", "probe", Some("held")).await });
    permit(&probe.model_started).await;
    let p = probe.clone();
    let runtime = tokio::runtime::Handle::current();
    *probe.hook.lock().unwrap() = Some(Box::new(move || {
        p.model_release.add_permits(1);
        assert_eq!(
            runtime.block_on(async {
                tokio::time::timeout(WAIT, request)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap()
            }),
            "answer"
        );
    }));
    rejected(context.save(json!("outer")));
    let saved = records(dir.path());
    assert_eq!(workflow(dir.path())["saved"], json!({}));
    // Physical row omits the text behind the explicit reference; the logical value keeps it.
    assert!(saved["workflow"]["requests"]["new"].get("text").is_none());
    assert_eq!(
        logical(&saved, &saved["workflow"])["requests"]["new"]["text"],
        "answer"
    );
    assert_eq!(workflow(dir.path())["progress"], json!({"saved":{}}));
    context.save(json!("fresh")).unwrap();
    assert_eq!(
        probe.views.lock().unwrap().last().unwrap()["requests"]["new"]["text"],
        "answer"
    );
    context.finish(json!("done")).unwrap();
    closed(owner, &probe).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn loop_old_input_find_and_list_keep_saved_details_after_the_next_round_saves() {
    let _serial = SERIAL.lock().await;
    let clock = Time::install();
    let dir = tempfile::tempdir().unwrap();
    let probe = Arc::new(Probe::default());
    let owner = server(dir.path(), &probe, true, true);
    let session = start(&owner, &probe).await;
    probe.context().save(json!("first saved")).unwrap();
    probe.context().finish(json!("first done")).unwrap();
    assert_eq!(session.view().unwrap()["loop"]["status"], "waiting");
    clock.now.store(START + 3_600_000, Ordering::SeqCst);
    clock.take()();
    permit(&probe.entered).await;
    let second = format!("loop-{}", START + 3_600_000);
    assert_eq!(
        session.find_input("first").unwrap().unwrap()["progress"]["details"],
        json!({"saved":{"1":"first saved"}})
    );
    assert_eq!(
        probe.views.lock().unwrap().last().unwrap()["saved"],
        json!({})
    );
    probe.context().save(json!("second saved")).unwrap();
    probe.context().finish(json!("second done")).unwrap();
    let page = session.list_inputs(InputQuery::default()).unwrap();
    assert_eq!(page["items"][0]["requestId"], "first");
    assert_eq!(
        page["items"][0]["progress"]["details"],
        json!({"saved":{"1":"first saved"}})
    );
    assert_eq!(page["items"][1]["requestId"], second);
    assert_eq!(
        page["items"][1]["progress"]["details"],
        json!({"saved":{"1":"second saved"}})
    );
    assert_eq!(
        session.find_input(&second).unwrap().unwrap()["progress"]["details"],
        json!({"saved":{"1":"second saved"}})
    );
    assert_eq!(probe.progress_calls.load(Ordering::SeqCst), 4);
    closed(owner, &probe).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cold_recovery_and_continuation_inherit_progress_until_a_new_legal_save() {
    let _serial = SERIAL.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let probe = Arc::new(Probe::default());
    let owner = server(dir.path(), &probe, false, true);
    start(&owner, &probe).await;
    probe.context().save(json!("before cold")).unwrap();
    closed(owner, &probe).await;
    let owner = server(dir.path(), &probe, false, true);
    let session = open(&owner, &probe).await;
    assert_eq!(
        session.find_input("first").unwrap().unwrap()["progress"]["details"],
        json!({"saved":{"1":"before cold"}})
    );
    assert_eq!(probe.progress_calls.load(Ordering::SeqCst), 2);
    assert!(session.recover().unwrap());
    permit(&probe.entered).await;
    assert_eq!(probe.progress_calls.load(Ordering::SeqCst), 2);
    probe.context().save(json!("after recover")).unwrap();
    probe.context().finish(json!("done")).unwrap();
    let points = session.safe_points(None, None, None).unwrap();
    let point = points["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["kind"] == "workflow-checkpoint")
        .unwrap();
    let receipt = session
        .rewind(
            "fork",
            point["pointId"].as_str().unwrap(),
            points["branch"]["branchId"].as_str().unwrap(),
            points["branch"]["head"].as_str().unwrap(),
        )
        .unwrap();
    session
        .continue_workflow("continued", receipt["branch"]["branchId"].as_str().unwrap())
        .unwrap();
    permit(&probe.entered).await;
    assert_eq!(probe.progress_calls.load(Ordering::SeqCst), 3);
    assert_eq!(
        session.find_input("continued").unwrap().unwrap()["progress"]["details"],
        json!({"saved":{"1":"before cold"}})
    );
    probe.context().save(json!("continuation save")).unwrap();
    let callback = probe.views.lock().unwrap().last().unwrap().clone();
    assert_eq!(
        callback["saved"],
        json!({"1":"before cold","2":"continuation save"})
    );
    assert_eq!(
        uuid::Uuid::parse_str(callback["scope"].as_str().unwrap())
            .unwrap()
            .to_string(),
        callback["scope"]
    );
    probe.context().finish(json!("done")).unwrap();
    assert_eq!(
        session.find_input("first").unwrap().unwrap()["progress"]["details"],
        json!({"saved":{"1":"before cold","2":"after recover"}})
    );
    assert_eq!(
        session.find_input("continued").unwrap().unwrap()["progress"]["details"],
        json!({"saved":{"1":"before cold","2":"continuation save"}})
    );
    assert_eq!(probe.progress_calls.load(Ordering::SeqCst), 4);
    closed(owner, &probe).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn undeclared_progress_keeps_latest_merge_when_the_last_clock_reenters_save() {
    let _serial = SERIAL.lock().await;
    let clock = Time::install();
    let dir = tempfile::tempdir().unwrap();
    let probe = Arc::new(Probe::default());
    let owner = server(dir.path(), &probe, false, false);
    start(&owner, &probe).await;
    let context = probe.context();
    let inner = context.clone();
    clock.skip.store(1, Ordering::SeqCst);
    *clock.trap.lock().unwrap() = Some(Box::new(move || inner.save(json!("inner")).unwrap()));
    // Skip the qualification Clock read, then reenter at the original final save read.
    context.save(json!("outer")).unwrap();
    assert_eq!(
        workflow(dir.path())["saved"],
        json!({"1":"inner","2":"outer"})
    );
    assert!(workflow(dir.path()).get("progress").is_none());
    assert_eq!(probe.progress_calls.load(Ordering::SeqCst), 0);
    context.finish(json!("done")).unwrap();
    closed(owner, &probe).await;
}
