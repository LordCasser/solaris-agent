//! interactive followUp 的可信提交者：真实接纳入口、同 ID 重试与冷重放。
//!
//! 旧 `submit` 不写该字段。公开投影与模型请求都不带它。

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, Channel, Decision, Error, GenerationChannel, InputQuery,
    InteractiveChannel, MessageQuery, ModelStream, Protocol, ServerOptions, Session, Submission,
    Submitter, define_generation_channel, define_interactive_channel,
};
use tokio::sync::Semaphore;
use uuid::Uuid;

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
    json!({"namespace": "test", "id": "owner"})
}

fn actor(id: &str) -> Submitter {
    Submitter {
        namespace: "people".into(),
        id: id.into(),
    }
}

fn chat() -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Answer briefly.".into(),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn generation() -> Channel {
    define_generation_channel(GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Answer briefly.".into(),
        ..Default::default()
    })
    .unwrap()
    .into()
}

struct Recorder {
    accesses: Mutex<Vec<Value>>,
    deny_read: AtomicBool,
}

impl Recorder {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            accesses: Mutex::new(Vec::new()),
            deny_read: AtomicBool::new(false),
        })
    }

    fn authorize(self: &Arc<Self>) -> Authorize {
        let recorder = Arc::clone(self);
        Arc::new(move |access: &Value| {
            recorder.accesses.lock().unwrap().push(access.clone());
            if access["action"] == "read" && recorder.deny_read.load(Ordering::SeqCst) {
                return Decision::Deny;
            }
            Decision::Allow
        })
    }

    fn accesses(&self) -> Vec<Value> {
        self.accesses.lock().unwrap().clone()
    }
}

struct Hold {
    calls: AtomicUsize,
    requests: Mutex<Vec<Value>>,
    started: Semaphore,
    release: Semaphore,
}

impl Hold {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
            started: Semaphore::new(0),
            release: Semaphore::new(0),
        })
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Protocol for Hold {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.requests.lock().unwrap().push(request);
        self.started.add_permits(1);
        self.release.acquire().await.unwrap().forget();
        let result = json!({"type": "result", "text": "answer", "stop": "stop"});
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

struct Fast {
    calls: AtomicUsize,
}

#[async_trait]
impl Protocol for Fast {
    async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let result = json!({"type": "result", "text": "answer", "stop": "stop"});
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

fn server(
    data_dir: &Path,
    channel: Channel,
    protocol: Arc<dyn Protocol>,
    authorize: Authorize,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![channel],
        providers: vec![provider()],
        authorize,
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    })
    .unwrap()
}

fn changes(data_dir: &Path, channel: &str, session_id: &str) -> Vec<Value> {
    let path = data_dir.join(channel).join(format!("{session_id}.jsonl"));
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .flat_map(|line| {
            let row: Value = serde_json::from_str(line).unwrap();
            row["changes"].as_array().cloned().unwrap_or_default()
        })
        .collect()
}

fn latest_input(rows: &[Value], request_id: &str) -> Value {
    let id = format!("input:{request_id}");
    rows.iter()
        .rev()
        .find(|change| change["id"] == id)
        .unwrap_or_else(|| panic!("missing {id}"))["value"]
        .clone()
}

fn hides_submitter(value: &Value) {
    let text = value.to_string();
    assert!(!text.contains("submitter"), "{text}");
    assert!(!text.contains("people"), "{text}");
}

async fn started(protocol: &Hold) {
    tokio::time::timeout(Duration::from_secs(5), protocol.started.acquire())
        .await
        .expect("model start")
        .expect("permit")
        .forget();
}

#[tokio::test]
async fn new_submitter_is_rejected_before_the_submit_gate() {
    let data_dir = tempfile::tempdir().unwrap();
    let recorder = Recorder::new();
    let owner = server(
        data_dir.path(),
        chat(),
        Arc::new(Fast {
            calls: AtomicUsize::new(0),
        }),
        recorder.authorize(),
    );
    let session = owner
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let before = recorder.accesses().len();
    let invalid_id = session
        .submit_with_submitter("", "hello", None, actor(""))
        .unwrap_err();
    assert_eq!(invalid_id.code, "invalid-request-id");
    assert_eq!(invalid_id.status, 400);
    let invalid = session
        .submit_with_submitter(
            "r1",
            "hello",
            None,
            Submitter {
                namespace: "people".into(),
                id: String::new(),
            },
        )
        .unwrap_err();
    assert_eq!(invalid.code, "invalid-submitter");
    assert_eq!(invalid.status, 400);
    let added = &recorder.accesses()[before..];
    assert!(
        added.iter().all(|access| access["action"] != "submit"),
        "{added:?}"
    );
    owner.close().await;

    let data_dir = tempfile::tempdir().unwrap();
    let recorder = Recorder::new();
    let owner = server(
        data_dir.path(),
        generation(),
        Arc::new(Fast {
            calls: AtomicUsize::new(0),
        }),
        recorder.authorize(),
    );
    let session = owner
        .create_session("gen", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let before = recorder.accesses().len();
    let unsupported = session
        .submit_with_submitter("r1", "hello", None, actor("a"))
        .unwrap_err();
    assert_eq!(unsupported.code, "unsupported-capability");
    assert_eq!(unsupported.status, 400);
    assert!(session.find_input("r1").unwrap().is_none());
    let added = &recorder.accesses()[before..];
    assert!(
        added.iter().all(|access| access.get("submitter").is_none()),
        "{added:?}"
    );
    owner.close().await;
}

#[tokio::test]
async fn trusted_follow_ups_keep_their_own_identity_across_retry_and_recovery() {
    let data_dir = tempfile::tempdir().unwrap();
    let recorder = Recorder::new();
    let protocol = Hold::new();
    let owner = server(
        data_dir.path(),
        chat(),
        Arc::clone(&protocol) as Arc<dyn Protocol>,
        recorder.authorize(),
    );
    let session_id = Uuid::new_v4().to_string();
    let session = owner
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let before = recorder.accesses().len();
    let first = session
        .submit_with_submitter("ra", "from-a", None, actor("a"))
        .unwrap();
    let submit_access = recorder.accesses()[before..]
        .iter()
        .find(|access| access["action"] == "submit")
        .cloned()
        .expect("submit authorization");
    assert_eq!(
        submit_access,
        json!({
            "action": "submit",
            "channel": "chat",
            "sessionId": session_id,
            "principal": principal(),
            "submitter": {"namespace": "people", "id": "a"},
        })
    );
    started(&protocol).await;

    let second = session
        .submit_with_submitter("rb", "from-b", None, actor("b"))
        .unwrap();
    let branch_id = session.view().unwrap()["branch"]["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    let on_branch = session
        .submit_with_submitter(
            "r-branch",
            "on-branch",
            Some(branch_id.as_str()),
            actor("b"),
        )
        .unwrap();
    let stale = session
        .submit_with_submitter("r-stale", "nope", Some("other-branch"), actor("a"))
        .unwrap_err();
    assert_eq!(stale.code, "stale-branch");
    assert_eq!(stale.status, 409);
    let plain = session.submit("rc", "plain").unwrap();

    let rows = changes(data_dir.path(), "chat", &session_id);
    assert_eq!(
        latest_input(&rows, "ra")["submitter"],
        json!({"namespace": "people", "id": "a"})
    );
    assert_eq!(
        latest_input(&rows, "rb")["submitter"],
        json!({"namespace": "people", "id": "b"})
    );
    assert_eq!(latest_input(&rows, "ra")["content"], "from-a");
    assert!(latest_input(&rows, "rc").get("submitter").is_none());
    assert!(rows.iter().all(|change| change["id"] != "input:r-stale"));

    let retry_at = recorder.accesses().len();
    let again = session
        .submit_with_submitter("ra", "changed", None, actor("a"))
        .unwrap();
    assert!(Arc::ptr_eq(&first, &again));
    let conflict = session
        .submit_with_submitter("ra", "changed", None, actor("b"))
        .unwrap_err();
    assert_eq!(conflict.code, "submitter-conflict");
    assert_eq!(conflict.status, 409);
    let old_conflict = session
        .submit_with_submitter("rc", "plain", None, actor("a"))
        .unwrap_err();
    assert_eq!(old_conflict.code, "submitter-conflict");
    let reread = session.submit("ra", "ignored").unwrap();
    assert!(Arc::ptr_eq(&first, &reread));
    let retries = &recorder.accesses()[retry_at..];
    assert!(retries.iter().all(|access| access["action"] == "read"));
    assert!(
        retries
            .iter()
            .all(|access| access.get("submitter").is_none())
    );
    let rows_after = changes(data_dir.path(), "chat", &session_id);
    assert_eq!(latest_input(&rows_after, "ra"), latest_input(&rows, "ra"));
    assert_eq!(latest_input(&rows_after, "rc")["content"], "plain");

    recorder.deny_read.store(true, Ordering::SeqCst);
    let denied = session
        .submit_with_submitter("ra", "from-a", None, actor("b"))
        .unwrap_err();
    assert_eq!(denied.code, "forbidden");
    assert_eq!(denied.status, 403);
    recorder.deny_read.store(false, Ordering::SeqCst);

    hides_submitter(&session.view().unwrap());
    hides_submitter(&session.find_input("ra").unwrap().unwrap());
    hides_submitter(&session.find_input("rb").unwrap().unwrap());
    hides_submitter(&session.list_inputs(InputQuery::default()).unwrap());
    hides_submitter(&session.messages(MessageQuery::default()).unwrap());

    protocol.release.add_permits(4);
    assert_eq!(first.wait().await["status"], "completed");
    assert_eq!(second.wait().await["status"], "completed");
    assert_eq!(on_branch.wait().await["status"], "completed");
    assert_eq!(plain.wait().await["status"], "completed");
    assert_eq!(protocol.calls(), 4);
    let requests = protocol.requests.lock().unwrap().clone();
    for request in &requests {
        hides_submitter(request);
    }
    assert!(!first.wait().await.to_string().contains("submitter"));
    let finished = latest_input(&changes(data_dir.path(), "chat", &session_id), "rb");
    assert_eq!(
        finished["submitter"],
        json!({"namespace": "people", "id": "b"})
    );
    owner.close().await;

    let reopened_protocol = Arc::new(Fast {
        calls: AtomicUsize::new(0),
    });
    let reopened = server(
        data_dir.path(),
        chat(),
        Arc::clone(&reopened_protocol) as Arc<dyn Protocol>,
        Arc::new(|_| Decision::Allow),
    );
    let restored = reopened
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let restored_conflict = restored
        .submit_with_submitter("ra", "from-a", None, actor("b"))
        .unwrap_err();
    assert_eq!(restored_conflict.code, "submitter-conflict");
    let restored_same = restored
        .submit_with_submitter("ra", "from-a", None, actor("a"))
        .unwrap();
    assert_eq!(restored_same.wait().await["status"], "completed");
    let restored_plain = restored.submit("rc", "plain").unwrap();
    assert_eq!(restored_plain.wait().await["status"], "completed");
    let still_missing = restored
        .submit_with_submitter("rc", "plain", None, actor("a"))
        .unwrap_err();
    assert_eq!(still_missing.code, "submitter-conflict");
    hides_submitter(&restored.find_input("ra").unwrap().unwrap());
    assert_eq!(
        latest_input(&changes(data_dir.path(), "chat", &session_id), "ra")["submitter"],
        json!({"namespace": "people", "id": "a"})
    );
    assert_eq!(reopened_protocol.calls.load(Ordering::SeqCst), 0);
    reopened.close().await;
}

#[tokio::test]
async fn reentrant_skill_read_compares_the_submitter() {
    let data_dir = tempfile::tempdir().unwrap();
    let root = data_dir.path().join("skills");
    write_skill(&root, "a/review", "Review the change.");
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Answer briefly.".into(),
        configuration: Some(json!({
            "knowledge": {"directory": root.to_str().unwrap(), "ids": ["a/review"]},
        })),
        ..Default::default()
    })
    .unwrap()
    .into();
    let slot: Arc<Mutex<Option<Arc<Session>>>> = Arc::new(Mutex::new(None));
    let entered = Arc::new(AtomicBool::new(false));
    let inner_result: Arc<Mutex<Option<Result<Arc<Submission>, Error>>>> =
        Arc::new(Mutex::new(None));
    let authorize = {
        let slot = Arc::clone(&slot);
        let entered = Arc::clone(&entered);
        let inner_result = Arc::clone(&inner_result);
        Arc::new(move |access: &Value| {
            let reenter = access["action"] == "read"
                && access.get("sources").is_some()
                && !entered.swap(true, Ordering::SeqCst);
            if reenter {
                let session = slot.lock().unwrap().clone();
                let Some(session) = session else {
                    entered.store(false, Ordering::SeqCst);
                    return Decision::Allow;
                };
                *inner_result.lock().unwrap() =
                    Some(session.submit_with_submitter("r-re", "from-b", None, actor("b")));
            }
            Decision::Allow
        })
    };
    let owner = server(
        data_dir.path(),
        channel,
        Arc::new(Fast {
            calls: AtomicUsize::new(0),
        }),
        authorize,
    );
    let session = owner
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let branch_id = session.view().unwrap()["branch"]["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    session
        .configure(&json!({"knowledge": ["a/review"]}), Some(&branch_id))
        .unwrap();
    *slot.lock().unwrap() = Some(Arc::clone(&session));
    let outer = session
        .submit_with_submitter("r-re", "from-a", None, actor("a"))
        .unwrap_err();
    assert!(entered.load(Ordering::SeqCst));
    assert_eq!(outer.code, "submitter-conflict");
    assert_eq!(outer.status, 409);
    let inner = inner_result.lock().unwrap().take().unwrap().unwrap();
    let rows = changes(data_dir.path(), "chat", session.session_id());
    let record = latest_input(&rows, "r-re");
    assert_eq!(record["content"], "from-b");
    assert_eq!(
        record["submitter"],
        json!({"namespace": "people", "id": "b"})
    );
    assert_eq!(
        rows.iter()
            .filter(|change| change["id"] == "input:r-re")
            .count(),
        1
    );
    let same = session
        .submit_with_submitter("r-re", "from-a", None, actor("b"))
        .unwrap();
    assert!(Arc::ptr_eq(&inner, &same));
    hides_submitter(&session.find_input("r-re").unwrap().unwrap());
    owner.close().await;
}

#[tokio::test]
async fn submit_authorization_reentry_does_not_overwrite_identity() {
    // 外层 A，回调里用 B 接纳同一 ID：冲突，记录保持 B。
    let record = authorization_reentry(Some("a"), Some("b")).await;
    assert_eq!(record["content"], "from-inner");
    assert_eq!(
        record["submitter"],
        json!({"namespace": "people", "id": "b"})
    );

    // 外层不带提交者，回调里写入 B：按原重读交还原句柄，不抹掉 B。
    let record = authorization_reentry(None, Some("b")).await;
    assert_eq!(record["content"], "from-inner");
    assert_eq!(
        record["submitter"],
        json!({"namespace": "people", "id": "b"})
    );

    // 外层 A，回调里走旧 submit：冲突，不把 A 补写到缺字段的记录上。
    let record = authorization_reentry(Some("a"), None).await;
    assert_eq!(record["content"], "from-inner");
    assert!(record.get("submitter").is_none(), "{record}");
}

async fn authorization_reentry(outer: Option<&str>, inner: Option<&str>) -> Value {
    let data_dir = tempfile::tempdir().unwrap();
    let slot: Arc<Mutex<Option<Arc<Session>>>> = Arc::new(Mutex::new(None));
    let entered = Arc::new(AtomicBool::new(false));
    let saved: Arc<Mutex<Option<Result<Arc<Submission>, Error>>>> = Arc::new(Mutex::new(None));
    let outer_id = outer.map(str::to_owned);
    let inner_id = inner.map(str::to_owned);
    let authorize = {
        let slot = Arc::clone(&slot);
        let entered = Arc::clone(&entered);
        let saved = Arc::clone(&saved);
        Arc::new(move |access: &Value| {
            let triggers = access["action"] == "submit"
                && access
                    .get("submitter")
                    .and_then(|value| value["id"].as_str())
                    == outer_id.as_deref();
            if triggers && !entered.swap(true, Ordering::SeqCst) {
                let session = slot.lock().unwrap().clone();
                let Some(session) = session else {
                    entered.store(false, Ordering::SeqCst);
                    return Decision::Allow;
                };
                let admitted = match inner_id.as_deref() {
                    Some(id) => {
                        session.submit_with_submitter("r-re", "from-inner", None, actor(id))
                    }
                    None => session.submit("r-re", "from-inner"),
                };
                *saved.lock().unwrap() = Some(admitted);
            }
            Decision::Allow
        })
    };
    let owner = server(
        data_dir.path(),
        chat(),
        Arc::new(Fast {
            calls: AtomicUsize::new(0),
        }),
        authorize,
    );
    let session_id = Uuid::new_v4().to_string();
    let session = owner
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    *slot.lock().unwrap() = Some(Arc::clone(&session));
    let outcome = match outer {
        Some(id) => session.submit_with_submitter("r-re", "from-outer", None, actor(id)),
        None => session.submit("r-re", "from-outer"),
    };
    assert!(
        entered.load(Ordering::SeqCst),
        "submit authorization did not reenter"
    );
    let inner_handle = saved.lock().unwrap().take().unwrap().unwrap();
    match (outer, inner) {
        (Some(_), Some(id)) => {
            let error = outcome.unwrap_err();
            assert_eq!(error.code, "submitter-conflict");
            assert_eq!(error.status, 409);
            let same = session
                .submit_with_submitter("r-re", "from-outer", None, actor(id))
                .unwrap();
            assert!(Arc::ptr_eq(&inner_handle, &same));
        }
        (None, Some(_)) => {
            let handle = outcome.unwrap();
            assert!(Arc::ptr_eq(&inner_handle, &handle));
        }
        (Some(_), None) => {
            let error = outcome.unwrap_err();
            assert_eq!(error.code, "submitter-conflict");
            assert_eq!(error.status, 409);
            let same = session.submit("r-re", "from-outer").unwrap();
            assert!(Arc::ptr_eq(&inner_handle, &same));
        }
        (None, None) => unreachable!("reentry would recurse"),
    }
    let record = latest_input(&changes(data_dir.path(), "chat", &session_id), "r-re");
    owner.close().await;
    record
}

fn write_skill(root: &Path, relative: &str, text: &str) -> PathBuf {
    let directory = relative
        .split('/')
        .fold(root.to_path_buf(), |path, part| path.join(part));
    std::fs::create_dir_all(&directory).unwrap();
    std::fs::write(directory.join("SKILL.md"), text).unwrap();
    directory
}
