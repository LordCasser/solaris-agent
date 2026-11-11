//! D4：skills 目录只在新 session 初始化扫描一次，正文留在私有快照。
//!
//! 对齐 `python/tests/test_skills.py`。公开 configuration、journal、活动观察
//! 都不带正文或目录；发送时才把选中正文附到协议消息副本。

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures_util::StreamExt;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, Decision, InteractiveChannel, ModelStream, Protocol, ServerOptions,
    Session, WatchQuery, define_interactive_channel,
};
use uuid::Uuid;

const SHOWN: &str = "SKILLBODY_SHOWN_7f3a";
const HIDDEN: &str = "SKILLBODY_HIDDEN_91c2";
const ORIGINAL: &str = "SKILLBODY_ORIGINAL_aa01";
const UPDATED: &str = "SKILLBODY_UPDATED_bb02";
const EXTRA: &str = "SKILLBODY_EXTRA_cc03";
const LINKED: &str = "SKILLBODY_LINKED_SHOULD_SKIP";
const IGNORED: &str = "NOTES_SECRET_NOT_A_SKILL";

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

fn write_skill(root: &Path, relative: &str, text: &str) -> PathBuf {
    let directory = relative
        .split('/')
        .fold(root.to_path_buf(), |path, part| path.join(part));
    std::fs::create_dir_all(&directory).unwrap();
    std::fs::write(directory.join("SKILL.md"), text).unwrap();
    directory
}

fn channel(root: &Path, ids: Option<Vec<&str>>, omit_ids: bool) -> InteractiveChannel {
    let mut knowledge = json!({"directory": root.to_str().unwrap()});
    if !omit_ids {
        let ids = ids.unwrap_or_else(|| vec!["b/review", "a/review"]);
        knowledge["ids"] = json!(ids);
    }
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        max_output_tokens: Some(32),
        configuration: Some(json!({"knowledge": knowledge})),
        ..Default::default()
    })
    .unwrap()
}

struct Gate {
    actions: Mutex<Vec<Value>>,
    reads: Mutex<HashMap<String, Decision>>,
}

impl Gate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            actions: Mutex::new(Vec::new()),
            reads: Mutex::new(HashMap::new()),
        })
    }

    fn authorize(self: &Arc<Self>) -> Authorize {
        let gate = Arc::clone(self);
        Arc::new(move |access: &Value| {
            gate.actions.lock().unwrap().push(access.clone());
            if access["action"] == "read" {
                if let Some(sources) = access.get("sources") {
                    let key = sources.to_string();
                    if let Some(decision) = gate.reads.lock().unwrap().get(&key) {
                        return match decision {
                            Decision::Allow => Decision::Allow,
                            Decision::Deny => Decision::Deny,
                            Decision::Unknown => Decision::Unknown,
                        };
                    }
                }
            }
            Decision::Allow
        })
    }

    fn clear(&self) {
        self.actions.lock().unwrap().clear();
    }

    fn actions(&self) -> Vec<Value> {
        self.actions.lock().unwrap().clone()
    }
}

struct Recording {
    requests: Mutex<Vec<Value>>,
}

impl Recording {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            requests: Mutex::new(Vec::new()),
        })
    }

    fn payload(&self) -> Value {
        self.requests.lock().unwrap().last().unwrap()["payload"].clone()
    }
}

#[async_trait]
impl Protocol for Recording {
    async fn stream(&self, request: Value) -> Result<ModelStream, solaris_agent::Error> {
        self.requests.lock().unwrap().push(request);
        let result = json!({"type": "result", "text": "ok", "stop": "stop"});
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

struct Harness {
    data_dir: PathBuf,
    skills: PathBuf,
    server: AgentServer,
    protocol: Arc<Recording>,
    gate: Arc<Gate>,
    channel: InteractiveChannel,
}

impl Harness {
    fn open(channel: InteractiveChannel) -> Self {
        let root = tempfile::tempdir().unwrap().keep();
        let data_dir = root.join("data");
        let skills = root.join("skills");
        std::fs::create_dir_all(&skills).unwrap();
        let gate = Gate::new();
        let protocol = Recording::new();
        let server = serve(
            &data_dir,
            channel.clone(),
            protocol.clone(),
            gate.authorize(),
        );
        Self {
            data_dir,
            skills,
            server,
            protocol,
            gate,
            channel,
        }
    }

    async fn replace(&mut self, channel: InteractiveChannel) {
        let protocol = Recording::new();
        let gate = Arc::clone(&self.gate);
        let data_dir = self.data_dir.clone();
        let old = std::mem::replace(&mut self.server, idle_server());
        old.close().await;
        self.protocol = protocol.clone();
        self.channel = channel.clone();
        self.server = serve(&data_dir, channel, protocol, gate.authorize());
    }

    async fn create(&self) -> Arc<Session> {
        self.server
            .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
            .await
            .unwrap()
    }
}

fn idle_server() -> AgentServer {
    let directory = tempfile::tempdir().unwrap().keep();
    serve(
        &directory,
        channel(Path::new("/nowhere"), Some(vec![]), true),
        Recording::new(),
        Arc::new(|_| Decision::Allow),
    )
}

fn serve(
    data_dir: &Path,
    channel: InteractiveChannel,
    protocol: Arc<Recording>,
    authorize: Authorize,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![provider()],
        authorize,
        resolve_credential: Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into())),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    })
    .unwrap()
}

fn journal_path(data_dir: &Path, session_id: &str) -> PathBuf {
    data_dir.join("chat").join(format!("{session_id}.jsonl"))
}

fn snapshot_path(data_dir: &Path, session_id: &str) -> PathBuf {
    data_dir.join("chat").join(format!("{session_id}.skills"))
}

fn error_of<T>(result: Result<T, solaris_agent::Error>) -> (String, u16) {
    match result {
        Ok(_) => panic!("expected an error"),
        Err(error) => (error.code, error.status),
    }
}

#[tokio::test]
async fn scan_projects_ids_and_hides_bodies() {
    let mut harness = Harness::open(channel(Path::new("/unused"), None, false));
    write_skill(&harness.skills, "a/review", SHOWN);
    write_skill(&harness.skills, "b/review", HIDDEN);
    write_skill(&harness.skills, "extra", EXTRA);
    std::fs::write(
        harness.skills.join("a").join("review").join("notes.md"),
        IGNORED,
    )
    .unwrap();
    harness.replace(channel(&harness.skills, None, false)).await;
    let session = harness.create().await;
    let view = session.configuration().unwrap();
    assert_eq!(
        view["options"]["knowledge"],
        json!(["b/review", "a/review"])
    );
    assert_eq!(view["values"]["knowledge"], json!([]));
    let rendered = serde_json::to_string(&view).unwrap();
    for secret in [
        SHOWN,
        HIDDEN,
        EXTRA,
        IGNORED,
        harness.skills.to_str().unwrap(),
    ] {
        assert!(!rendered.contains(secret), "{secret} leaked into the view");
    }
    assert!(!rendered.contains("directory"));
    let saved =
        std::fs::read_to_string(snapshot_path(&harness.data_dir, session.session_id())).unwrap();
    assert!(saved.contains(SHOWN) && saved.contains(HIDDEN));
    assert!(!saved.contains(EXTRA) && !saved.contains(IGNORED));
    let journal = std::fs::read(journal_path(&harness.data_dir, session.session_id())).unwrap();
    assert!(
        !journal
            .windows(SHOWN.len())
            .any(|window| window == SHOWN.as_bytes())
    );
    let snapshot = snapshot_path(&harness.data_dir, session.session_id());
    harness
        .server
        .delete_session("chat", session.session_id())
        .unwrap();
    assert!(
        !snapshot.exists(),
        "deleting the session removes the snapshot"
    );

    harness.replace(channel(&harness.skills, None, true)).await;
    let opened = harness.create().await;
    assert_eq!(
        opened.configuration().unwrap()["options"]["knowledge"],
        json!(["a/review", "b/review", "extra"])
    );
    harness.server.close().await;
}

#[tokio::test]
async fn layout_rejection_and_symlink_skip() {
    let mut harness = Harness::open(channel(Path::new("/unused"), Some(vec![]), true));
    let missing = harness.skills.join("absent");
    let defined = channel(&missing, Some(vec!["a/review"]), false);
    assert!(defined.configuration.is_some());
    harness.replace(defined).await;
    let (code, status) = error_of(
        harness
            .server
            .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
            .await,
    );
    assert_eq!((code.as_str(), status), ("invalid-configuration", 400));

    write_skill(&harness.skills, "real", "REAL_BODY");
    std::os::unix::fs::symlink(harness.skills.join("real"), harness.skills.join("alias")).unwrap();
    let linked = harness.skills.join("linked");
    std::fs::create_dir_all(&linked).unwrap();
    std::os::unix::fs::symlink(
        harness.skills.join("real").join("SKILL.md"),
        linked.join("SKILL.md"),
    )
    .unwrap();
    std::os::unix::fs::symlink(
        harness.skills.join("real").join("SKILL.md"),
        harness.skills.join("SKILL.md"),
    )
    .unwrap();
    harness.replace(channel(&harness.skills, None, true)).await;
    let found = harness.create().await;
    assert_eq!(
        found.configuration().unwrap()["options"]["knowledge"],
        json!(["real"])
    );
    let saved =
        std::fs::read_to_string(snapshot_path(&harness.data_dir, found.session_id())).unwrap();
    assert!(!saved.contains(LINKED));

    let rooted = harness.skills.join("../rooted");
    std::fs::create_dir_all(&rooted).unwrap();
    std::fs::write(rooted.join("SKILL.md"), "ROOT_SKILL_BODY").unwrap();
    write_skill(&rooted, "real", "REAL_BODY");
    harness.replace(channel(&rooted, None, true)).await;
    let (code, _) = error_of(
        harness
            .server
            .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
            .await,
    );
    assert_eq!(code, "invalid-configuration");
    let leaked = walk_contains(&harness.data_dir, b"ROOT_SKILL_BODY");
    assert!(!leaked, "a rejected root skill must not be stored");

    let broken = harness.data_dir.join("../broken");
    let target = broken.join("bad");
    std::fs::create_dir_all(&target).unwrap();
    std::fs::write(target.join("SKILL.md"), [0xff, 0xfe, b' ', b'x']).unwrap();
    harness.replace(channel(&broken, None, true)).await;
    let (code, _) = error_of(
        harness
            .server
            .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
            .await,
    );
    assert_eq!(code, "invalid-configuration");

    let nested = harness.data_dir.join("../nested");
    std::fs::create_dir_all(nested.join("odd").join("SKILL.md")).unwrap();
    harness.replace(channel(&nested, None, true)).await;
    let (code, _) = error_of(
        harness
            .server
            .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
            .await,
    );
    assert_eq!(code, "invalid-configuration");

    let only_link = harness.data_dir.join("../only-link");
    write_skill(&only_link, "real", "REAL_BODY");
    std::os::unix::fs::symlink(only_link.join("real"), only_link.join("alias")).unwrap();
    harness
        .replace(channel(&only_link, Some(vec!["alias"]), false))
        .await;
    let (code, _) = error_of(
        harness
            .server
            .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
            .await,
    );
    assert_eq!(code, "invalid-configuration");
    harness.server.close().await;
}

fn walk_contains(root: &Path, needle: &[u8]) -> bool {
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        let Ok(entries) = std::fs::read_dir(&directory) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                pending.push(path);
                continue;
            }
            if std::fs::read(&path)
                .unwrap_or_default()
                .windows(needle.len())
                .any(|window| window == needle)
            {
                return true;
            }
        }
    }
    false
}

#[tokio::test]
async fn open_recover_and_rebind_keep_the_snapshot() {
    let mut harness = Harness::open(channel(Path::new("/unused"), None, false));
    write_skill(&harness.skills, "a/review", ORIGINAL);
    write_skill(&harness.skills, "b/review", HIDDEN);
    harness.replace(channel(&harness.skills, None, false)).await;
    let session = harness.create().await;
    let branch_id = session.configuration().unwrap()["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    session
        .configure(&json!({"knowledge": ["a/review"]}), Some(&branch_id))
        .unwrap();
    let first = session.submit("first", "question").unwrap();
    assert_eq!(
        first.wait().await,
        json!({"status": "completed", "output": "ok"})
    );
    assert!(payload_text(&harness).contains(ORIGINAL));

    write_skill(&harness.skills, "a/review", UPDATED);
    let again = session.submit("again", "more").unwrap();
    assert_eq!(
        again.wait().await,
        json!({"status": "completed", "output": "ok"})
    );
    let sent = payload_text(&harness);
    assert!(sent.contains(ORIGINAL) && !sent.contains(UPDATED));

    let other = harness
        .server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let other_branch = other.configuration().unwrap()["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    other
        .configure(&json!({"knowledge": ["a/review"]}), Some(&other_branch))
        .unwrap();
    let fresh = other.submit("fresh", "question").unwrap();
    assert_eq!(
        fresh.wait().await,
        json!({"status": "completed", "output": "ok"})
    );
    assert!(payload_text(&harness).contains(UPDATED));

    let session_id = session.session_id().to_owned();
    let declared = harness.channel.clone();
    harness.server.close().await;
    std::fs::rename(
        &harness.skills,
        harness.skills.with_file_name("skills-removed"),
    )
    .unwrap();
    harness.protocol = Recording::new();
    harness.server = serve(
        &harness.data_dir,
        declared,
        harness.protocol.clone(),
        harness.gate.authorize(),
    );
    let restored = harness
        .server
        .open_session("chat", &session_id, principal())
        .await
        .unwrap();
    assert!(!restored.recover().unwrap());
    let head = restored.view().unwrap()["branch"].clone();
    let available = restored.view().unwrap()["implementation"]["availableHash"]
        .as_str()
        .unwrap()
        .to_owned();
    harness
        .server
        .rebind_session("chat", &session_id, &head, &available)
        .unwrap();
    let branch_id = restored.configuration().unwrap()["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    restored
        .configure(&json!({"knowledge": ["a/review"]}), Some(&branch_id))
        .unwrap();
    let kept = restored.submit("kept", "after").unwrap();
    assert_eq!(
        kept.wait().await,
        json!({"status": "completed", "output": "ok"})
    );
    let sent = payload_text(&harness);
    assert!(sent.contains(ORIGINAL) && !sent.contains(UPDATED));
    let (code, _) = error_of(
        harness
            .server
            .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
            .await,
    );
    assert_eq!(code, "invalid-configuration");
    harness.server.close().await;
}

fn payload_text(harness: &Harness) -> String {
    serde_json::to_string(&harness.protocol.payload()["messages"]).unwrap()
}

#[tokio::test]
async fn selected_skill_is_a_source_and_injected_on_send() {
    let mut harness = Harness::open(channel(Path::new("/unused"), None, false));
    write_skill(&harness.skills, "a/review", SHOWN);
    write_skill(&harness.skills, "b/review", HIDDEN);
    std::fs::write(
        harness.skills.join("a").join("review").join("notes.md"),
        IGNORED,
    )
    .unwrap();
    harness.replace(channel(&harness.skills, None, false)).await;
    let session = harness.create().await;
    let branch_id = session.configuration().unwrap()["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    session
        .configure(&json!({"knowledge": ["a/review"]}), Some(&branch_id))
        .unwrap();
    let submitted = session.submit("use", "question").unwrap();
    let mut observer = session
        .watch(WatchQuery {
            request_id: Some("use"),
            conversation_id: None,
        })
        .unwrap();
    assert_eq!(
        submitted.wait().await,
        json!({"status": "completed", "output": "ok"})
    );
    let frozen = frozen_answer(&harness.data_dir, session.session_id());
    assert_eq!(frozen["sources"], json!(["skill:a/review"]));
    assert!(
        !serde_json::to_string(&frozen["messages"])
            .unwrap()
            .contains(SHOWN)
    );
    let payload = harness.protocol.payload();
    assert!(
        payload["messages"][0]["content"]
            .as_str()
            .unwrap()
            .contains("Chat briefly.")
    );
    let joined = serde_json::to_string(&payload["messages"]).unwrap();
    assert!(joined.contains(SHOWN) && joined.contains("skill:a/review"));
    assert!(!joined.contains(HIDDEN) && !joined.contains(IGNORED));
    let journal = std::fs::read(journal_path(&harness.data_dir, session.session_id())).unwrap();
    assert!(
        !journal
            .windows(SHOWN.len())
            .any(|window| window == SHOWN.as_bytes())
    );
    assert!(
        !journal
            .windows(HIDDEN.len())
            .any(|window| window == HIDDEN.as_bytes())
    );
    let events = collect(&mut observer).await;
    let rendered = serde_json::to_string(&events).unwrap();
    assert!(!rendered.contains(SHOWN) && !rendered.contains(HIDDEN));
    harness.server.close().await;
}

async fn collect(observer: &mut solaris_agent::WatchStream) -> Vec<Value> {
    let mut events = Vec::new();
    let collect = async {
        while let Some(event) = observer.next().await {
            let event = event.unwrap();
            let done = event["type"] == "result";
            events.push(event);
            if done {
                break;
            }
        }
        events
    };
    tokio::time::timeout(std::time::Duration::from_secs(2), collect)
        .await
        .unwrap_or_else(|_| Vec::new())
}

fn frozen_answer(data_dir: &Path, session_id: &str) -> Value {
    let lines =
        String::from_utf8(std::fs::read(journal_path(data_dir, session_id)).unwrap()).unwrap();
    for line in lines.lines() {
        let batch: Value = serde_json::from_str(line).unwrap();
        for change in batch["changes"].as_array().into_iter().flatten() {
            if change["value"]["purpose"] == "answer" {
                return change["value"].clone();
            }
        }
    }
    panic!("no frozen answer");
}

#[tokio::test]
async fn unselected_skill_needs_no_read_permission() {
    let mut harness = Harness::open(channel(Path::new("/unused"), None, false));
    write_skill(&harness.skills, "a/review", SHOWN);
    write_skill(&harness.skills, "b/review", HIDDEN);
    harness
        .gate
        .reads
        .lock()
        .unwrap()
        .insert(json!(["skill:b/review"]).to_string(), Decision::Deny);
    harness.replace(channel(&harness.skills, None, false)).await;
    let session = harness.create().await;
    let branch_id = session.configuration().unwrap()["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    harness.gate.clear();
    let plain = session.submit("plain", "question").unwrap();
    assert_eq!(
        plain.wait().await,
        json!({"status": "completed", "output": "ok"})
    );
    assert!(!harness.gate.actions().iter().any(|item| {
        item["action"] == "read"
            && item
                .get("sources")
                .and_then(Value::as_array)
                .is_some_and(|sources| {
                    sources.iter().any(|source| {
                        source
                            .as_str()
                            .is_some_and(|source| source.contains("skill:"))
                    })
                })
    }));

    harness.gate.clear();
    session
        .configure(&json!({"knowledge": ["a/review"]}), Some(&branch_id))
        .unwrap();
    let configured: Vec<Value> = harness
        .gate
        .actions()
        .into_iter()
        .filter(|item| item["action"] == "configure" && item.get("sources").is_some())
        .collect();
    assert_eq!(
        configured,
        vec![json!({
            "action": "configure",
            "channel": "chat",
            "sessionId": session.session_id(),
            "principal": principal(),
            "sources": ["skill:a/review"],
        })]
    );
    harness.gate.clear();
    let chosen = session.submit("chosen", "next").unwrap();
    assert_eq!(
        chosen.wait().await,
        json!({"status": "completed", "output": "ok"})
    );
    let reads: Vec<Value> = harness
        .gate
        .actions()
        .into_iter()
        .filter(|item| item["action"] == "read" && item.get("sources").is_some())
        .map(|item| item["sources"].clone())
        .collect();
    assert!(!reads.is_empty());
    assert!(reads.iter().all(|item| item == &json!(["skill:a/review"])));

    session
        .configure(&json!({"knowledge": ["b/review"]}), Some(&branch_id))
        .unwrap();
    let before = std::fs::read(journal_path(&harness.data_dir, session.session_id())).unwrap();
    harness.gate.clear();
    let (code, status) = error_of(session.submit("denied", "no"));
    assert_eq!((code.as_str(), status), ("forbidden", 403));
    assert_eq!(
        std::fs::read(journal_path(&harness.data_dir, session.session_id())).unwrap(),
        before
    );
    let denied: Vec<Value> = harness
        .gate
        .actions()
        .into_iter()
        .filter(|item| item["action"] == "read" && item.get("sources").is_some())
        .collect();
    assert_eq!(denied.last().unwrap()["sources"], json!(["skill:b/review"]));
    assert!(
        !serde_json::to_string(&denied)
            .unwrap()
            .contains("skill:a/review")
    );

    harness
        .gate
        .reads
        .lock()
        .unwrap()
        .insert(json!(["skill:b/review"]).to_string(), Decision::Unknown);
    harness.gate.clear();
    let (code, status) = error_of(session.submit("unknown", "no"));
    assert_eq!((code.as_str(), status), ("authorization-unavailable", 503));
    assert_eq!(
        std::fs::read(journal_path(&harness.data_dir, session.session_id())).unwrap(),
        before
    );
    harness.server.close().await;
}
