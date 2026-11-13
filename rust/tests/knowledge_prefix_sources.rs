//! knowledge 条数与已保留回答上被撤权的技能来源。
//!
//! 历史前缀是持久化历史的一次投影（`build_interactive_messages`）。选中的
//! skill 正文不属于这份前缀：`outbound` 只把它接到协议副本末尾，晚一次的
//! 选择不改写更早的冻结 `messages`。
//!
//! 已保留回答带着冻结时的 `skill:<id>`。`authorize_saved_skills` 问的是这份
//! 来源，不是会话当前的 knowledge。当前选择换成别的技能并拒绝 `read` 后，
//! 读取该 response 仍必须带上旧 id 并被拒。

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, Decision, InteractiveChannel, ModelStream, Protocol, ServerOptions,
    Session, define_interactive_channel,
};
use uuid::Uuid;

const BODY_A: &str = "SKILLBODY_PREFIX_A";
const BODY_B: &str = "SKILLBODY_PREFIX_B";
const BODY_C: &str = "SKILLBODY_PREFIX_C";
const OLD_SKILL: &str = "skill:a/review";
const NEW_SKILL: &str = "skill:b/review";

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

fn write_skill(root: &Path, relative: &str, text: &str) {
    let directory = relative
        .split('/')
        .fold(root.to_path_buf(), |path, part| path.join(part));
    std::fs::create_dir_all(&directory).unwrap();
    std::fs::write(directory.join("SKILL.md"), text).unwrap();
}

fn channel(root: &Path) -> InteractiveChannel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        max_output_tokens: Some(32),
        configuration: Some(json!({
            "knowledge": {
                "directory": root.to_str().unwrap(),
                "ids": ["a/review", "b/review", "c/review"],
            }
        })),
        ..Default::default()
    })
    .unwrap()
}

struct Gate {
    actions: Mutex<Vec<Value>>,
    revoke: Mutex<bool>,
}

impl Gate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            actions: Mutex::new(Vec::new()),
            revoke: Mutex::new(false),
        })
    }

    fn authorize(self: &Arc<Self>) -> Authorize {
        let gate = Arc::clone(self);
        Arc::new(move |access: &Value| {
            gate.actions.lock().unwrap().push(access.clone());
            let sources = access.get("sources").and_then(Value::as_array);
            let revoked = *gate.revoke.lock().unwrap()
                && access["action"] == "read"
                && sources.is_some_and(|sources| sources.iter().any(|source| source == OLD_SKILL));
            if revoked {
                Decision::Deny
            } else {
                Decision::Allow
            }
        })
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

    fn messages(&self, index: usize) -> Vec<Value> {
        self.requests.lock().unwrap()[index]["payload"]["messages"]
            .as_array()
            .unwrap()
            .clone()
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
    root: tempfile::TempDir,
    server: AgentServer,
    protocol: Arc<Recording>,
    gate: Arc<Gate>,
}

impl Harness {
    fn open() -> Self {
        let root = tempfile::tempdir().unwrap();
        let skills = root.path().join("skills");
        std::fs::create_dir_all(&skills).unwrap();
        write_skill(&skills, "a/review", BODY_A);
        write_skill(&skills, "b/review", BODY_B);
        write_skill(&skills, "c/review", BODY_C);
        let gate = Gate::new();
        let protocol = Recording::new();
        let server = AgentServer::create(ServerOptions {
            data_dir: root.path().join("data"),
            channels: vec![channel(&skills).into()],
            providers: vec![provider()],
            authorize: gate.authorize(),
            resolve_credential: Arc::new(
                |_principal: &Value, _reference: &str| Ok("secret".into()),
            ),
            protocol: Some(protocol.clone()),
            mcp_sources: Vec::new(),
            registered_tools: Vec::new(),
        })
        .unwrap();
        Self {
            root,
            server,
            protocol,
            gate,
        }
    }

    async fn create(&self) -> Arc<Session> {
        self.server
            .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
            .await
            .unwrap()
    }

    fn journal(&self, session_id: &str) -> PathBuf {
        self.root
            .path()
            .join("data")
            .join("chat")
            .join(format!("{session_id}.jsonl"))
    }
}

/// 持久历史投影：末尾连续的 `skill:` 系统消息是协议后缀，不属于前缀。
fn history_of(messages: &[Value]) -> &[Value] {
    let mut end = messages.len();
    while end > 0 {
        let message = &messages[end - 1];
        let content = message.get("content").and_then(Value::as_str);
        if message["role"] != "system" || !content.is_some_and(|text| text.starts_with("skill:")) {
            break;
        }
        end -= 1;
    }
    &messages[..end]
}

/// 开头连续的 system 消息。本轮初始化前缀只计这一次。
fn prefix_length(messages: &[Value]) -> usize {
    messages
        .iter()
        .take_while(|message| message["role"] == "system")
        .count()
}

struct AnswerWrite {
    id: String,
    value: Value,
}

/// 日志里的 answer 请求，按出现顺序保留每一次发布。
///
/// 同一请求会在冻结后随结果再发布一次。磁盘上的 `messages` 是物理形状：
/// 带 `responseRef` 的条目不重复保存 `content`/`blocks`。
fn answer_writes(journal: &Path) -> Vec<AnswerWrite> {
    let lines = std::fs::read_to_string(journal).unwrap();
    let mut found = Vec::new();
    for line in lines.lines() {
        let batch: Value = serde_json::from_str(line).unwrap();
        for change in batch["changes"].as_array().into_iter().flatten() {
            if change["value"]["purpose"] == "answer" {
                found.push(AnswerWrite {
                    id: change["id"].as_str().unwrap().to_owned(),
                    value: change["value"].clone(),
                });
            }
        }
    }
    found
}

fn latest_answers(writes: &[AnswerWrite]) -> Vec<Value> {
    let mut order = Vec::new();
    let mut latest = HashMap::new();
    for write in writes {
        if !latest.contains_key(&write.id) {
            order.push(write.id.clone());
        }
        latest.insert(write.id.clone(), write.value.clone());
    }
    order
        .into_iter()
        .map(|id| latest.remove(&id).unwrap())
        .collect()
}

/// 协议副本里的历史，收成与冻结请求相同的物理消息形状。
fn persisted_projection(messages: &[Value]) -> Vec<Value> {
    messages
        .iter()
        .map(|message| {
            let mut copy = message.clone();
            if copy.get("responseRef").is_some()
                && let Some(object) = copy.as_object_mut()
            {
                object.remove("content");
                object.remove("blocks");
            }
            copy
        })
        .collect()
}

async fn completed(session: &Arc<Session>, request_id: &str, content: &str) {
    let result = session.submit(request_id, content).unwrap().wait().await;
    assert_eq!(result, json!({"status": "completed", "output": "ok"}));
}

#[tokio::test]
async fn knowledge_count_does_not_change_the_historical_prefix() {
    let harness = Harness::open();
    let session = harness.create().await;
    let branch_id = session.configuration().unwrap()["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        session.configuration().unwrap()["values"]["knowledge"],
        json!([])
    );

    completed(&session, "none", "first").await;
    let journal = harness.journal(session.session_id());
    let first_writes = answer_writes(&journal);
    let first_id = first_writes[0].id.clone();
    let first_frozen = first_writes[0].value["messages"].clone();
    assert!(
        first_writes
            .iter()
            .all(|write| write.id == first_id && write.value["messages"] == first_frozen)
    );
    let first_payload = harness.protocol.messages(0);
    let first_prefix = prefix_length(&first_payload);
    let first_history = history_of(&first_payload);
    assert_eq!(
        persisted_projection(first_history),
        first_frozen.as_array().unwrap().as_slice()
    );
    assert_eq!(first_payload.len(), first_history.len());

    session
        .configure(&json!({"knowledge": ["a/review"]}), Some(&branch_id))
        .unwrap();
    completed(&session, "one", "second").await;
    let second_payload = harness.protocol.messages(1);
    let second_history = history_of(&second_payload);
    let first_len = first_frozen.as_array().unwrap().len();
    assert_eq!(prefix_length(&second_payload), first_prefix);
    assert_eq!(
        persisted_projection(&second_history[..first_len]),
        first_frozen.as_array().unwrap().as_slice()
    );
    assert_eq!(second_history.len(), first_len + 2);
    assert_eq!(second_payload.len(), second_history.len() + 1);
    let frozen = latest_answers(&answer_writes(&journal));
    let second_frozen = frozen[1]["messages"].clone();
    assert_eq!(
        persisted_projection(second_history),
        second_frozen.as_array().unwrap().as_slice()
    );
    assert_eq!(frozen[0]["messages"], first_frozen);
    assert!(!frozen[0]["messages"].to_string().contains(BODY_A));
    assert!(
        second_payload.last().unwrap()["content"]
            .as_str()
            .unwrap()
            .contains(BODY_A)
    );
    assert!(
        !second_payload[0]["content"]
            .as_str()
            .unwrap()
            .contains(BODY_A)
    );

    session
        .configure(
            &json!({"knowledge": ["a/review", "b/review", "c/review"]}),
            Some(&branch_id),
        )
        .unwrap();
    completed(&session, "three", "third").await;
    let third_payload = harness.protocol.messages(2);
    let third_history = history_of(&third_payload);
    let second_len = second_frozen.as_array().unwrap().len();
    assert_eq!(prefix_length(&third_payload), first_prefix);
    assert_eq!(
        persisted_projection(&third_history[..second_len]),
        second_frozen.as_array().unwrap().as_slice()
    );
    assert_eq!(third_history.len(), second_len + 2);
    assert_eq!(third_payload.len(), third_history.len() + 3);
    let writes = answer_writes(&journal);
    assert!(
        writes
            .iter()
            .filter(|write| write.id == first_id)
            .all(|write| write.value["messages"] == first_frozen)
    );
    let frozen = latest_answers(&writes);
    assert_eq!(
        persisted_projection(third_history),
        frozen[2]["messages"].as_array().unwrap().as_slice()
    );
    assert_eq!(frozen[0]["messages"], first_frozen);
    assert_eq!(frozen[1]["messages"], second_frozen);
    let frozen_text = json!([frozen[0]["messages"], frozen[1]["messages"]]).to_string();
    assert!(!frozen_text.contains(BODY_A));
    assert!(!frozen_text.contains(BODY_B));
    assert!(!frozen_text.contains(BODY_C));
    let suffix: Vec<&str> = third_payload[third_history.len()..]
        .iter()
        .map(|message| message["content"].as_str().unwrap())
        .collect();
    assert_eq!(
        suffix
            .iter()
            .map(|content| content.starts_with("skill:"))
            .collect::<Vec<_>>(),
        vec![true, true, true]
    );
    assert!(!suffix.iter().any(|content| {
        content.contains(BODY_A) && content.contains(BODY_B) && content.contains(BODY_C)
    }));
    assert_eq!(
        suffix
            .iter()
            .filter(|content| {
                content.contains(BODY_A) || content.contains(BODY_B) || content.contains(BODY_C)
            })
            .count(),
        3
    );
    harness.server.close().await;
}

#[tokio::test]
async fn retained_response_keeps_its_revoked_skill_source() {
    let harness = Harness::open();
    let session = harness.create().await;
    let branch_id = session.configuration().unwrap()["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    session
        .configure(&json!({"knowledge": ["a/review"]}), Some(&branch_id))
        .unwrap();
    completed(&session, "kept", "question").await;
    let reference = session.activity(Default::default()).unwrap()["requests"]
        .as_array()
        .unwrap()
        .iter()
        .find(|request| request["purpose"] == "answer")
        .unwrap()["requestRef"]
        .as_str()
        .unwrap()
        .to_owned();
    let frozen = latest_answers(&answer_writes(&harness.journal(session.session_id())));
    let sources = frozen
        .iter()
        .find_map(|record| record.get("sources"))
        .unwrap();
    assert!(
        sources
            .as_array()
            .unwrap()
            .iter()
            .any(|source| source == OLD_SKILL)
    );
    session
        .configure(&json!({"knowledge": ["b/review"]}), Some(&branch_id))
        .unwrap();
    assert_eq!(
        session.configuration().unwrap()["values"]["knowledge"],
        json!([NEW_SKILL.trim_start_matches("skill:")])
    );

    *harness.gate.revoke.lock().unwrap() = true;
    harness.gate.actions.lock().unwrap().clear();
    let outcome = session.response(&reference);
    let material: Vec<Value> = harness
        .gate
        .actions
        .lock()
        .unwrap()
        .iter()
        .filter(|access| {
            access["action"] == "read"
                && access
                    .get("sources")
                    .and_then(Value::as_array)
                    .is_some_and(|sources| !sources.is_empty())
        })
        .map(|access| access["sources"].clone())
        .collect();
    assert!(
        material.iter().any(|sources| {
            sources
                .as_array()
                .is_some_and(|sources| sources.iter().any(|source| source == OLD_SKILL))
        }),
        "sources {material:?}"
    );
    assert!(
        !material
            .iter()
            .all(|sources| sources == &json!([NEW_SKILL]))
    );
    let error = outcome.unwrap_err();
    assert_eq!((error.code.as_str(), error.status), ("forbidden", 403));
    harness.server.close().await;
}
