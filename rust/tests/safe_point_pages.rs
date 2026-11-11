//! S3 safePoints 分页:已持久点固定快照、opaque 游标与逐页读取授权。
//!
//! 与 [timeline_safe_points](timeline_safe_points.rs) 的分工:那份文件验证点资格与
//! 公开错误(包括"忙时不再隐藏旧点"的旧断言更新),这里验证 record 级快照与游标
//! 合同——真 create + 两轮后的首屏在追加、rewind、冷开后仍返回原快照;真在途 turn
//! 下旧点照列而 rewind 仍 `rewind-busy` 且零写;opaque 游标绑定 session/channel/
//! kind/branch/head/untilCommit,耗尽给空页,每页重新过 `read` 授权。

use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, Decision, Error, InteractiveChannel, ModelStream, Protocol,
    ResolveCredential, ServerOptions, Session, define_interactive_channel,
};
use tokio::sync::Notify;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(5);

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

fn allow_all() -> Authorize {
    Arc::new(|_access: &Value| Decision::Allow)
}

fn secret() -> ResolveCredential {
    Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into()))
}

/// 一次性闩锁:打开后保持打开,唤醒不丢。
#[derive(Default)]
struct Latch {
    open: AtomicBool,
    notify: Notify,
}

impl Latch {
    fn open(&self) {
        self.open.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    async fn wait(&self) {
        while !self.open.load(Ordering::SeqCst) {
            self.notify.notified().await;
        }
    }
}

/// 按次序出结果的协议替身;`{"type":"wait"}` 的一步挂起直到测试打开闩锁。
struct ScriptProtocol {
    steps: Mutex<VecDeque<Value>>,
    gate: Arc<Latch>,
    calls: AtomicUsize,
}

impl ScriptProtocol {
    fn new(steps: Vec<Value>) -> Arc<Self> {
        Arc::new(Self {
            steps: Mutex::new(steps.into()),
            gate: Arc::new(Latch::default()),
            calls: AtomicUsize::new(0),
        })
    }

    fn push(&self, step: Value) {
        self.steps.lock().unwrap().push_back(step);
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Protocol for ScriptProtocol {
    async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let step = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected model request");
        let gate = Arc::clone(&self.gate);
        Ok(Box::pin(futures_util::stream::once(async move {
            if step["type"] == "wait" {
                gate.wait().await;
                Ok(json!({"type": "result", "text": "late", "stop": "stop"}))
            } else {
                Ok(step)
            }
        })))
    }
}

fn text(value: &str) -> Value {
    json!({"type": "result", "text": value, "stop": "stop"})
}

/// 放行一切并记下每次 `read` 问询;裁决可在用例中切换。
struct Policy {
    decision: Mutex<Decision>,
    reads: Mutex<usize>,
}

impl Policy {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            decision: Mutex::new(Decision::Allow),
            reads: Mutex::new(0),
        })
    }

    fn authorize(self: &Arc<Self>) -> Authorize {
        let policy = Arc::clone(self);
        Arc::new(move |access: &Value| {
            if access["action"] != "read" {
                return Decision::Allow;
            }
            *policy.reads.lock().unwrap() += 1;
            *policy.decision.lock().unwrap()
        })
    }

    fn reads(&self) -> usize {
        *self.reads.lock().unwrap()
    }

    fn decide(&self, decision: Decision) {
        *self.decision.lock().unwrap() = decision;
    }
}

fn assemble(data_dir: &Path, protocol: Arc<ScriptProtocol>, authorize: Authorize) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![
            define_interactive_channel(InteractiveChannel {
                name: "chat".into(),
                version: "1".into(),
                model: "prov/text".into(),
                instructions: "Chat briefly.".into(),
                ..Default::default()
            })
            .unwrap()
            .into(),
        ],
        providers: vec![provider()],
        authorize,
        resolve_credential: secret(),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    })
    .unwrap()
}

fn ids(page: &Value) -> Vec<String> {
    page["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["pointId"].as_str().unwrap_or_default().to_owned())
        .collect()
}

fn branch_of(page: &Value) -> (String, String) {
    (
        page["branch"]["branchId"].as_str().unwrap().to_owned(),
        page["branch"]["head"].as_str().unwrap().to_owned(),
    )
}

fn token_value(token: &str) -> Value {
    let bytes: Vec<u8> = token
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect();
    serde_json::from_slice(&bytes).unwrap()
}

fn token(value: &Value) -> String {
    serde_json::to_vec(value)
        .unwrap()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn journal_bytes(data_dir: &Path, session_id: &str) -> Vec<u8> {
    std::fs::read(data_dir.join("chat").join(format!("{session_id}.jsonl"))).unwrap()
}

fn page(session: &Session) -> Value {
    session.safe_points(None, None, Some(200)).unwrap()
}

async fn settle(session: &Arc<Session>, request_id: &str) {
    let submission = session.submit(request_id, request_id).unwrap();
    tokio::time::timeout(WAIT, submission.wait()).await.unwrap();
}

/// 首屏绑定原快照:之后同一分支追加、rewind 分叉、冷开都不改变续页。
#[tokio::test]
async fn a_bound_page_keeps_its_snapshot_across_append_rewind_and_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let session_id = Uuid::new_v4().to_string();
    let script = ScriptProtocol::new(vec![text("A1"), text("A2")]);
    let owner = assemble(directory.path(), Arc::clone(&script), allow_all());
    let session = owner
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    for label in ["A1", "A2"] {
        settle(&session, label).await;
    }

    let full = ids(&page(&session));
    assert_eq!(full.len(), 3, "create 批与两轮各一个点");
    let first = session.safe_points(None, None, Some(2)).unwrap();
    assert_eq!(ids(&first), full[..2].to_vec());
    let cursor = first["cursor"]
        .as_str()
        .expect("还有第三个点,给出不透明游标")
        .to_owned();
    let branch = first["branch"].clone();
    let until = first["untilCommit"].clone();

    // 追加一轮,再从第二个点 rewind,并在新分支上再提交一轮:三个新点都不属于首屏。
    script.push(text("A3"));
    settle(&session, "A3").await;
    let current = page(&session);
    assert_eq!(ids(&current).len(), 4, "追加的一轮产生新点");
    let (current_branch, current_head) = branch_of(&current);
    let receipt = session
        .rewind(
            &Uuid::new_v4().to_string(),
            &full[1],
            &current_branch,
            &current_head,
        )
        .unwrap();
    script.push(text("B4"));
    settle(&session, "B4").await;
    let on_b = page(&session);
    assert_eq!(
        on_b["branch"]["branchId"], receipt["branch"]["branchId"],
        "新分支已选中且是续页之后的新位置"
    );
    assert_eq!(ids(&on_b).len(), 3, "新分支自己的路径上仍是三个点");

    drop(session);
    drop(owner);
    let owner = assemble(directory.path(), Arc::clone(&script), allow_all());
    let session = owner
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let second = session.safe_points(None, Some(&cursor), None).unwrap();
    assert_eq!(ids(&second), full[2..].to_vec(), "续页是原快照的剩余点");
    assert_eq!(second["branch"], branch, "续页绑定原分支与 head");
    assert_eq!(second["untilCommit"], until, "续页绑定原物理上界");
    assert!(second["cursor"].is_null(), "原快照已耗尽");
    assert_eq!(
        session.safe_points(None, Some(&cursor), None).unwrap(),
        second,
        "重复读同一页相同"
    );
    assert!(
        ids(&page(&session))
            .iter()
            .all(|point| !ids(&second).contains(point) || full.contains(point)),
        "冷开后的 current 不向续页注入新分支的点"
    );
}

/// 真在途 turn 不隐藏已提交的点,但 rewind 仍 `rewind-busy`,查询与被拒命令零写入。
#[tokio::test]
async fn an_in_flight_turn_keeps_committed_points_and_rewind_stays_busy() {
    let directory = tempfile::tempdir().unwrap();
    let session_id = Uuid::new_v4().to_string();
    let script = ScriptProtocol::new(vec![text("A1"), text("A2"), json!({"type": "wait"})]);
    let owner = assemble(directory.path(), Arc::clone(&script), allow_all());
    let session = owner
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    for label in ["A1", "A2"] {
        settle(&session, label).await;
    }
    let listed = ids(&page(&session));
    assert_eq!(listed.len(), 3);

    let submission = session.submit("A3", "A3").unwrap();
    tokio::time::timeout(WAIT, async {
        while script.calls() < 3 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("第三轮模型请求真的发出");

    let before = journal_bytes(directory.path(), &session_id);
    let during = session.safe_points(None, None, None).unwrap();
    assert_eq!(ids(&during), listed, "在途 turn 不隐藏已提交的点");
    assert!(during["cursor"].is_null(), "在途 turn 还没有新点");
    let (branch_id, head) = branch_of(&during);
    let error = session
        .rewind(
            &Uuid::new_v4().to_string(),
            listed.last().unwrap(),
            &branch_id,
            &head,
        )
        .unwrap_err();
    assert_eq!(
        (error.code.as_str(), error.status),
        ("rewind-busy", 409),
        "忙时仍拒绝分叉"
    );
    assert_eq!(
        journal_bytes(directory.path(), &session_id),
        before,
        "查询与被拒的 rewind 都零写入"
    );

    script.gate.open();
    tokio::time::timeout(WAIT, submission.wait()).await.unwrap();
}

/// opaque 游标绑定 session/channel/kind/branch/head/untilCommit,每页重新 read 授权。
#[tokio::test]
async fn opaque_cursors_bind_the_reader_and_every_page_reasks_read() {
    let directory = tempfile::tempdir().unwrap();
    let session_id = Uuid::new_v4().to_string();
    let script = ScriptProtocol::new(vec![text("A1"), text("A2")]);
    let policy = Policy::new();
    let owner = assemble(directory.path(), Arc::clone(&script), policy.authorize());
    let session = owner
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    for label in ["A1", "A2"] {
        settle(&session, label).await;
    }

    let before_reads = policy.reads();
    let full = ids(&page(&session));
    assert_eq!(full.len(), 3);
    assert_eq!(policy.reads(), before_reads + 1, "一次查询一次 read");
    let first = session.safe_points(None, None, Some(1)).unwrap();
    assert_eq!(ids(&first), full[..1].to_vec());
    assert_eq!(policy.reads(), before_reads + 2);
    let cursor = first["cursor"].as_str().expect("还有更多点").to_owned();
    let bound = token_value(&cursor);
    let second = session.safe_points(None, Some(&cursor), Some(1)).unwrap();
    assert_eq!(ids(&second), full[1..2].to_vec());
    assert_eq!(policy.reads(), before_reads + 3, "续页重新过 read 授权");
    let tail = second["cursor"].as_str().unwrap().to_owned();
    let third = session.safe_points(None, Some(&tail), None).unwrap();
    assert_eq!(ids(&third), full[2..].to_vec());
    assert!(third["cursor"].is_null(), "读完不再给游标");

    // 位置恰好等于点数(耗尽)及超过点数都返回空页 + null。
    let mut exhausted = bound.clone();
    exhausted["nextPosition"] = json!(full.len() as u64);
    let empty = session
        .safe_points(None, Some(&token(&exhausted)), None)
        .unwrap();
    assert_eq!(empty["items"], json!([]));
    assert!(empty["cursor"].is_null());
    let mut beyond = bound.clone();
    beyond["nextPosition"] = json!(full.len() as u64 + 6);
    let empty = session
        .safe_points(None, Some(&token(&beyond)), None)
        .unwrap();
    assert_eq!(empty["items"], json!([]));
    assert!(empty["cursor"].is_null());

    for (key, bad) in [
        ("kind", json!("messages")),
        ("sessionId", json!("other-session")),
        ("channel", json!("other")),
        ("untilCommit", json!(0)),
        ("untilCommit", json!(99999)),
        ("nextPosition", json!(-1)),
        ("branchId", json!("missing")),
        ("head", Value::Null),
    ] {
        let mut forged = bound.clone();
        forged[key] = bad;
        assert_eq!(
            session
                .safe_points(None, Some(&token(&forged)), None)
                .unwrap_err()
                .code,
            "invalid-cursor",
            "{key}"
        );
    }
    assert_eq!(
        session
            .safe_points(Some("missing"), Some(&cursor), None)
            .unwrap_err()
            .code,
        "invalid-cursor",
        "显式分支与绑定矛盾先报冲突,不去查另一条分支"
    );
    let other = owner
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    assert_eq!(
        other
            .safe_points(None, Some(&cursor), None)
            .unwrap_err()
            .code,
        "invalid-cursor",
        "游标不跨 session"
    );
    for malformed in [
        "garbage".to_owned(),
        "0".to_owned(),
        format!("{cursor}0"),
        String::new(),
    ] {
        assert_eq!(
            session
                .safe_points(None, Some(&malformed), None)
                .unwrap_err()
                .code,
            "invalid-cursor",
            "{malformed}"
        );
    }
    for limit in [Some(0), Some(201)] {
        assert_eq!(
            session.safe_points(None, None, limit).unwrap_err().code,
            "invalid-input",
            "limit {limit:?}"
        );
    }

    // 续页也按当时的权限重新问询:被拒的页零写入。
    policy.decide(Decision::Deny);
    let journal = journal_bytes(directory.path(), &session_id);
    let asked = policy.reads();
    let error = session.safe_points(None, Some(&cursor), None).unwrap_err();
    assert_eq!((error.code.as_str(), error.status), ("forbidden", 403));
    assert_eq!(policy.reads(), asked + 1, "被拒的续页同样发起 read 问询");
    assert_eq!(
        journal_bytes(directory.path(), &session_id),
        journal,
        "被拒的续页零写入"
    );
}
