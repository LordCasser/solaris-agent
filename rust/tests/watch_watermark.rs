//! 观察缓冲耗尽与观察失败携交付水位：`details:{constraint:"observation",
//! lastCommitSeq}`。
//!
//! 全部用例走真实 `AgentServer`/`Session`/`Protocol` 与真实 Journal：初始快照、
//! 已提交通知、真实读取授权回调都是公开入口。水位只在调用方真的拿到该项后
//! 前进；从未交付时取注册快照的 `until_commit`（即注册时 `journal.seq()`）。
//! 溢出不阻塞写入方，续订仍是 live edge，不重放已丢弃的增量。

use std::collections::VecDeque;
use std::panic::AssertUnwindSafe;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::FutureExt;
use futures_util::StreamExt;
use serde_json::{Value, json};
use solaris_agent::{
    ActivityQuery, AgentServer, Authorize, Channel, Decision, Error, InteractiveChannel,
    ModelStream, Protocol, ServerOptions, Session, WatchQuery, WatchStream,
    define_interactive_channel,
};

const WAIT: Duration = Duration::from_secs(5);

struct Script {
    lanes: Mutex<Vec<(&'static str, VecDeque<Value>)>>,
}

impl Script {
    fn new(lanes: Vec<(&'static str, Vec<Value>)>) -> Arc<Self> {
        Arc::new(Self {
            lanes: Mutex::new(
                lanes
                    .into_iter()
                    .map(|(name, steps)| (name, steps.into()))
                    .collect(),
            ),
        })
    }

    fn text() -> Value {
        json!({"type":"result","text":"answer","stop":"stop"})
    }
}

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let prefix = request["payload"]["messages"][0]["content"]
            .as_str()
            .expect("frozen prefix");
        let event = self
            .lanes
            .lock()
            .unwrap()
            .iter_mut()
            .find(|(marker, _)| prefix.contains(*marker))
            .expect("unexpected lane")
            .1
            .pop_front()
            .expect("unexpected model call");
        Ok(Box::pin(async_stream::stream! {
            yield Ok(event);
        }))
    }
}

fn provider() -> Value {
    json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1",
        "auth":{"scheme":"bearer","credentialRef":"key"},
        "models":[{"id":"text","contextTokens":8192,"maxOutputTokens":512}]})
}

fn chat() -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Main".into(),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn server(path: &Path, script: &Arc<Script>, authorize: Authorize) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: path.into(),
        channels: vec![chat()],
        mcp_sources: Vec::new(),
        registered_tools: vec![],
        providers: vec![provider()],
        authorize,
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(Arc::clone(script) as Arc<dyn Protocol>),
    })
    .unwrap()
}

async fn open(server: &AgentServer) -> Arc<Session> {
    server
        .create_session(
            "chat",
            &uuid::Uuid::new_v4().to_string(),
            json!({"namespace":"test","id":"alice"}),
            None,
        )
        .await
        .unwrap()
}

async fn completed(session: &Arc<Session>, request: &str) {
    let submission = session.submit(request, "go").unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
        "completed"
    );
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
}

fn seq(session: &Session) -> u64 {
    session.activity(ActivityQuery::default()).unwrap()["commitSeq"]
        .as_u64()
        .unwrap()
}

async fn next_event(stream: &mut WatchStream) -> Value {
    let item = tokio::time::timeout(WAIT, stream.next())
        .await
        .expect("watch delivery timed out")
        .expect("watch ended");
    item.unwrap()
}

async fn next_error(stream: &mut WatchStream) -> Error {
    let item = tokio::time::timeout(WAIT, stream.next())
        .await
        .expect("watch delivery timed out")
        .expect("watch ended");
    item.unwrap_err()
}

async fn ended(stream: &mut WatchStream) {
    assert!(
        tokio::time::timeout(WAIT, stream.next())
            .await
            .expect("watch end timed out")
            .is_none(),
        "expected the observation to be over"
    );
}

fn last_commit_seq(error: &Error) -> u64 {
    let details = error
        .details
        .as_ref()
        .expect("bounded observation errors carry details");
    assert_eq!(details["constraint"], "observation");
    details["lastCommitSeq"]
        .as_u64()
        .expect("lastCommitSeq is a commit number")
}

/// 真实提交一个请求，但读端只消费这一批通知中的一项。
async fn one_notice_after_completion(
    session: &Arc<Session>,
    stream: &mut WatchStream,
    request: &str,
) -> Value {
    completed(session, request).await;
    next_event(stream).await
}

#[tokio::test]
async fn queue_overflow_reports_the_delivered_boundary_not_a_queued_seq() {
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![("Main", (0..16).map(|_| Script::text()).collect())]);
    let owner = server(
        directory.path(),
        &script,
        Arc::new(|_: &Value| Decision::Allow) as Authorize,
    );
    let session = open(&owner).await;
    let mut watch = session.watch(WatchQuery::default()).unwrap();
    let initial = next_event(&mut watch).await;
    assert_eq!(initial["type"], "snapshot");
    let opened = initial["commitSeq"].as_u64().unwrap();
    // 真实交付一项之后水位才前进；这一项自己的提交边界大于注册快照。
    let delivered = one_notice_after_completion(&session, &mut watch, "r1").await;
    assert_eq!(delivered["type"], "activity");
    let watermark = delivered["commitSeq"].as_u64().unwrap();
    assert!(watermark > opened);
    // 其后不消费地推进超过额度：提交照常成功，观察以 slow-observer 结束。
    for index in 0..12 {
        completed(&session, &format!("queued-{index}")).await;
    }
    assert!(
        seq(&session) > watermark,
        "queued commits exist beyond the delivered boundary"
    );
    let error = next_error(&mut watch).await;
    assert_eq!((error.code.as_str(), error.status), ("slow-observer", 503));
    assert_eq!(
        last_commit_seq(&error),
        watermark,
        "the watermark is the last delivered item, not a queued one"
    );
    ended(&mut watch).await;
    // 写入方不受影响：后续提交仍能完成。
    completed(&session, "after-slow").await;
    owner.close().await;
}

#[tokio::test]
async fn an_undelivered_observation_reports_the_registration_commit() {
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![("Main", (0..16).map(|_| Script::text()).collect())]);
    let owner = server(
        directory.path(),
        &script,
        Arc::new(|_: &Value| Decision::Allow) as Authorize,
    );
    let session = open(&owner).await;
    let registered = seq(&session);
    let mut watch = session.watch(WatchQuery::default()).unwrap();
    // 从不消费：初始项也仍待交付，水位停在注册快照的 until_commit。
    for index in 0..12 {
        completed(&session, &format!("flood-{index}")).await;
    }
    let error = next_error(&mut watch).await;
    assert_eq!((error.code.as_str(), error.status), ("slow-observer", 503));
    assert_eq!(last_commit_seq(&error), registered);
    ended(&mut watch).await;
    owner.close().await;
}

#[tokio::test]
async fn an_observation_failure_reports_the_registration_commit_before_any_delivery() {
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![("Main", (0..4).map(|_| Script::text()).collect())]);
    let armed = Arc::new(AtomicBool::new(false));
    let throwing: Authorize = {
        let armed = Arc::clone(&armed);
        Arc::new(move |access| {
            if armed.load(Ordering::SeqCst) && access["action"] == "read" {
                panic!("host callback failed");
            }
            Decision::Allow
        })
    };
    let owner = server(directory.path(), &script, throwing);
    let session = open(&owner).await;
    let registered = seq(&session);
    let mut watch = session.watch(WatchQuery::default()).unwrap();
    // 初始交付的读取回调失败：没有任何一项真的交给调用方。
    armed.store(true, Ordering::SeqCst);
    let failure = AssertUnwindSafe(watch.next()).catch_unwind().await;
    assert!(failure.is_err(), "the host panic is not swallowed");
    let error = next_error(&mut watch).await;
    assert_eq!(
        (error.code.as_str(), error.status),
        ("observation-failed", 503)
    );
    assert_eq!(last_commit_seq(&error), registered);
    ended(&mut watch).await;
    drop(watch);
    owner.close().await;
}

#[tokio::test]
async fn a_delivered_item_moves_the_observation_failure_watermark() {
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![("Main", (0..16).map(|_| Script::text()).collect())]);
    let armed = Arc::new(AtomicBool::new(false));
    let throwing: Authorize = {
        let armed = Arc::clone(&armed);
        Arc::new(move |access| {
            if armed.load(Ordering::SeqCst) && access["action"] == "read" {
                panic!("host callback failed");
            }
            Decision::Allow
        })
    };
    let owner = server(directory.path(), &script, throwing);
    let session = open(&owner).await;
    let mut watch = session.watch(WatchQuery::default()).unwrap();
    let initial = next_event(&mut watch).await;
    let opened = initial["commitSeq"].as_u64().unwrap();
    // 先真实交付一项：水位前进到该项的提交边界。
    let delivered = one_notice_after_completion(&session, &mut watch, "r1").await;
    let watermark = delivered["commitSeq"].as_u64().unwrap();
    assert!(watermark > opened);
    // 再留一项待交付，让下一次推进在读取回调里失败；该项自己的 seq 未交付。
    completed(&session, "pending").await;
    assert!(seq(&session) > watermark);
    armed.store(true, Ordering::SeqCst);
    let failure = AssertUnwindSafe(watch.next()).catch_unwind().await;
    assert!(failure.is_err(), "the host panic is not swallowed");
    let error = next_error(&mut watch).await;
    assert_eq!(
        (error.code.as_str(), error.status),
        ("observation-failed", 503)
    );
    assert_eq!(
        last_commit_seq(&error),
        watermark,
        "the failed delivery does not count as delivered"
    );
    ended(&mut watch).await;
    drop(watch);
    owner.close().await;
}

#[tokio::test]
async fn normal_observation_and_close_are_unchanged() {
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![("Main", (0..4).map(|_| Script::text()).collect())]);
    let owner = server(
        directory.path(),
        &script,
        Arc::new(|_: &Value| Decision::Allow) as Authorize,
    );
    let session = open(&owner).await;
    let mut watch = session.watch(WatchQuery::default()).unwrap();
    let initial = next_event(&mut watch).await;
    assert_eq!(
        initial["commitSeq"].as_u64(),
        Some(seq(&session)),
        "the initial snapshot still reports the registration boundary"
    );
    assert_eq!(initial["partials"], json!([]));
    let activity = one_notice_after_completion(&session, &mut watch, "r1").await;
    assert_eq!(activity["type"], "activity");
    // close 仍以 session-closed 一次结束，且不携观察水位。
    owner.close().await;
    let closed = next_error(&mut watch).await;
    assert_eq!(
        (closed.code.as_str(), closed.status),
        ("session-closed", 503)
    );
    assert!(closed.details.is_none());
    ended(&mut watch).await;
}
