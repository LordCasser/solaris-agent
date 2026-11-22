//! 同轮打断的公开视图与 rewind 忙态优先级。
//!
//! 授权回调里重入接纳会在同一分支上推进 head。只要这次 rewind 还不是回执重放，
//! 未结工作必须报 `rewind-busy`，不能被 head 漂移先判成 `stale-branch`。

use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Channel, Decision, Error, InteractiveChannel, ModelStream, Protocol,
    ServerOptions, Session, define_interactive_channel,
};

const WAIT: Duration = Duration::from_secs(5);

struct Script {
    responses: Mutex<VecDeque<Value>>,
}

impl Script {
    fn new(responses: Vec<Value>) -> Arc<Self> {
        Arc::new(Self {
            responses: Mutex::new(responses.into()),
        })
    }
}

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, _: Value) -> Result<ModelStream, Error> {
        let response = self
            .responses
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| json!({"type": "result", "text": "later", "stop": "stop"}));
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(response) },
        )))
    }
}

fn channel() -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat".into(),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn server(path: &Path, protocol: Arc<Script>, authorize: solaris_agent::Authorize) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: path.to_path_buf(),
        channels: vec![channel()],
        mcp_sources: Vec::new(),
        registered_tools: vec![],
        providers: vec![json!({
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}],
        })],
        authorize,
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol),
    })
    .unwrap()
}

#[tokio::test]
async fn rewind_after_reentrant_admission_reports_busy_not_stale_branch() {
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![
        json!({"type": "result", "text": "settled", "stop": "stop"}),
        json!({"type": "result", "text": "reentered", "stop": "stop"}),
    ]);
    let slot: Arc<Mutex<Option<Arc<Session>>>> = Arc::new(Mutex::new(None));
    let armed = Arc::new(AtomicBool::new(false));
    let entered = Arc::new(AtomicBool::new(false));
    let authorize = {
        let slot = Arc::clone(&slot);
        let armed = Arc::clone(&armed);
        let entered = Arc::clone(&entered);
        Arc::new(move |access: &Value| {
            if armed.load(Ordering::SeqCst)
                && access["action"] == "read"
                && !entered.swap(true, Ordering::SeqCst)
            {
                slot.lock()
                    .unwrap()
                    .as_ref()
                    .unwrap()
                    .submit("intr", "打断后的新输入")
                    .unwrap();
            }
            Decision::Allow
        })
    };
    let owner = server(directory.path(), script, authorize);
    let session_id = uuid::Uuid::new_v4().to_string();
    let session = owner
        .create_session(
            "chat",
            &session_id,
            json!({"namespace": "test", "id": "alice"}),
            None,
        )
        .await
        .unwrap();
    *slot.lock().unwrap() = Some(Arc::clone(&session));
    let capabilities = session.view().unwrap()["capabilities"].clone();
    assert_eq!(
        capabilities,
        json!({"interruptInTurn": true, "manualCompact": true, "rewind": true})
    );

    let submission = session.submit("seed", "先收尾一轮").unwrap();
    let settled = tokio::time::timeout(WAIT, submission.wait()).await.unwrap();
    assert_eq!(settled["status"], "completed");
    let points = session.safe_points(None, None, None).unwrap();
    let branch = points["branch"]["branchId"].as_str().unwrap().to_owned();
    let head = points["branch"]["head"].as_str().unwrap().to_owned();
    let point = points["items"].as_array().unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    armed.store(true, Ordering::SeqCst);
    let error = session
        .rewind("rewind-intr", &point, &branch, &head)
        .unwrap_err();
    assert!(entered.load(Ordering::SeqCst), "目标授权回调应当重入接纳");
    assert_eq!((error.code.as_str(), error.status), ("rewind-busy", 409));
    assert_ne!(error.code, "stale-branch");
    let after = session.safe_points(None, None, None).unwrap();
    assert_eq!(after["branch"]["branchId"], branch);
    let journal = std::fs::read_to_string(
        directory
            .path()
            .join("chat")
            .join(format!("{session_id}.jsonl")),
    )
    .unwrap();
    assert!(
        !journal.contains("rewind:rewind-intr"),
        "忙态不得写下 rewind 回执或新安全点"
    );
    owner.close().await;
}
