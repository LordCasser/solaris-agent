use async_trait::async_trait;
use futures_util::stream;
use serde_json::{Value, json};
use solaris_agent::*;
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::Notify;

struct Gate {
    enabled: AtomicBool,
    reached: Notify,
    release: Notify,
    stream_calls: AtomicUsize,
    stream_started: Notify,
}

#[async_trait]
impl Authorizer for Gate {
    async fn authorize(&self, access: Value) -> Authorization {
        if self.enabled.load(Ordering::SeqCst)
            && access["action"] == "execute"
            && access["principal"]["id"] == "owner-a"
        {
            self.reached.notify_one();
            self.release.notified().await;
        }
        Authorization::Allowed
    }
}

#[async_trait]
impl CredentialResolver for Gate {
    async fn resolve(&self, _: Value, _: &str) -> Result<String> {
        Ok("fixture".into())
    }
}

#[async_trait]
impl Protocol for Gate {
    async fn stream(&self, _: Value) -> Result<ModelStream> {
        self.stream_calls.fetch_add(1, Ordering::SeqCst);
        self.stream_started.notify_one();
        Ok(Box::pin(stream::pending()))
    }
}

#[async_trait]
impl Handler for Gate {}

fn channel() -> Channel {
    define_interactive_channel(
        json!({"name":"chat","version":"1","conversation":{"model":"model/test","instructions":"Use supplied context","sampling":{"maxOutputTokens":64}}}),
        Arc::new(Gate {
            enabled: AtomicBool::new(false),
            reached: Notify::new(),
            release: Notify::new(),
            stream_calls: AtomicUsize::new(0),
            stream_started: Notify::new(),
        }),
    )
    .unwrap()
}

fn options(dir: PathBuf, gate: Arc<Gate>) -> ServerOptions {
    let c = channel();
    let mut options = ServerOptions::new(
        dir,
        vec![c],
        vec![
            json!({"id":"model","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"fixture"},"models":[{"id":"test","contextTokens":4096,"maxOutputTokens":1024}]}),
        ],
        HashMap::from([("chat".to_owned(), "a".repeat(64))]),
        gate.clone(),
        gate.clone(),
    );
    options.protocol = gate;
    options
}

#[tokio::main]
async fn main() {
    let dir = PathBuf::from(format!(
        "/tmp/solaris-rust-recover-delete-{}",
        uuid::Uuid::new_v4()
    ));
    let old_gate = Arc::new(Gate {
        enabled: AtomicBool::new(false),
        reached: Notify::new(),
        release: Notify::new(),
        stream_calls: AtomicUsize::new(0),
        stream_started: Notify::new(),
    });
    let first = AgentServer::create(options(dir.clone(), old_gate))
        .await
        .unwrap();
    let a = "11111111-1111-4111-8111-111111111111";
    let b = "22222222-2222-4222-8222-222222222222";
    let owner_a = json!({"namespace":"audit","id":"owner-a","scope":"test"});
    let owner_b = json!({"namespace":"audit","id":"owner-b","scope":"test"});
    first
        .create_session("chat", a, owner_a.clone(), None)
        .await
        .unwrap();
    first
        .create_session("chat", b, owner_b.clone(), None)
        .await
        .unwrap();
    first.close().await.unwrap();

    let gate = Arc::new(Gate {
        enabled: AtomicBool::new(true),
        reached: Notify::new(),
        release: Notify::new(),
        stream_calls: AtomicUsize::new(0),
        stream_started: Notify::new(),
    });
    let recovered = AgentServer::create(options(dir.clone(), gate.clone()))
        .await
        .unwrap();
    let recovering = {
        let recovered = recovered.clone();
        tokio::spawn(async move { recovered.recover().await })
    };
    tokio::time::timeout(Duration::from_secs(5), gate.reached.notified())
        .await
        .unwrap();

    recovered
        .delete_session("chat", b, owner_b.clone())
        .await
        .unwrap();
    let recreated = recovered
        .create_session("chat", b, owner_b, Some(json!({"generation":"new"})))
        .await
        .unwrap();
    let branch_id = recreated.view().await.unwrap()["branch"]["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    recreated
        .submit(
            "new-input",
            json!("accepted"),
            InputOptions {
                branch_id: Some(branch_id),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), gate.stream_started.notified())
        .await
        .unwrap();
    assert_eq!(gate.stream_calls.load(Ordering::SeqCst), 1);
    recreated.close().await;

    let path = dir.join("chat").join("sessions").join(b).join("main.jsonl");
    let before = std::fs::read(&path).unwrap();
    gate.enabled.store(false, Ordering::SeqCst);
    gate.release.notify_one();
    recovering.await.unwrap().unwrap();
    let unexpected_dispatch =
        tokio::time::timeout(Duration::from_millis(500), gate.stream_started.notified())
            .await
            .is_ok();
    let after = std::fs::read(&path).unwrap();
    println!(
        "{}",
        json!({
            "protocolCalls":gate.stream_calls.load(Ordering::SeqCst),
            "unexpectedRedispatch":unexpected_dispatch,
            "newJournalBytesBefore":before.len(),
            "newJournalBytesAfter":after.len(),
            "journalUnchanged":before == after,
            "newInputCommitted":String::from_utf8_lossy(&after).contains("new-input")
        })
    );
    assert_eq!(gate.stream_calls.load(Ordering::SeqCst), 1);
    assert!(!unexpected_dispatch);
    assert_eq!(before, after);
    recovered.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}
