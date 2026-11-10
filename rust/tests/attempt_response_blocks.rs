//! Protocol result blocks survive the real Session attempt lifecycle.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Decision, Error, GenerationChannel, ModelStream, Protocol, ServerOptions,
    define_generation_channel,
};

const ID: &str = "00000000-0000-4000-8000-000000000012";

struct Script {
    result: Value,
    calls: AtomicUsize,
}
#[async_trait]
impl Protocol for Script {
    async fn stream(&self, _: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let mut result = self.result.clone();
        result["usage"] = json!({"output":0});
        result["finalFields"] = json!(["output"]);
        Ok(Box::pin(async_stream::stream! {
            yield Ok(json!({"type":"usage","usage":{"input":17},"finalFields":["input"]}));
            // A preview is deliberately unrelated to the accepted result.
            yield Ok(json!({"type":"delta","kind":"text","text":"not the result"}));
            yield Ok(result);
        }))
    }
}
fn server(path: &Path, protocol: Arc<Script>) -> AgentServer {
    let channel = define_generation_channel(GenerationChannel {
        name: "blocks".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Answer".into(),
        ..Default::default()
    })
    .unwrap();
    AgentServer::create(ServerOptions {
        data_dir: path.into(), channels: vec![channel.into()], mcp_sources: Vec::new(), registered_tools: vec![],
        providers: vec![json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1",
            "auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"text","contextTokens":8192,"maxOutputTokens":512}]})],
        authorize: Arc::new(|_| Decision::Allow), resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol),
    }).unwrap()
}
fn revisions(path: &Path) -> Vec<Value> {
    let rows: Vec<Value> = std::fs::read_to_string(path.join("blocks").join(format!("{ID}.jsonl")))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let mut requests = std::collections::BTreeMap::new();
    let mut attempts = Vec::new();
    for row in rows {
        let changes = row["changes"].as_array().unwrap();
        for change in changes {
            if let Some(reference) = change["id"].as_str().unwrap().strip_prefix("request:") {
                requests.insert(reference.to_owned(), change["value"].clone());
            }
        }
        for change in changes {
            if !change["id"].as_str().unwrap().starts_with("attempt:") {
                continue;
            }
            let mut change = change.clone();
            if let Some(reference) = change["value"]["responseRef"].as_str().map(str::to_owned) {
                // These fixtures have small inline canonical bodies. Resolve only
                // the original reference, just as the real cold Journal does.
                let result = &requests[&reference]["result"];
                assert!(result["blocks"].is_array());
                let text: String = result["blocks"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|block| block["type"] == "text")
                    .map(|block| block["text"].as_str().unwrap())
                    .collect();
                change["value"]["text"] = json!(text);
                change["value"]["blocks"] = result["blocks"].clone();
                assert!(changes.iter().any(|candidate| candidate["id"]
                    == format!("request:{reference}")
                    && candidate["value"]["result"] == *result));
            }
            attempts.push(change);
        }
    }
    attempts
}
async fn run_case(result: Value, expected: Option<Value>) {
    let directory = tempfile::tempdir().unwrap();
    let protocol = Arc::new(Script {
        result: result.clone(),
        calls: AtomicUsize::new(0),
    });
    let owner = server(directory.path(), protocol.clone());
    let principal = json!({"namespace":"test","id":"alice"});
    let session = owner
        .create_session("blocks", ID, principal.clone(), None)
        .await
        .unwrap();
    let submission = session.submit("input", "question").unwrap();
    let outcome = tokio::time::timeout(Duration::from_secs(5), submission.wait())
        .await
        .unwrap();
    let changes = revisions(directory.path());
    assert_eq!(changes.len(), 2);
    assert_eq!(changes[0]["id"], changes[1]["id"]);
    let pending = &changes[0]["value"];
    let attempt = &changes[1]["value"];
    assert_eq!(pending["status"], "pending");
    assert_eq!(attempt["number"], 1);
    assert_eq!(attempt["startedAt"], pending["startedAt"]);
    assert!(attempt["startedAt"].is_string());
    assert!(attempt["finishedAt"].is_string());
    assert_eq!(attempt["usage"], json!({"input":17,"output":0}));
    assert_eq!(attempt["finalFields"], json!(["input", "output"]));
    if let Some(blocks) = expected {
        assert_eq!(outcome["status"], "completed");
        assert_eq!(attempt["status"], "succeeded");
        assert_eq!(attempt["text"], result["text"]);
        assert_eq!(attempt["stop"], result["stop"]);
        assert_eq!(attempt["blocks"], blocks);
        let mut independent = attempt.clone();
        independent["blocks"] = json!([]);
        assert_eq!(revisions(directory.path()), changes);
    } else {
        assert_eq!(outcome["code"], "invalid-stream");
        assert_eq!(attempt["status"], "failed");
        assert_eq!(attempt["error"]["code"], "invalid-stream");
        assert!(attempt.get("blocks").is_none());
        assert!(attempt.get("text").is_none());
        assert!(
            changes
                .iter()
                .all(|change| change["value"]["status"] != "succeeded")
        );
    }
    owner.close().await;
    let reopened_owner = server(directory.path(), protocol.clone());
    let reopened = reopened_owner
        .create_session("blocks", ID, principal, None)
        .await
        .unwrap();
    reopened.view().unwrap();
    let replay = reopened.submit("input", "question").unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), replay.wait())
            .await
            .unwrap(),
        outcome
    );
    assert_eq!(revisions(directory.path()), changes);
    assert_eq!(protocol.calls.load(Ordering::SeqCst), 1);
    reopened_owner.close().await;
}

#[tokio::test]
async fn ordered_blocks_preserve_unicode_escapes_empty_and_adjacent_blocks_on_cold_open() {
    let blocks = json!([
        {"type":"reasoning","text":"思考\n\"\\🙂"},
        {"type":"text","text":"你好\n"},
        {"type":"text","text":""},
        {"type":"text","text":"\"\\🙂"},
        {"type":"reasoning","text":""},
        {"type":"reasoning","text":"done"}
    ]);
    run_case(
        json!({"type":"result","text":"你好\n\"\\🙂","stop":"stop","blocks":blocks}),
        Some(blocks),
    )
    .await;
}

#[tokio::test]
async fn reasoning_only_and_explicit_empty_blocks_remain_complete() {
    for blocks in [
        json!([{"type":"reasoning","text":"only reasoning"}]),
        json!([]),
    ] {
        run_case(
            json!({"type":"result","text":"","stop":"stop","blocks":blocks}),
            Some(blocks),
        )
        .await;
    }
}

#[tokio::test]
async fn only_missing_blocks_synthesize_the_actual_text() {
    for text in ["answer\n\"\\🙂", ""] {
        let blocks = if text.is_empty() {
            json!([])
        } else {
            json!([{"type":"text","text":text}])
        };
        run_case(
            json!({"type":"result","text":text,"stop":"stop"}),
            Some(blocks),
        )
        .await;
    }
}

#[tokio::test]
async fn invalid_explicit_blocks_fail_the_original_pending_without_losing_usage() {
    for blocks in [
        Value::Null,
        json!({}),
        json!([null]),
        json!(["text"]),
        json!([{"type":"text","text":"answer","extra":true}]),
        json!([{"type":"text"}]),
        json!([{"text":"answer"}]),
        json!([{"type":"image","text":"answer"}]),
        json!([{"type":1,"text":"answer"}]),
        json!([{"type":"text","text":1}]),
        json!([{"type":"reasoning","text":null}]),
        json!([{"type":"text","text":"different"}]),
        json!([]),
    ] {
        run_case(
            json!({"type":"result","text":"answer","stop":"stop","blocks":blocks}),
            None,
        )
        .await;
    }
}

#[tokio::test]
async fn invalid_text_and_stop_remain_protocol_failures() {
    for result in [
        json!({"type":"result","text":null,"stop":"stop"}),
        json!({"type":"result","text":7,"stop":"stop"}),
        json!({"type":"result","stop":"stop"}),
        json!({"type":"result","text":"answer","stop":"unknown"}),
    ] {
        run_case(result, None).await;
    }
}
