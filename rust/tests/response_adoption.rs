//! Original Session batches own the full protocol response, independent of business acceptance.

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, CancelOptions, Channel, Decision, Delegation, Error, GenerationChannel,
    InteractiveChannel, LoopChannel, ModelStream, Protocol, Replay, ServerOptions, Session,
    ToolDefinition, UsageQuery, WorkflowChannel, WorkflowConfiguration, define_delegation,
    define_generation_channel, define_interactive_channel, define_loop_channel, define_tool,
    define_workflow_channel,
};
use tokio::sync::Semaphore;

const ID: &str = "00000000-0000-4000-8000-000000000024";
const WAIT: Duration = Duration::from_secs(5);

fn blocks(text: &str) -> Value {
    json!([
        {"type":"reasoning","text":"私有\n\"\\🙂"},
        {"type":"text","text":""},
        {"type":"text","text":text},
        {"type":"reasoning","text":""},
        {"type":"text","text":""}
    ])
}
fn result(text: &str) -> Value {
    json!({"type":"result","text":text,"blocks":blocks(text),"stop":"stop"})
}
fn call(name: &str, arguments: Value) -> Value {
    let mut value = result("tool preface");
    value["stop"] = json!("tools");
    value["toolCalls"] = json!([{"id":"call-0","name":name,"arguments":arguments.to_string()}]);
    value
}
fn end() -> Value {
    call("end", json!({"answer":"done"}))
}
fn configuration() -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: "probe".into(),
        model: "prov/text".into(),
        instructions: "Probe briefly.".into(),
        tools: Some(vec!["fetch".into()]),
        end: Some(json!({"type":"object"})),
        ..Default::default()
    }
}
fn advance(direct: bool) -> Advance {
    Arc::new(move |_, context| {
        Box::pin(async move {
            if direct {
                let text = context.request("stable", "probe", Some("material")).await?;
                assert_eq!(context.request("stable", "probe", None).await?, text);
                context.finish(json!(text))
            } else {
                let answer = context
                    .investigate("lookup", "probe", Some("material"))
                    .await?;
                context.finish(answer)
            }
        })
    })
}
fn channel(kind: &str) -> Channel {
    match kind {
        "generation" => define_generation_channel(GenerationChannel {
            name: "adopt".into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "Answer".into(),
            // Isolate adopted protocol bodies from the separately owned business output.
            read_output: Some(Arc::new(|_, _| Ok(json!({"accepted":true})))),
            ..Default::default()
        })
        .unwrap()
        .into(),
        "main" | "summary" | "child" => define_interactive_channel(InteractiveChannel {
            name: "adopt".into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "Main lane.".into(),
            tools: Some(vec!["fetch".into()]),
            delegation: (kind == "child").then(|| {
                define_delegation(Delegation {
                    max_generation: 1,
                    max_children: 2,
                    targets: vec![WorkflowConfiguration {
                        name: "child".into(),
                        instructions: "Child lane.".into(),
                        ..configuration()
                    }],
                })
                .unwrap()
            }),
            ..Default::default()
        })
        .unwrap()
        .into(),
        "direct" | "investigation" => define_workflow_channel(WorkflowChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: "adopt".into(),
            version: "1".into(),
            configurations: vec![configuration()],
            initial: Arc::new(|_| Ok(json!({}))),
            advance: advance(kind == "direct"),
            progress: None,
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            read_output: None,
            delegation: None,
            timeout_ms: None,
        })
        .unwrap()
        .into(),
        "loop" => define_loop_channel(LoopChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: "adopt".into(),
            version: "1".into(),
            interval_ms: 3_600_000,
            configurations: vec![configuration()],
            initial: Arc::new(|_| Ok(json!({}))),
            advance: advance(false),
            progress: None,
            timeout_ms: None,
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            read_output: None,
            delegation: None,
        })
        .unwrap()
        .into(),
        _ => panic!("unknown fixture kind"),
    }
}

struct Script {
    events: Mutex<VecDeque<Value>>,
    child: Mutex<VecDeque<Value>>,
    requests: Mutex<Vec<Value>>,
    calls: AtomicUsize,
    // A real filesystem failure is installed only at the selected protocol dispatch.
    fail_at: Option<(usize, PathBuf)>,
    park: Option<Arc<Semaphore>>,
}
impl Script {
    fn new(events: Vec<Value>) -> Arc<Self> {
        Arc::new(Self {
            events: Mutex::new(events.into()),
            child: Mutex::new(VecDeque::new()),
            requests: Mutex::new(Vec::new()),
            calls: AtomicUsize::new(0),
            fail_at: None,
            park: None,
        })
    }
}
#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let index = self.calls.fetch_add(1, Ordering::SeqCst);
        self.requests.lock().unwrap().push(request.clone());
        let child = request["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap()
            .contains("Child lane.");
        let ask = request["payload"]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| {
                message["content"]
                    .as_str()
                    .unwrap_or_default()
                    .contains("Answer this inquiry only")
            });
        if let Some((at, path)) = &self.fail_at {
            if *at == index || (*at == usize::MAX && child && !ask) {
                std::fs::write(path, b"not a directory").unwrap();
            }
        }
        let mut event = if ask {
            result("ask answer")
        } else if child {
            self.child
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected child model call")
        } else {
            self.events
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected model call")
        };
        // An ask follows a real conversation_create receipt, using that child's ID.
        if event["toolCalls"][0]["name"] == "conversation_message" {
            let create = request["payload"]["messages"]
                .as_array()
                .unwrap()
                .iter()
                .rev()
                .find(|message| {
                    message["role"] == "tool" && message["name"] == "conversation_create"
                })
                .unwrap();
            let receipt: Value = serde_json::from_str(create["content"].as_str().unwrap()).unwrap();
            event["toolCalls"][0]["arguments"] = json!(json!({
                "mode":"ask","conversationId":receipt["conversationId"],"content":"What is known?"
            }).to_string());
        }
        let park = self.park.clone();
        Ok(Box::pin(async_stream::stream! {
            yield Ok(json!({"type":"usage","usage":{"input":13,"output":0},"finalFields":["input","output"]}));
            yield Ok(json!({"type":"delta","kind":"text","text":"unadopted preview"}));
            if let Some(park) = park { park.add_permits(1); std::future::pending::<()>().await; }
            yield Ok(event);
        }))
    }
}
fn server(path: &Path, declaration: Channel, protocol: Arc<Script>, window: u64) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir:path.into(), channels:vec![declaration],
        providers:vec![json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1",
            "auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"text","contextTokens":window,"maxOutputTokens":200}]})],
        mcp_sources: Vec::new(), registered_tools:vec![define_tool(ToolDefinition {
            name:"fetch".into(), description:"Fetch".into(), parameters:json!({"type":"object"}), parse:None,
            execute:Arc::new(|_| Box::pin(async { Ok(json!("x".repeat(6000))) })),
            to_model:Some(Arc::new(|value| Ok(value.as_str().unwrap().into()))), sources:vec![], replay:Replay::Safe,
        }).unwrap()],
        authorize:Arc::new(|_| Decision::Allow), resolve_credential:Arc::new(|_,_| Ok("secret".into())), protocol:Some(protocol),
    }).unwrap()
}
async fn open(owner: &AgentServer) -> Arc<Session> {
    owner
        .create_session("adopt", ID, json!({"namespace":"test","id":"owner"}), None)
        .await
        .unwrap()
}
async fn submit(session: &Arc<Session>) -> Value {
    tokio::time::timeout(WAIT, session.submit("input", "question").unwrap().wait())
        .await
        .unwrap()
}
fn journal(path: &Path) -> PathBuf {
    path.join("adopt").join(format!("{ID}.jsonl"))
}
fn artifacts(path: &Path) -> PathBuf {
    path.join("adopt").join(format!("{ID}.artifacts"))
}
fn rows(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(journal(path))
        .unwrap()
        .lines()
        .map(|line| {
            assert!(line.len() + 1 <= 1_048_576);
            serde_json::from_str(line).unwrap()
        })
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
fn adopted(path: &Path) -> Vec<(String, Value)> {
    let rows = rows(path);
    let mut first_requests = BTreeMap::new();
    let mut results = Vec::new();
    for row in &rows {
        let changes = row["changes"].as_array().unwrap();
        for change in changes {
            let id = change["id"].as_str().unwrap();
            if id.starts_with("request:") {
                first_requests
                    .entry(id.to_owned())
                    .or_insert_with(|| change["value"].clone());
            }
        }
        for change in changes.iter().filter(|change| {
            change["id"].as_str().unwrap().starts_with("attempt:")
                && change["value"]["status"] == "succeeded"
        }) {
            let attempt = &change["value"];
            let reference = attempt["responseRef"].as_str().unwrap();
            let id = format!("request:{reference}");
            let request = &changes
                .iter()
                .find(|change| change["id"] == id)
                .expect("original result shares attempt seq")["value"];
            assert!(matches!(
                request["owner"]["submissionId"].as_str(),
                Some("input" | "next")
            ));
            let mut metadata = request.clone();
            metadata.as_object_mut().unwrap().remove("result");
            metadata.as_object_mut().unwrap().remove("resultBody");
            assert_eq!(
                metadata, first_requests[&id],
                "frozen metadata is unchanged"
            );
            assert_eq!(attempt["usage"], json!({"input":13,"output":0}));
            assert_eq!(attempt["finalFields"], json!(["input", "output"]));
            assert!(attempt.get("text").is_none());
            assert!(attempt.get("blocks").is_none());
            let body = if let Some(descriptor) = request.get("resultBody") {
                let body = std::fs::read(artifacts(path).join(format!(
                    "{}.json",
                    descriptor["artifactRef"].as_str().unwrap()
                )))
                .unwrap();
                assert_eq!(body.len() as u64, descriptor["bytes"]);
                let body: Value = serde_json::from_slice(&body).unwrap();
                body["blocks"].clone()
            } else {
                request["result"]["blocks"].clone()
            };
            let text: String = body
                .as_array()
                .unwrap()
                .iter()
                .filter(|block| block["type"] == "text")
                .map(|block| block["text"].as_str().unwrap())
                .collect();
            let result = json!({"text":text,"blocks":body,"stop":request["result"]["stop"]});
            assert_eq!(attempt["stop"], result["stop"]);
            results.push((reference.into(), result));
        }
    }
    results
}
fn check_usage(session: &Session, count: usize) {
    let usage = session
        .usage(UsageQuery {
            request_id: Some("input"),
            investigation_ref: None,
        })
        .unwrap();
    assert_eq!(usage["totals"]["attempts"], count);
    assert_eq!(usage["totals"]["tokens"]["total"], count * 13);
}

#[tokio::test]
async fn original_success_batches_cover_generation_main_direct_investigation_and_loop_hot_and_cold()
{
    for kind in ["generation", "main", "direct", "investigation", "loop"] {
        let directory = tempfile::tempdir().unwrap();
        let event = if matches!(kind, "investigation" | "loop") {
            end()
        } else {
            result("你好\n\"\\🙂")
        };
        let expected = json!({"text":event["text"],"blocks":event["blocks"],"stop":event["stop"]});
        let script = Script::new(vec![event]);
        let declaration = channel(kind);
        let owner = server(directory.path(), declaration.clone(), script.clone(), 8192);
        let session = open(&owner).await;
        let outcome = submit(&session).await;
        assert_eq!(outcome["status"], "completed", "{kind}: {outcome}");
        let saved = adopted(directory.path());
        assert_eq!(saved.len(), 1);
        assert_eq!(saved[0].1, expected);
        check_usage(&session, 1);
        if kind == "direct" {
            let row = rows(directory.path())
                .into_iter()
                .find(|row| {
                    row["changes"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|change| change["value"]["responseRef"] == saved[0].0)
                })
                .unwrap();
            let cached = &row["changes"]
                .as_array()
                .unwrap()
                .iter()
                .find(|change| change["id"] == "workflow")
                .unwrap()["value"]["requests"]["stable"];
            assert_eq!(
                cached,
                &json!({"status":"completed","responseRef":saved[0].0})
            );
            assert!(cached.get("text").is_none());
            assert_eq!(
                session.response(saved[0].0.as_str()).unwrap()["text"],
                expected["text"]
            );
        }
        owner.close().await;
        let before = std::fs::read(journal(directory.path())).unwrap();
        let cold = server(directory.path(), declaration, script.clone(), 8192);
        let reopened = open(&cold).await;
        assert_eq!(submit(&reopened).await, outcome);
        check_usage(&reopened, 1);
        assert_eq!(adopted(directory.path()), saved);
        assert_eq!(script.calls.load(Ordering::SeqCst), 1);
        assert_eq!(std::fs::read(journal(directory.path())).unwrap(), before);
        cold.close().await;
    }
}

#[tokio::test]
async fn escaped_300k_body_uses_original_request_artifact_with_small_business_output() {
    let directory = tempfile::tempdir().unwrap();
    let text = "\"\\\n".repeat(100_000);
    assert_eq!(text.len(), 300_000);
    let script = Script::new(vec![result(&text)]);
    let owner = server(
        directory.path(),
        channel("generation"),
        script.clone(),
        8192,
    );
    let session = open(&owner).await;
    assert_eq!(
        submit(&session).await,
        json!({"status":"completed","output":{"accepted":true}})
    );
    let saved = adopted(directory.path());
    assert_eq!(saved[0].1["blocks"], blocks(&text));
    assert_eq!(saved[0].1["text"], text);
    assert!(
        records(directory.path())[&format!("request:{}", saved[0].0)]
            .get("resultBody")
            .is_some()
    );
    owner.close().await;
    let cold = server(
        directory.path(),
        channel("generation"),
        script.clone(),
        8192,
    );
    let reopened = open(&cold).await;
    assert_eq!(submit(&reopened).await["status"], "completed");
    assert_eq!(adopted(directory.path()), saved);
    assert_eq!(script.calls.load(Ordering::SeqCst), 1);
    cold.close().await;
}

#[tokio::test]
async fn real_body_directory_failure_fails_original_attempt_once_without_result_or_cache() {
    for kind in ["generation", "direct"] {
        let directory = tempfile::tempdir().unwrap();
        let script = Arc::new(Script {
            fail_at: Some((0, artifacts(directory.path()))),
            ..Arc::try_unwrap(Script::new(vec![result(&"large".repeat(3000))]))
                .ok()
                .unwrap()
        });
        let owner = server(directory.path(), channel(kind), script.clone(), 8192);
        let session = open(&owner).await;
        assert_eq!(
            submit(&session).await,
            json!({"status":"failed","code":"storage-failed"})
        );
        let held = records(directory.path());
        let attempts: Vec<_> = held
            .iter()
            .filter(|(id, _)| id.starts_with("attempt:"))
            .collect();
        assert_eq!(attempts.len(), 1);
        let (id, attempt) = attempts[0];
        assert_eq!(attempt["status"], "failed");
        assert_eq!(attempt["error"]["code"], "storage-failed");
        assert_eq!(attempt["usage"], json!({"input":13,"output":0}));
        assert_eq!(
            rows(directory.path())
                .iter()
                .flat_map(|row| row["changes"].as_array().unwrap())
                .filter(|change| change["id"] == *id)
                .count(),
            2
        );
        for field in ["text", "blocks", "stop", "responseRef"] {
            assert!(attempt.get(field).is_none());
        }
        assert!(
            held.iter()
                .filter(|(id, _)| id.starts_with("request:"))
                .all(|(_, request)| request.get("result").is_none())
        );
        if kind == "direct" {
            assert!(held["workflow"]["requests"].get("stable").is_none());
        }
        assert_eq!(script.calls.load(Ordering::SeqCst), 1);
        check_usage(&session, 1);
        owner.close().await;
    }
}

#[tokio::test]
async fn child_and_ask_adopt_their_own_original_requests() {
    let directory = tempfile::tempdir().unwrap();
    let script = Arc::new(Script {
        child: Mutex::new(vec![end()].into()),
        ..Arc::try_unwrap(Script::new(vec![
            call(
                "conversation_create",
                json!({"key":"child","target":"child","material":"investigate"}),
            ),
            call("conversation_observe", json!({"wait":true})),
            call("conversation_message", json!({})),
            result("parent done"),
        ]))
        .ok()
        .unwrap()
    });
    let declaration = channel("child");
    let owner = server(directory.path(), declaration.clone(), script.clone(), 8192);
    let session = open(&owner).await;
    assert_eq!(submit(&session).await["status"], "completed");
    let saved = adopted(directory.path());
    assert_eq!(saved.len(), 6);
    let held = records(directory.path());
    assert!(saved.iter().any(
        |(reference, result)| held[&format!("request:{reference}")]["purpose"] == "ask"
            && result["text"] == "ask answer"
    ));
    assert!(
        held.iter()
            .any(|(id, child)| id.starts_with("conversation:child:")
                && child["status"] == "completed")
    );
    check_usage(&session, 6);
    owner.close().await;
    let cold = server(directory.path(), declaration, script.clone(), 8192);
    let reopened = open(&cold).await;
    assert_eq!(submit(&reopened).await["status"], "completed");
    assert_eq!(adopted(directory.path()), saved);
    check_usage(&reopened, 6);
    assert_eq!(script.calls.load(Ordering::SeqCst), 6);
    cold.close().await;
}

#[tokio::test]
async fn child_body_failure_closes_the_child_owner_without_resampling() {
    let directory = tempfile::tempdir().unwrap();
    let script = Arc::new(Script {
        child: Mutex::new(vec![result(&"large".repeat(3000))].into()),
        fail_at: Some((usize::MAX, artifacts(directory.path()))),
        ..Arc::try_unwrap(Script::new(vec![
            call(
                "conversation_create",
                json!({"key":"child","target":"child","material":"investigate"}),
            ),
            call("conversation_observe", json!({"wait":true})),
            result("parent done"),
        ]))
        .ok()
        .unwrap()
    });
    let owner = server(directory.path(), channel("child"), script.clone(), 8192);
    let session = open(&owner).await;
    assert_eq!(submit(&session).await["status"], "completed");
    let held = records(directory.path());
    let child = held
        .iter()
        .find(|(id, _)| id.starts_with("conversation:child:"))
        .unwrap()
        .1;
    assert_eq!(child["status"], "failed");
    assert_eq!(child["code"], "storage-failed");
    assert_eq!(
        held[&format!("turn:{}", child["turnId"].as_str().unwrap())]["status"],
        "failed"
    );
    let failures: Vec<_> = held
        .iter()
        .filter(|(id, attempt)| id.starts_with("attempt:") && attempt["status"] == "failed")
        .collect();
    assert_eq!(failures.len(), 1);
    assert_eq!(failures[0].1["error"]["code"], "storage-failed");
    let failed_request = held
        .iter()
        .find(|(id, request)| {
            id.starts_with("request:")
                && request["owner"]["turnId"] == child["turnId"]
                && request["owner"]["conversationKey"] == child["key"]
        })
        .unwrap()
        .1;
    assert!(failed_request.get("result").is_none());
    assert_eq!(script.calls.load(Ordering::SeqCst), 4);
    owner.close().await;
}

fn summary_text() -> String {
    [
        "任务与约束",
        "事实与证据",
        "已完成动作",
        "未决问题",
        "当时的工作位置",
    ]
    .map(|heading| format!("{heading}\n无记录"))
    .join("\n")
}

#[tokio::test]
async fn summary_response_adopts_once_and_body_failure_does_not_start_a_second_attempt() {
    for fail in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let summary = if fail {
            "summary".repeat(2000)
        } else {
            summary_text()
        };
        let script = Arc::new(Script {
            fail_at: fail.then(|| (2, artifacts(directory.path()))),
            ..Arc::try_unwrap(Script::new(vec![
                call("fetch", json!({})),
                result(&"a".repeat(6000)),
                result(&summary),
                result("done"),
            ]))
            .ok()
            .unwrap()
        });
        let declaration = channel("summary");
        let owner = server(directory.path(), declaration.clone(), script.clone(), 6000);
        let session = open(&owner).await;
        assert_eq!(submit(&session).await["status"], "completed");
        let next = tokio::time::timeout(
            WAIT,
            session.submit("next", &"u".repeat(6000)).unwrap().wait(),
        )
        .await
        .unwrap();
        let held = records(directory.path());
        let (summary_id, summary_request) = held
            .iter()
            .find(|(id, request)| id.starts_with("request:") && request["purpose"] == "summary")
            .expect("real summary dispatch");
        let reference = summary_id.strip_prefix("request:").unwrap();
        let attempt = &held[&format!("attempt:{reference}:1")];
        assert_eq!(
            held.keys()
                .filter(|id| id.starts_with(&format!("attempt:{reference}:")))
                .count(),
            1
        );
        if fail {
            assert_eq!(next["code"], "storage-failed");
            assert_eq!(attempt["status"], "failed");
            assert_eq!(attempt["error"]["code"], "storage-failed");
            assert!(summary_request.get("result").is_none());
            assert_eq!(script.calls.load(Ordering::SeqCst), 3);
        } else {
            assert_eq!(next["status"], "completed");
            assert!(
                adopted(directory.path())
                    .iter()
                    .any(|(selected, result)| selected == reference && result["text"] == summary)
            );
            assert_eq!(script.calls.load(Ordering::SeqCst), 4);
        }
        owner.close().await;
        let saved = adopted(directory.path());
        let cold = server(directory.path(), declaration, script.clone(), 6000);
        let reopened = open(&cold).await;
        assert_eq!(
            tokio::time::timeout(WAIT, reopened.submit("next", "retry").unwrap().wait())
                .await
                .unwrap(),
            next
        );
        assert_eq!(adopted(directory.path()), saved);
        assert_eq!(
            script.calls.load(Ordering::SeqCst),
            if fail { 3 } else { 4 }
        );
        cold.close().await;
    }
}

#[tokio::test]
async fn business_read_output_rejection_keeps_adopted_protocol_response() {
    let directory = tempfile::tempdir().unwrap();
    let declaration: Channel = define_generation_channel(GenerationChannel {
        name: "adopt".into(),
        version: "1".into(),
        model: "prov/text".into(),
        read_output: Some(Arc::new(|_, _| Err(Error::new("business-rejected", 400)))),
        ..Default::default()
    })
    .unwrap()
    .into();
    let script = Script::new(vec![result("protocol answer")]);
    let owner = server(directory.path(), declaration, script.clone(), 8192);
    let session = open(&owner).await;
    assert_eq!(submit(&session).await["code"], "business-rejected");
    assert_eq!(adopted(directory.path())[0].1["text"], "protocol answer");
    check_usage(&session, 1);
    assert_eq!(script.calls.load(Ordering::SeqCst), 1);
    owner.close().await;
}

#[tokio::test]
async fn cancellation_and_close_leave_no_late_protocol_result() {
    for close in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let entered = Arc::new(Semaphore::new(0));
        let script = Arc::new(Script {
            park: Some(entered.clone()),
            ..Arc::try_unwrap(Script::new(vec![result("late")]))
                .ok()
                .unwrap()
        });
        let owner = server(
            directory.path(),
            channel("generation"),
            script.clone(),
            8192,
        );
        let session = open(&owner).await;
        let _submission = session.submit("input", "question").unwrap();
        tokio::time::timeout(WAIT, entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        let owner = Some(owner);
        let owner = if close {
            owner.unwrap().close().await;
            None
        } else {
            session.cancel(CancelOptions::default()).await.unwrap();
            owner
        };
        session.when_idle().await.unwrap();
        assert!(adopted(directory.path()).is_empty());
        assert!(
            records(directory.path())
                .iter()
                .filter(|(id, _)| id.starts_with("request:"))
                .all(|(_, request)| request.get("result").is_none())
        );
        assert_eq!(script.calls.load(Ordering::SeqCst), 1);
        if let Some(owner) = owner {
            owner.close().await;
        }
    }
}
