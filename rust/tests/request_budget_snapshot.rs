//! Original request budget is persisted with its payload; no public context reader.
use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Channel, Decision, Error, GenerationChannel, InteractiveChannel,
    LoopChannel, ModelStream, Protocol, Replay, ServerOptions, Session, ToolDefinition,
    WorkflowChannel, WorkflowConfiguration,
};
use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
const WAIT: Duration = Duration::from_secs(8);
#[derive(Default)]
struct Script {
    outcomes: Mutex<VecDeque<Result<Value, Error>>>,
    wire: Mutex<Vec<Value>>,
}
impl Script {
    fn push(&self, value: Value) {
        self.outcomes.lock().unwrap().push_back(Ok(value));
    }
}
#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.wire.lock().unwrap().push(request);
        let outcome = self
            .outcomes
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected model");
        Ok(Box::pin(futures_util::stream::once(async move { outcome })))
    }
}
fn text(value: &str) -> Value {
    json!({"type":"result","text":value,"stop":"stop"})
}
fn call(name: &str, args: Value) -> Value {
    json!({"type":"result","text":"","stop":"tools","toolCalls":[{"id":"p0","name":name,"arguments":args.to_string()}]})
}
fn config() -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: "probe".into(),
        model: "prov/text".into(),
        max_output_tokens: Some(150),
        tools: Some(vec!["fetch".into()]),
        end: Some(json!({"type":"object"})),
        ..Default::default()
    }
}
fn channel(kind: &str) -> Channel {
    let advance: Advance = if kind == "direct" {
        Arc::new(|_, ctx| {
            Box::pin(async move {
                let result = ctx.request("one", "probe", Some("直接🙂")).await?;
                ctx.finish(json!(result))
            })
        })
    } else {
        Arc::new(|_, ctx| {
            Box::pin(async move {
                let result = ctx.investigate("one", "probe", Some("调查🙂")).await?;
                ctx.finish(result)
            })
        })
    };
    match kind {
        "gen" => GenerationChannel {
            name: "gen".into(),
            version: "1".into(),
            model: "prov/text".into(),
            max_output_tokens: Some(150),
            ..Default::default()
        }
        .into(),
        "chat" => InteractiveChannel {
            name: "chat".into(),
            version: "1".into(),
            model: "prov/text".into(),
            max_output_tokens: Some(150),
            tools: Some(vec!["fetch".into()]),
            ..Default::default()
        }
        .into(),
        "loop" => LoopChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: "loop".into(),
            version: "1".into(),
            interval_ms: 3600000,
            configurations: vec![config()],
            initial: Arc::new(|_| Ok(json!({}))),
            progress: None,
            advance,
            read_output: None,
            timeout_ms: None,
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            delegation: None,
        }
        .into(),
        _ => WorkflowChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: kind.into(),
            version: "1".into(),
            configurations: vec![config()],
            initial: Arc::new(|_| Ok(json!({}))),
            progress: None,
            advance,
            read_output: None,
            delegation: None,
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            timeout_ms: None,
        }
        .into(),
    }
}
fn server(
    dir: &Path,
    kind: &str,
    window: Option<u64>,
    script: &Arc<Script>,
    credentials: &Arc<AtomicUsize>,
) -> AgentServer {
    let mut model = json!({"id":"text","wireModelId":"wire-text","maxOutputTokens":200});
    if let Some(window) = window {
        model["contextTokens"] = json!(window);
    }
    let credentials = credentials.clone();
    AgentServer::create(ServerOptions{data_dir:dir.into(),channels:vec![channel(kind)],providers:vec![json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[model]})],
        mcp_sources: Vec::new(), registered_tools:vec![ToolDefinition{name:"fetch".into(),description:if window==Some(2_000_000){"x".repeat(1_100_000)}else{"Read材料".into()},parameters:json!({"type":"object"}),parse:None,execute:Arc::new(|_|Box::pin(async{Ok(json!("x".repeat(6000)))})),to_model:Some(Arc::new(|value|Ok(value.as_str().unwrap().into()))),sources:vec![],replay:Replay::Safe}],
        authorize:Arc::new(|_|Decision::Allow),resolve_credential:Arc::new(move|_,_|{credentials.fetch_add(1,Ordering::SeqCst);Ok("secret".into())}),protocol:Some(script.clone())}).unwrap()
}
async fn open(owner: &AgentServer, kind: &str, id: &str) -> Arc<Session> {
    owner
        .create_session(kind, id, json!({"namespace":"test","id":"owner"}), None)
        .await
        .unwrap()
}
async fn done(session: &Arc<Session>, rid: &str, content: &str) -> Value {
    let submission = session.submit(rid, content).unwrap();
    let result = tokio::time::timeout(WAIT, submission.wait()).await.unwrap();
    session.when_idle().await.unwrap();
    result
}
fn file(dir: &Path, kind: &str, id: &str) -> std::path::PathBuf {
    dir.join(kind).join(format!("{id}.jsonl"))
}
fn rows(dir: &Path, kind: &str, id: &str) -> Vec<Value> {
    std::fs::read_to_string(file(dir, kind, id))
        .unwrap()
        .lines()
        .map(|row| serde_json::from_str(row).unwrap())
        .collect()
}
fn records(rows: &[Value]) -> BTreeMap<String, Value> {
    rows.iter()
        .flat_map(|row| row["changes"].as_array().unwrap())
        .map(|change| {
            (
                change["id"].as_str().unwrap().into(),
                change["value"].clone(),
            )
        })
        .collect()
}
// Public Protocol receives the actual adapter payload. Measuring only its
// messages/tools matches the runtime's unique wire-input estimator exactly.
fn wire_estimate(payload: &Value) -> usize {
    let messages=payload["messages"].as_array().unwrap().iter().map(|message|{
        match message["role"].as_str(){
            Some("tool")=>json!({"role":"tool","tool_call_id":message.get("callId"),"content":message.get("content")}),
            Some("assistant") if message["toolCalls"].as_array().is_some_and(|calls|!calls.is_empty())=>json!({"role":"assistant","content":message.get("content"),"tool_calls":message["toolCalls"].as_array().unwrap().iter().map(|call|json!({"id":call.get("id"),"type":"function","function":{"name":call.get("name"),"arguments":call.get("arguments")}})).collect::<Vec<_>>()}),
            _=>json!({"role":message.get("role"),"content":message.get("content")})
        }
    }).collect::<Vec<_>>();
    let mut input = json!({"messages":messages});
    if let Some(tools) = payload["tools"].as_array() {
        input["tools"]=json!(tools.iter().map(|tool|json!({"type":"function","function":{"name":tool.get("name"),"description":tool.get("description"),"parameters":tool.get("parameters")}})).collect::<Vec<_>>());
    }
    serde_json::to_vec(&input).unwrap().len().div_ceil(3)
}
fn assert_initial_basis(rows: &[Value], window: Option<u64>, script: &Script) {
    let mut first = BTreeMap::new();
    for row in rows {
        for change in row["changes"].as_array().unwrap() {
            if change["id"].as_str().unwrap().starts_with("request:") {
                first
                    .entry(change["id"].as_str().unwrap())
                    .or_insert(&change["value"]);
            }
        }
    }
    let wire = script.wire.lock().unwrap();
    assert!(!first.is_empty());
    for request in first.values() {
        let basis = &request["contextBudget"];
        assert_eq!(basis["contextTokens"], json!(window));
        assert_eq!(basis["reservedOutputTokens"], 150);
        assert_eq!(basis["headroomTokens"], 0);
        assert_eq!(basis.as_object().unwrap().len(), 4);
    }
    for dispatch in wire.iter() {
        let payload = &dispatch["payload"];
        assert!(payload.get("contextBudget").is_none());
        assert_eq!(payload["model"], "wire-text");
        let request = first.values().find(|request| {
            request["messages"] == payload["messages"] && request["purpose"] != "summary"
        });
        // Tool histories use wire field names, so exact payload matching is only
        // needed for each simple first dispatch in the carrier coverage test.
        if let Some(request) = request {
            assert_eq!(
                request["contextBudget"]["estimatedInputTokens"],
                wire_estimate(payload)
            );
        }
    }
}

#[tokio::test]
async fn every_actual_carrier_persists_budget_in_first_request_batch_without_extra_dispatch_or_credentials()
 {
    for (kind, origin) in [
        ("gen", "generation"),
        ("chat", "interactive-turn"),
        ("direct", "investigation"),
        ("flow", "investigation"),
        ("loop", "loop-round"),
    ] {
        for window in [Some(20000)] {
            let dir = tempfile::tempdir().unwrap();
            let script = Arc::new(Script::default());
            let credentials = Arc::new(AtomicUsize::new(0));
            let id = uuid::Uuid::new_v4().to_string();
            let owner = server(dir.path(), kind, window, &script, &credentials);
            let session = open(&owner, kind, &id).await;
            script.push(if matches!(kind, "flow" | "loop") {
                call("end", json!({"done":true}))
            } else {
                text("完成🙂")
            });
            assert_eq!(
                done(&session, "r1", "输入汉字🙂").await["status"],
                "completed"
            );
            let data = rows(dir.path(), kind, &id);
            assert_initial_basis(&data, window, &script);
            let saved = records(&data);
            let request = saved
                .iter()
                .find(|(key, _)| key.starts_with("request:"))
                .unwrap()
                .1;
            assert_eq!(request["origin"], origin);
            assert_eq!(script.wire.lock().unwrap().len(), 1);
            assert_eq!(credentials.load(Ordering::SeqCst), 1);
            let before = std::fs::read(file(dir.path(), kind, &id)).unwrap();
            let basis = request["contextBudget"].clone();
            owner.close().await;
            let cold = server(dir.path(), kind, Some(99999), &script, &credentials);
            open(&cold, kind, &id).await;
            assert_eq!(
                records(&rows(dir.path(), kind, &id))
                    .iter()
                    .find(|(key, _)| key.starts_with("request:"))
                    .unwrap()
                    .1["contextBudget"],
                basis
            );
            assert_eq!(std::fs::read(file(dir.path(), kind, &id)).unwrap(), before);
            cold.close().await;
        }
    }
}

#[tokio::test]
async fn real_compaction_source_marker_summary_and_replacement_have_independent_payload_estimates()
{
    for retry in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let script = Arc::new(Script::default());
        let credentials = Arc::new(AtomicUsize::new(0));
        let id = uuid::Uuid::new_v4().to_string();
        let owner = server(dir.path(), "chat", Some(6000), &script, &credentials);
        let session = open(&owner, "chat", &id).await;
        script.push(call("fetch", json!({"q":"first"})));
        script.push(text(&"a".repeat(6000)));
        assert_eq!(
            done(&session, "r1", "first constraint").await["status"],
            "completed"
        );
        let summary = [
            "任务与约束",
            "事实与证据",
            "已完成动作",
            "未决问题",
            "当时的工作位置",
        ]
        .map(|heading| format!("{heading}\n无记录"))
        .join("\n");
        if retry {
            script
                .outcomes
                .lock()
                .unwrap()
                .push_back(Err(Error::model("model-network", true)));
        }
        script.push(text(&summary));
        script.push(text("done"));
        assert_eq!(
            done(&session, "r2", &"u".repeat(6000)).await["status"],
            "completed"
        );
        let data = rows(dir.path(), "chat", &id);
        let saved = records(&data);
        let fact = saved
            .iter()
            .find(|(key, _)| key.starts_with("compaction:"))
            .unwrap()
            .1;
        let source_key = format!("request:{}", fact["source"].as_str().unwrap());
        let summary_key = format!("request:{}", fact["summary"].as_str().unwrap());
        let replacement_key = format!("request:{}", fact["replacement"].as_str().unwrap());
        let source = &saved[&source_key];
        let summary = &saved[&summary_key];
        let replacement = &saved[&replacement_key];
        let versions = data
            .iter()
            .flat_map(|row| row["changes"].as_array().unwrap())
            .filter(|change| change["id"] == source_key)
            .collect::<Vec<_>>();
        assert_eq!(versions.len(), 2);
        assert_eq!(
            versions[0]["value"]["contextBudget"],
            versions[1]["value"]["contextBudget"]
        );
        assert_eq!(source["compactionAttempted"], true);
        let wire = script.wire.lock().unwrap();
        assert_eq!(wire.len(), 4 + usize::from(retry));
        if retry {
            assert_eq!(wire[2], wire[3]);
            let attempts = saved
                .keys()
                .filter(|key| {
                    key.starts_with(&format!("attempt:{}:", fact["summary"].as_str().unwrap()))
                })
                .count();
            assert_eq!(attempts, 2);
        }
        assert_eq!(
            summary["contextBudget"]["estimatedInputTokens"],
            wire_estimate(&wire[2]["payload"])
        );
        assert_eq!(
            replacement["contextBudget"]["estimatedInputTokens"],
            wire_estimate(&wire[3 + usize::from(retry)]["payload"])
        );
        assert_ne!(
            source["contextBudget"]["estimatedInputTokens"],
            summary["contextBudget"]["estimatedInputTokens"]
        );
        assert_ne!(
            source["contextBudget"]["estimatedInputTokens"],
            replacement["contextBudget"]["estimatedInputTokens"]
        );
        assert_ne!(
            summary["contextBudget"]["estimatedInputTokens"],
            replacement["contextBudget"]["estimatedInputTokens"]
        );
        for key in ["contextTokens", "reservedOutputTokens", "headroomTokens"] {
            assert_eq!(
                source["contextBudget"][key],
                replacement["contextBudget"][key]
            );
        }
        for request in wire.iter() {
            assert!(request["payload"].get("contextBudget").is_none());
        }
        drop(wire);
        owner.close().await;
    }
}

#[tokio::test]
async fn oversized_request_batch_rejects_before_credentials_or_model_and_legacy_cold_open_does_not_backfill()
 {
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let credentials = Arc::new(AtomicUsize::new(0));
    let id = uuid::Uuid::new_v4().to_string();
    let owner = server(dir.path(), "chat", Some(2_000_000), &script, &credentials);
    let session = open(&owner, "chat", &id).await;
    // Huge actual tool schema is absent from the input admission batch but
    // exceeds the Journal line cap when frozen into the logical request.
    let result = done(&session, "large", "private").await;
    assert_eq!(result["status"], "failed");
    assert_eq!(result["code"], "record-too-large");
    assert!(
        records(&rows(dir.path(), "chat", &id))
            .keys()
            .all(|key| !key.starts_with("request:"))
    );
    assert!(script.wire.lock().unwrap().is_empty());
    assert_eq!(credentials.load(Ordering::SeqCst), 0);
    owner.close().await;
    let id = uuid::Uuid::new_v4().to_string();
    let owner = server(dir.path(), "gen", Some(20000), &script, &credentials);
    let session = open(&owner, "gen", &id).await;
    script.push(text("done"));
    assert_eq!(
        done(&session, "old", "private").await["status"],
        "completed"
    );
    owner.close().await;
    let mut data = rows(dir.path(), "gen", &id);
    for row in &mut data {
        for change in row["changes"].as_array_mut().unwrap() {
            if change["id"].as_str().unwrap().starts_with("request:") {
                change["value"]
                    .as_object_mut()
                    .unwrap()
                    .remove("contextBudget");
            }
        }
    }
    std::fs::write(
        file(dir.path(), "gen", &id),
        data.into_iter()
            .map(|row| format!("{row}\n"))
            .collect::<String>(),
    )
    .unwrap();
    let before = std::fs::read(file(dir.path(), "gen", &id)).unwrap();
    let count = credentials.load(Ordering::SeqCst);
    let owner = server(dir.path(), "gen", Some(99999), &script, &credentials);
    open(&owner, "gen", &id).await;
    assert_eq!(std::fs::read(file(dir.path(), "gen", &id)).unwrap(), before);
    assert_eq!(credentials.load(Ordering::SeqCst), count);
    owner.close().await;
}
