use async_trait::async_trait;
use futures_util::stream;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorization, Authorizer, CredentialResolver, Handler, ModelStream, Protocol,
    Result, ServerOptions, Tool, ToolContext, ToolFactsOptions, ToolHandler, ToolValueField,
    WorkflowContext, define_loop_channel, define_workflow_channel,
};
use std::{
    collections::VecDeque,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        let p = std::env::temp_dir().join(format!("solaris-end-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn owner() -> Value {
    json!({"id":"alice","namespace":"end-tests","scope":"local"})
}
fn schema() -> Value {
    json!({"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"],"additionalProperties":false})
}
fn end(answer: &str) -> Value {
    calls(vec![("end", json!({"answer":answer}).to_string())])
}
fn calls(items: Vec<(&str, String)>) -> Value {
    json!({"type":"result","text":"","stop":"tools","toolCalls":items.iter().enumerate().map(|(i,(name,args))|json!({"id":format!("p{i}"),"name":name,"arguments":args})).collect::<Vec<_>>()})
}
#[derive(Default)]
struct Auth {
    deny_read: AtomicBool,
    gate_execute: AtomicBool,
    model_checks: AtomicUsize,
    gate_model_at: AtomicUsize,
    deny_execute: AtomicBool,
    unknown_execute: AtomicBool,
    deny_end: AtomicBool,
    unknown_end: AtomicBool,
    unknown_seen: tokio::sync::Notify,
    end_checks: AtomicUsize,
    gate_at: AtomicUsize,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}
#[async_trait]
impl Authorizer for Auth {
    async fn authorize(&self, a: Value) -> Authorization {
        if a["action"] == "execute" {
            let gate_model = !a["model"].is_null()
                && self.model_checks.fetch_add(1, Ordering::SeqCst) + 1
                    == self.gate_model_at.load(Ordering::SeqCst);
            if gate_model || self.gate_execute.swap(false, Ordering::SeqCst) {
                self.entered.notify_one();
                self.release.notified().await;
            }
            if self.unknown_execute.load(Ordering::SeqCst) {
                self.unknown_seen.notify_one();
                return Authorization::Unknown;
            }
            if self.deny_execute.load(Ordering::SeqCst) {
                return Authorization::Denied;
            }
        }
        if a["action"] == "tool" && a["tool"]["name"] == "end" {
            let check = self.end_checks.fetch_add(1, Ordering::SeqCst) + 1;
            if check == self.gate_at.load(Ordering::SeqCst) {
                self.entered.notify_one();
                self.release.notified().await;
            }
        }
        if a["action"] == "tool"
            && a["tool"]["name"] == "end"
            && self.unknown_end.load(Ordering::SeqCst)
        {
            self.unknown_seen.notify_one();
            return Authorization::Unknown;
        }
        if a["action"] == "read" && self.deny_read.load(Ordering::SeqCst)
            || a["action"] == "tool"
                && a["tool"]["name"] == "end"
                && self.deny_end.load(Ordering::SeqCst)
        {
            Authorization::Denied
        } else {
            Authorization::Allowed
        }
    }
}
#[async_trait]
impl CredentialResolver for Auth {
    async fn resolve(&self, _: Value, _: &str) -> Result<String> {
        Ok("test".into())
    }
}
struct Script {
    events: Mutex<VecDeque<Value>>,
    requests: Mutex<Vec<Value>>,
    pause_after_text: Mutex<Option<Arc<Auth>>>,
}
impl Script {
    fn new(events: Vec<Value>) -> Self {
        Self {
            events: Mutex::new(events.into()),
            requests: Mutex::new(vec![]),
            pause_after_text: Mutex::new(None),
        }
    }
    fn count(&self) -> usize {
        self.requests.lock().unwrap().len()
    }
}
#[async_trait]
impl Protocol for Script {
    async fn stream(&self, r: Value) -> Result<ModelStream> {
        self.requests.lock().unwrap().push(r);
        let event = self
            .events
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected model call");
        if event["stop"] == "stop" {
            if let Some(auth) = self.pause_after_text.lock().unwrap().take() {
                auth.gate_execute.store(true, Ordering::SeqCst);
            }
        }
        Ok(Box::pin(stream::iter(vec![Ok(event)])))
    }
}
#[derive(Default)]
struct Flow {
    results: Mutex<Vec<Value>>,
    facts: Mutex<Vec<Value>>,
    reference: Mutex<Option<String>>,
    child_deadline: Option<u64>,
}
#[async_trait]
impl Handler for Flow {
    async fn advance(&self, _: Value, ctx: WorkflowContext) -> Result<()> {
        let r = ctx
            .investigate(
                "analysis",
                "analyst",
                "Find the answer",
                self.child_deadline,
            )
            .await?;
        *self.reference.lock().unwrap() = r["ref"].as_str().map(str::to_owned);
        if r["status"] == "completed" {
            let facts = ctx
                .tool_facts(r["ref"].as_str().unwrap(), ToolFactsOptions::new(""))
                .await?;
            assert!(facts["items"].as_array().unwrap().iter().any(|f| {
                f["callRef"] == r["callRef"]
                    && f["outcome"] == "succeeded"
                    && f["conversationId"].is_string()
                    && f["investigationRef"] == r["ref"]
            }));
            self.facts.lock().unwrap().push(facts);
            self.results.lock().unwrap().push(r);
            ctx.finish("accepted by parent").await?;
        }
        Ok(())
    }
}
struct Native(Arc<AtomicUsize>);
#[async_trait]
impl ToolHandler for Native {
    async fn execute(&self, args: Value, _: ToolContext) -> Result<Value> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(json!({"data":args,"isError":args["fail"]==true}))
    }
}
fn native(count: Arc<AtomicUsize>) -> Tool {
    Tool::new(json!({"name":"lookup","description":"Lookup","parameters":{"type":"object","properties":{"query":{"type":"string"},"fail":{"type":"boolean"}},"required":["query"]},"sources":["records"],"replay":"never"}),Arc::new(Native(count))).unwrap()
}
async fn make(
    dir: &Temp,
    flow: Arc<Flow>,
    script: Arc<Script>,
    auth: Arc<Auth>,
    end_schema: Option<Value>,
    tool: Option<Tool>,
    loop_kind: bool,
) -> AgentServer {
    let mut role =
        json!({"model":"e/m","instructions":"Analyze","sampling":{"maxOutputTokens":256}});
    if let Some(schema) = end_schema {
        role["end"] = schema;
    }
    let mut cfg = json!({"name":"flow","version":"1","configurations":{"analyst":role},"tools":[],"limits":{"maxModelCalls":8,"timeoutMs":60000}});
    if tool.is_some() {
        cfg["tools"] = json!(["lookup"]);
        cfg["configurations"]["analyst"]["tools"] = json!(["lookup"]);
    }
    let channel = if loop_kind {
        cfg["intervalMs"] = json!(60000);
        define_loop_channel(cfg, flow).unwrap()
    } else {
        define_workflow_channel(cfg, flow).unwrap()
    };
    let provider = json!({"id":"e","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"m","contextTokens":32768,"maxOutputTokens":2048}]});
    let mut opts = ServerOptions::new(
        dir.0.clone(),
        vec![channel.clone()],
        vec![provider],
        std::collections::HashMap::from([(
            channel.config["name"].as_str().unwrap().to_owned(),
            "a".repeat(64),
        )]),
        auth.clone(),
        auth,
    );
    opts.protocol = script;
    opts.max_model_output_bytes = 512;
    opts.max_artifact_bytes = 65536;
    if let Some(tool) = tool {
        opts.registered_tools = vec![tool];
    }
    AgentServer::create(opts).await.unwrap()
}
async fn run(server: &AgentServer) -> (solaris_agent::Session, Value) {
    let s = server
        .create_session("flow", &uuid::Uuid::new_v4().to_string(), owner(), None)
        .await
        .unwrap();
    let r = s
        .submit(
            "run",
            json!("work"),
            solaris_agent::InputOptions {
                branch_id: s
                    .view()
                    .await
                    .ok()
                    .and_then(|v| v["branch"]["branchId"].as_str().map(String::from)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let result = tokio::time::timeout(Duration::from_secs(5), r.wait())
        .await
        .unwrap()
        .unwrap();
    (s, result)
}

#[tokio::test]
async fn end_is_required_and_text_cannot_finish_an_investigation() {
    for (end_schema, events, code) in [
        (None, vec![], "missing-end-schema"),
        (
            Some(schema()),
            vec![json!({"type":"result","text":"I completed every tool","stop":"stop"}); 8],
            "model-call-limit",
        ),
        (
            Some(schema()),
            vec![json!({"type":"result","text":"","stop":"stop"}); 8],
            "model-call-limit",
        ),
    ] {
        let dir = Temp::new();
        let script = Arc::new(Script::new(events));
        let server = make(
            &dir,
            Arc::new(Flow::default()),
            script.clone(),
            Arc::new(Auth::default()),
            end_schema,
            None,
            false,
        )
        .await;
        let (session, r) = run(&server).await;
        let sid = session.session_id();
        assert_eq!(r["code"], code);
        assert_eq!(
            script.count(),
            if code == "model-call-limit" { 8 } else { 0 }
        );
        server.close().await.unwrap();
        if code == "model-call-limit" {
            let path = journal_path(&dir, &sid);
            let historical = std::fs::read_to_string(&path)
                .unwrap()
                .replace("model-call-limit", "missing-end-call");
            std::fs::write(&path, historical).unwrap();
            let replay = Arc::new(Script::new(vec![]));
            let reopened = make(
                &dir,
                Arc::new(Flow::default()),
                replay.clone(),
                Arc::new(Auth::default()),
                Some(schema()),
                None,
                false,
            )
            .await;
            let session = reopened.open_session("flow", &sid, owner()).await.unwrap();
            session.resume().await.unwrap();
            assert_eq!(
                session.submission("run").wait().await.unwrap(),
                json!({"status":"failed","code":"missing-end-call"})
            );
            assert_eq!(replay.count(), 0);
            reopened.close().await.unwrap();
        }
    }
}
#[tokio::test]
async fn builtin_end_is_reserved_and_schema_must_be_object() {
    let tool = Tool::new(
        json!({"name":"end","description":"override","parameters":{"type":"object"}}),
        Arc::new(Native(Arc::new(AtomicUsize::new(0)))),
    );
    assert_eq!(tool.err().unwrap().code, "reserved-tool-name");
    let channel = define_workflow_channel(
        json!({"name":"bad","version":"1","configurations":{"a":{"model":"e/m","instructions":"x","sampling":{"maxOutputTokens":1},"end":{"type":"string"}}}}),
        Arc::new(Flow::default()),
    );
    assert_eq!(channel.err().unwrap().code, "invalid-end-schema");
}
#[tokio::test]
async fn correction_pairs_all_invalid_batches_without_external_execution() {
    let dir = Temp::new();
    let executions = Arc::new(AtomicUsize::new(0));
    let flow = Arc::new(Flow::default());
    let script = Arc::new(Script::new(vec![
        calls(vec![("end", "{}".into())]),
        calls(vec![
            ("lookup", "{\"query\":\"skip\"}".into()),
            ("end", "{\"answer\":\"skip\"}".into()),
        ]),
        calls(vec![
            ("end", "{\"answer\":\"a\"}".into()),
            ("end", "{\"answer\":\"b\"}".into()),
        ]),
        end("valid"),
    ]));
    let server = make(
        &dir,
        flow.clone(),
        script.clone(),
        Arc::new(Auth::default()),
        Some(schema()),
        Some(native(executions.clone())),
        false,
    )
    .await;
    let (s, r) = run(&server).await;
    assert_eq!(r["status"], "completed");
    assert_eq!(script.count(), 4);
    assert_eq!(executions.load(Ordering::SeqCst), 0);
    let reference = flow.results.lock().unwrap()[0]["ref"]
        .as_str()
        .unwrap()
        .to_owned();
    let page = s
        .tool_facts(&reference, ToolFactsOptions::new("run"))
        .await
        .unwrap();
    let items = page["items"].as_array().unwrap();
    assert_eq!(items.len(), 6);
    assert_eq!(
        items
            .iter()
            .filter(|f| f["code"] == "end-exclusive-batch" && f["outcome"] == "not-executed")
            .count(),
        4
    );
    assert_eq!(
        items
            .iter()
            .filter(|f| f["code"] == "invalid-tool-arguments" && f.get("arguments").is_none())
            .count(),
        1
    );
    assert_eq!(
        items.iter().filter(|f| f["outcome"] == "succeeded").count(),
        1
    );
    server.close().await.unwrap();
}
#[tokio::test]
async fn current_end_authorization_cannot_be_filtered_into_text_success() {
    let dir = Temp::new();
    let auth = Arc::new(Auth::default());
    auth.deny_end.store(true, Ordering::SeqCst);
    let script = Arc::new(Script::new(vec![]));
    let server = make(
        &dir,
        Arc::new(Flow::default()),
        script.clone(),
        auth,
        Some(schema()),
        None,
        false,
    )
    .await;
    let (_, r) = run(&server).await;
    assert_eq!(r["code"], "tool-permission-denied");
    assert_eq!(script.count(), 0);
    server.close().await.unwrap();
}
#[tokio::test]
async fn native_facts_large_values_pagination_scope_and_read_only_reopen() {
    let dir = Temp::new();
    let count = Arc::new(AtomicUsize::new(0));
    let flow = Arc::new(Flow::default());
    let auth = Arc::new(Auth::default());
    let big = "你好".repeat(1800);
    let args = json!({"query":big});
    let script = Arc::new(Script::new(vec![
        calls(vec![("lookup", args.to_string())]),
        end(&big),
    ]));
    let server = make(
        &dir,
        flow.clone(),
        script.clone(),
        auth.clone(),
        Some(schema()),
        Some(native(count.clone())),
        false,
    )
    .await;
    let (s, r) = run(&server).await;
    assert_eq!(r["status"], "completed");
    let result = flow.results.lock().unwrap()[0].clone();
    assert!(result["candidate"]["ref"].is_object());
    let reference = result["ref"].as_str().unwrap();
    let mut opts = ToolFactsOptions::new("run");
    opts.limit = 1;
    let a = s.tool_facts(reference, opts.clone()).await.unwrap();
    opts.cursor = a["cursor"].as_str().map(str::to_owned);
    let b = s.tool_facts(reference, opts).await.unwrap();
    assert_eq!(a["untilCommit"], b["untilCommit"]);
    let all = [a["items"][0].clone(), b["items"][0].clone()];
    let lookup = all.iter().find(|f| f["name"] == "lookup").unwrap();
    assert_eq!(lookup["outcome"], "succeeded");
    assert!(lookup["arguments"]["ref"].is_object());
    assert!(lookup["evidence"]["ref"].is_object());
    let mut full = String::new();
    let mut offset = 0;
    loop {
        let v = s
            .read_tool_value(
                reference,
                "run",
                lookup["callRef"].as_str().unwrap(),
                ToolValueField::Arguments,
                offset,
                257,
                None,
            )
            .await
            .unwrap();
        full.push_str(v["text"].as_str().unwrap());
        offset = v["nextOffset"].as_u64().unwrap() as usize;
        if v["done"] == true {
            break;
        }
    }
    assert_eq!(serde_json::from_str::<Value>(&full).unwrap(), args);
    let bad = s
        .tool_facts(reference, ToolFactsOptions::new("another"))
        .await
        .unwrap_err();
    assert_eq!(bad.code, "investigation-forbidden");
    let mut tiny = ToolFactsOptions::new("run");
    tiny.max_bytes = 256;
    assert_eq!(
        s.tool_facts(reference, tiny).await.unwrap_err().code,
        "fact-page-too-small"
    );
    auth.deny_read.store(true, Ordering::SeqCst);
    assert_eq!(
        s.tool_facts(reference, ToolFactsOptions::new("run"))
            .await
            .unwrap_err()
            .code,
        "forbidden"
    );
    auth.deny_read.store(false, Ordering::SeqCst);
    let sid = s.session_id();
    let snapshot = s
        .tool_facts(reference, ToolFactsOptions::new("run"))
        .await
        .unwrap();
    server.close().await.unwrap();
    let reopened = make(
        &dir,
        flow,
        script.clone(),
        auth,
        Some(schema()),
        Some(native(count.clone())),
        false,
    )
    .await;
    let s = reopened.open_session("flow", &sid, owner()).await.unwrap();
    assert_eq!(
        s.tool_facts(reference, ToolFactsOptions::new("run"))
            .await
            .unwrap(),
        snapshot
    );
    assert_eq!(script.count(), 2);
    assert_eq!(count.load(Ordering::SeqCst), 1);
    let requests = script.requests.lock().unwrap();
    let tools = requests[0]["payload"]["tools"].as_array().unwrap();
    assert_eq!(
        tools.iter().find(|t| t["name"] == "end").unwrap()["parameters"],
        schema()
    );
    assert!(
        requests[0]["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap()
            .contains("calling end")
    );
    drop(requests);
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn end_recovery_reuses_original_evidence_receipt_terminal_and_frozen_schema() {
    for boundary in ["evidence", "receipt", "terminal"] {
        let dir = Temp::new();
        let deadline = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
            + 1000;
        let flow = Arc::new(Flow {
            child_deadline: (boundary == "terminal").then_some(deadline),
            ..Flow::default()
        });
        let script = Arc::new(Script::new(vec![end("original")]));
        let auth = Arc::new(Auth::default());
        let server = make(
            &dir,
            flow.clone(),
            script.clone(),
            auth.clone(),
            Some(schema()),
            None,
            false,
        )
        .await;
        let (s, r) = run(&server).await;
        assert_eq!(r["status"], "completed");
        let sid = s.session_id();
        server.close().await.unwrap();
        let journal = dir
            .0
            .join("flow")
            .join("sessions")
            .join(&sid)
            .join("main.jsonl");
        let text = std::fs::read_to_string(&journal).unwrap();
        let lines = text.lines().collect::<Vec<_>>();
        let cutoff = lines
            .iter()
            .position(|line| {
                let b: Value = serde_json::from_str(line).unwrap();
                b["changes"].as_array().unwrap().iter().any(|ch| {
                    let v = &ch["value"];
                    let id = ch["id"].as_str().unwrap();
                    match boundary {
                        "evidence" => {
                            id.starts_with("call:")
                                && v["name"] == "end"
                                && !v["evidence"].is_null()
                                && v["outcome"].is_null()
                        }
                        "receipt" => {
                            id.starts_with("call:")
                                && v["name"] == "end"
                                && v["outcome"] == "completed"
                        }
                        _ => {
                            id.starts_with("conversation:")
                                && v["turn"]["terminal"]["status"] == "completed"
                        }
                    }
                })
            })
            .unwrap();
        std::fs::write(&journal, format!("{}\n", lines[..=cutoff].join("\n"))).unwrap();
        if boundary == "terminal" {
            let current = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64;
            tokio::time::sleep(Duration::from_millis(deadline.saturating_sub(current) + 5)).await;
        }
        let changed_schema =
            json!({"type":"object","properties":{"other":{"type":"integer"}},"required":["other"]});
        let reopened = make(
            &dir,
            flow.clone(),
            script.clone(),
            auth,
            Some(changed_schema),
            None,
            false,
        )
        .await;
        let s = reopened.open_session("flow", &sid, owner()).await.unwrap();
        assert_eq!(script.count(), 1);
        s.resume().await.unwrap();
        let r = tokio::time::timeout(Duration::from_secs(5), s.submission("run").wait())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(r["status"], "completed", "{boundary}: {r}");
        assert_eq!(script.count(), 1);
        let results = flow.results.lock().unwrap();
        assert_eq!(
            results.last().unwrap()["candidate"]["value"],
            json!({"answer":"original"})
        );
        assert_eq!(results[0]["callRef"], results.last().unwrap()["callRef"]);
        drop(results);
        reopened.close().await.unwrap();
    }
}
#[tokio::test]
async fn failed_native_result_keeps_evidence_and_does_not_claim_success() {
    let dir = Temp::new();
    let count = Arc::new(AtomicUsize::new(0));
    let flow = Arc::new(Flow::default());
    let script = Arc::new(Script::new(vec![
        calls(vec![(
            "lookup",
            json!({"query":"q","fail":true}).to_string(),
        )]),
        end("done"),
    ]));
    let server = make(
        &dir,
        flow.clone(),
        script,
        Arc::new(Auth::default()),
        Some(schema()),
        Some(native(count)),
        false,
    )
    .await;
    let (s, r) = run(&server).await;
    assert_eq!(r["status"], "completed");
    let reference = flow.results.lock().unwrap()[0]["ref"]
        .as_str()
        .unwrap()
        .to_owned();
    let page = s
        .tool_facts(&reference, ToolFactsOptions::new("run"))
        .await
        .unwrap();
    assert_eq!(page["items"][0]["outcome"], "failed");
    assert_eq!(page["items"][0]["code"], "tool-returned-error");
    assert_eq!(page["items"][0]["isError"], true);
    assert_eq!(page["items"][0]["evidence"]["value"]["query"], "q");
    let commit = page["items"][0]["commitSeq"].as_u64().unwrap();
    let denied = s
        .read_tool_value(
            &reference,
            "run",
            page["items"][0]["callRef"].as_str().unwrap(),
            ToolValueField::Evidence,
            0,
            100,
            Some(commit - 1),
        )
        .await
        .unwrap_err();
    assert_eq!(denied.code, "investigation-forbidden");
    server.close().await.unwrap();
}
#[tokio::test]
async fn loop_round_uses_the_same_end_contract() {
    let dir = Temp::new();
    let script = Arc::new(Script::new(vec![end("loop answer")]));
    let flow = Arc::new(Flow::default());
    let server = make(
        &dir,
        flow.clone(),
        script.clone(),
        Arc::new(Auth::default()),
        Some(schema()),
        None,
        true,
    )
    .await;
    let s = server
        .create_session("flow", &uuid::Uuid::new_v4().to_string(), owner(), None)
        .await
        .unwrap();
    let r = s
        .submit(
            "run",
            json!("work"),
            solaris_agent::InputOptions {
                branch_id: s
                    .view()
                    .await
                    .ok()
                    .and_then(|v| v["branch"]["branchId"].as_str().map(String::from)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let result = tokio::time::timeout(Duration::from_secs(5), r.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result["status"], "completed");
    assert_eq!(script.count(), 1);
    assert_eq!(
        flow.results.lock().unwrap()[0]["candidate"]["value"]["answer"],
        "loop answer"
    );
    s.cancel(solaris_agent::CancelOptions {
        branch_id: s
            .view()
            .await
            .ok()
            .and_then(|v| v["branch"]["branchId"].as_str().map(String::from)),
        turn_id: None,
    })
    .await
    .unwrap();
    server.close().await.unwrap();
}

#[tokio::test]
async fn stop_and_end_revocation_after_evidence_preserve_evidence_without_success() {
    for cancel in [true, false] {
        let dir = Temp::new();
        let flow = Arc::new(Flow::default());
        let script = Arc::new(Script::new(vec![end("must not be adopted")]));
        let auth = Arc::new(Auth::default());
        auth.gate_at.store(6, Ordering::SeqCst);
        let server = make(
            &dir,
            flow.clone(),
            script.clone(),
            auth.clone(),
            Some(schema()),
            None,
            false,
        )
        .await;
        let s = server
            .create_session("flow", &uuid::Uuid::new_v4().to_string(), owner(), None)
            .await
            .unwrap();
        let submission = s
            .submit(
                "run",
                json!("work"),
                solaris_agent::InputOptions {
                    branch_id: s
                        .view()
                        .await
                        .ok()
                        .and_then(|v| v["branch"]["branchId"].as_str().map(String::from)),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), auth.entered.notified())
            .await
            .unwrap();
        if cancel {
            s.cancel(solaris_agent::CancelOptions {
                branch_id: s
                    .view()
                    .await
                    .ok()
                    .and_then(|v| v["branch"]["branchId"].as_str().map(String::from)),
                turn_id: None,
            })
            .await
            .unwrap();
        } else {
            auth.deny_end.store(true, Ordering::SeqCst);
            auth.release.notify_one();
        }
        let r = tokio::time::timeout(Duration::from_secs(5), submission.wait())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(r["status"], if cancel { "cancelled" } else { "failed" });
        assert_eq!(
            r["code"],
            if cancel {
                "cancelled"
            } else {
                "tool-permission-denied"
            }
        );
        assert_eq!(script.count(), 1);
        assert!(flow.results.lock().unwrap().is_empty());
        let reference = flow.reference.lock().unwrap().clone().unwrap();
        let facts = s
            .tool_facts(&reference, ToolFactsOptions::new("run"))
            .await
            .unwrap();
        assert_eq!(facts["items"].as_array().unwrap().len(), 1);
        let fact = &facts["items"][0];
        assert_eq!(fact["outcome"], if cancel { "cancelled" } else { "failed" });
        assert_eq!(fact["evidence"]["value"]["answer"], "must not be adopted");
        assert_eq!(fact["isError"], false);
        server.close().await.unwrap();
    }
}

#[cfg(feature = "mcp")]
#[tokio::test]
async fn mcp_adapter_uses_the_same_committed_facts_and_end_path() {
    use axum::{Json, Router, http::StatusCode, response::IntoResponse, routing::post};
    async fn mock(Json(request): Json<Value>) -> axum::response::Response {
        if request["method"] == "notifications/initialized" {
            return StatusCode::ACCEPTED.into_response();
        }
        let result = match request["method"].as_str().unwrap() {
            "initialize" => {
                json!({"protocolVersion":"2025-03-26","capabilities":{"tools":{}},"serverInfo":{"name":"fixture","version":"1"}})
            }
            "tools/list" => {
                json!({"tools":[{"name":"remote_lookup","inputSchema":{"type":"object","properties":{"query":{"type":"string"}},"required":["query"]}}]})
            }
            "tools/call" => {
                json!({"content":[{"type":"text","text":"fixture found"}],"structuredContent":{"record":7},"isError":false})
            }
            _ => panic!("unexpected MCP method"),
        };
        Json(json!({"jsonrpc":"2.0","id":request["id"],"result":result})).into_response()
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        axum::serve(listener, Router::new().route("/mcp", post(mock)))
            .await
            .unwrap();
    });
    let tool=solaris_agent::define_mcp_tool(json!({"name":"lookup","description":"Lookup","parameters":{"type":"object","properties":{"query":{"type":"string"}},"required":["query"]},"sources":["records"],"mcp":{"url":format!("http://{address}/mcp"),"tool":"remote_lookup"}}),None).unwrap();
    let dir = Temp::new();
    let flow = Arc::new(Flow::default());
    let script = Arc::new(Script::new(vec![
        calls(vec![("lookup", json!({"query":"q"}).to_string())]),
        end("MCP answer"),
    ]));
    let server = make(
        &dir,
        flow.clone(),
        script.clone(),
        Arc::new(Auth::default()),
        Some(schema()),
        Some(tool),
        false,
    )
    .await;
    let (s, r) = run(&server).await;
    assert_eq!(r["status"], "completed");
    let reference = flow.reference.lock().unwrap().clone().unwrap();
    let page = s
        .tool_facts(&reference, ToolFactsOptions::new("run"))
        .await
        .unwrap();
    assert_eq!(page["items"][0]["name"], "lookup");
    assert_eq!(page["items"][0]["outcome"], "succeeded");
    assert_eq!(page["items"][0]["arguments"]["value"]["query"], "q");
    assert_eq!(
        page["items"][0]["evidence"]["value"]["structuredContent"]["record"],
        7
    );
    assert_eq!(page["items"][1]["name"], "end");
    assert_eq!(script.count(), 2);
    server.close().await.unwrap();
    task.abort();
}

#[tokio::test]
async fn unknown_end_authorization_blocks_until_explicit_resume_with_original_input() {
    let dir = Temp::new();
    let auth = Arc::new(Auth::default());
    auth.unknown_end.store(true, Ordering::SeqCst);
    let flow = Arc::new(Flow::default());
    let script = Arc::new(Script::new(vec![end("after authorization")]));
    let server = make(
        &dir,
        flow,
        script.clone(),
        auth.clone(),
        Some(schema()),
        None,
        false,
    )
    .await;
    let s = server
        .create_session("flow", &uuid::Uuid::new_v4().to_string(), owner(), None)
        .await
        .unwrap();
    let first = s
        .submit(
            "run",
            json!("work"),
            solaris_agent::InputOptions {
                branch_id: s
                    .view()
                    .await
                    .ok()
                    .and_then(|v| v["branch"]["branchId"].as_str().map(String::from)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), auth.unknown_seen.notified())
        .await
        .unwrap();
    let blocked = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let v = s.find_input("run").await.unwrap().unwrap();
            if v["status"] == "blocked" {
                break v;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(blocked["progress"]["phase"], "authorization-unavailable");
    assert_eq!(script.count(), 0);
    let journal = dir
        .0
        .join("flow")
        .join("sessions")
        .join(s.session_id())
        .join("main.jsonl");
    let saved_input = |path: &PathBuf| {
        std::fs::read_to_string(path)
            .unwrap()
            .lines()
            .flat_map(|line| {
                serde_json::from_str::<Value>(line).unwrap()["changes"]
                    .as_array()
                    .unwrap()
                    .clone()
            })
            .filter(|c| c["id"] == "input:run")
            .last()
            .unwrap()["value"]
            .clone()
    };
    let original = saved_input(&journal);
    auth.unknown_end.store(false, Ordering::SeqCst);
    let duplicate = s
        .submit(
            "run",
            json!("changed"),
            solaris_agent::InputOptions {
                branch_id: s
                    .view()
                    .await
                    .ok()
                    .and_then(|v| v["branch"]["branchId"].as_str().map(String::from)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(!duplicate.created);
    assert_eq!(first.input["commitSeq"], duplicate.input["commitSeq"]);
    assert_eq!(first.input["requestId"], duplicate.input["requestId"]);
    assert_eq!(script.count(), 0);
    s.resume().await.unwrap();
    let result = tokio::time::timeout(Duration::from_secs(5), s.submission("run").wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result["status"], "completed");
    assert_eq!(script.count(), 1);
    let finished = saved_input(&journal);
    assert_eq!(finished["deadlineAt"], original["deadlineAt"]);
    assert_eq!(finished["submissionId"], original["submissionId"]);
    server.close().await.unwrap();
}

#[tokio::test]
async fn interactive_spoofed_end_remains_an_unregistered_tool() {
    let dir = Temp::new();
    let count = Arc::new(AtomicUsize::new(0));
    let script = Arc::new(Script::new(vec![
        calls(vec![
            ("lookup", json!({"query":"q"}).to_string()),
            ("end", json!({"answer":"spoof"}).to_string()),
        ]),
        json!({"type":"result","text":"ordinary interactive reply","stop":"stop"}),
    ]));
    let auth = Arc::new(Auth::default());
    let channel=solaris_agent::define_interactive_channel(json!({"name":"interactive","version":"1","tools":["lookup"],"conversation":{"model":"e/m","instructions":"Talk","sampling":{"maxOutputTokens":256},"tools":["lookup"]}}),Arc::new(Flow::default())).unwrap();
    let provider = json!({"id":"e","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"m","contextTokens":32768,"maxOutputTokens":2048}]});
    let mut opts = ServerOptions::new(
        dir.0.clone(),
        vec![channel.clone()],
        vec![provider],
        std::collections::HashMap::from([(
            channel.config["name"].as_str().unwrap().to_owned(),
            "a".repeat(64),
        )]),
        auth.clone(),
        auth,
    );
    opts.registered_tools = vec![native(count.clone())];
    opts.protocol = script.clone();
    let server = AgentServer::create(opts).await.unwrap();
    let s = server
        .create_session(
            "interactive",
            &uuid::Uuid::new_v4().to_string(),
            owner(),
            None,
        )
        .await
        .unwrap();
    let r = s
        .submit(
            "run",
            json!("work"),
            solaris_agent::InputOptions {
                branch_id: s
                    .view()
                    .await
                    .ok()
                    .and_then(|v| v["branch"]["branchId"].as_str().map(String::from)),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(r["status"], "completed");
    assert_eq!(r["output"], "ordinary interactive reply");
    assert_eq!(count.load(Ordering::SeqCst), 1);
    let requests = script.requests.lock().unwrap();
    let messages = requests[1]["payload"]["messages"].as_array().unwrap();
    assert!(messages.iter().any(
        |m| m["role"] == "tool" && m["content"].as_str().unwrap().contains("tool-not-allowed")
    ));
    assert!(
        !requests[0]["payload"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["name"] == "end")
    );
    drop(requests);
    server.close().await.unwrap();
}

#[tokio::test]
async fn tool_not_allowed_details_are_returned_to_model_and_tool_facts() {
    let dir = Temp::new();
    let flow = Arc::new(Flow::default());
    let script = Arc::new(Script::new(vec![
        calls(vec![("ghost", "{}".into())]),
        end("accepted"),
    ]));
    let server = make(
        &dir,
        flow.clone(),
        script.clone(),
        Arc::new(Auth::default()),
        Some(schema()),
        Some(native(Arc::new(AtomicUsize::new(0)))),
        false,
    )
    .await;
    let (_, result) = run(&server).await;
    assert_eq!(result["status"], "completed");

    let requests = script.requests.lock().unwrap();
    let error_receipt = requests[1]["payload"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["role"] == "tool")
        .map(|message| serde_json::from_str::<Value>(message["content"].as_str().unwrap()).unwrap())
        .unwrap();
    assert_eq!(error_receipt["error"]["code"], "tool-not-allowed");
    assert_eq!(error_receipt["error"]["message"], "tool-not-allowed");
    assert_eq!(
        error_receipt["error"]["details"]["constraint"],
        "conversation-tools"
    );
    assert_eq!(error_receipt["error"]["details"]["tool"], "ghost");
    assert!(error_receipt["error"]["details"]["conversationId"].is_string());
    assert!(error_receipt["error"]["details"]["callRef"].is_string());
    drop(requests);

    let facts = flow.facts.lock().unwrap();
    let rejected = facts[0]["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["code"] == "tool-not-allowed")
        .unwrap();
    assert_eq!(rejected["details"]["constraint"], "conversation-tools");
    assert_eq!(rejected["details"]["tool"], "ghost");
    server.close().await.unwrap();
}

#[tokio::test]
async fn child_deadline_wins_when_final_end_authorization_returns_late() {
    fn millis() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
    }
    let dir = Temp::new();
    let deadline = millis() + 1000;
    let flow = Arc::new(Flow {
        child_deadline: Some(deadline),
        ..Flow::default()
    });
    let script = Arc::new(Script::new(vec![end("late candidate")]));
    let auth = Arc::new(Auth::default());
    auth.gate_at.store(8, Ordering::SeqCst);
    let server = make(
        &dir,
        flow.clone(),
        script.clone(),
        auth.clone(),
        Some(schema()),
        None,
        false,
    )
    .await;
    let s = server
        .create_session("flow", &uuid::Uuid::new_v4().to_string(), owner(), None)
        .await
        .unwrap();
    let submission = s
        .submit(
            "run",
            json!("work"),
            solaris_agent::InputOptions {
                branch_id: s
                    .view()
                    .await
                    .ok()
                    .and_then(|v| v["branch"]["branchId"].as_str().map(String::from)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), auth.entered.notified())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(deadline.saturating_sub(millis()) + 5)).await;
    auth.release.notify_one();
    let result = tokio::time::timeout(Duration::from_secs(5), submission.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result, json!({"status":"cancelled","code":"deadline"}));
    assert!(flow.results.lock().unwrap().is_empty());
    assert_eq!(script.count(), 1);
    let reference = flow.reference.lock().unwrap().clone().unwrap();
    let page = s
        .tool_facts(&reference, ToolFactsOptions::new("run"))
        .await
        .unwrap();
    assert_eq!(page["items"][0]["outcome"], "succeeded");
    server.close().await.unwrap();
}
#[tokio::test]
async fn denial_at_the_final_pairing_check_pairs_end_before_failing_parent() {
    let dir = Temp::new();
    let flow = Arc::new(Flow::default());
    let script = Arc::new(Script::new(vec![end("denied before receipt")]));
    let auth = Arc::new(Auth::default());
    auth.gate_at.store(7, Ordering::SeqCst);
    let server = make(
        &dir,
        flow.clone(),
        script.clone(),
        auth.clone(),
        Some(schema()),
        None,
        false,
    )
    .await;
    let s = server
        .create_session("flow", &uuid::Uuid::new_v4().to_string(), owner(), None)
        .await
        .unwrap();
    let submission = s
        .submit(
            "run",
            json!("work"),
            solaris_agent::InputOptions {
                branch_id: s
                    .view()
                    .await
                    .ok()
                    .and_then(|v| v["branch"]["branchId"].as_str().map(String::from)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), auth.entered.notified())
        .await
        .unwrap();
    auth.deny_end.store(true, Ordering::SeqCst);
    auth.release.notify_one();
    let result = tokio::time::timeout(Duration::from_secs(5), submission.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        result,
        json!({"status":"failed","code":"tool-permission-denied"})
    );
    assert!(flow.results.lock().unwrap().is_empty());
    assert_eq!(script.count(), 1);
    let reference = flow.reference.lock().unwrap().clone().unwrap();
    let page = s
        .tool_facts(&reference, ToolFactsOptions::new("run"))
        .await
        .unwrap();
    assert_eq!(page["items"][0]["outcome"], "failed");
    assert_eq!(page["items"][0]["code"], "tool-permission-denied");
    assert_eq!(
        page["items"][0]["evidence"]["value"]["answer"],
        "denied before receipt"
    );
    server.close().await.unwrap();
}
struct InvalidResult(bool);
#[async_trait]
impl ToolHandler for InvalidResult {
    async fn execute(&self, _: Value, _: ToolContext) -> Result<Value> {
        Ok(if self.0 {
            json!({"data":"x".repeat(1024*1024+1)})
        } else {
            json!({"isError":"invalid"})
        })
    }
}
#[tokio::test]
async fn structured_result_failures_keep_their_reason_and_unknown_outcome() {
    for oversized in [false, true] {
        let dir = Temp::new();
        let flow = Arc::new(Flow::default());
        let script = Arc::new(Script::new(vec![
            calls(vec![("lookup", json!({"query":"q"}).to_string())]),
            end("reported failure"),
        ]));
        let tool = Tool::new(
            json!({"name":"lookup","description":"Invalid fixture","parameters":{"type":"object"}}),
            Arc::new(InvalidResult(oversized)),
        )
        .unwrap();
        let server = make(
            &dir,
            flow.clone(),
            script,
            Arc::new(Auth::default()),
            Some(schema()),
            Some(tool),
            false,
        )
        .await;
        let (s, result) = run(&server).await;
        assert_eq!(result["status"], "completed");
        let reference = flow.reference.lock().unwrap().clone().unwrap();
        let page = s
            .tool_facts(&reference, ToolFactsOptions::new("run"))
            .await
            .unwrap();
        assert_eq!(page["items"][0]["outcome"], "unknown");
        assert_eq!(
            page["items"][0]["code"],
            if oversized {
                "tool-evidence-too-large"
            } else {
                "invalid-tool-result"
            }
        );
        assert!(page["items"][0].get("evidence").is_none());
        server.close().await.unwrap();
    }
}

#[tokio::test]
async fn every_end_authorization_checkpoint_pairs_denial_or_blocks_unknown() {
    for gate in 2..=8 {
        for unknown in [false, true] {
            let dir = Temp::new();
            let flow = Arc::new(Flow::default());
            let script = Arc::new(Script::new(vec![end("candidate")]));
            let auth = Arc::new(Auth::default());
            auth.gate_at.store(gate, Ordering::SeqCst);
            let server = make(
                &dir,
                flow.clone(),
                script.clone(),
                auth.clone(),
                Some(schema()),
                None,
                false,
            )
            .await;
            let s = server
                .create_session("flow", &uuid::Uuid::new_v4().to_string(), owner(), None)
                .await
                .unwrap();
            let submission = s
                .submit(
                    "run",
                    json!("work"),
                    solaris_agent::InputOptions {
                        branch_id: s
                            .view()
                            .await
                            .ok()
                            .and_then(|v| v["branch"]["branchId"].as_str().map(String::from)),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            tokio::time::timeout(Duration::from_secs(5), auth.entered.notified())
                .await
                .unwrap();
            if unknown {
                auth.unknown_end.store(true, Ordering::SeqCst);
            } else {
                auth.deny_end.store(true, Ordering::SeqCst);
            }
            auth.release.notify_one();
            if unknown {
                tokio::time::timeout(Duration::from_secs(5), async {
                    loop {
                        let v = s.find_input("run").await.unwrap().unwrap();
                        if v["status"] == "blocked" {
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
                assert!(flow.results.lock().unwrap().is_empty(), "gate {gate}");
                assert_eq!(script.count(), 1);
                auth.unknown_end.store(false, Ordering::SeqCst);
                s.resume().await.unwrap();
                let r = tokio::time::timeout(Duration::from_secs(5), submission.wait())
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(r["status"], "completed", "gate {gate}: {r}");
            } else {
                let r = tokio::time::timeout(Duration::from_secs(5), submission.wait())
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    r,
                    json!({"status":"failed","code":"tool-permission-denied"}),
                    "gate {gate}"
                );
                assert!(flow.results.lock().unwrap().is_empty());
                let reference = flow.reference.lock().unwrap().clone().unwrap();
                let facts = s
                    .tool_facts(&reference, ToolFactsOptions::new("run"))
                    .await
                    .unwrap();
                assert_eq!(facts["items"].as_array().unwrap().len(), 1, "gate {gate}");
                if gate < 8 {
                    assert_eq!(
                        facts["items"][0]["code"], "tool-permission-denied",
                        "gate {gate}"
                    );
                    assert_ne!(facts["items"][0]["outcome"], "succeeded");
                }
            }
            assert_eq!(script.count(), 1, "gate {gate}");
            server.close().await.unwrap();
        }
    }
}

const END_FEEDBACK: &str = "Runtime feedback: The investigation is not complete because end was not called. Continue using the existing evidence and call end alone with arguments matching its schema when ready. Do not repeat completed tool calls merely to finish.";
fn text_result(text: &str) -> Value {
    json!({"type":"result","text":text,"stop":"stop"})
}
fn journal_path(dir: &Temp, sid: &str) -> PathBuf {
    dir.0
        .join("flow")
        .join("sessions")
        .join(sid)
        .join("main.jsonl")
}
fn journal_rows(path: &PathBuf) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}
fn persisted_response_text(path: &PathBuf, request: &Value) -> String {
    let descriptor = &request["resultBody"];
    let body_path = path
        .parent()
        .unwrap()
        .join("artifacts")
        .join(format!("{}.json", descriptor["ref"].as_str().unwrap()));
    let body: Value = serde_json::from_slice(&std::fs::read(body_path).unwrap()).unwrap();
    body["blocks"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|block| block["type"] == "text")
        .map(|block| block["text"].as_str().unwrap())
        .collect()
}
#[tokio::test]
async fn text_correction_continues_before_and_after_tools_without_repeating_evidence() {
    for loop_kind in [false, true] {
        let dir = Temp::new();
        let count = Arc::new(AtomicUsize::new(0));
        let flow = Arc::new(Flow::default());
        let script = Arc::new(Script::new(vec![
            text_result("I should investigate"),
            calls(vec![("lookup", json!({"query":"q"}).to_string())]),
            text_result("The evidence is sufficient"),
            text_result(""),
            end("evidence reused"),
        ]));
        let server = make(
            &dir,
            flow.clone(),
            script.clone(),
            Arc::new(Auth::default()),
            Some(schema()),
            Some(native(count.clone())),
            loop_kind,
        )
        .await;
        let (session, result) = run(&server).await;
        assert_eq!(result["status"], "completed");
        assert_eq!(script.count(), 5);
        assert_eq!(count.load(Ordering::SeqCst), 1);
        let reference = flow.reference.lock().unwrap().clone().unwrap();
        let facts = session
            .tool_facts(&reference, ToolFactsOptions::new("run"))
            .await
            .unwrap();
        assert_eq!(facts["items"].as_array().unwrap().len(), 2);
        let requests = script.requests.lock().unwrap();
        let messages = requests[4]["payload"]["messages"].as_array().unwrap();
        assert_eq!(
            messages
                .iter()
                .filter(|m| m["role"] == "system" && m["content"] == END_FEEDBACK)
                .count(),
            3
        );
        assert_eq!(messages.iter().filter(|m| m["role"] == "user").count(), 1);
        assert!(
            !messages.iter().any(|m| m["role"] == "assistant"
                && m["content"] == ""
                && m["toolCalls"].is_null())
        );
        assert_eq!(messages.iter().filter(|m| m["role"] == "tool").count(), 1);
        drop(requests);
        let rows = journal_rows(&journal_path(&dir, &session.session_id()));
        let correction = rows
            .iter()
            .filter(|row| {
                row["changes"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|ch| ch["value"]["content"] == END_FEEDBACK)
            })
            .collect::<Vec<_>>();
        assert_eq!(correction.len(), 3);
        for row in correction {
            assert!(
                row["changes"].as_array().unwrap().iter().any(|ch| ch["id"]
                    .as_str()
                    .unwrap()
                    .starts_with("conversation:")
                    && ch["value"]["turn"]["request"].is_null())
            );
        }
        server.close().await.unwrap();
    }
}
#[tokio::test]
async fn normal_stop_with_tool_calls_is_invalid_and_never_corrected_or_dispatched() {
    let dir = Temp::new();
    let count = Arc::new(AtomicUsize::new(0));
    let mut invalid = calls(vec![("lookup", json!({"query":"q"}).to_string())]);
    invalid["stop"] = json!("stop");
    let script = Arc::new(Script::new(vec![invalid]));
    let server = make(
        &dir,
        Arc::new(Flow::default()),
        script.clone(),
        Arc::new(Auth::default()),
        Some(schema()),
        Some(native(count.clone())),
        false,
    )
    .await;
    let (session, result) = run(&server).await;
    assert_eq!(result, json!({"status":"failed","code":"invalid-output"}));
    assert_eq!(script.count(), 1);
    assert_eq!(count.load(Ordering::SeqCst), 0);
    assert!(
        !std::fs::read_to_string(journal_path(&dir, &session.session_id()))
            .unwrap()
            .contains(END_FEEDBACK)
    );
    server.close().await.unwrap();
}
#[tokio::test]
async fn correction_recovery_consumes_saved_results_once_at_all_three_boundaries() {
    for boundary in ["result", "correction", "next-request"] {
        let dir = Temp::new();
        let count = Arc::new(AtomicUsize::new(0));
        let script = Arc::new(Script::new(vec![
            calls(vec![("lookup", json!({"query":"q"}).to_string())]),
            text_result("Use the saved evidence"),
            end("original"),
        ]));
        let server = make(
            &dir,
            Arc::new(Flow::default()),
            script.clone(),
            Arc::new(Auth::default()),
            Some(schema()),
            Some(native(count.clone())),
            false,
        )
        .await;
        let (session, result) = run(&server).await;
        assert_eq!(result["status"], "completed");
        let sid = session.session_id();
        server.close().await.unwrap();
        let path = journal_path(&dir, &sid);
        let rows = journal_rows(&path);
        let correction = rows
            .iter()
            .position(|row| {
                row["changes"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|ch| ch["value"]["content"] == END_FEEDBACK)
            })
            .unwrap();
        let cutoff = match boundary {
            "result" => correction - 1,
            "correction" => correction,
            _ => correction + 1,
        };
        std::fs::write(
            &path,
            rows[..=cutoff]
                .iter()
                .map(Value::to_string)
                .collect::<Vec<_>>()
                .join("\n")
                + "\n",
        )
        .unwrap();
        let resumed_script = Arc::new(Script::new(vec![end("original")]));
        let flow = Arc::new(Flow::default());
        let reopened = make(
            &dir,
            flow,
            resumed_script.clone(),
            Arc::new(Auth::default()),
            Some(schema()),
            Some(native(count.clone())),
            false,
        )
        .await;
        let session = reopened.open_session("flow", &sid, owner()).await.unwrap();
        assert_eq!(resumed_script.count(), 0);
        session.resume().await.unwrap();
        let result = tokio::time::timeout(Duration::from_secs(5), session.submission("run").wait())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result["status"], "completed", "{boundary}: {result}");
        assert_eq!(resumed_script.count(), 1);
        assert_eq!(count.load(Ordering::SeqCst), 1);
        let requests = resumed_script.requests.lock().unwrap();
        let messages = requests[0]["payload"]["messages"].as_array().unwrap();
        assert_eq!(
            messages
                .iter()
                .filter(|m| m["content"] == END_FEEDBACK)
                .count(),
            1
        );
        assert_eq!(
            messages
                .iter()
                .filter(|m| m["role"] == "assistant" && m["content"] == "Use the saved evidence")
                .count(),
            1
        );
        assert_eq!(messages.iter().filter(|m| m["role"] == "tool").count(), 1);
        drop(requests);
        let resumed_rows = journal_rows(&path);
        if boundary == "next-request" {
            let frozen = rows[cutoff]["changes"]
                .as_array()
                .unwrap()
                .iter()
                .find(|ch| ch["id"].as_str().unwrap().starts_with("request:"))
                .unwrap();
            let recovered = resumed_rows
                .iter()
                .flat_map(|row| row["changes"].as_array().unwrap())
                .filter(|ch| ch["id"] == frozen["id"])
                .last()
                .unwrap();
            assert_eq!(recovered["value"]["payload"], frozen["value"]["payload"]);
            assert_eq!(recovered["value"]["owner"], frozen["value"]["owner"]);
            assert_eq!(
                recovered["value"]["attemptLimit"],
                frozen["value"]["attemptLimit"]
            );
        }
        let saved = |rows: &[Value]| {
            rows.iter()
                .flat_map(|r| r["changes"].as_array().unwrap())
                .filter(|ch| {
                    ch["id"].as_str().unwrap().starts_with("request:")
                        && ch["value"]["resultBody"]["ref"].is_string()
                        && persisted_response_text(&path, &ch["value"]) == "Use the saved evidence"
                })
                .last()
                .unwrap()["value"]
                .clone()
        };
        assert_eq!(saved(&resumed_rows), saved(&rows));
        let turn = resumed_rows
            .iter()
            .flat_map(|r| r["changes"].as_array().unwrap())
            .filter(|ch| ch["id"].as_str().unwrap().starts_with("conversation:"))
            .last()
            .unwrap()["value"]["turn"]
            .clone();
        assert_eq!(turn["modelCalls"], 3);
        assert_eq!(turn["toolCalls"], 2);
        reopened.close().await.unwrap();
    }
}

#[tokio::test]
async fn correction_commit_obeys_cancel_close_child_deadline_and_current_authorization() {
    for mode in ["cancel", "close", "deadline", "denied", "unknown"] {
        let dir = Temp::new();
        let auth = Arc::new(Auth::default());
        let script = Arc::new(Script::new(vec![
            text_result("pending correction"),
            end("resumed"),
        ]));
        *script.pause_after_text.lock().unwrap() = Some(auth.clone());
        let deadline = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
            + 1000;
        let flow = Arc::new(Flow {
            child_deadline: (mode == "deadline").then_some(deadline),
            ..Flow::default()
        });
        let server = make(
            &dir,
            flow.clone(),
            script.clone(),
            auth.clone(),
            Some(schema()),
            None,
            false,
        )
        .await;
        let session = server
            .create_session("flow", &uuid::Uuid::new_v4().to_string(), owner(), None)
            .await
            .unwrap();
        let submission = session
            .submit(
                "run",
                json!("work"),
                solaris_agent::InputOptions {
                    branch_id: session
                        .view()
                        .await
                        .ok()
                        .and_then(|v| v["branch"]["branchId"].as_str().map(String::from)),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), auth.entered.notified())
            .await
            .unwrap();
        let path = journal_path(&dir, &session.session_id());
        assert!(
            journal_rows(&path)
                .iter()
                .flat_map(|r| r["changes"].as_array().unwrap())
                .any(|ch| {
                    ch["id"].as_str().unwrap().starts_with("request:")
                        && ch["value"]["resultBody"]["ref"].is_string()
                        && persisted_response_text(&path, &ch["value"]) == "pending correction"
                })
        );
        match mode {
            "cancel" => {
                session
                    .cancel(solaris_agent::CancelOptions {
                        branch_id: session
                            .view()
                            .await
                            .ok()
                            .and_then(|v| v["branch"]["branchId"].as_str().map(String::from)),
                        turn_id: None,
                    })
                    .await
                    .unwrap();
            }
            "close" => {
                server.close().await.unwrap();
            }
            "deadline" => tokio::time::sleep(Duration::from_millis(1050)).await,
            "denied" => auth.deny_execute.store(true, Ordering::SeqCst),
            _ => auth.unknown_execute.store(true, Ordering::SeqCst),
        }
        auth.release.notify_one();
        if mode == "unknown" {
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    if session.find_input("run").await.unwrap().unwrap()["status"] == "blocked" {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert!(
                !std::fs::read_to_string(&path)
                    .unwrap()
                    .contains(END_FEEDBACK)
            );
            auth.unknown_execute.store(false, Ordering::SeqCst);
            session.resume().await.unwrap();
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(5), submission.wait())
                    .await
                    .unwrap()
                    .unwrap()["status"],
                "completed"
            );
            assert_eq!(script.count(), 2);
            assert_eq!(
                journal_rows(&path)
                    .iter()
                    .flat_map(|r| r["changes"].as_array().unwrap())
                    .filter(|ch| ch["value"]["content"] == END_FEEDBACK)
                    .count(),
                1
            );
        } else {
            if mode != "close" {
                let result = tokio::time::timeout(Duration::from_secs(5), submission.wait())
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    result["code"],
                    match mode {
                        "cancel" => "cancelled",
                        "deadline" => "deadline",
                        _ => "authorization-revoked",
                    },
                    "{mode}: {result}"
                );
            }
            assert_eq!(script.count(), 1);
            assert!(flow.results.lock().unwrap().is_empty());
            assert!(
                !std::fs::read_to_string(&path)
                    .unwrap()
                    .contains(END_FEEDBACK)
            );
        }
        server.close().await.unwrap();
    }
}

async fn compact_server(dir: &Temp, script: Arc<Script>) -> AgentServer {
    let channel = define_workflow_channel(json!({"name":"flow","version":"1","configurations":{"analyst":{"model":"e/m","instructions":"Analyze","sampling":{"maxOutputTokens":256},"context":{"headroomTokens":0,"keepRecentTokens":100},"end":schema()}},"limits":{"maxModelCalls":8,"timeoutMs":60000}}), Arc::new(Flow::default())).unwrap();
    let provider = json!({"id":"e","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"m","contextTokens":5000,"maxOutputTokens":1024}]});
    let auth = Arc::new(Auth::default());
    let mut options = ServerOptions::new(
        dir.0.clone(),
        vec![channel.clone()],
        vec![provider],
        std::collections::HashMap::from([(
            channel.config["name"].as_str().unwrap().to_owned(),
            "a".repeat(64),
        )]),
        auth.clone(),
        auth,
    );
    options.protocol = script;
    AgentServer::create(options).await.unwrap()
}
#[tokio::test]
async fn corrected_history_can_be_compacted_without_losing_end_or_forging_accepted_input() {
    let dir = Temp::new();
    let summary = "任务与约束\nFind the answer.\n事实与证据\nNo tools have run.\n已完成动作\nThe model only described work.\n未决问题\nCall end with the candidate.\n当时的工作位置\nInvestigation remains active.";
    let script = Arc::new(Script::new(vec![
        text_result(&"a".repeat(7000)),
        text_result(&"b".repeat(7000)),
        text_result(summary),
        end("after compaction"),
    ]));
    let server = compact_server(&dir, script.clone()).await;
    let (session, result) = run(&server).await;
    assert_eq!(result["status"], "completed", "{result}");
    assert_eq!(script.count(), 4);
    let requests = script.requests.lock().unwrap();
    assert!(
        requests[2]["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap()
            .starts_with("Summarize only")
    );
    let payload = &requests[3]["payload"];
    assert!(
        payload["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["name"] == "end" && t["parameters"] == schema())
    );
    assert!(
        payload["messages"][0]["content"]
            .as_str()
            .unwrap()
            .contains("calling end")
    );
    assert!(payload["messages"].as_array().unwrap().iter().any(|m| {
        m["content"]
            .as_str()
            .is_some_and(|s| s.starts_with("Historical summary"))
    }));
    assert!(!payload["messages"].as_array().unwrap().iter().any(|m| {
        m["content"]
            .as_str()
            .is_some_and(|s| s.starts_with("Historical accepted input"))
    }));
    drop(requests);
    let rows = journal_rows(&journal_path(&dir, &session.session_id()));
    let input_changes = rows
        .iter()
        .flat_map(|r| r["changes"].as_array().unwrap())
        .filter(|ch| ch["id"] == "input:run")
        .collect::<Vec<_>>();
    assert!(
        input_changes
            .iter()
            .all(|ch| ch["value"]["content"] == "work")
    );
    let turn = rows
        .iter()
        .flat_map(|r| r["changes"].as_array().unwrap())
        .filter(|ch| ch["id"].as_str().unwrap().starts_with("conversation:"))
        .last()
        .unwrap()["value"]["turn"]
        .clone();
    assert_eq!(turn["modelCalls"], 3);
    server.close().await.unwrap();
}
#[tokio::test]
async fn correction_uses_original_context_budget_and_does_not_truncate_history() {
    let dir = Temp::new();
    let text = "x".repeat(16000);
    let script = Arc::new(Script::new(vec![text_result(&text)]));
    let server = compact_server(&dir, script.clone()).await;
    let (session, result) = run(&server).await;
    assert_eq!(result, json!({"status":"failed","code":"context-budget"}));
    assert_eq!(script.count(), 1);
    let path = journal_path(&dir, &session.session_id());
    let rows = journal_rows(&path);
    assert!(
        rows.iter()
            .flat_map(|r| r["changes"].as_array().unwrap())
            .any(|ch| {
                ch["id"].as_str().unwrap().starts_with("request:")
                    && ch["value"]["resultBody"]["ref"].is_string()
                    && persisted_response_text(&path, &ch["value"]) == text
            })
    );
    server.close().await.unwrap();
}

#[tokio::test]
async fn child_deadline_precedes_denied_or_unknown_authorization_at_saved_result_and_correction() {
    fn millis() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
    }
    for boundary in ["sample", "correction"] {
        for unknown in [false, true] {
            let dir = Temp::new();
            let deadline = millis() + 1500;
            let flow = Arc::new(Flow {
                child_deadline: Some(deadline),
                ..Flow::default()
            });
            let auth = Arc::new(Auth::default());
            let script = Arc::new(Script::new(vec![
                text_result("deadline pending"),
                end("not adopted after expiry"),
            ]));
            if boundary == "correction" {
                *script.pause_after_text.lock().unwrap() = Some(auth.clone());
            }
            let initial = make(
                &dir,
                flow.clone(),
                script.clone(),
                auth.clone(),
                Some(schema()),
                None,
                false,
            )
            .await;
            let session = initial
                .create_session("flow", &uuid::Uuid::new_v4().to_string(), owner(), None)
                .await
                .unwrap();
            let submission = session
                .submit(
                    "run",
                    json!("work"),
                    solaris_agent::InputOptions {
                        branch_id: session
                            .view()
                            .await
                            .ok()
                            .and_then(|v| v["branch"]["branchId"].as_str().map(String::from)),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            let sid = session.session_id();
            let path = journal_path(&dir, &sid);
            let (server, session, expected_calls) = if boundary == "sample" {
                assert_eq!(submission.wait().await.unwrap()["status"], "completed");
                initial.close().await.unwrap();
                let rows = journal_rows(&path);
                let cutoff = rows
                    .iter()
                    .position(|row| {
                        row["changes"].as_array().unwrap().iter().any(|ch| {
                            ch["id"].as_str().unwrap().starts_with("request:")
                                && ch["value"]["resultBody"]["ref"].is_string()
                                && persisted_response_text(&path, &ch["value"])
                                    == "deadline pending"
                        })
                    })
                    .unwrap();
                std::fs::write(
                    &path,
                    rows[..=cutoff]
                        .iter()
                        .map(Value::to_string)
                        .collect::<Vec<_>>()
                        .join("\n")
                        + "\n",
                )
                .unwrap();
                auth.gate_model_at.store(
                    auth.model_checks.load(Ordering::SeqCst) + 1,
                    Ordering::SeqCst,
                );
                let reopened = make(
                    &dir,
                    flow,
                    script.clone(),
                    auth.clone(),
                    Some(schema()),
                    None,
                    false,
                )
                .await;
                let session = reopened.open_session("flow", &sid, owner()).await.unwrap();
                session.resume().await.unwrap();
                (reopened, session, 2)
            } else {
                (initial, session, 1)
            };
            tokio::time::timeout(Duration::from_secs(5), auth.entered.notified())
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(deadline.saturating_sub(millis()) + 5)).await;
            if unknown {
                auth.unknown_execute.store(true, Ordering::SeqCst);
            } else {
                auth.deny_execute.store(true, Ordering::SeqCst);
            }
            auth.release.notify_one();
            let result =
                tokio::time::timeout(Duration::from_secs(5), session.submission("run").wait())
                    .await
                    .unwrap()
                    .unwrap();
            assert_eq!(
                result,
                json!({"status":"cancelled","code":"deadline"}),
                "{boundary}, unknown={unknown}"
            );
            assert_eq!(script.count(), expected_calls);
            assert!(
                !std::fs::read_to_string(&path)
                    .unwrap()
                    .contains(END_FEEDBACK)
            );
            server.close().await.unwrap();
        }
    }
}
