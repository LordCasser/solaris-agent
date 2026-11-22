//! S3 显式 workflow continuation:真实 API、权限、持久化与冷恢复。

use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, Channel, Decision, Error, ModelStream, Protocol,
    ServerOptions, Session, WorkflowChannel, WorkflowConfiguration, define_workflow_channel,
};

const WAIT: Duration = Duration::from_secs(5);

#[derive(Default)]
struct Script {
    calls: AtomicUsize,
    responses: Mutex<VecDeque<Value>>,
}

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, _: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let response = self
            .responses
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| json!({"type": "result", "text": "cached", "stop": "stop"}));
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(response) },
        )))
    }
}

fn channel(initial_calls: Arc<AtomicUsize>, advance: Advance) -> Channel {
    define_workflow_channel(WorkflowChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(), version: "1".into(),
        configurations: vec![WorkflowConfiguration {
            name: "probe".into(), model: "prov/text".into(), instructions: "Probe".into(),
            end: Some(json!({"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]})),
            ..Default::default()
        }],
        progress: None,
        initial: Arc::new(move |content| {
            initial_calls.fetch_add(1, Ordering::SeqCst);
            Ok(json!({"body": content}))
        }), advance, max_model_calls: None, max_tool_calls: None, max_concurrent_tools: None,
        read_output: None, delegation: None,
        timeout_ms: None,
    }).unwrap().into()
}

fn server(
    path: &Path,
    channel: Channel,
    protocol: Arc<dyn Protocol>,
    authorize: Authorize,
) -> AgentServer {
    server_with_tools(path, channel, protocol, authorize, vec![])
}

fn server_with_tools(
    path: &Path,
    channel: Channel,
    protocol: Arc<dyn Protocol>,
    authorize: Authorize,
    tools: Vec<solaris_agent::ToolDefinition>,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: path.to_path_buf(), channels: vec![channel], mcp_sources: Vec::new(), registered_tools: tools,
        providers: vec![json!({"id": "prov", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"}, "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}]})],
        authorize, resolve_credential: Arc::new(|_, _| Ok("secret".into())), protocol: Some(protocol),
    }).unwrap()
}

async fn open(owner: &AgentServer, id: &str) -> Arc<Session> {
    owner
        .create_session(
            "flow",
            id,
            json!({"namespace": "test", "id": "alice"}),
            None,
        )
        .await
        .unwrap()
}

async fn settled(submission: &solaris_agent::Submission) -> Value {
    tokio::time::timeout(WAIT, submission.wait()).await.unwrap()
}

fn rows(path: &Path, id: &str) -> Vec<Value> {
    std::fs::read_to_string(path.join("flow").join(format!("{id}.jsonl")))
        .unwrap()
        .lines()
        .map(|row| serde_json::from_str(row).unwrap())
        .collect()
}

fn records(path: &Path, id: &str) -> BTreeMap<String, Value> {
    let mut records = BTreeMap::new();
    for row in rows(path, id) {
        for change in row["changes"].as_array().unwrap() {
            records.insert(
                change["id"].as_str().unwrap().to_owned(),
                change["value"].clone(),
            );
        }
    }
    records
}

fn rewind(session: &Session, operation: &str, kind: &str) -> String {
    let points = session.safe_points(None, None, None).unwrap();
    let point = points["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|point| point["kind"] == kind)
        .unwrap();
    session
        .rewind(
            operation,
            point["pointId"].as_str().unwrap(),
            points["branch"]["branchId"].as_str().unwrap(),
            points["branch"]["head"].as_str().unwrap(),
        )
        .unwrap()["branch"]["branchId"]
        .as_str()
        .unwrap()
        .to_owned()
}

#[tokio::test]
async fn continues_saved_checkpoint_without_initial_and_preserves_original_result() {
    let directory = tempfile::tempdir().unwrap();
    let initial_calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let advance: Advance = {
        let seen = Arc::clone(&seen);
        Arc::new(move |workflow, context| {
            seen.lock().unwrap().push(workflow.clone());
            Box::pin(async move {
                let saved = workflow["saved"].as_object().unwrap().len();
                if saved < 2 {
                    context.save(json!({"phase": saved + 1}))?;
                } else {
                    context
                        .finish(json!({"saved": workflow["saved"], "state": workflow["state"]}))?;
                }
                Ok(())
            })
        })
    };
    let owner = server(
        directory.path(),
        channel(Arc::clone(&initial_calls), advance),
        Arc::new(Script::default()),
        Arc::new(|_| Decision::Allow),
    );
    let id = uuid::Uuid::new_v4().to_string();
    let session = open(&owner, &id).await;
    let a = session.submit("z-source", "original").unwrap();
    let original = settled(&a).await;
    assert_eq!(original["status"], "completed");
    session.when_idle().await.unwrap();
    let branch = rewind(&session, "rewind-b", "workflow-checkpoint");
    let before = seen.lock().unwrap().len();
    let b = session.continue_workflow("b", &branch).unwrap();
    assert_eq!(settled(&b).await, original);
    session.when_idle().await.unwrap();
    assert_eq!(initial_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        seen.lock().unwrap()[before]["saved"],
        json!({"1": {"phase": 1}})
    );
    assert_eq!(settled(&a).await, original);
    let saved = records(directory.path(), &id);
    assert_eq!(saved["input:b"]["content"], "original");
    assert_eq!(saved["input:b"]["branchId"], branch);
    assert_eq!(saved["input:b"]["continuation"]["requestId"], "z-source");
    assert_eq!(saved["workflow"]["scope"].as_str().unwrap().len(), 36);
    let before_retry = rows(directory.path(), &id);
    assert!(Arc::ptr_eq(
        &a,
        &session.continue_workflow("z-source", "").unwrap()
    ));
    assert!(Arc::ptr_eq(
        &b,
        &session.continue_workflow("b", "bad").unwrap()
    ));
    assert_eq!(rows(directory.path(), &id), before_retry);
    // A 辞典序最大，但固定 C 前缀最后接纳的是 B，来源必须遵循物理顺序。
    let points = session.safe_points(None, None, None).unwrap();
    let point = points["items"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|point| point["kind"] == "workflow-checkpoint")
        .unwrap();
    let branch_c = session
        .rewind(
            "rewind-c",
            point["pointId"].as_str().unwrap(),
            points["branch"]["branchId"].as_str().unwrap(),
            points["branch"]["head"].as_str().unwrap(),
        )
        .unwrap()["branch"]["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    let c = session.continue_workflow("c", &branch_c).unwrap();
    assert_eq!(settled(&c).await, original);
    assert_eq!(
        records(directory.path(), &id)["input:c"]["continuation"]["requestId"],
        "b"
    );
    assert_eq!(initial_calls.load(Ordering::SeqCst), 1);
    owner.close().await;
}

fn save_then_finish() -> Advance {
    Arc::new(|workflow, context| {
        Box::pin(async move {
            if workflow["saved"].as_object().unwrap().is_empty() {
                context.save(json!("A3"))?;
            } else {
                context.finish(json!("done"))?;
            }
            Ok(())
        })
    })
}

fn tool_result(name: &str, arguments: Value) -> Value {
    json!({"type": "result", "text": "", "stop": "tools", "toolCalls": [
        {"id": "provider-call", "name": name, "arguments": arguments.to_string()}
    ]})
}

fn limited(mut channel: Channel, model: Option<u64>, tool: Option<u64>, tools: bool) -> Channel {
    let Channel::Workflow(ref mut workflow) = channel else {
        panic!("workflow required");
    };
    workflow.max_model_calls = model;
    workflow.max_tool_calls = tool;
    workflow.configurations[0].tools = Some(if tools {
        vec!["fetch".into()]
    } else {
        Vec::new()
    });
    channel
}

#[tokio::test]
async fn inherited_caches_keep_identity_and_new_investigations_use_short_scope() {
    let directory = tempfile::tempdir().unwrap();
    let initial_calls = Arc::new(AtomicUsize::new(0));
    let advance: Advance = Arc::new(|workflow, context| {
        Box::pin(async move {
            if workflow["saved"].as_object().unwrap().is_empty() {
                let text = context.request("cached", "probe", Some("original")).await?;
                let candidate = context.investigate("adopted", "probe", Some("A3")).await?;
                context.save(json!({"text": text, "candidate": candidate}))?;
            } else if workflow.get("scope").is_none() {
                context.finish(context.investigate("suffix", "probe", Some("A4")).await?)?;
            } else {
                assert_eq!(
                    context
                        .request("cached", "probe", Some("never sample"))
                        .await?,
                    "cached"
                );
                assert_eq!(
                    context
                        .investigate("adopted", "probe", Some("never rerun"))
                        .await?,
                    json!({"answer": "adopted"})
                );
                context.finish(
                    context
                        .investigate(&"k".repeat(64), "probe", Some("B"))
                        .await?,
                )?;
            }
            Ok(())
        })
    });
    let script = Arc::new(Script {
        calls: AtomicUsize::new(0),
        responses: Mutex::new(VecDeque::from([
            json!({"type": "result", "text": "cached", "stop": "stop"}),
            tool_result("end", json!({"answer": "adopted"})),
            tool_result("end", json!({"answer": "A4"})),
            tool_result("end", json!({"answer": "B"})),
        ])),
    });
    let owner = server(
        directory.path(),
        limited(
            channel(Arc::clone(&initial_calls), advance),
            Some(1),
            Some(1),
            false,
        ),
        script.clone(),
        Arc::new(|_| Decision::Allow),
    );
    let id = uuid::Uuid::new_v4().to_string();
    let session = open(&owner, &id).await;
    let a = session.submit("A", "input").unwrap();
    assert_eq!(settled(&a).await["status"], "completed");
    session.when_idle().await.unwrap();
    let old = records(directory.path(), &id);
    let branch = rewind(&session, "fork", "workflow-checkpoint");
    let b = session
        .continue_workflow(&"B".repeat(120), &branch)
        .unwrap();
    assert_eq!(settled(&b).await["output"], json!({"answer": "B"}));
    let continued = records(directory.path(), &id);
    assert_eq!(initial_calls.load(Ordering::SeqCst), 1);
    assert_eq!(script.calls.load(Ordering::SeqCst), 4);
    assert_eq!(
        continued["conversation:investigation:adopted"],
        old["conversation:investigation:adopted"]
    );
    assert_eq!(
        continued["workflow"]["investigations"]["adopted"]["conversationKey"],
        "conversation:investigation:adopted"
    );
    assert!(
        continued["workflow"]["investigations"]
            .get("suffix")
            .is_none()
    );
    let scope = continued["workflow"]["scope"].as_str().unwrap();
    assert_eq!(scope.len(), 36);
    let key = format!("conversation:investigation:{scope}:{}", "k".repeat(64));
    assert!(key.len() <= 128 && continued.contains_key(&key));
    for (key, value) in old.iter().filter(|(key, _)| key.starts_with("attempt:")) {
        assert_eq!(&continued[key], value);
    }
    owner.close().await;
}

#[tokio::test]
async fn inherited_facts_use_original_resources_and_reject_sibling_before_authorization() {
    let directory = tempfile::tempdir().unwrap();
    let refs = Arc::new(Mutex::new(BTreeMap::<String, String>::new()));
    let reads = Arc::new(Mutex::new(Vec::<Value>::new()));
    let decision = Arc::new(AtomicUsize::new(0));
    let auth: Authorize = {
        let reads = Arc::clone(&reads);
        let decision = Arc::clone(&decision);
        Arc::new(move |access| {
            if access["action"] == "read" && access["tool"]["name"] == "fetch" {
                reads.lock().unwrap().push(access.clone());
                return match (
                    access["tool"]["arguments"]["q"].as_str(),
                    decision.load(Ordering::SeqCst),
                ) {
                    (Some("A3"), 1) | (Some("A4"), 3) => Decision::Deny,
                    (Some("A3"), 2) => Decision::Unknown,
                    _ => Decision::Allow,
                };
            }
            Decision::Allow
        })
    };
    let tool = solaris_agent::define_tool(solaris_agent::ToolDefinition {
        name: "fetch".into(), description: "Fetch".into(),
        parameters: json!({"type": "object", "properties": {"q": {"type": "string"}}, "required": ["q"]}),
        parse: Some(Arc::new(|value| {
            let mut value = value.clone(); value["padding"] = json!("p".repeat(70_000)); Ok(value)
        })),
        execute: Arc::new({ let refs = Arc::clone(&refs); move |context| {
            refs.lock().unwrap().insert(context["arguments"]["q"].as_str().unwrap().to_owned(), context["callRef"].as_str().unwrap().to_owned());
            Box::pin(async move { Ok(json!({"answer": context["arguments"]["q"]})) })
        }}), to_model: None, sources: vec!["research".into()], replay: solaris_agent::Replay::Unsafe,
    }).unwrap();
    let advance: Advance = {
        let refs = Arc::clone(&refs);
        let reads = Arc::clone(&reads);
        let decision = Arc::clone(&decision);
        Arc::new(move |workflow, context| {
            let refs = Arc::clone(&refs);
            let reads = Arc::clone(&reads);
            let decision = Arc::clone(&decision);
            Box::pin(async move {
                if workflow["saved"].as_object().unwrap().is_empty() {
                    context.save(context.investigate("adopted", "probe", Some("A3")).await?)?;
                } else if workflow.get("scope").is_none() {
                    context.finish(context.investigate("suffix", "probe", Some("A4")).await?)?;
                } else {
                    let refs = refs.lock().unwrap().clone();
                    let facts = context.tool_facts(&refs["A3"])?;
                    assert!(facts["prepared"]["preparedRef"].as_str().is_some());
                    assert!(facts["prepared"]["bytes"].as_u64().unwrap() > 70_000);
                    assert_eq!(facts["prepared"].as_object().unwrap().len(), 2);
                    assert_eq!(
                        context.read_tool_value(&refs["A3"])?,
                        json!({"answer": "A3"})
                    );
                    let before = reads.lock().unwrap().len();
                    assert_eq!(
                        context.tool_facts(&refs["A4"]).unwrap_err().code,
                        "invalid-workflow-call"
                    );
                    assert_eq!(
                        context.read_tool_value(&refs["A4"]).unwrap_err().code,
                        "invalid-workflow-call"
                    );
                    assert_eq!(reads.lock().unwrap().len(), before);
                    for (value, code) in [(1, "forbidden"), (2, "authorization-unavailable")] {
                        decision.store(value, Ordering::SeqCst);
                        assert_eq!(context.tool_facts(&refs["A3"]).unwrap_err().code, code);
                        assert_eq!(context.read_tool_value(&refs["A3"]).unwrap_err().code, code);
                        assert_eq!(
                            context
                                .investigate("adopted", "probe", None)
                                .await
                                .unwrap_err()
                                .code,
                            code
                        );
                    }
                    decision.store(0, Ordering::SeqCst);
                    context.finish(json!("B"))?;
                }
                Ok(())
            })
        })
    };
    let script = Arc::new(Script {
        calls: AtomicUsize::new(0),
        responses: Mutex::new(VecDeque::from([
            tool_result("fetch", json!({"q": "A3"})),
            tool_result("end", json!({"answer": "A3"})),
            tool_result("fetch", json!({"q": "A4"})),
            tool_result("end", json!({"answer": "A4"})),
        ])),
    });
    let owner = server_with_tools(
        directory.path(),
        limited(
            channel(Arc::new(AtomicUsize::new(0)), advance),
            None,
            None,
            true,
        ),
        script.clone(),
        auth,
        vec![tool],
    );
    let id = uuid::Uuid::new_v4().to_string();
    let session = open(&owner, &id).await;
    let a = session.submit("A", "original").unwrap();
    assert_eq!(settled(&a).await["status"], "completed");
    session.when_idle().await.unwrap();
    let old = records(directory.path(), &id);
    let branch = rewind(&session, "fork", "workflow-checkpoint");
    for (value, code) in [(1, "forbidden"), (2, "authorization-unavailable")] {
        decision.store(value, Ordering::SeqCst);
        rejected(&session, directory.path(), &id, "B", &branch, code);
    }
    decision.store(3, Ordering::SeqCst);
    reads.lock().unwrap().clear();
    let b = session.continue_workflow("B", &branch).unwrap();
    assert_eq!(
        settled(&b).await,
        json!({"status": "completed", "output": "B"})
    );
    assert!(!reads.lock().unwrap().is_empty());
    for access in reads.lock().unwrap().iter() {
        assert_eq!(
            access["tool"]["arguments"],
            json!({"q": "A3", "padding": "p".repeat(70_000)})
        );
        assert_eq!(access["sources"], json!(["research"]));
    }
    let continued = records(directory.path(), &id);
    for (key, value) in old.iter().filter(|(key, _)| key.starts_with("call:")) {
        assert_eq!(&continued[key], value);
    }
    assert_eq!(script.calls.load(Ordering::SeqCst), 4);
    owner.close().await;
}

fn rejected(
    session: &Arc<Session>,
    path: &Path,
    id: &str,
    request: &str,
    branch: &str,
    code: &str,
) {
    let before = rows(path, id);
    assert_eq!(
        session
            .continue_workflow(request, branch)
            .err()
            .unwrap()
            .code,
        code
    );
    assert_eq!(rows(path, id), before);
}

type Hook = Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>>;

struct Paused {
    calls: AtomicUsize,
    responses: Mutex<VecDeque<Value>>,
    started: tokio::sync::Notify,
}

#[async_trait]
impl Protocol for Paused {
    async fn stream(&self, _: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let response = self.responses.lock().unwrap().pop_front();
        match response {
            Some(response) => Ok(Box::pin(futures_util::stream::once(
                async move { Ok(response) },
            ))),
            None => {
                self.started.notify_one();
                Ok(Box::pin(futures_util::stream::pending()))
            }
        }
    }
}

#[tokio::test]
async fn cold_recovery_only_runs_admitted_branch_and_keeps_scope_time_and_both_budgets() {
    // normal: 调查已采用后在直接请求挂起；model/tool 分别重现关闭刷新额度反例。
    for mode in ["normal", "model", "tool"] {
        let directory = tempfile::tempdir().unwrap();
        let initial_calls = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(AtomicUsize::new(0));
        let advance: Advance = {
            let entered = Arc::clone(&entered);
            Arc::new(move |workflow, context| {
                let entered = Arc::clone(&entered);
                Box::pin(async move {
                    entered.fetch_add(1, Ordering::SeqCst);
                    if workflow["saved"].as_object().unwrap().is_empty() {
                        context.save(json!("A3"))?;
                    } else if workflow.get("scope").is_none() {
                        context.finish(json!("A4"))?;
                    } else if mode == "normal" {
                        if workflow["saved"].get("2").is_none() {
                            context
                                .save(context.investigate("stable", "probe", Some("B")).await?)?;
                        }
                        context.request("pause", "probe", None).await?;
                        context.finish(json!("B"))?;
                    } else {
                        context.finish(context.investigate("stable", "probe", Some("B")).await?)?;
                    }
                    Ok(())
                })
            })
        };
        let channel = limited(
            channel(Arc::clone(&initial_calls), advance),
            (mode != "tool").then_some(1),
            (mode != "model").then_some(1),
            mode == "tool",
        );
        let fetches = Arc::new(AtomicUsize::new(0));
        let tools = || {
            if mode == "tool" {
                vec![
                    solaris_agent::define_tool(solaris_agent::ToolDefinition {
                        name: "fetch".into(),
                        description: "Fetch".into(),
                        parameters: json!({"type": "object"}),
                        parse: None,
                        execute: Arc::new({
                            let fetches = Arc::clone(&fetches);
                            move |_| {
                                fetches.fetch_add(1, Ordering::SeqCst);
                                Box::pin(async { Ok(json!({"value": "once"})) })
                            }
                        }),
                        to_model: None,
                        sources: vec![],
                        replay: solaris_agent::Replay::Unsafe,
                    })
                    .unwrap(),
                ]
            } else {
                vec![]
            }
        };
        let owner = server_with_tools(
            directory.path(),
            channel.clone(),
            Arc::new(Script::default()),
            Arc::new(|_| Decision::Allow),
            tools(),
        );
        let id = uuid::Uuid::new_v4().to_string();
        let session = open(&owner, &id).await;
        let a = session.submit("A", "original").unwrap();
        let old_result = settled(&a).await;
        assert_eq!(old_result["output"], "A4");
        session.when_idle().await.unwrap();
        let old_input = records(directory.path(), &id)["input:A"].clone();
        let branch = rewind(&session, "fork", "workflow-checkpoint");
        owner.close().await;
        let before = rows(directory.path(), &id);
        let before_entered = entered.load(Ordering::SeqCst);
        let responses = match mode {
            "normal" => VecDeque::from([tool_result("end", json!({"answer": "B"}))]),
            "tool" => VecDeque::from([tool_result("fetch", json!({}))]),
            _ => VecDeque::new(),
        };
        let paused = Arc::new(Paused {
            calls: AtomicUsize::new(0),
            responses: Mutex::new(responses),
            started: tokio::sync::Notify::new(),
        });
        let owner = server_with_tools(
            directory.path(),
            channel.clone(),
            paused.clone(),
            Arc::new(|_| Decision::Allow),
            tools(),
        );
        let session = open(&owner, &id).await;
        assert!(!session.recover().unwrap());
        session.safe_points(None, None, None).unwrap();
        assert_eq!(rows(directory.path(), &id), before);
        assert_eq!(entered.load(Ordering::SeqCst), before_entered);
        assert_eq!(paused.calls.load(Ordering::SeqCst), 0);
        let b = session.continue_workflow("B", &branch).unwrap();
        tokio::time::timeout(WAIT, paused.started.notified())
            .await
            .unwrap();
        let accepted = records(directory.path(), &id);
        let original_scope = accepted["workflow"]["scope"].clone();
        let original_time = accepted["input:B"]["acceptedAt"].clone();
        let original_binding =
            accepted["workflow"]["investigations"]["stable"]["conversationKey"].clone();
        assert!(
            original_binding
                .as_str()
                .unwrap()
                .contains(original_scope.as_str().unwrap())
        );
        assert_eq!(initial_calls.load(Ordering::SeqCst), 1);
        owner.close().await;
        let closed = records(directory.path(), &id);
        assert_eq!(closed["input:B"]["status"], "accepted");
        assert_eq!(closed["input:A"], old_input);
        let resume = Arc::new(Script {
            calls: AtomicUsize::new(0),
            responses: Mutex::new(VecDeque::from([if mode == "normal" {
                json!({"type": "result", "text": "resumed", "stop": "stop"})
            } else {
                tool_result("end", json!({"answer": "must respect budget"}))
            }])),
        });
        let owner = server_with_tools(
            directory.path(),
            channel,
            resume.clone(),
            Arc::new(|_| Decision::Allow),
            tools(),
        );
        let session = open(&owner, &id).await;
        let old = session.continue_workflow("A", "").unwrap();
        assert_eq!(settled(&old).await, old_result);
        let recovered_b = session.continue_workflow("B", "").unwrap();
        assert!(session.recover().unwrap());
        let result = settled(&recovered_b).await;
        assert_eq!(
            result,
            match mode {
                "model" => json!({"status": "failed", "code": "model-limit"}),
                "tool" => json!({"status": "failed", "code": "tool-limit"}),
                _ => json!({"status": "completed", "output": "B"}),
            }
        );
        session.when_idle().await.unwrap();
        let restored = records(directory.path(), &id);
        assert_eq!(restored["workflow"]["scope"], original_scope);
        assert_eq!(restored["input:B"]["acceptedAt"], original_time);
        for field in ["branchId", "continuation", "admittedSeq"] {
            assert_eq!(restored["input:B"][field], accepted["input:B"][field]);
        }
        for (key, value) in closed
            .iter()
            .filter(|(key, _)| key.starts_with("call:") || key.starts_with("attempt:"))
        {
            assert_eq!(&restored[key], value);
        }
        assert_eq!(
            restored
                .keys()
                .filter(|key| key.starts_with("call:"))
                .count(),
            closed.keys().filter(|key| key.starts_with("call:")).count()
        );
        assert!(restored["input:B"].get("deadlineAt").is_none());
        assert_eq!(
            restored["workflow"]["investigations"]["stable"]["conversationKey"],
            original_binding
        );
        assert_eq!(restored["input:A"], old_input);
        assert_eq!(settled(&a).await, old_result);
        assert_eq!(
            resume.calls.load(Ordering::SeqCst),
            usize::from(mode != "model")
        );
        assert_eq!(fetches.load(Ordering::SeqCst), usize::from(mode == "tool"));
        assert_eq!(initial_calls.load(Ordering::SeqCst), 1);
        assert!(!session.recover().unwrap());
        // 关闭前句柄继续保持原事实，不会被恢复后的新 Arc 发布覆盖。
        assert_ne!(Arc::as_ptr(&b), Arc::as_ptr(&recovered_b));
        owner.close().await;
    }
}

#[tokio::test]
async fn actual_append_rejection_does_not_publish_or_register_a_dead_submission() {
    let directory = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let initial_calls = Arc::new(AtomicUsize::new(0));
    let advance: Advance = Arc::new(|workflow, context| {
        Box::pin(async move {
            match workflow["saved"].as_object().unwrap().len() {
                0 => context.save(json!("small checkpoint"))?,
                1 => context.save(json!("s".repeat(500_000)))?,
                _ => context.finish(json!("done"))?,
            }
            Ok(())
        })
    });
    let declaration = channel(Arc::clone(&initial_calls), advance);
    let owner = server(
        directory.path(),
        declaration.clone(),
        script.clone(),
        Arc::new(|_| Decision::Allow),
    );
    let id = uuid::Uuid::new_v4().to_string();
    let session = open(&owner, &id).await;
    // Admission and save each fit separately. Continuation combines the original
    // 400 KB content with the 900 KB checkpoint into one actual Journal batch.
    let a = session.submit("A", &"i".repeat(400_000)).unwrap();
    let old = settled(&a).await;
    assert_eq!(old["status"], "completed");
    session.when_idle().await.unwrap();
    let page = session.safe_points(None, None, None).unwrap();
    let large = page["items"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|point| point["kind"] == "workflow-checkpoint")
        .unwrap();
    let branch = session
        .rewind(
            "fork-large",
            large["pointId"].as_str().unwrap(),
            page["branch"]["branchId"].as_str().unwrap(),
            page["branch"]["head"].as_str().unwrap(),
        )
        .unwrap()["branch"]["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    let before = records(directory.path(), &id);
    let before_points = session.safe_points(None, None, None).unwrap();
    for _ in 0..2 {
        rejected(
            &session,
            directory.path(),
            &id,
            "B",
            &branch,
            "record-too-large",
        );
        assert_eq!(records(directory.path(), &id), before);
        assert!(!records(directory.path(), &id).contains_key("input:B"));
        assert_eq!(
            session.safe_points(None, None, None).unwrap(),
            before_points
        );
    }
    // The earlier real checkpoint fits with the same content; the rejected ID
    // remains available and cannot return a dead handle from the failed staging.
    let branch = rewind(&session, "fork-small", "workflow-checkpoint");
    assert_eq!(
        settled(&session.continue_workflow("B", &branch).unwrap()).await,
        old
    );
    session.when_idle().await.unwrap();
    let branch = rewind(&session, "fork-c", "workflow-checkpoint");
    owner.close().await;
    let before = rows(directory.path(), &id);
    for _ in 0..2 {
        rejected(
            &session,
            directory.path(),
            &id,
            "C",
            &branch,
            "session-closed",
        );
    }
    assert_eq!(rows(directory.path(), &id), before);
    assert!(Arc::ptr_eq(
        &a,
        &session.continue_workflow("A", "").unwrap()
    ));
    assert_eq!(settled(&a).await, old);
    assert_eq!(initial_calls.load(Ordering::SeqCst), 1);
    assert_eq!(script.calls.load(Ordering::SeqCst), 0);
    let owner = server(
        directory.path(),
        declaration,
        script.clone(),
        Arc::new(|_| Decision::Allow),
    );
    let session = open(&owner, &id).await;
    assert!(!session.recover().unwrap());
    assert_eq!(
        settled(&session.continue_workflow("C", &branch).unwrap()).await,
        old
    );
    assert_eq!(initial_calls.load(Ordering::SeqCst), 1);
    owner.close().await;
}

#[tokio::test]
async fn idempotency_validation_and_reentrant_authority_are_atomic() {
    let directory = tempfile::tempdir().unwrap();
    let decision = Arc::new(AtomicUsize::new(0));
    let hook: Hook = Arc::new(Mutex::new(None));
    let auth: Authorize = {
        let decision = Arc::clone(&decision);
        let hook = Arc::clone(&hook);
        Arc::new(move |access| {
            if access["action"] == "read" {
                let action = hook.lock().unwrap().take();
                if let Some(action) = action {
                    action();
                }
                return match decision.load(Ordering::SeqCst) {
                    1 => Decision::Deny,
                    2 => Decision::Unknown,
                    _ => Decision::Allow,
                };
            }
            Decision::Allow
        })
    };
    let script = Arc::new(Script::default());
    let owner = server(
        directory.path(),
        channel(Arc::new(AtomicUsize::new(0)), save_then_finish()),
        script.clone(),
        auth,
    );
    let id = uuid::Uuid::new_v4().to_string();
    let session = open(&owner, &id).await;
    let root = records(directory.path(), &id)["current"]["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    rejected(
        &session,
        directory.path(),
        &id,
        "new",
        &root,
        "invalid-input",
    );
    let a = session.submit("A", "original").unwrap();
    assert_eq!(settled(&a).await["status"], "completed");
    session.when_idle().await.unwrap();
    let branch = rewind(&session, "fork", "workflow-checkpoint");
    for (target, code) in [
        ("", "invalid-branch-id"),
        (&root, "stale-branch"),
        ("unknown", "stale-branch"),
    ] {
        rejected(&session, directory.path(), &id, "new", target, code);
    }
    rejected(
        &session,
        directory.path(),
        &id,
        "bad/id",
        &branch,
        "invalid-request-id",
    );
    for (value, code) in [(1, "forbidden"), (2, "authorization-unavailable")] {
        decision.store(value, Ordering::SeqCst);
        rejected(&session, directory.path(), &id, "A", "", code);
        rejected(&session, directory.path(), &id, "new", &branch, code);
    }
    decision.store(0, Ordering::SeqCst);
    let before = rows(directory.path(), &id);
    assert!(Arc::ptr_eq(
        &a,
        &session.continue_workflow("A", "").unwrap()
    ));
    assert_eq!(rows(directory.path(), &id), before);
    let switched = Arc::new(Mutex::new(String::new()));
    *hook.lock().unwrap() = Some(Box::new({
        let session = Arc::clone(&session);
        let switched = Arc::clone(&switched);
        move || {
            *switched.lock().unwrap() = rewind(&session, "during-read", "workflow-checkpoint");
        }
    }));
    assert_eq!(
        session
            .continue_workflow("stale", &branch)
            .err()
            .unwrap()
            .code,
        "stale-branch"
    );
    let after_switch = records(directory.path(), &id);
    assert!(!after_switch.contains_key("input:stale"));
    assert_eq!(rows(directory.path(), &id).len(), before.len() + 1);
    let current = switched.lock().unwrap().clone();
    let winner = Arc::new(Mutex::new(None));
    *hook.lock().unwrap() = Some(Box::new({
        let session = Arc::clone(&session);
        let current = current.clone();
        let winner = Arc::clone(&winner);
        move || {
            *winner.lock().unwrap() = Some(session.continue_workflow("winner", &current).unwrap());
        }
    }));
    assert_eq!(
        session
            .continue_workflow("loser", &current)
            .err()
            .unwrap()
            .code,
        "input-limit"
    );
    assert!(!records(directory.path(), &id).contains_key("input:loser"));
    rejected(
        &session,
        directory.path(),
        &id,
        "duplicate",
        &current,
        "input-limit",
    );
    let winner = winner.lock().unwrap().take().unwrap();
    assert_eq!(settled(&winner).await["status"], "completed");
    rejected(
        &session,
        directory.path(),
        &id,
        "after",
        &current,
        "input-limit",
    );
    assert_eq!(script.calls.load(Ordering::SeqCst), 0);
    owner.close().await;

    for is_loop in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let channel: Channel = if is_loop {
            solaris_agent::define_loop_channel(solaris_agent::LoopChannel {
                recall: None,
                configuration_declaration: Default::default(),
                knowledge: Default::default(),
                configuration: None,
                name: "flow".into(),
                version: "1".into(),
                interval_ms: 60_000,
                configurations: vec![WorkflowConfiguration {
                    name: "probe".into(),
                    model: "prov/text".into(),
                    instructions: "probe".into(),
                    ..Default::default()
                }],
                progress: None,
                initial: Arc::new(|_| Ok(json!({}))),
                advance: save_then_finish(),
                read_output: None,
                timeout_ms: None,
                max_model_calls: None,
                max_tool_calls: None,
                max_concurrent_tools: None,
                delegation: None,
            })
            .unwrap()
            .into()
        } else {
            solaris_agent::define_generation_channel(solaris_agent::GenerationChannel {
                name: "flow".into(),
                version: "1".into(),
                model: "prov/text".into(),
                instructions: "Answer".into(),
                ..Default::default()
            })
            .unwrap()
            .into()
        };
        let owner = server(
            directory.path(),
            channel,
            Arc::new(Script::default()),
            Arc::new(|_| Decision::Allow),
        );
        let id = uuid::Uuid::new_v4().to_string();
        let session = open(&owner, &id).await;
        rejected(
            &session,
            directory.path(),
            &id,
            "new",
            "",
            "unsupported-capability",
        );
        let old = session.submit("old", "input").unwrap();
        assert_eq!(settled(&old).await["status"], "completed");
        assert!(Arc::ptr_eq(
            &old,
            &session.continue_workflow("old", "").unwrap()
        ));
        owner.close().await;
    }
}
