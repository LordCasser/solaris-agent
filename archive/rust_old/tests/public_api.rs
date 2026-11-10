// 经 include! 共享参考交付层源码(examples/http_server/router.rs):
// `Authenticator`、`create_http_router` 及其依赖类型由此进入本模块作用域。
include!("../examples/http_server/router.rs");

use std::{
    path::PathBuf,
    sync::atomic::{AtomicUsize, Ordering},
};

use futures_util::stream;
use solaris_agent::{
    Authorization, Authorizer, BoundTool, ChatCompletions, CredentialResolver, Handler,
    ModelStream, Protocol, ServerOptions, Tool, ToolContext, ToolFactsOptions, ToolHandler,
    ToolValueField, WorkflowContext, define_generation_channel, define_workflow_channel,
    hash_artifacts,
};
use uuid::Uuid;

const PRINCIPAL: &str = r#"{"namespace":"consumer-test","id":"user","scope":"local"}"#;

struct App;

#[async_trait]
impl Handler for App {
    fn render_input(&self, value: Value) -> Result<String> {
        value
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| Error::new("invalid-input", 400))
    }

    async fn advance(&self, _checkpoint: Value, context: WorkflowContext) -> Result<()> {
        let result = context
            .investigate("lookup", "analyst", "Find the requested fact.", None)
            .await?;
        if result["status"] == "completed" {
            let reference = result["ref"].as_str().unwrap();
            let page = context
                .tool_facts(reference, ToolFactsOptions::new(""))
                .await?;
            let facts = page["items"].as_array().unwrap();
            assert!(
                facts
                    .iter()
                    .any(|f| f["name"] == "lookup" && f["outcome"] == "succeeded")
            );
            let end = facts
                .iter()
                .find(|f| f["callRef"] == result["callRef"])
                .unwrap();
            assert_eq!(end["name"], "end");
            let candidate = context
                .read_tool_value(
                    reference,
                    end["callRef"].as_str().unwrap(),
                    ToolValueField::Evidence,
                    0,
                    8192,
                    page["untilCommit"].as_u64(),
                )
                .await?;
            assert_eq!(
                serde_json::from_str::<Value>(candidate["text"].as_str().unwrap()).unwrap(),
                result["candidate"]["value"]
            );
            context
                .finish(
                    result["candidate"]["value"]["text"]
                        .as_str()
                        .ok_or_else(|| Error::new("invalid-result", 500))?,
                )
                .await?;
        }
        Ok(())
    }
}

#[async_trait]
impl Authorizer for App {
    async fn authorize(&self, _access: Value) -> Authorization {
        Authorization::Allowed
    }
}

#[async_trait]
impl CredentialResolver for App {
    async fn resolve(&self, _principal: Value, _reference: &str) -> Result<String> {
        Ok("consumer-test-credential".into())
    }
}

#[async_trait]
impl Authenticator for App {
    async fn authenticate(&self, _headers: HeaderMap) -> Result<Option<Value>> {
        Ok(Some(principal()))
    }
}

#[derive(Default)]
struct Counts {
    generation_calls: AtomicUsize,
    workflow_calls: AtomicUsize,
    tool_calls: AtomicUsize,
}

struct MockProtocol(Arc<Counts>);

#[async_trait]
impl Protocol for MockProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream> {
        let payload = &request["payload"];
        let tools = payload["tools"]
            .as_array()
            .is_some_and(|tools| !tools.is_empty());
        let has_tool_result = payload["messages"].as_array().is_some_and(|messages| {
            messages.iter().any(|message| {
                message["role"] == "tool"
                    && message["content"]
                        .as_str()
                        .is_some_and(|content| content.contains("native tool executed"))
            })
        });
        let event = if tools {
            let call = self.0.workflow_calls.fetch_add(1, Ordering::SeqCst);
            if call == 1 {
                assert!(has_tool_result);
                return Ok(Box::pin(stream::iter(vec![Ok(
                    json!({"type":"result","text":"The fact was found","stop":"stop"}),
                )])));
            }
            if has_tool_result {
                let messages = payload["messages"].as_array().unwrap();
                assert_eq!(
                    messages
                        .iter()
                        .filter(|message| message["role"] == "system"
                            && message["content"]
                                .as_str()
                                .is_some_and(|text| text.starts_with("Runtime feedback:")))
                        .count(),
                    1
                );
                assert_eq!(
                    messages
                        .iter()
                        .filter(|message| message["role"] == "tool")
                        .count(),
                    1
                );
                json!({"type":"result","text":"","stop":"tools","toolCalls":[{"id":"end","name":"end","arguments":"{\"text\":\"workflow found the fact\"}"}]})
            } else {
                json!({
                    "type":"result","text":"","stop":"tools",
                    "toolCalls":[{"id":"provider-call","name":"lookup","arguments":"{\"query\":\"fact\"}"}]
                })
            }
        } else {
            self.0.generation_calls.fetch_add(1, Ordering::SeqCst);
            json!({"type":"result","text":"generated answer","stop":"stop"})
        };
        Ok(Box::pin(stream::iter(vec![Ok(event)])))
    }
}

struct ToolExecutor(Arc<Counts>);

#[async_trait]
impl ToolHandler for ToolExecutor {
    async fn execute(&self, _args: Value, _context: ToolContext) -> Result<Value> {
        self.0.tool_calls.fetch_add(1, Ordering::SeqCst);
        Ok(json!({"data":{"finding":"native tool executed"}}))
    }

    async fn bind(&self, _context: ToolContext) -> Result<Option<Box<dyn BoundTool>>> {
        Ok(Some(Box::new(Bound(self.0.clone()))))
    }
}

struct Bound(Arc<Counts>);

#[async_trait]
impl BoundTool for Bound {
    async fn execute(&mut self, _args: Value) -> Result<Value> {
        self.0.tool_calls.fetch_add(1, Ordering::SeqCst);
        Ok(json!({"data":{"finding":"native tool executed"}}))
    }

    async fn close(&mut self) -> Result<()> {
        Ok(())
    }
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-consumer-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn principal() -> Value {
    serde_json::from_str(PRINCIPAL).unwrap()
}

fn role(tools: &[&str]) -> Value {
    json!({
        "model":"primary/test",
        "instructions":"Use the supplied evidence.",
        "sampling":{"maxOutputTokens":128},
        "tools":tools,
        "end":{"type":"object","properties":{"text":{"type":"string"}},"required":["text"]}
    })
}

fn options(data_dir: PathBuf, counts: Arc<Counts>) -> ServerOptions {
    let generation = define_generation_channel(
        json!({
            "name":"generation","version":"1",
            "generate":{"model":"primary/test","instructions":"Answer briefly.","sampling":{"maxOutputTokens":64}}
        }),
        Arc::new(App),
    )
    .unwrap();
    let workflow = define_workflow_channel(
        json!({
            "name":"workflow","version":"1","tools":["lookup"],
            "configurations":{"analyst":role(&["lookup"])}
        }),
        Arc::new(App),
    )
    .unwrap();
    let tool = Tool::new(
        json!({
            "name":"lookup","description":"Look up a fact.",
            "parameters":{"type":"object","properties":{"query":{"type":"string"}},"required":["query"],"additionalProperties":false}
        }),
        Arc::new(ToolExecutor(counts.clone())),
    )
    .unwrap();
    let provider = json!({
        "id":"primary","type":"chat-completions","baseUrl":"https://example.invalid/v1",
        "auth":{"scheme":"bearer","credentialRef":"primary-key"},
        "models":[{"id":"test","contextTokens":8192,"maxOutputTokens":1024}]
    });
    let mut options = ServerOptions::new(
        data_dir,
        vec![generation.clone(), workflow.clone()],
        vec![provider],
        std::collections::HashMap::from([
            (
                generation.config["name"].as_str().unwrap().to_owned(),
                "a".repeat(64),
            ),
            (
                workflow.config["name"].as_str().unwrap().to_owned(),
                "a".repeat(64),
            ),
        ]),
        Arc::new(App),
        Arc::new(App),
    );
    options.protocol = Arc::new(MockProtocol(counts));
    options.registered_tools = vec![tool];
    options
}

async fn create_server(data_dir: PathBuf, counts: Arc<Counts>) -> AgentServer {
    AgentServer::create(options(data_dir, counts))
        .await
        .unwrap()
}

#[test]
fn supported_sdk_surface_is_available_from_the_crate_root() {
    let _protocol: Arc<dyn Protocol> = Arc::new(ChatCompletions);
    let _tool_handler: Arc<dyn ToolHandler> = Arc::new(ToolExecutor(Arc::new(Counts::default())));
    let _hash = hash_artifacts(&[]).unwrap();

    // HTTP 交付层已移出 SDK:crate root 不再导出 `Authenticator`/`create_http_router`。
    // include! 进来的参考实现只依赖 crate root 公开类型,即可编译完整 HTTP 装配。
    fn reference_http_surface(core: AgentServer, authenticate: Arc<dyn Authenticator>) {
        let _router = create_http_router(core, authenticate);
    }
    let _ = reference_http_surface;
}

#[tokio::test]
async fn generation_and_tool_workflow_survive_close_reopen_and_idempotent_retries() {
    let temp = TempDir::new();
    let counts = Arc::new(Counts::default());
    let generation_id = "00000000-0000-4000-8000-000000000001";
    let workflow_id = "00000000-0000-4000-8000-000000000002";

    let server = create_server(temp.0.clone(), counts.clone()).await;
    let generation = server
        .create_session("generation", generation_id, principal(), None)
        .await
        .unwrap();
    let generation_input = generation
        .submit(
            "request-1",
            json!("question"),
            solaris_agent::InputOptions {
                branch_id: generation
                    .view()
                    .await
                    .ok()
                    .and_then(|v| v["branch"]["branchId"].as_str().map(String::from)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(generation_input.created);
    assert_eq!(
        generation_input.wait().await.unwrap(),
        json!({"status":"completed","output":"generated answer"})
    );
    let generation_duplicate = generation
        .submit(
            "request-1",
            json!("changed question"),
            solaris_agent::InputOptions {
                branch_id: generation
                    .view()
                    .await
                    .ok()
                    .and_then(|v| v["branch"]["branchId"].as_str().map(String::from)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(!generation_duplicate.created);
    assert_eq!(generation_duplicate.input["requestId"], "request-1");
    assert_eq!(
        generation_duplicate.wait().await.unwrap(),
        json!({"status":"completed","output":"generated answer"})
    );
    let usage = generation
        .usage(solaris_agent::UsageOptions {
            request_id: Some("request-1".into()),
            investigation_ref: None,
        })
        .await
        .unwrap();
    assert_eq!(usage["totals"]["attempts"], 1);
    assert!(usage["totals"]["tokens"]["total"].is_null());
    assert_eq!(usage["byModel"][0]["model"], "primary/test");

    let workflow = server
        .create_session("workflow", workflow_id, principal(), None)
        .await
        .unwrap();
    let workflow_input = workflow
        .submit(
            "request-2",
            json!("investigate this"),
            solaris_agent::InputOptions {
                branch_id: workflow
                    .view()
                    .await
                    .ok()
                    .and_then(|v| v["branch"]["branchId"].as_str().map(String::from)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(workflow_input.created);
    assert_eq!(
        workflow_input.wait().await.unwrap(),
        json!({"status":"completed","output":"workflow found the fact"})
    );
    let workflow_duplicate = workflow
        .submit(
            "request-2",
            json!("changed investigation"),
            solaris_agent::InputOptions {
                branch_id: workflow
                    .view()
                    .await
                    .ok()
                    .and_then(|v| v["branch"]["branchId"].as_str().map(String::from)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(!workflow_duplicate.created);
    assert_eq!(
        workflow_duplicate.wait().await.unwrap(),
        json!({"status":"completed","output":"workflow found the fact"})
    );
    let usage = workflow
        .usage(solaris_agent::UsageOptions {
            request_id: Some("request-2".into()),
            investigation_ref: None,
        })
        .await
        .unwrap();
    assert_eq!(usage["totals"]["attempts"], 3);
    assert_eq!(usage["byModel"][0]["model"], "primary/test");
    assert_eq!(counts.generation_calls.load(Ordering::SeqCst), 1);
    assert_eq!(counts.workflow_calls.load(Ordering::SeqCst), 3);
    assert_eq!(counts.tool_calls.load(Ordering::SeqCst), 1);
    server.close().await.unwrap();

    let reopened = create_server(temp.0.clone(), counts.clone()).await;
    reopened.recover().await.unwrap();
    let generation = reopened
        .open_session("generation", generation_id, principal())
        .await
        .unwrap();
    let duplicate = generation
        .submit(
            "request-1",
            json!("post-reopen change"),
            solaris_agent::InputOptions {
                branch_id: generation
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
    assert_eq!(
        duplicate.wait().await.unwrap(),
        json!({"status":"completed","output":"generated answer"})
    );
    let workflow = reopened
        .open_session("workflow", workflow_id, principal())
        .await
        .unwrap();
    let duplicate = workflow
        .submit(
            "request-2",
            json!("post-reopen change"),
            solaris_agent::InputOptions {
                branch_id: workflow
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
    assert_eq!(
        duplicate.wait().await.unwrap(),
        json!({"status":"completed","output":"workflow found the fact"})
    );
    assert_eq!(counts.generation_calls.load(Ordering::SeqCst), 1);
    assert_eq!(counts.workflow_calls.load(Ordering::SeqCst), 3);
    assert_eq!(counts.tool_calls.load(Ordering::SeqCst), 1);
    reopened.close().await.unwrap();
}

#[cfg(feature = "mcp")]
#[test]
fn optional_mcp_factory_is_available_from_the_crate_root() {
    use solaris_agent::define_mcp_tool;

    let _factory: fn(Value, Option<Arc<dyn CredentialResolver>>) -> Result<Tool> = define_mcp_tool;
}

#[tokio::test]
async fn packaged_timeline_api_forks_and_preserves_old_pages_after_restart() {
    let temp = TempDir::new();
    let counts = Arc::new(Counts::default());
    let mut configuration = options(temp.0.clone(), counts.clone());
    configuration.channels.push(solaris_agent::define_interactive_channel(json!({"name":"chat","version":"1","conversation":{"model":"primary/test","instructions":"Answer","sampling":{"maxOutputTokens":128}}}),Arc::new(App)).unwrap());
    configuration
        .implementation_hashes
        .insert("chat".into(), "a".repeat(64));
    let server = AgentServer::create(configuration).await.unwrap();
    let session = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let branch: solaris_agent::BranchHead =
        serde_json::from_value(session.view().await.unwrap()["branch"].clone()).unwrap();
    for id in ["A1", "A2"] {
        session
            .submit(
                id,
                json!(id),
                solaris_agent::InputOptions {
                    branch_id: Some(branch.branch_id.clone()),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
    }
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    let points = session
        .safe_points(solaris_agent::SafePointsOptions::default())
        .await
        .unwrap();
    let point = points["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["requestId"] == "A1")
        .unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    let old = session
        .messages(solaris_agent::HistoryOptions {
            limit: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    let operation = solaris_agent::RewindOptions {
        operation_id: "consumer-fork".into(),
        point_id: point,
        expected_head: serde_json::from_value(session.view().await.unwrap()["branch"].clone())
            .unwrap(),
    };
    let receipt = session.rewind(operation.clone()).await.unwrap();
    session
        .submit(
            "B2",
            json!("B2"),
            solaris_agent::InputOptions {
                branch_id: receipt["branch"]["branchId"].as_str().map(String::from),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    let original = session
        .messages(solaris_agent::HistoryOptions {
            cursor: old["cursor"].as_str().map(String::from),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(original["branchId"], branch.branch_id);
    assert!(
        original["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["content"] == "A2")
    );
    let messages = session
        .messages(solaris_agent::HistoryOptions::default())
        .await
        .unwrap();
    assert!(
        !messages["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["content"] == "A2")
    );
    assert!(
        messages["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["content"] == "B2")
    );
    let activity = session.activity(None).await.unwrap();
    assert_eq!(activity["conversations"].as_array().unwrap().len(), 1);
    assert!(
        activity["requests"]
            .as_array()
            .unwrap()
            .iter()
            .any(|request| {
                request["status"] == "completed" && request["conversationId"].is_string()
            })
    );
    let completed_request = activity["requests"]
        .as_array()
        .unwrap()
        .iter()
        .find(|request| request["status"] == "completed")
        .unwrap();
    let response = session
        .response(completed_request["requestRef"].as_str().unwrap())
        .await
        .unwrap();
    let context = session
        .context(completed_request["requestRef"].as_str().unwrap())
        .await
        .unwrap();
    assert_eq!(context["model"], "primary/test");
    assert!(context["estimatedInputTokens"].as_u64().unwrap() > 0);
    assert_eq!(response["text"], "generated answer");
    assert_eq!(
        response["blocks"],
        json!([{"type":"text","text":"generated answer"}])
    );
    let mut activity_stream = session.watch_activity(None).await.unwrap();
    assert_eq!(
        activity_stream.next().await.unwrap().unwrap()["type"],
        "snapshot"
    );
    drop(activity_stream);
    let sid = session.session_id();
    server.close().await.unwrap();
    let mut configuration = options(temp.0.clone(), counts);
    configuration.channels.push(solaris_agent::define_interactive_channel(json!({"name":"chat","version":"1","conversation":{"model":"primary/test","instructions":"Answer","sampling":{"maxOutputTokens":128}}}),Arc::new(App)).unwrap());
    configuration
        .implementation_hashes
        .insert("chat".into(), "a".repeat(64));
    let reopened = AgentServer::create(configuration).await.unwrap();
    let session = reopened
        .open_session("chat", &sid, principal())
        .await
        .unwrap();
    assert_eq!(
        session
            .messages(solaris_agent::HistoryOptions::default())
            .await
            .unwrap(),
        messages
    );
    assert_eq!(
        session.rewind(operation).await.unwrap()["branch"],
        receipt["branch"]
    );
    reopened.close().await.unwrap();
}

#[path = "../examples/delegation_contract.rs"]
mod delegation_contract;

#[tokio::test]
async fn packaged_delegation_runs_parallel_children_and_tool_free_questions() {
    for kind in ["workflow", "interactive"] {
        let result = delegation_contract::run(kind).await.unwrap();
        assert_eq!(result["status"], "completed");
        assert_eq!(result["children"], 2);
        assert_eq!(result["childModelCalls"], 2);
        assert_eq!(result["askCalls"], 1);
        assert_eq!(
            result["observeStatuses"],
            serde_json::json!(["completed", "completed"])
        );
        assert_eq!(result["askAnswer"], "child summary");
        assert_eq!(result["createVisibleAtLimit"], false);
        assert_eq!(result["parallel"], true);
    }
}

#[test]
fn structured_error_details_are_public_and_optional() {
    let plain = Error::new("plain", 500);
    assert_eq!(plain.details, None);
    let detailed = Error::new("detailed", 400).with_details(json!({"constraint":"target"}));
    assert_eq!(detailed.details, Some(json!({"constraint":"target"})));
}
