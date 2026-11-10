// 经 include! 共享参考交付层源码(examples/http_server/router.rs):
// `Authenticator`、`create_http_router` 及其依赖类型由此进入本模块作用域。
include!("../examples/http_server/router.rs");

use solaris_agent::*;
use std::{
    path::PathBuf,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};
use tokio::sync::Notify;
struct Runtime {
    payloads: Mutex<Vec<Value>>,
    calls: AtomicUsize,
    parses: AtomicUsize,
    initials: AtomicUsize,
    gate: Notify,
    entered: Notify,
    deny_secret: AtomicBool,
    deny_all_reads: AtomicBool,
    hold_cancel: AtomicBool,
    cancel_entered: Notify,
    cancel_release: Notify,
}
impl Runtime {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            payloads: Mutex::new(vec![]),
            calls: AtomicUsize::new(0),
            parses: AtomicUsize::new(0),
            initials: AtomicUsize::new(0),
            gate: Notify::new(),
            entered: Notify::new(),
            deny_secret: AtomicBool::new(false),
            deny_all_reads: AtomicBool::new(false),
            hold_cancel: AtomicBool::new(false),
            cancel_entered: Notify::new(),
            cancel_release: Notify::new(),
        })
    }
}
#[async_trait]
impl Authorizer for Runtime {
    async fn authorize(&self, access: Value) -> Authorization {
        if access["action"] == "cancel" && self.hold_cancel.load(Ordering::SeqCst) {
            self.cancel_entered.notify_one();
            self.cancel_release.notified().await;
        }
        if access["action"] == "read" && self.deny_all_reads.load(Ordering::SeqCst) {
            return Authorization::Denied;
        }
        if access["action"] == "read"
            && access["tool"]["arguments"]["query"] == "secret"
            && self.deny_secret.load(Ordering::SeqCst)
        {
            return Authorization::Denied;
        }
        Authorization::Allowed
    }
}
#[async_trait]
impl Authenticator for Runtime {
    async fn authenticate(&self, _: axum::http::HeaderMap) -> Result<Option<Value>> {
        Ok(Some(owner()))
    }
}
#[async_trait]
impl CredentialResolver for Runtime {
    async fn resolve(&self, _: Value, _: &str) -> Result<String> {
        Ok("test".into())
    }
}
#[async_trait]
impl ToolHandler for Runtime {
    async fn execute(&self, _: Value, _: ToolContext) -> Result<Value> {
        Ok(json!({"data":{"evidence":"saved"}}))
    }
}
#[async_trait]
impl Protocol for Runtime {
    async fn stream(&self, request: Value) -> Result<ModelStream> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let payload = request["payload"].clone();
        self.payloads.lock().unwrap().push(payload.clone());
        let text = payload["messages"].as_array().unwrap().last().unwrap()["content"]
            .as_str()
            .unwrap_or("")
            .to_owned();
        if text.starts_with("phase-final") || text == "hold" {
            self.entered.notify_one();
            self.gate.notified().await;
        }
        let result = if payload["tools"]
            .as_array()
            .is_some_and(|ts| ts.iter().any(|t| t["name"] == "end"))
        {
            if payload["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|m| m["role"] == "tool")
            {
                json!({"type":"result","text":"","stop":"toolCalls","toolCalls":[{"id":"end","name":"end","arguments":"{\"answer\":\"done\"}"}]})
            } else {
                json!({"type":"result","text":"","stop":"toolCalls","toolCalls":[{"id":"lookup","name":"lookup","arguments":"{\"query\":\"q\"}"}]})
            }
        } else if payload["tools"]
            .as_array()
            .is_some_and(|ts| ts.iter().any(|t| t["name"] == "lookup"))
            && payload["messages"].as_array().unwrap().last().unwrap()["role"] != "tool"
        {
            json!({"type":"result","text":"","stop":"toolCalls","toolCalls":[{"id":"lookup","name":"lookup","arguments":json!({"query":text}).to_string()}]})
        } else {
            json!({"type":"result","text":format!("answer:{text}"),"stop":"stop"})
        };
        Ok(Box::pin(futures_util::stream::iter(vec![Ok(result)])))
    }
}
#[async_trait]
impl Handler for Runtime {
    fn parse_input(&self, v: Value) -> Result<Value> {
        self.parses.fetch_add(1, Ordering::SeqCst);
        Ok(json!({"value":v,"token":uuid::Uuid::new_v4().to_string()}))
    }
    fn initial(&self, _: Value) -> Result<Value> {
        self.initials.fetch_add(1, Ordering::SeqCst);
        Ok(json!({"stage":0,"initial":uuid::Uuid::new_v4().to_string()}))
    }
    fn progress(&self, c: Value) -> Result<Value> {
        Ok(json!({"stage":c["stage"]}))
    }
    fn read_output(&self, text: &str, _: Value) -> Result<Value> {
        serde_json::from_str(text).map_err(|_| Error::new("invalid-output", 400))
    }
    async fn advance(&self, c: Value, ctx: WorkflowContext) -> Result<()> {
        if c["stage"] == 0 {
            let r = ctx
                .investigate(
                    "probe",
                    "worker",
                    ctx.input["value"].as_str().unwrap(),
                    None,
                )
                .await?;
            if r["status"] == "completed" {
                ctx.save(json!({"stage":1,"initial":c["initial"],"ref":r["ref"]}))
                    .await?;
            }
            return Ok(());
        }
        let facts = ctx
            .tool_facts(c["ref"].as_str().unwrap(), ToolFactsOptions::new(""))
            .await?;
        let r = ctx
            .request(
                "finish",
                "finish",
                &format!("phase-final|{}|{}", c["initial"], ctx.input["token"]),
            )
            .await?;
        if r["status"] == "completed" {
            ctx.finish(&json!({"text":r["text"],"initial":c["initial"],"token":ctx.input["token"],"facts":facts["items"]}).to_string()).await?;
        }
        Ok(())
    }
}
struct Chat;
#[async_trait]
impl Handler for Chat {}
fn owner() -> Value {
    json!({"namespace":"test","id":"owner","scope":"team"})
}
async fn make(path: PathBuf, rt: Arc<Runtime>) -> AgentServer {
    let role =
        json!({"model":"model/text","instructions":"Contract","sampling":{"maxOutputTokens":128}});
    let chat = define_interactive_channel(
        json!({"name":"chat","version":"1","conversation":role,"limits":{"timeoutMs":30000}}),
        Arc::new(Chat),
    )
    .unwrap();
    let mut tool_role = role.clone();
    tool_role["tools"] = json!(["lookup"]);
    let toolchat=define_interactive_channel(json!({"name":"toolchat","version":"1","tools":["lookup"],"conversation":tool_role,"limits":{"timeoutMs":30000}}),Arc::new(Chat)).unwrap();
    let mut worker = role.clone();
    worker["tools"] = json!(["lookup"]);
    worker["end"] = json!({"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"],"additionalProperties":false});
    let flow=define_workflow_channel(json!({"name":"flow","version":"1","tools":["lookup"],"configurations":{"worker":worker,"finish":role},"limits":{"timeoutMs":30000}}),rt.clone()).unwrap();
    let mut options = ServerOptions::new(
        path,
        vec![chat.clone(), flow.clone(), toolchat.clone()],
        vec![
            json!({"id":"model","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"test"},"models":[{"id":"text","contextTokens":8192,"maxOutputTokens":128}]}),
        ],
        std::collections::HashMap::from([
            (
                chat.config["name"].as_str().unwrap().to_owned(),
                "a".repeat(64),
            ),
            (
                flow.config["name"].as_str().unwrap().to_owned(),
                "a".repeat(64),
            ),
            (
                toolchat.config["name"].as_str().unwrap().to_owned(),
                "a".repeat(64),
            ),
        ]),
        rt.clone(),
        rt.clone(),
    );
    options.protocol = rt.clone();
    options.registered_tools=vec![Tool::new(json!({"name":"lookup","description":"Lookup","parameters":{"type":"object","properties":{"query":{"type":"string"}},"required":["query"],"additionalProperties":false}}),rt).unwrap()];
    AgentServer::create(options).await.unwrap()
}
fn folder() -> PathBuf {
    std::env::temp_dir().join(format!("solaris-timeline-{}", uuid::Uuid::new_v4()))
}
async fn branch(session: &Session) -> BranchHead {
    serde_json::from_value(session.view().await.unwrap()["branch"].clone()).unwrap()
}
async fn idle() {
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
}
async fn submit(session: &Session, id: &str, text: &str) -> Submission {
    session
        .submit(
            id,
            json!(text),
            InputOptions {
                branch_id: Some(branch(session).await.branch_id),
                ..Default::default()
            },
        )
        .await
        .unwrap()
}
async fn point(session: &Session, request: &str) -> String {
    session
        .safe_points(SafePointsOptions::default())
        .await
        .unwrap()["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["requestId"] == request)
        .unwrap()["pointId"]
        .as_str()
        .unwrap()
        .into()
}
#[tokio::test]
async fn immutable_forks_receipts_fixed_pages_and_restart() {
    let path = folder();
    let rt = Runtime::new();
    let server = make(path.clone(), rt.clone()).await;
    let session = server
        .create_session("chat", &uuid::Uuid::new_v4().to_string(), owner(), None)
        .await
        .unwrap();
    assert_eq!(
        session
            .submit("missing", json!("x"), InputOptions::default())
            .await
            .err()
            .unwrap()
            .status,
        400
    );
    for id in ["A1", "A2", "A3", "A4"] {
        assert_eq!(
            submit(&session, id, id).await.wait().await.unwrap()["status"],
            "completed"
        );
    }
    idle().await;
    let from = branch(&session).await;
    let p = point(&session, "A3").await;
    let old = session
        .messages(HistoryOptions {
            limit: 2,
            ..Default::default()
        })
        .await
        .unwrap();
    let a_head = from.head.clone();
    let operation = RewindOptions {
        operation_id: "fork".into(),
        point_id: p,
        expected_head: from.clone(),
    };
    let receipt = session.rewind(operation.clone()).await.unwrap();
    assert_eq!(receipt["created"], true);
    let b = branch(&session).await;
    assert_ne!(b.branch_id, from.branch_id);
    assert_eq!(session.view().await.unwrap()["active"], false);
    let before = rt.calls.load(Ordering::SeqCst);
    session.resume().await.unwrap();
    assert_eq!(rt.calls.load(Ordering::SeqCst), before);
    assert_eq!(
        session
            .submit(
                "stale",
                json!("x"),
                InputOptions {
                    branch_id: Some(from.branch_id.clone()),
                    ..Default::default()
                }
            )
            .await
            .err()
            .unwrap()
            .code,
        "stale-branch"
    );
    let duplicate = session
        .submit("A4", json!("changed"), InputOptions::default())
        .await
        .unwrap();
    assert!(!duplicate.created);
    assert_eq!(duplicate.input["branchId"], from.branch_id);
    assert_eq!(
        submit(&session, "B4", "B4").await.wait().await.unwrap()["status"],
        "completed"
    );
    idle().await;
    let messages = session
        .messages(HistoryOptions {
            limit: 200,
            ..Default::default()
        })
        .await
        .unwrap();
    let texts = messages["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|m| m["role"] == "user")
        .map(|m| m["content"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(texts, vec!["A1", "A2", "A3", "B4"]);
    let retry = session.rewind(operation.clone()).await.unwrap();
    assert_eq!(retry["branch"], receipt["branch"]);
    assert_eq!(retry["created"], false);
    assert_ne!(branch(&session).await.head, receipt["branch"]["head"]);
    let mut stale = operation.clone();
    stale.operation_id = "stale".into();
    assert_eq!(
        session.rewind(stale).await.err().unwrap().code,
        "stale-branch"
    );
    let next = session
        .messages(HistoryOptions {
            cursor: old["cursor"].as_str().map(String::from),
            limit: 200,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(next["branchId"], from.branch_id);
    assert_eq!(next["head"], a_head);
    assert!(
        next["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["content"] == "A4")
    );
    let payloads = rt.payloads.lock().unwrap();
    let last = &payloads.last().unwrap()["messages"];
    assert!(
        !last
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["content"] == "A4")
    );
    drop(payloads);
    let sid = session.session_id();
    server.close().await.unwrap();
    let reopened = make(path.clone(), rt).await;
    let loaded = reopened.open_session("chat", &sid, owner()).await.unwrap();
    assert_eq!(
        loaded
            .messages(HistoryOptions {
                limit: 200,
                ..Default::default()
            })
            .await
            .unwrap(),
        messages
    );
    assert_eq!(
        loaded.rewind(operation).await.unwrap()["branch"],
        receipt["branch"]
    );
    reopened.close().await.unwrap();
    std::fs::remove_dir_all(path).unwrap();
}
#[tokio::test]
async fn workflow_checkpoint_continues_without_parse_initial_or_child_reexecution() {
    let path = folder();
    let rt = Runtime::new();
    let server = make(path.clone(), rt.clone()).await;
    let session = server
        .create_session("flow", &uuid::Uuid::new_v4().to_string(), owner(), None)
        .await
        .unwrap();
    let a = branch(&session).await;
    assert!(
        session
            .safe_points(SafePointsOptions::default())
            .await
            .unwrap()["items"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    submit(&session, "original", "task").await;
    tokio::time::timeout(std::time::Duration::from_secs(3), rt.entered.notified())
        .await
        .unwrap();
    let points = session
        .safe_points(SafePointsOptions::default())
        .await
        .unwrap();
    assert_eq!(points["items"].as_array().unwrap().len(), 2);
    let point = points["items"][1]["pointId"].as_str().unwrap().to_owned();
    let operation = RewindOptions {
        operation_id: "fork-flow".into(),
        point_id: point,
        expected_head: branch(&session).await,
    };
    assert_eq!(
        session.rewind(operation.clone()).await.err().unwrap().code,
        "rewind-busy"
    );
    session
        .cancel(CancelOptions {
            branch_id: Some(a.branch_id),
            ..Default::default()
        })
        .await
        .unwrap();
    idle().await;
    let operation = RewindOptions {
        expected_head: branch(&session).await,
        ..operation
    };
    session.rewind(operation).await.unwrap();
    assert_eq!(
        session
            .submit(
                "invalid",
                json!("new body"),
                InputOptions {
                    branch_id: Some(branch(&session).await.branch_id),
                    ..Default::default()
                }
            )
            .await
            .err()
            .unwrap()
            .code,
        "invalid-input"
    );
    let continuation = session
        .submit(
            "continued",
            Value::Null,
            InputOptions {
                branch_id: Some(branch(&session).await.branch_id),
                continuation: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(3), rt.entered.notified())
        .await
        .unwrap();
    rt.gate.notify_one();
    let result = tokio::time::timeout(std::time::Duration::from_secs(3), continuation.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result["status"], "completed");
    assert_eq!(rt.parses.load(Ordering::SeqCst), 1);
    assert_eq!(rt.initials.load(Ordering::SeqCst), 1);
    assert_eq!(rt.calls.load(Ordering::SeqCst), 4);
    let facts = result["output"]["facts"].as_array().unwrap();
    assert_eq!(facts.len(), 2);
    let original = session.find_input("original").await.unwrap().unwrap();
    assert_eq!(original["status"], "cancelled");
    assert_ne!(facts[0]["submissionId"], continuation.input["requestId"]);
    assert_eq!(facts[0]["name"], "lookup");
    assert_eq!(facts[1]["name"], "end");
    server.close().await.unwrap();
    std::fs::remove_dir_all(path).unwrap();
}
#[tokio::test]
async fn cold_replay_rejects_forged_active_point_and_foreign_point_is_not_found() {
    let path = folder();
    let rt = Runtime::new();
    let server = make(path.clone(), rt.clone()).await;
    let session = server
        .create_session("chat", &uuid::Uuid::new_v4().to_string(), owner(), None)
        .await
        .unwrap();
    let other = server
        .create_session("chat", &uuid::Uuid::new_v4().to_string(), owner(), None)
        .await
        .unwrap();
    let foreign = other
        .safe_points(SafePointsOptions::default())
        .await
        .unwrap()["items"][0]["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        session
            .rewind(RewindOptions {
                operation_id: "foreign".into(),
                point_id: foreign,
                expected_head: branch(&session).await
            })
            .await
            .err()
            .unwrap()
            .code,
        "rewind-point-not-found"
    );
    submit(&session, "held", "hold").await;
    tokio::time::timeout(std::time::Duration::from_secs(3), rt.entered.notified())
        .await
        .unwrap();
    let sid = session.session_id();
    server.close().await.unwrap();
    let file = path
        .join("chat")
        .join("sessions")
        .join(&sid)
        .join("main.jsonl");
    let data = std::fs::read_to_string(&file).unwrap();
    let mut latest = std::collections::BTreeMap::new();
    let mut seq = 0;
    for line in data.lines() {
        let row: Value = serde_json::from_str(line).unwrap();
        seq = row["seq"].as_u64().unwrap();
        for change in row["changes"].as_array().unwrap() {
            latest.insert(
                change["id"].as_str().unwrap().to_owned(),
                change["value"].clone(),
            );
        }
    }
    let head = uuid::Uuid::new_v4().to_string();
    let point = uuid::Uuid::new_v4().to_string();
    let current = &latest["timeline-current"];
    let c = &latest["conversation:main"];
    let input = &latest["input:held"];
    let mut append = std::fs::OpenOptions::new()
        .append(true)
        .open(&file)
        .unwrap();
    use std::io::Write;
    writeln!(append,"{}",json!({"version":1,"seq":seq+1,"changes":[{"id":format!("timeline-node:{head}"),"value":{"head":head,"parent":current["head"],"branchId":current["branchId"],"commitSeq":seq+1,"conversation":c,"safeKind":"interactive-turn","pointId":point}},{"id":format!("safe-point:{point}"),"value":{"pointId":point,"head":head,"branchId":current["branchId"],"commitSeq":seq+1,"conversation":c,"input":input,"workflow":null,"requestId":"held","kind":"interactive-turn"}}]})).unwrap();
    drop(append);
    let reopened = make(path.clone(), rt).await;
    assert_eq!(
        reopened
            .open_session("chat", &sid, owner())
            .await
            .err()
            .unwrap()
            .code,
        "corrupt-session"
    );
    reopened.close().await.unwrap();
    std::fs::remove_dir_all(path).unwrap();
}
#[tokio::test]
async fn source_authorization_excludes_sibling_suffix_but_retains_shared_tools() {
    let path = folder();
    let rt = Runtime::new();
    let server = make(path.clone(), rt.clone()).await;
    let session = server
        .create_session("toolchat", &uuid::Uuid::new_v4().to_string(), owner(), None)
        .await
        .unwrap();
    assert_eq!(
        submit(&session, "prefix", "allowed")
            .await
            .wait()
            .await
            .unwrap()["status"],
        "completed"
    );
    let point = point(&session, "prefix").await;
    assert_eq!(
        submit(&session, "suffix", "secret")
            .await
            .wait()
            .await
            .unwrap()["status"],
        "completed"
    );
    idle().await;
    let original = branch(&session).await;
    rt.deny_secret.store(true, Ordering::SeqCst);
    assert_eq!(session.view().await.err().unwrap().code, "forbidden");
    assert_eq!(
        session.find_input("prefix").await.unwrap().unwrap()["status"],
        "completed"
    );
    let mut old_watch = session.watch("prefix").await.unwrap();
    use futures_util::StreamExt;
    assert_eq!(
        old_watch.next().await.unwrap().unwrap()["input"]["requestId"],
        "prefix"
    );
    let router = create_http_router(server.clone(), rt.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let http = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let client = reqwest::Client::new();
    let base = format!(
        "http://{address}/channels/toolchat/sessions/{}",
        session.session_id()
    );
    let response = client
        .get(format!("{base}/inputs/prefix"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let prefix = response.json::<Value>().await.unwrap();
    assert_eq!(prefix["status"], "completed");
    let response = client
        .get(format!(
            "{base}/messages?branchId={}&head={}",
            original.branch_id,
            prefix["historyHead"].as_str().unwrap()
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.json::<Value>().await.unwrap()["items"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|m| m["role"] == "user")
            .count(),
        1
    );
    let response = client
        .get(format!("{base}/inputs/prefix/events"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let events = response.text().await.unwrap();
    assert!(events.contains("\"requestId\":\"prefix\""));
    assert!(events.contains("\"type\":\"result\""));
    assert_eq!(client.get(&base).send().await.unwrap().status(), 403);
    let model_calls = rt.calls.load(Ordering::SeqCst);
    let response = client
        .post(format!("{base}/inputs"))
        .json(
            &json!({"requestId":"prefix","branchId":original.branch_id,"content":"ignored retry"}),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.json::<Value>().await.unwrap()["branchId"],
        original.branch_id
    );

    session
        .rewind(RewindOptions {
            operation_id: "exclude-secret".into(),
            point_id: point,
            expected_head: original.clone(),
        })
        .await
        .unwrap();
    assert_eq!(session.view().await.unwrap()["active"], false);
    assert_eq!(
        session.messages(HistoryOptions::default()).await.unwrap()["items"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|m| m["role"] == "user")
            .count(),
        1
    );
    assert_eq!(
        session
            .messages(HistoryOptions {
                branch_id: Some(original.branch_id.clone()),
                ..Default::default()
            })
            .await
            .err()
            .unwrap()
            .code,
        "forbidden"
    );
    let response=client.post(format!("{base}/inputs")).json(&json!({"requestId":"prefix","branchId":original.branch_id,"content":"ignored old branch retry"})).send().await.unwrap();
    assert_eq!(response.status(), 200);
    let retry = response.json::<Value>().await.unwrap();
    assert_eq!(retry["branchId"], original.branch_id);
    assert_eq!(retry["historyHead"], prefix["historyHead"]);
    assert_eq!(rt.calls.load(Ordering::SeqCst), model_calls);
    assert_eq!(
        client
            .get(format!("{base}/inputs/suffix"))
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    http.abort();
    let _ = http.await;
    server.close().await.unwrap();
    std::fs::remove_dir_all(path).unwrap();
}
#[tokio::test]
async fn cancellation_authorized_before_switch_cannot_stop_new_branch() {
    let path = folder();
    let rt = Runtime::new();
    let server = make(path.clone(), rt.clone()).await;
    let session = server
        .create_session("chat", &uuid::Uuid::new_v4().to_string(), owner(), None)
        .await
        .unwrap();
    submit(&session, "done", "first")
        .await
        .wait()
        .await
        .unwrap();
    idle().await;
    let original = branch(&session).await;
    let p = point(&session, "done").await;
    rt.hold_cancel.store(true, Ordering::SeqCst);
    let pending = {
        let session = session.clone();
        let branch_id = original.branch_id.clone();
        tokio::spawn(async move {
            session
                .cancel(CancelOptions {
                    branch_id: Some(branch_id),
                    ..Default::default()
                })
                .await
        })
    };
    rt.cancel_entered.notified().await;
    session
        .rewind(RewindOptions {
            operation_id: "switch".into(),
            point_id: p,
            expected_head: original,
        })
        .await
        .unwrap();
    let held = submit(&session, "new", "hold").await;
    rt.entered.notified().await;
    rt.cancel_release.notify_one();
    assert_eq!(pending.await.unwrap().err().unwrap().code, "stale-branch");
    assert_eq!(
        session.find_input("new").await.unwrap().unwrap()["cancelRequested"],
        false
    );
    rt.gate.notify_one();
    assert_eq!(held.wait().await.unwrap()["status"], "completed");
    server.close().await.unwrap();
    std::fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn cold_replay_rejects_a_receipt_with_missing_operation_parameters() {
    let path = folder();
    let rt = Runtime::new();
    let server = make(path.clone(), rt.clone()).await;
    let session = server
        .create_session("chat", &uuid::Uuid::new_v4().to_string(), owner(), None)
        .await
        .unwrap();
    let point = session
        .safe_points(SafePointsOptions::default())
        .await
        .unwrap()["items"][0]["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    session
        .rewind(RewindOptions {
            operation_id: "receipt".into(),
            point_id: point,
            expected_head: branch(&session).await,
        })
        .await
        .unwrap();
    let sid = session.session_id();
    server.close().await.unwrap();
    let file = path
        .join("chat")
        .join("sessions")
        .join(&sid)
        .join("main.jsonl");
    let mut rows = std::fs::read_to_string(&file)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .collect::<Vec<_>>();
    let receipt = rows.last_mut().unwrap()["changes"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|c| c["id"] == "rewind:receipt")
        .unwrap();
    receipt["value"]["parameters"]["expectedHead"]
        .as_object_mut()
        .unwrap()
        .remove("branchId");
    std::fs::write(
        &file,
        rows.iter().map(|r| format!("{r}\n")).collect::<String>(),
    )
    .unwrap();
    let reopened = make(path.clone(), rt).await;
    assert_eq!(
        reopened
            .open_session("chat", &sid, owner())
            .await
            .err()
            .unwrap()
            .code,
        "corrupt-session"
    );
    reopened.close().await.unwrap();
    std::fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn rewind_requires_target_read_even_without_tool_dependencies() {
    let path = folder();
    let rt = Runtime::new();
    let server = make(path.clone(), rt.clone()).await;
    let session = server
        .create_session("chat", &uuid::Uuid::new_v4().to_string(), owner(), None)
        .await
        .unwrap();
    let before = branch(&session).await;
    let point = session
        .safe_points(SafePointsOptions::default())
        .await
        .unwrap()["items"][0]["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    rt.deny_all_reads.store(true, Ordering::SeqCst);
    assert_eq!(
        session
            .rewind(RewindOptions {
                operation_id: "read-denied".into(),
                point_id: point,
                expected_head: before.clone()
            })
            .await
            .err()
            .unwrap()
            .code,
        "forbidden"
    );
    rt.deny_all_reads.store(false, Ordering::SeqCst);
    assert_eq!(branch(&session).await, before);
    server.close().await.unwrap();
    std::fs::remove_dir_all(path).unwrap();
}
