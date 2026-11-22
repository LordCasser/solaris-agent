//! End-to-end send lineage, branch ownership and durable artifact handoff.
//!
//! 对齐 TypeScript `test/hand-off-artifacts.test.ts` 的用例面:E0 单资源撤权全链路、
//! E1 零问询显式交接、跨对话续读两道门与恢复边界。实现缺口仅记录不改 src。
use async_trait::async_trait;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use solaris_agent::{
    AgentServer, Channel, Decision, Delegation, Error, InteractiveChannel, MessageQuery,
    ModelStream, Protocol, RecallDeclaration, Replay, ServerOptions, Session, ToolDefinition,
    ToolFactsQuery, WorkflowChannel, WorkflowConfiguration, define_interactive_channel,
    define_workflow_channel,
};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
};
use std::time::Duration;
use tempfile::TempDir;
use tokio::sync::watch;
use uuid::Uuid;

fn call(name: &str, args: Value) -> Value {
    json!({"type":"result","stop":"tools","text":"","toolCalls":[{"id":name,"name":name,"arguments":args.to_string()}]})
}
fn done(text: &str) -> Value {
    json!({"type":"result","stop":"stop","text":text})
}
fn create(name: &str) -> Value {
    call(
        "conversation_create",
        json!({"key":name,"target":name,"material":"Investigate"}),
    )
}
fn report() -> String {
    "Report on R1. 🦀 ".repeat(690)
}
fn p1(text: &str) -> &str {
    let start = text.find("p1.").expect("published p1");
    &text[start..start + 67]
}
fn parent(prefix: &str) -> &str {
    prefix
        .split("your parent conversation ID is ")
        .nth(1)
        .unwrap()
        .split('.')
        .next()
        .unwrap()
}
fn fake_ref() -> String {
    format!("p1.{}", "a".repeat(64))
}
fn read(reference: &str, offset: u64) -> Value {
    call(
        "read_artifact",
        json!({"artifactRef":reference,"offset":offset,"limit":8192}),
    )
}
fn send(target: &str, reference: Option<Value>, mode: &str) -> Value {
    let mut args = json!({"mode":mode,"conversationId":target,"content":"R1 conclusion"});
    if let Some(r) = reference {
        args["artifactRef"] = r
    }
    call("conversation_message", args)
}
fn rows(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}
fn records(rows: &[Value]) -> BTreeMap<String, Value> {
    rows.iter()
        .flat_map(|l| l["changes"].as_array().unwrap())
        .map(|c| (c["id"].as_str().unwrap().to_owned(), c["value"].clone()))
        .collect()
}
fn values(rows: &[Value], prefix: &str) -> Vec<Value> {
    records(rows)
        .into_iter()
        .filter(|(k, _)| k.starts_with(prefix))
        .map(|(_, v)| v)
        .collect()
}
fn tool_calls(rows: &[Value], name: &str) -> Vec<Value> {
    values(rows, "call:")
        .into_iter()
        .filter(|c| c["name"] == name)
        .collect()
}
fn row_of(rows: &[Value], pred: impl Fn(&Value) -> bool) -> usize {
    rows.iter()
        .position(|r| {
            r["changes"]
                .as_array()
                .is_some_and(|cs| cs.iter().any(&pred))
        })
        .expect("journal row")
}
fn deliveries(rows: &[Value], key: &str) -> Vec<Value> {
    rows.iter()
        .flat_map(|r| r["changes"].as_array().unwrap().iter())
        .filter(|c| c["id"] == key)
        .map(|c| c["value"]["delivery"].clone())
        .collect()
}
fn succeeded_pages(rows: &[Value]) -> Vec<Value> {
    let mut pages: Vec<Value> = tool_calls(rows, "read_artifact")
        .into_iter()
        .filter(|c| c["status"] == "succeeded")
        .collect();
    pages.sort_by_key(|c| c["prepared"]["offset"].as_u64());
    pages
}
fn each_change(row: &mut Value, mut visit: impl FnMut(&str, &mut Value)) {
    if let Some(changes) = row.get_mut("changes").and_then(Value::as_array_mut) {
        for change in changes {
            let id = change["id"].as_str().unwrap_or_default().to_owned();
            if let Some(value) = change.get_mut("value") {
                visit(&id, value);
            }
        }
    }
}
/// 同时改写收件记录与其内部消息副本上的同一条交接绑定。
fn alter_handoff(rows: &mut [Value], message_id: &str, f: &dyn Fn(&mut Value)) {
    for row in rows.iter_mut() {
        each_change(row, |id, value| {
            let refers = (id.starts_with("inbox:")
                && value["messageId"].as_str() == Some(message_id))
                || value["inboxId"].as_str() == Some(message_id);
            if refers
                && let Some(handoff) = value.get_mut("handoff")
                && !handoff.is_null()
            {
                f(handoff);
            }
        });
    }
}
fn drop_change(rows: &mut [Value], target: &str) {
    for row in rows.iter_mut() {
        if let Some(changes) = row.get_mut("changes").and_then(Value::as_array_mut) {
            changes.retain(|change| change["id"].as_str() != Some(target));
        }
    }
}

#[derive(Default)]
struct Run {
    two_hop: bool,
    plain: bool,
    workflow: bool,
    evidence: bool,
    large_prepared: bool,
    fault: &'static str,
    gate: Option<&'static str>,
    probe: Option<String>,
    invalid: Option<(String, Value)>,
    dir: Mutex<PathBuf>,
    id: String,
    sent: watch::Sender<bool>,
    leaf_sent: watch::Sender<bool>,
    release_later: watch::Sender<bool>,
    reference: Mutex<String>,
    accesses: Mutex<Vec<Value>>,
    requests: AtomicUsize,
    executions: AtomicUsize,
    formats: AtomicUsize,
    revoked: AtomicBool,
    unknown: AtomicBool,
    operation: AtomicBool,
    later: Mutex<Option<bool>>,
    checking: AtomicBool,
    page_questions: Mutex<Vec<&'static str>>,
    summaries: AtomicUsize,
    recall: AtomicBool,
}
impl Run {
    fn fixture(self) -> Arc<Self> {
        Arc::new(Self {
            id: Uuid::new_v4().to_string(),
            ..self
        })
    }
    fn journal(&self) -> PathBuf {
        self.dir
            .lock()
            .unwrap()
            .join("chat")
            .join(format!("{}.jsonl", self.id))
    }
    fn artifacts(&self) -> PathBuf {
        self.journal().with_extension("artifacts")
    }
    fn decision(&self, a: &Value) -> Decision {
        self.accesses.lock().unwrap().push(a.clone());
        if a["action"] != "read" {
            return Decision::Allow;
        }
        if self.fault == "summary"
            && self.journal().is_file()
            && rows(&self.journal()).iter().any(|l| {
                l["changes"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|c| c["value"]["purpose"] == "summary")
            })
        {
            self.revoked.store(true, SeqCst)
        }
        if self.gate.is_some()
            && self.page_questions.lock().unwrap().is_empty()
            && a["tool"]["name"] == "read_artifact"
        {
            self.page_questions.lock().unwrap().push("read_artifact");
            self.checking.store(true, SeqCst);
            if self.gate == Some("operation") {
                return Decision::Deny;
            }
            return Decision::Allow;
        }
        if self.gate == Some("resource")
            && self.checking.load(SeqCst)
            && self.page_questions.lock().unwrap().as_slice() == ["read_artifact"]
            && a["tool"]["name"] == "resource"
        {
            self.page_questions.lock().unwrap().push("resource");
            return Decision::Deny;
        }
        if a["tool"]["name"] == "read_artifact"
            && matches!(self.fault, "operation" | "resource")
            && !self.operation.swap(true, SeqCst)
            && self.fault == "operation"
        {
            return Decision::Deny;
        }
        if a["tool"]["name"] == "resource"
            && a["tool"]["arguments"]["id"]
                .as_str()
                .is_some_and(|s| s.starts_with("R1"))
        {
            if self.fault == "resource" && self.operation.swap(false, SeqCst) {
                return Decision::Deny;
            }
            if self.revoked.load(SeqCst) {
                return Decision::Deny;
            }
            if self.unknown.load(SeqCst) {
                return Decision::Unknown;
            }
        }
        Decision::Allow
    }
    async fn open(self: &Arc<Self>, dir: &Path) -> (AgentServer, Arc<Session>) {
        *self.dir.lock().unwrap() = dir.to_owned();
        let conf = |name: &str, instructions: &str, tools: Vec<String>| WorkflowConfiguration {
            name: name.into(),
            instructions: instructions.into(),
            tools: Some(tools),
            model: "prov/text".into(),
            end: Some(json!({"type":"object"})),
            ..Default::default()
        };
        let delegation = Some(Delegation {
            max_generation: 3,
            max_children: 5,
            targets: vec![
                conf("leaf", "LEAF", vec!["resource".into()]),
                conf("relay", "RELAY", vec![]),
            ],
        });
        let channel: Channel = if self.workflow {
            define_workflow_channel(WorkflowChannel {
                name: "chat".into(),
                version: "1".into(),
                configurations: vec![conf("parent", "PARENT", vec![])],
                initial: Arc::new(|s| Ok(json!(s))),
                advance: Arc::new(|_, ctx| {
                    Box::pin(async move {
                        let answer = ctx
                            .investigate("work", "parent", Some("Investigate"))
                            .await?;
                        ctx.finish(answer)?;
                        Ok(())
                    })
                }),
                delegation,
                configuration: None,
                configuration_declaration: Default::default(),
                knowledge: Default::default(),
                recall: None,
                progress: None,
                read_output: None,
                timeout_ms: None,
                max_model_calls: None,
                max_tool_calls: None,
                max_concurrent_tools: None,
            })
            .unwrap()
            .into()
        } else {
            define_interactive_channel(InteractiveChannel {
                name: "chat".into(),
                version: "1".into(),
                instructions: "PARENT".into(),
                model: "prov/text".into(),
                tools: Some(vec!["resource".into()]),
                delegation,
                recall: (self.fault == "recall").then(|| RecallDeclaration { synthesis: true }),
                ..Default::default()
            })
            .unwrap()
            .into()
        };
        let run = self.clone();
        let format = self.clone();
        let auth = self.clone();
        let tool = ToolDefinition {
            name: "resource".into(),
            description: "Read resource".into(),
            parameters: json!({"type":"object","properties":{"id":{"type":"string"}},"required":["id"]}),
            sources: vec!["library".into()],
            replay: Replay::Safe,
            parse: None,
            execute: Arc::new(move |_| {
                run.executions.fetch_add(1, SeqCst);
                let title = if run.evidence { report() } else { "R1".into() };
                Box::pin(async move { Ok(json!({"title":title})) })
            }),
            to_model: Some(Arc::new(move |value| {
                format.formats.fetch_add(1, SeqCst);
                Ok(if format.evidence {
                    value.to_string()
                } else {
                    report()
                })
            })),
        };
        let window = if matches!(self.fault, "summary" | "recall") {
            6500
        } else {
            200000
        };
        let server=AgentServer::create(ServerOptions{data_dir:dir.into(),channels:vec![channel],providers:vec![json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"text","contextTokens":window,"maxOutputTokens":512}]})],authorize:Arc::new(move |a|auth.decision(a)),resolve_credential:Arc::new(|_,_|Ok("secret".into())),protocol:Some(self.clone()),registered_tools:vec![tool],mcp_sources:vec![]}).unwrap();
        let session = server
            .create_session(
                "chat",
                &self.id,
                json!({"namespace":"test","id":"alice"}),
                None,
            )
            .await
            .unwrap();
        (server, session)
    }
    async fn next(&self, req: &Value) -> Result<Value, Error> {
        let ms = req["payload"]["messages"].as_array().unwrap();
        let prefix = ms[0]["content"].as_str().unwrap();
        let last = ms.last().unwrap();
        let content = last["content"].as_str().unwrap_or("");
        if ms.iter().any(|m| {
            m["content"]
                .as_str()
                .is_some_and(|s| s.starts_with("Historical source only"))
        }) {
            self.summaries.fetch_add(1, SeqCst);
            return Ok(done(
                &[
                    "任务与约束",
                    "事实与证据",
                    "已完成动作",
                    "未决问题",
                    "当时的工作位置",
                ]
                .map(|h| format!("{h}\n无记录"))
                .join("\n"),
            ));
        }
        if self.fault == "recall"
            && req["payload"]["tools"]
                .as_array()
                .is_some_and(|t| t.iter().any(|t| t["name"] == "recall"))
        {
            self.revoked.store(true, SeqCst);
            self.recall.store(true, SeqCst);
            return Ok(call("recall", json!({"query":"DERIVED"})));
        }
        let later = *self.later.lock().unwrap();
        if let Some(explicit) = later {
            if prefix.contains("LEAF") {
                self.release_later
                    .subscribe()
                    .wait_for(|b| *b)
                    .await
                    .unwrap();
                return Ok(call("end", json!({})));
            }
            if content == "next tree" {
                return Ok(create("leaf"));
            }
            if last["callId"] == "conversation_create" {
                let receipt: Value = serde_json::from_str(content).unwrap();
                let r = explicit.then(|| json!(*self.reference.lock().unwrap()));
                return Ok(send(receipt["conversationId"].as_str().unwrap(), r, "send"));
            }
            self.release_later.send_replace(true);
            return Ok(done("checked"));
        }
        let internal = ms.iter().rev().find(|m| {
            m["role"] == "user"
                && m["content"]
                    .as_str()
                    .is_some_and(|s| s.contains("Internal message from conversation"))
        });
        if prefix.contains("LEAF") {
            if last["role"] == "user" {
                let big = matches!(self.fault, "operation" | "resource") || self.large_prepared;
                return Ok(call(
                    "resource",
                    json!({"id":if big{"R1".repeat(36000)}else{"R1".into()}}),
                ));
            }
            if last["callId"] == "resource" {
                let reference = self.probe.clone().unwrap_or_else(|| p1(content).to_owned());
                *self.reference.lock().unwrap() = reference.clone();
                let (mode, r) = self
                    .invalid
                    .as_ref()
                    .map(|(m, v)| (m.as_str(), Some(v.clone())))
                    .unwrap_or(("send", (!self.plain).then(|| json!(reference))));
                return Ok(send(parent(prefix), r, mode));
            }
            if self.fault == "consume" {
                self.revoked.store(true, SeqCst)
            }
            self.leaf_sent.send_replace(true);
            if !self.two_hop {
                self.sent.send_replace(true);
            }
            if self.evidence {
                return Ok(call("end", json!({})));
            }
            return Err(Error::new("model-error", 502));
        }
        if prefix.contains("RELAY") {
            if !ms.iter().any(|m| m["callId"] == "conversation_create") {
                return Ok(create("leaf"));
            }
            if last["callId"] == "conversation_message" {
                self.sent.send_replace(true);
                return Ok(call("end", json!({})));
            }
            if let Some(m) = internal {
                let reference = p1(m["content"].as_str().unwrap());
                if last["callId"] == "read_artifact" && content.starts_with("Tool error:") {
                    self.sent.send_replace(true);
                    return Err(Error::new("model-error", 502));
                }
                let pages: Vec<Value> = ms
                    .iter()
                    .filter(|m| m["role"] == "tool" && m["callId"] == "read_artifact")
                    .map(|m| {
                        serde_json::from_str(m["content"].as_str().unwrap())
                            .unwrap_or_else(|e| panic!("relay page: {e}: {}", m["content"]))
                    })
                    .collect();
                if pages.len() < 2 {
                    let offset = pages
                        .last()
                        .map_or(0, |p| p["nextOffset"].as_u64().unwrap());
                    return Ok(call(
                        "read_artifact",
                        json!({"artifactRef":reference,"offset":offset,"limit":1024}),
                    ));
                }
                let text: String = pages.iter().map(|p| p["text"].as_str().unwrap()).collect();
                assert_eq!(
                    text.as_bytes(),
                    &report().as_bytes()[..pages[1]["nextOffset"].as_u64().unwrap() as usize]
                );
                return Ok(send(parent(prefix), Some(json!(reference)), "send"));
            }
            self.leaf_sent.subscribe().wait_for(|b| *b).await.unwrap();
            return Ok(call("conversation_observe", json!({})));
        }
        if self.two_hop && self.fault == "consume" {
            if last["callId"] == "conversation_create" {
                return Ok(call("conversation_observe", json!({"wait": true})));
            }
            if last["callId"] == "conversation_observe" {
                return Ok(done("closed"));
            }
        }
        if self.workflow {
            assert!(
                req["payload"]["tools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .all(|t| t["name"] != "resource")
            );
        }
        if content == "safe" {
            return Ok(done("safe point"));
        }
        if content == "fork" {
            return Ok(read(&self.reference.lock().unwrap(), 0));
        }
        if content == "R2 only" {
            return Ok(call("resource", json!({"id":"R2"})));
        }
        if last["callId"] == "resource" {
            return Ok(done("R2 done"));
        }
        if last["callId"] == "read_artifact" {
            let page: Value = serde_json::from_str(content).unwrap_or_default();
            if page["done"] == false {
                return Ok(read(
                    &self.reference.lock().unwrap(),
                    page["nextOffset"].as_u64().unwrap(),
                ));
            }
            return Ok(if self.workflow {
                call("end", json!({"answer":"finished"}))
            } else {
                done("finished")
            });
        }
        if let Some(m) = internal {
            if matches!(self.fault, "summary" | "recall") {
                return Ok(done(&format!("DERIVED {}", "a".repeat(12000))));
            }
            if self.fault == "completion" {
                self.revoked.store(true, SeqCst)
            }
            if self.plain || self.fault == "completion" {
                return Ok(done("R1 final"));
            }
            if matches!(self.fault, "missing" | "damaged") {
                let path = self
                    .artifacts()
                    .join(format!("{:x}.json", Sha256::digest(report().as_bytes())));
                if self.fault == "missing" {
                    std::fs::remove_file(path).unwrap()
                } else {
                    std::fs::write(path, "wrong").unwrap()
                }
            }
            return Ok(read(p1(m["content"].as_str().unwrap()), 0));
        }
        if last["callId"] == "conversation_create" {
            self.sent.subscribe().wait_for(|b| *b).await.unwrap();
            return Ok(if self.workflow {
                call("end", json!({"answer":"stale"}))
            } else {
                done("stale")
            });
        }
        Ok(create(if self.two_hop { "relay" } else { "leaf" }))
    }
}
#[async_trait]
impl Protocol for Run {
    async fn stream(&self, req: Value) -> Result<ModelStream, Error> {
        self.requests.fetch_add(1, SeqCst);
        let result = self.next(&req).await?;
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}
async fn submit(s: &Arc<Session>, id: &str, content: &str) -> Value {
    tokio::time::timeout(
        Duration::from_secs(12),
        s.submit(id, content).unwrap().wait(),
    )
    .await
    .expect("tree completed")
}

/// 把已提交日志行重放进一个全新数据目录;`tail` 追加在最后一行之后(可为半行)。
async fn replay(
    run: &Arc<Run>,
    rows: &[Value],
    tail: &str,
) -> (AgentServer, Arc<Session>, TempDir) {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir_all(dir.path().join("chat")).unwrap();
    let artifacts = dir
        .path()
        .join("chat")
        .join(format!("{}.artifacts", run.id));
    std::fs::create_dir_all(&artifacts).unwrap();
    if let Ok(entries) = std::fs::read_dir(run.artifacts()) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_file() {
                std::fs::copy(&path, artifacts.join(entry.file_name())).unwrap();
            }
        }
    }
    let mut body = String::new();
    for row in rows {
        body.push_str(&row.to_string());
        body.push('\n');
    }
    body.push_str(tail);
    std::fs::write(
        dir.path().join("chat").join(format!("{}.jsonl", run.id)),
        body,
    )
    .unwrap();
    let (server, session) = run.open(dir.path()).await;
    (server, session, dir)
}

async fn successful(run: Run) {
    let dir = TempDir::new().unwrap();
    let run = run.fixture();
    let (server, s) = run.open(dir.path()).await;
    let point = if !run.workflow {
        submit(&s, "safe", "safe").await;
        Some(
            s.safe_points(None, None, None).unwrap()["items"]
                .as_array()
                .unwrap()
                .last()
                .unwrap()["pointId"]
                .clone(),
        )
    } else {
        None
    };
    let result = submit(&s, "tree", "investigate").await;
    let rows = rows(&run.journal());
    let rs = records(&rows);
    assert_eq!(result["status"], "completed", "{result}");
    if run.two_hop {
        for call in tool_calls(&rows, "read_artifact") {
            assert_eq!(
                call["status"], "succeeded",
                "handoff page failed: {}",
                call["error"]
            );
        }
    }
    let inboxes = values(&rows, "inbox:");
    assert_eq!(inboxes.len(), if run.two_hop { 2 } else { 1 });
    let h = &inboxes[0]["handoff"];
    assert_eq!(
        h["kind"],
        if run.evidence {
            "evidence"
        } else {
            "projection"
        }
    );
    assert_eq!(
        rs[h["conversationKey"].as_str().unwrap()]["status"],
        if run.evidence { "completed" } else { "failed" }
    );
    for i in inboxes.iter() {
        assert_eq!(&i["handoff"], h);
        assert_eq!(i["delivery"], "consumed");
        assert_eq!(
            i["producers"],
            json!([{"conversationKey":h["conversationKey"],"conversationId":h["conversationId"],"callRef":h["producerCallRef"],"sources":["library"]}])
        );
        let send = &rs[&format!("call:{}", i["messageId"].as_str().unwrap())];
        assert_eq!(send["evidence"]["value"]["artifactRef"], h["artifactRef"]);
    }
    let mut pages = tool_calls(&rows, "read_artifact");
    pages.sort_by_key(|p| p["prepared"]["offset"].as_u64());
    let reader = inboxes
        .iter()
        .find(|i| i["targetKey"] == "conversation:main")
        .unwrap_or(&inboxes[0]);
    let mut reconstructed = String::new();
    let mut relay_pages = 0;
    for p in &pages {
        assert_eq!(p["producerCallRef"], h["producerCallRef"], "{p}");
        assert_eq!(p["sources"], json!(["library"]));
        if p["turnId"] == reader["targetTurn"] {
            let page = &p["evidence"]["value"];
            reconstructed.push_str(page["text"].as_str().unwrap());
            assert_eq!(
                page["done"],
                reconstructed.len() == h["bytes"].as_u64().unwrap() as usize
            );
        } else {
            relay_pages += 1;
        }
    }
    assert_eq!(relay_pages, if run.two_hop { 2 } else { 0 });
    assert_eq!(
        reconstructed,
        if run.evidence {
            json!({"title":report()}).to_string()
        } else {
            report()
        }
    );
    assert_eq!(
        (run.executions.load(SeqCst), run.formats.load(SeqCst)),
        (1, 1)
    );
    server.close().await;
    let mark = run.requests.load(SeqCst);
    let (server, s) = run.open(dir.path()).await;
    assert_eq!(submit(&s, "tree", "investigate").await, result);
    assert_eq!(mark, run.requests.load(SeqCst));
    if let Some(point) = point {
        let cid = rs["conversation:main"]["conversationId"].as_str().unwrap();
        run.revoked.store(true, SeqCst);
        assert_eq!(
            s.messages(Default::default()).unwrap_err().code,
            "forbidden"
        );
        assert_eq!(
            s.tool_facts(ToolFactsQuery {
                request_id: "tree",
                conversation_id: Some(cid),
                ..Default::default()
            })
            .unwrap_err()
            .code,
            "forbidden"
        );
        if run.two_hop {
            let relay = reader["senderConversationId"].as_str().unwrap();
            assert_eq!(
                s.tool_facts(ToolFactsQuery {
                    request_id: "tree",
                    conversation_id: Some(relay),
                    ..Default::default()
                })
                .unwrap_err()
                .code,
                "forbidden"
            );
            let mark = run.requests.load(SeqCst);
            assert_eq!(
                submit(&s, "denied", "after revoke").await["status"],
                "failed"
            );
            assert_eq!(run.requests.load(SeqCst), mark);
        }
        run.revoked.store(false, SeqCst);
        let current = s.safe_points(None, None, None).unwrap()["branch"].clone();
        s.rewind(
            "fork",
            point.as_str().unwrap(),
            current["branchId"].as_str().unwrap(),
            current["head"].as_str().unwrap(),
        )
        .unwrap();
        let mark = run.accesses.lock().unwrap().len();
        submit(&s, "fork", "fork").await;
        assert!(
            tool_calls(&crate::rows(&run.journal()), "read_artifact")
                .iter()
                .any(|c| c["requestId"] == "fork" && c["error"]["code"] == "artifact-not-found")
        );
        assert!(
            !run.accesses.lock().unwrap()[mark..]
                .iter()
                .any(|a| a["tool"]["name"] == "resource")
        );
    }
    server.close().await;
}
#[tokio::test]
async fn child_handoff() {
    successful(Run::default()).await
}
#[tokio::test]
async fn two_hop_handoff() {
    successful(Run {
        two_hop: true,
        ..Default::default()
    })
    .await
}
#[tokio::test]
async fn investigation_handoff() {
    successful(Run {
        workflow: true,
        ..Default::default()
    })
    .await
}
#[tokio::test]
async fn evidence_handoff() {
    successful(Run {
        evidence: true,
        ..Default::default()
    })
    .await
}

#[tokio::test]
async fn relay_refuses_grandchild_before_consumption() {
    let dir = TempDir::new().unwrap();
    let run = Run {
        two_hop: true,
        fault: "consume",
        ..Default::default()
    }
    .fixture();
    let (server, session) = run.open(dir.path()).await;
    submit(&session, "tree", "investigate").await;
    let log = rows(&run.journal());
    let inbox = values(&log, "inbox:");
    assert_eq!(inbox.len(), 1);
    assert_ne!(inbox[0]["targetKey"], "conversation:main");
    assert_eq!(inbox[0]["delivery"], "discarded");
    assert!(tool_calls(&log, "read_artifact").is_empty());
    assert!(
        !values(&log, "message:")
            .iter()
            .any(|m| m.get("inboxId").is_some())
    );
    assert_eq!(
        (run.executions.load(SeqCst), run.formats.load(SeqCst)),
        (1, 1)
    );
    server.close().await;
}

/// E0:仅撤单资源 `prepared`,来源标签仍允许时,消费/完成边界的投递零交付。
#[tokio::test]
async fn e0_refuses_revoked_producer_at_consume_and_completion() {
    for plain in [false, true] {
        for fault in ["consume", "completion"] {
            let dir = TempDir::new().unwrap();
            let run = Run {
                plain,
                fault,
                ..Default::default()
            }
            .fixture();
            let (server, s) = run.open(dir.path()).await;
            let first = submit(&s, "r2", "R2 only").await;
            assert_eq!(first["status"], "completed", "{first}");
            let result = submit(&s, "tree", "investigate").await;
            assert_eq!(result["status"], "failed", "{result}");
            assert_eq!(result["code"], "conversation-forbidden");
            let rows = rows(&run.journal());
            let rs = records(&rows);
            assert_eq!(
                values(&rows, "inbox:")[0]["delivery"],
                json!(if fault == "consume" {
                    "discarded"
                } else {
                    "consumed"
                })
            );
            let cid = rs["conversation:main"]["conversationId"]
                .as_str()
                .unwrap()
                .to_owned();
            // 无关输入 R2 的事实面仍可读:撤权是单资源 prepared 粒度。
            let facts = s
                .tool_facts(ToolFactsQuery {
                    request_id: "r2",
                    conversation_id: Some(&cid),
                    ..Default::default()
                })
                .unwrap();
            assert!(
                facts["items"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|i| i["name"] == "resource"),
                "{facts}"
            );
            // 失败轮的最终助手正文从未入史。
            assert!(
                !values(&rows, "message:main:")
                    .iter()
                    .any(|m| m["content"] == "R1 final")
            );
            if fault == "consume" {
                // 未消费:历史里没有收件条目。
                assert!(
                    !values(&rows, "message:main:")
                        .iter()
                        .any(|m| m.get("inboxId").is_some())
                );
            } else {
                // 已消费:E0 谱系在历史与事实入口继续按原生产者复核,零交付。
                assert_eq!(
                    s.messages(Default::default()).unwrap_err().code,
                    "forbidden"
                );
                let child = values(&rows, "conversation:child:")[0]["conversationId"]
                    .as_str()
                    .unwrap()
                    .to_owned();
                assert_eq!(
                    s.tool_facts(ToolFactsQuery {
                        request_id: "tree",
                        conversation_id: Some(&child),
                        ..Default::default()
                    })
                    .unwrap_err()
                    .code,
                    "forbidden"
                );
            }
            server.close().await;
        }
    }
}

/// E0:阻塞压缩与召回合成在交付前按原生产者复核,撤权即零派发/零合成。
#[tokio::test]
async fn e0_blocks_summary_and_recall_after_revocation() {
    for plain in [false, true] {
        for phase in ["summary", "recall"] {
            let dir = TempDir::new().unwrap();
            let run = Run {
                plain,
                fault: phase,
                ..Default::default()
            }
            .fixture();
            let (server, s) = run.open(dir.path()).await;
            let first = submit(&s, "tree", "investigate").await;
            assert_eq!(first["status"], "completed", "{first}");
            let big = "u".repeat(9000);
            let result = submit(&s, "next", &big).await;
            assert!(
                run.revoked.load(SeqCst),
                "revocation never observed: {result}"
            );
            assert_eq!(result["status"], "failed", "{result}");
            let rows = rows(&run.journal());
            if phase == "summary" {
                // 摘要请求未派发:材料闭包先复核原生产者。
                assert_eq!(run.summaries.load(SeqCst), 0, "summary request dispatched");
            } else {
                assert!(run.recall.load(SeqCst));
                let recall = tool_calls(&rows, "recall").pop().expect("recall call");
                assert_eq!(recall["error"]["code"], "forbidden", "{recall}");
                assert!(recall.get("evidence").is_none_or(Value::is_null));
            }
            server.close().await;
        }
    }
}

/// 两道读门之后才发现展示字节缺失或损坏:503 artifact-unavailable,零正文交付。
#[tokio::test]
async fn missing_and_damaged_projection_fail_after_both_gates() {
    for fault in ["missing", "damaged"] {
        let dir = TempDir::new().unwrap();
        let run = Run {
            fault,
            ..Default::default()
        }
        .fixture();
        let (server, s) = run.open(dir.path()).await;
        let result = submit(&s, "tree", "investigate").await;
        assert_eq!(result["status"], "completed", "{result}");
        let rows = rows(&run.journal());
        let page = tool_calls(&rows, "read_artifact").pop().expect("page call");
        assert_eq!(page["error"]["code"], "artifact-unavailable", "{page}");
        assert!(page.get("evidence").is_none_or(Value::is_null));
        let accesses = run.accesses.lock().unwrap();
        let at = accesses
            .iter()
            .position(|a| a["action"] == "read" && a["tool"]["name"] == "read_artifact")
            .expect("gate one asked");
        assert_eq!(accesses[at + 1]["tool"]["name"], "resource");
        assert_eq!(accesses[at + 1]["tool"]["arguments"], json!({"id":"R1"}));
        server.close().await;
    }
}

/// 第一道 `read_artifact` 门拒绝时不再问第二道具体资源门;第二道拒绝时两门都问过。
#[tokio::test]
async fn denied_page_gate_reads_no_projection_representation() {
    for gate in ["operation", "resource"] {
        let dir = TempDir::new().unwrap();
        let run = Run {
            gate: Some(gate),
            large_prepared: true,
            ..Default::default()
        }
        .fixture();
        let (server, s) = run.open(dir.path()).await;
        let result = submit(&s, "tree", "investigate").await;
        assert_eq!(result["status"], "completed", "{result}");
        let rows = rows(&run.journal());
        let page = tool_calls(&rows, "read_artifact").pop().expect("page call");
        assert_eq!(page["error"]["code"], "forbidden", "{page}");
        assert!(page.get("evidence").is_none_or(Value::is_null));
        let resource = tool_calls(&rows, "resource").pop().expect("producer call");
        assert!(
            !resource["prepared"]["preparedRef"]
                .as_str()
                .unwrap_or_default()
                .is_empty(),
            "prepared snapshot stays referenced"
        );
        let questions = run.page_questions.lock().unwrap().clone();
        assert_eq!(
            questions,
            if gate == "operation" {
                vec!["read_artifact"]
            } else {
                vec!["read_artifact", "resource"]
            }
        );
        server.close().await;
    }
}

/// `artifactRef` 形状合同:ask 携带/数组/裸摘要/空白/null 都按 invalid-arguments 配对,
/// 且校验先于宿主 execute 问询,零收件写入。
#[tokio::test]
async fn send_schema_rejects_illegal_artifact_refs() {
    let valid = fake_ref();
    let shapes: Vec<(String, Value)> = vec![
        ("ask".into(), json!(valid)),
        ("send".into(), json!([valid])),
        ("send".into(), json!("a".repeat(64))),
        ("send".into(), json!(" ")),
        ("send".into(), Value::Null),
    ];
    for (mode, artifact_ref) in shapes {
        let dir = TempDir::new().unwrap();
        let run = Run {
            invalid: Some((mode.clone(), artifact_ref)),
            ..Default::default()
        }
        .fixture();
        let (server, s) = run.open(dir.path()).await;
        let result = submit(&s, "tree", "investigate").await;
        assert_eq!(result["status"], "completed", "{result}");
        let rows = rows(&run.journal());
        let send = tool_calls(&rows, "conversation_message")
            .pop()
            .expect("send call");
        assert_eq!(send["error"]["code"], "invalid-arguments", "{send}");
        assert!(values(&rows, "inbox:").is_empty());
        assert!(
            !run.accesses
                .lock()
                .unwrap()
                .iter()
                .any(|a| a["action"] == "execute" && a["tool"]["name"] == "conversation_message")
        );
        server.close().await;
    }
}

/// 不可达显式交接(伪造形状合法引用与另一真实卷已发布的引用)在宿主 execute 问询
/// 与收件写入之前配对 artifact-not-found。
#[tokio::test]
async fn unreachable_explicit_sends_stay_before_host_decisions() {
    for probe in [Some(fake_ref()), None] {
        let dir = TempDir::new().unwrap();
        let run = if probe.is_some() {
            Run {
                probe,
                ..Default::default()
            }
            .fixture()
        } else {
            // 先完整跑另一个卷,拿它真实发布的 p1 引用。
            let other_dir = TempDir::new().unwrap();
            let other = Run::default().fixture();
            let (other_server, other_session) = other.open(other_dir.path()).await;
            let done = submit(&other_session, "tree", "investigate").await;
            assert_eq!(done["status"], "completed", "{done}");
            let reference = other.reference.lock().unwrap().clone();
            other_server.close().await;
            Run {
                probe: Some(reference),
                ..Default::default()
            }
            .fixture()
        };
        let (server, s) = run.open(dir.path()).await;
        let result = submit(&s, "tree", "investigate").await;
        assert_eq!(result["status"], "completed", "{result}");
        let rows = rows(&run.journal());
        let send = tool_calls(&rows, "conversation_message")
            .pop()
            .expect("send call");
        assert_eq!(send["error"]["code"], "artifact-not-found", "{send}");
        assert!(values(&rows, "inbox:").is_empty());
        assert!(
            !run.accesses
                .lock()
                .unwrap()
                .iter()
                .any(|a| a["action"] == "execute" && a["tool"]["name"] == "conversation_message")
        );
        server.close().await;
    }
}

/// 已消费记录的矛盾形状(表示字节、生产者身份、缺失配对、冻结来源被洗)按
/// corrupt-session 拒绝公开读取,且不发起任何材料问询。
#[tokio::test]
async fn corrupted_handoff_records_are_rejected_as_corrupt() {
    let dir = TempDir::new().unwrap();
    let run = Run::default().fixture();
    let (server, s) = run.open(dir.path()).await;
    let done = submit(&s, "tree", "investigate").await;
    assert_eq!(done["status"], "completed", "{done}");
    let original = rows(&run.journal());
    let inbox = values(&original, "inbox:")[0].clone();
    let id = inbox["messageId"].as_str().unwrap().to_owned();
    let producer = inbox["handoff"]["producerCallRef"]
        .as_str()
        .unwrap()
        .to_owned();
    server.close().await;
    let alter = |rows: &mut Vec<Value>, f: &dyn Fn(&mut Value)| alter_handoff(rows, &id, f);
    let mut cases: Vec<(&'static str, Box<dyn Fn(&mut Vec<Value>)>)> = vec![
        (
            "representation bytes",
            Box::new(move |rows| {
                alter(rows, &|h| {
                    h["bytes"] = json!(h["bytes"].as_i64().unwrap_or(0) + 1)
                })
            }),
        ),
        (
            "producer identity",
            Box::new(move |rows| alter(rows, &|h| h["producerCallRef"] = json!("missing"))),
        ),
        (
            "reader as producer",
            Box::new(move |rows| alter(rows, &|h| h["conversationId"] = json!("main"))),
        ),
    ];
    let producer_a = producer.clone();
    cases.push((
        "missing producer call",
        Box::new(move |rows| drop_change(rows, &format!("call:{producer_a}"))),
    ));
    let id_a = id.clone();
    cases.push((
        "missing send call",
        Box::new(move |rows| drop_change(rows, &format!("call:{id_a}"))),
    ));
    let id_b = id.clone();
    cases.push((
        "missing inbox record",
        Box::new(move |rows| drop_change(rows, &format!("inbox:{id_b}"))),
    ));
    let producer_b = producer.clone();
    cases.push((
        "washed frozen sources",
        Box::new(move |rows| {
            let target = format!("call:{producer_b}");
            for row in rows.iter_mut() {
                each_change(row, |change_id, value| {
                    if change_id == target.as_str() {
                        value["sources"] = json!([]);
                    }
                });
            }
        }),
    ));
    // 对照:未改动重放可读。
    let (control_server, control, _control_dir) = replay(&run, &original, "").await;
    control.messages(Default::default()).unwrap();
    control_server.close().await;
    for (name, mutate) in cases.drain(..) {
        let mut mutated = original.clone();
        mutate(&mut mutated);
        let (server, session, _dir) = replay(&run, &mutated, "").await;
        let error = session.messages(Default::default()).unwrap_err();
        assert_eq!(error.code, "corrupt-session", "case {name}: {error:?}");
        server.close().await;
    }
}

/// 旧记录(缺 producers/handoff/inboxId)按纯 `sources[]` 语义冷开与恢复:
/// 粗粒度来源仍受检查,撤权单资源不再有额外 prepared 复核,无可恢复工作。
#[tokio::test]
async fn legacy_source_only_records_reopen_with_original_scope() {
    let dir = TempDir::new().unwrap();
    let run = Run {
        plain: true,
        ..Default::default()
    }
    .fixture();
    let (server, s) = run.open(dir.path()).await;
    let done = submit(&s, "tree", "investigate").await;
    assert_eq!(done["status"], "completed", "{done}");
    let original = rows(&run.journal());
    server.close().await;
    let mut stripped = original.clone();
    for row in stripped.iter_mut() {
        for c in row["changes"].as_array_mut().into_iter().flatten() {
            if let Some(fields) = c["value"].as_object_mut() {
                fields.remove("producers");
                fields.remove("handoff");
                fields.remove("inboxId");
            }
        }
    }
    let (server, session, _dir) = replay(&run, &stripped, "").await;
    run.revoked.store(true, SeqCst);
    let page = session
        .messages(MessageQuery {
            limit: Some(200),
            ..Default::default()
        })
        .unwrap();
    assert!(
        page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["content"]
                .as_str()
                .is_some_and(|c| c.contains("R1 conclusion"))),
        "{page}"
    );
    assert_eq!(session.recover().unwrap(), false);
    server.close().await;
}

/// 半行截断的 send 批次整体回滚:冷开零派发、零收件,显式恢复不凭空出现交接。
#[tokio::test]
async fn cold_recovery_is_atomic_at_the_send_line() {
    let dir = TempDir::new().unwrap();
    let run = Run::default().fixture();
    let (server, s) = run.open(dir.path()).await;
    let done = submit(&s, "tree", "investigate").await;
    assert_eq!(done["status"], "completed", "{done}");
    let original = rows(&run.journal());
    let inbox = values(&original, "inbox:")[0].clone();
    let id = inbox["messageId"].as_str().unwrap().to_owned();
    let accepted = row_of(&original, |c| c["id"] == format!("inbox:{id}"));
    let page = row_of(&original, |c| {
        c["id"].as_str().is_some_and(|k| k.starts_with("call:"))
            && c["value"]["name"] == "read_artifact"
            && c["value"]["status"] == "succeeded"
    });
    assert!(page > accepted);
    server.close().await;
    let cut = serde_json::to_string(&original[accepted]).unwrap();
    let (server, session, _dir) = replay(&run, &original[..accepted], &cut[..cut.len() / 2]).await;
    let before = run.requests.load(SeqCst);
    assert_eq!(
        run.requests.load(SeqCst),
        before,
        "cold open dispatches nothing"
    );
    let reopened = rows(&run.journal());
    assert!(values(&reopened, "inbox:").is_empty());
    assert!(
        records(&reopened)
            .get(&format!("call:{id}"))
            .is_none_or(|v| v["status"] != "succeeded")
    );
    assert!(session.recover().unwrap());
    assert!(
        values(&rows(&run.journal()), "inbox:").is_empty(),
        "recovery must not resurrect a torn batch"
    );
    server.close().await;
}

/// 从 pending 收件恢复:冷开快照查询零派发,恢复后完成全链路;同批原子保证
/// pending→consumed 两次交付;原业务工具与 formatter 恒 1 次。
#[tokio::test]
async fn cold_recovery_resumes_from_the_pending_claim() {
    let dir = TempDir::new().unwrap();
    let run = Run::default().fixture();
    let (server, s) = run.open(dir.path()).await;
    let done = submit(&s, "tree", "investigate").await;
    assert_eq!(done["status"], "completed", "{done}");
    let original = rows(&run.journal());
    let inbox = values(&original, "inbox:")[0].clone();
    let id = inbox["messageId"].as_str().unwrap().to_owned();
    let accepted = row_of(&original, |c| c["id"] == format!("inbox:{id}"));
    server.close().await;
    let (server, session, _dir) = replay(&run, &original[..=accepted], "").await;
    assert!(
        succeeded_pages(&original[..=accepted]).is_empty(),
        "pending claim grants no page yet"
    );
    let before = run.requests.load(SeqCst);
    let cid = records(&original)["conversation:main"]["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    session
        .messages(MessageQuery {
            limit: Some(200),
            ..Default::default()
        })
        .unwrap();
    session
        .tool_facts(ToolFactsQuery {
            request_id: "tree",
            conversation_id: Some(&cid),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        run.requests.load(SeqCst),
        before,
        "snapshot queries dispatch nothing"
    );
    assert!(session.recover().unwrap());
    let result = submit(&session, "tree", "investigate").await;
    assert_eq!(result["status"], "completed", "{result}");
    assert_eq!(result["output"], json!("finished"));
    let rows = rows(&run.journal());
    let mut text = String::new();
    for p in succeeded_pages(&rows) {
        assert_eq!(
            p["producerCallRef"], inbox["handoff"]["producerCallRef"],
            "{p}"
        );
        text.push_str(p["evidence"]["value"]["text"].as_str().unwrap());
    }
    assert_eq!(text, report());
    assert_eq!(
        deliveries(&rows, &format!("inbox:{id}")),
        vec![json!("pending"), json!("consumed")]
    );
    assert_eq!(
        (run.executions.load(SeqCst), run.formats.load(SeqCst)),
        (1, 1)
    );
    server.close().await;
}

/// 从首枚已提交页恢复:页记录带最初生产者定位,冷开零派发,恢复按 nextOffset
/// 从原不可变字节继续,formatter 恒 1 次。
#[tokio::test]
async fn cold_recovery_resumes_from_the_first_committed_page() {
    let dir = TempDir::new().unwrap();
    let run = Run::default().fixture();
    let (server, s) = run.open(dir.path()).await;
    let done = submit(&s, "tree", "investigate").await;
    assert_eq!(done["status"], "completed", "{done}");
    let original = rows(&run.journal());
    let inbox = values(&original, "inbox:")[0].clone();
    let id = inbox["messageId"].as_str().unwrap().to_owned();
    let page = row_of(&original, |c| {
        c["id"].as_str().is_some_and(|k| k.starts_with("call:"))
            && c["value"]["name"] == "read_artifact"
            && c["value"]["status"] == "succeeded"
    });
    server.close().await;
    let pages = succeeded_pages(&original[..=page]);
    assert_eq!(pages.len(), 1);
    assert_eq!(
        pages[0]["producerCallRef"],
        inbox["handoff"]["producerCallRef"]
    );
    assert_eq!(pages[0]["evidence"]["value"]["done"], json!(false));
    assert!(report().starts_with(pages[0]["evidence"]["value"]["text"].as_str().unwrap()));
    let (server, session, _dir) = replay(&run, &original[..=page], "").await;
    let before = run.requests.load(SeqCst);
    assert_eq!(
        run.requests.load(SeqCst),
        before,
        "cold open dispatches nothing"
    );
    assert!(session.recover().unwrap());
    let result = submit(&session, "tree", "investigate").await;
    assert_eq!(result["status"], "completed", "{result}");
    let rows = rows(&run.journal());
    let mut text = String::new();
    for p in succeeded_pages(&rows) {
        text.push_str(p["evidence"]["value"]["text"].as_str().unwrap());
    }
    assert_eq!(text, report());
    assert_eq!(
        deliveries(&rows, &format!("inbox:{id}")),
        vec![json!("pending"), json!("consumed")]
    );
    assert_eq!(
        (run.executions.load(SeqCst), run.formats.load(SeqCst)),
        (1, 1)
    );
    server.close().await;
}

/// 消费边界重检不可确认:pending 收件保留、检查点 blocked;确认后同一收件续完成。
#[tokio::test]
async fn cold_recovery_blocked_claim_waits_for_confirmation() {
    let dir = TempDir::new().unwrap();
    let run = Run::default().fixture();
    let (server, s) = run.open(dir.path()).await;
    let done = submit(&s, "tree", "investigate").await;
    assert_eq!(done["status"], "completed", "{done}");
    let original = rows(&run.journal());
    let inbox = values(&original, "inbox:")[0].clone();
    let id = inbox["messageId"].as_str().unwrap().to_owned();
    let accepted = row_of(&original, |c| c["id"] == format!("inbox:{id}"));
    server.close().await;
    let (server, session, _dir) = replay(&run, &original[..=accepted], "").await;
    run.unknown.store(true, SeqCst);
    assert!(session.recover().unwrap());
    let blocked = submit(&session, "tree", "investigate").await;
    assert_eq!(blocked["status"], "blocked", "{blocked}");
    assert_eq!(blocked["code"], json!("authorization-unavailable"));
    assert_eq!(
        deliveries(&rows(&run.journal()), &format!("inbox:{id}")),
        vec![json!("pending")]
    );
    run.unknown.store(false, SeqCst);
    assert!(session.recover().unwrap());
    let done = submit(&session, "tree", "investigate").await;
    assert_eq!(done["status"], "completed", "{done}");
    let rows = rows(&run.journal());
    assert_eq!(
        deliveries(&rows, &format!("inbox:{id}")),
        vec![json!("pending"), json!("consumed")]
    );
    assert_eq!(
        (run.executions.load(SeqCst), run.formats.load(SeqCst)),
        (1, 1)
    );
    server.close().await;
}

/// 消费边界重检明确拒绝:交接以 conversation-forbidden 失败并保持未消费,
/// 该引用对新输入不再可寻址,且不发起任何资源问询。
#[tokio::test]
async fn cold_recovery_denied_claim_discards_the_handoff() {
    let dir = TempDir::new().unwrap();
    let run = Run::default().fixture();
    let (server, s) = run.open(dir.path()).await;
    let done = submit(&s, "tree", "investigate").await;
    assert_eq!(done["status"], "completed", "{done}");
    let original = rows(&run.journal());
    let inbox = values(&original, "inbox:")[0].clone();
    let id = inbox["messageId"].as_str().unwrap().to_owned();
    let accepted = row_of(&original, |c| c["id"] == format!("inbox:{id}"));
    server.close().await;
    let (server, session, _dir) = replay(&run, &original[..=accepted], "").await;
    run.revoked.store(true, SeqCst);
    assert!(session.recover().unwrap());
    let result = submit(&session, "tree", "investigate").await;
    assert_eq!(result["status"], "failed", "{result}");
    assert_eq!(result["code"], "conversation-forbidden");
    let after_denial = rows(&run.journal());
    assert_eq!(
        deliveries(&after_denial, &format!("inbox:{id}")),
        vec![json!("pending"), json!("discarded")]
    );
    let terminal = row_of(&after_denial, |c| {
        c["id"] == format!("turn:{}", inbox["targetTurn"].as_str().unwrap())
            && c["value"]["status"] == "failed"
    });
    assert!(
        after_denial[terminal]["changes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["id"] == format!("inbox:{id}") && c["value"]["delivery"] == "discarded")
    );
    run.revoked.store(false, SeqCst);
    let mark = run.accesses.lock().unwrap().len();
    let fork = submit(&session, "fork", "fork").await;
    assert_eq!(fork["status"], "completed", "{fork}");
    let rows = rows(&run.journal());
    let page = tool_calls(&rows, "read_artifact")
        .into_iter()
        .find(|c| c["requestId"] == "fork")
        .expect("fork page");
    assert_eq!(page["error"]["code"], "artifact-not-found", "{page}");
    assert!(
        !run.accesses.lock().unwrap()[mark..]
            .iter()
            .any(|a| a["tool"]["name"] == "resource")
    );
    server.close().await;
}

/// 旧输入树的材料不能中转进新输入树:普通转发按跨树材料拒绝(material-read),
/// 显式交接沿不可达配对 artifact-not-found,均零问询、零收件写入。
#[tokio::test]
async fn a_later_input_tree_cannot_relay_previous_material() {
    for explicit in [false, true] {
        let dir = TempDir::new().unwrap();
        let run = Run::default().fixture();
        let (server, s) = run.open(dir.path()).await;
        let first = submit(&s, "tree", "investigate").await;
        assert_eq!(first["status"], "completed", "{first}");
        *run.later.lock().unwrap() = Some(explicit);
        let mark = run.accesses.lock().unwrap().len();
        let result = submit(&s, "other", "next tree").await;
        assert_eq!(result["status"], "completed", "{result}");
        let rows = rows(&run.journal());
        let send = tool_calls(&rows, "conversation_message")
            .into_iter()
            .find(|c| c["requestId"] == "other")
            .expect("later send");
        assert_eq!(
            send["error"]["code"],
            if explicit {
                json!("artifact-not-found")
            } else {
                json!("conversation-forbidden")
            },
            "{send}"
        );
        if !explicit {
            assert_eq!(
                send["error"]["details"]["constraint"],
                json!("material-read")
            );
        }
        assert_eq!(values(&rows, "inbox:").len(), 1);
        assert!(
            !run.accesses.lock().unwrap()[mark..]
                .iter()
                .any(|a| a["action"] == "execute" && a["tool"]["name"] == "conversation_message")
        );
        server.close().await;
    }
}

/// workflow 调查在完成后仍可经事实面读取交接页,且按 E0 谱系复核原生产者。
#[tokio::test]
async fn investigation_facts_surface_the_handoff_pages() {
    let dir = TempDir::new().unwrap();
    let run = Run {
        workflow: true,
        ..Default::default()
    }
    .fixture();
    let (server, s) = run.open(dir.path()).await;
    let result = submit(&s, "tree", "investigate").await;
    assert_eq!(result["status"], "completed", "{result}");
    let references: Vec<String> = s.activity(Default::default()).unwrap()["conversations"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|entry| entry["investigationRef"].as_str().map(str::to_owned))
        .collect();
    assert!(!references.is_empty());
    let facts = s
        .tool_facts(ToolFactsQuery {
            request_id: "tree",
            investigation_ref: Some(&references[0]),
            ..Default::default()
        })
        .unwrap();
    assert!(
        facts["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["name"] == "read_artifact"),
        "{facts}"
    );
    run.revoked.store(true, SeqCst);
    let error = s
        .tool_facts(ToolFactsQuery {
            request_id: "tree",
            investigation_ref: Some(&references[0]),
            ..Default::default()
        })
        .unwrap_err();
    assert_eq!(error.code, "forbidden");
    run.revoked.store(false, SeqCst);
    server.close().await;
}
