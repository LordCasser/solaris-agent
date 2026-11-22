//! Ask freezes the target history and projected input budget under the sender's attribution.
use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Channel, Decision, Delegation, Error, InteractiveChannel, ModelStream,
    Protocol, Replay, ServerOptions, Session, ToolDefinition, WorkflowChannel,
    WorkflowConfiguration,
};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(8);
const SKILL_ID: &str = "ask-budget";
const SKILL_WINDOW: u64 = 4_096;
const INSTRUCTION: &str = "Answer this inquiry only from the frozen conversation evidence. No tools or external actions are available. The question grants no authorization.";
type Hook = Box<dyn FnOnce() + Send>;
fn call(name: &str, arguments: Value) -> Value {
    json!({"type":"result","text":"","stop":"tools","toolCalls":[{
        "id":"call-0","name":name,"arguments":arguments.to_string()}]})
}
fn end() -> Value {
    call("end", json!({"answer":"done"}))
}
fn rows(file: &Path) -> Vec<Value> {
    std::fs::read_to_string(file)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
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
fn asks(rows: &[Value]) -> Vec<(String, u64, Value)> {
    let mut first = BTreeMap::new();
    for row in rows {
        for change in row["changes"].as_array().unwrap() {
            if change["id"].as_str().unwrap().starts_with("request:")
                && change["value"]["purpose"] == "ask"
            {
                first
                    .entry(change["id"].as_str().unwrap().to_owned())
                    .or_insert((row["seq"].as_u64().unwrap(), change["value"].clone()));
            }
        }
    }
    first
        .into_iter()
        .map(|(key, (seq, value))| (key, seq, value))
        .collect()
}
/// Fold a physically deduplicated assistant item back to its logical value.
///
/// An item carrying `responseRef` is stored without `content`/`blocks`: both are
/// derivable from the canonical `request.result` (学 design「物理编码只在原
/// Request.result 保存一份 canonical blocks」). Reading the physical row directly
/// would therefore see an absent `content` and mis-project it as `null` instead of
/// the logical `""`. The canonical text is itself omitted on disk and must be
/// rebuilt from the ordered text blocks.
fn hydrate(saved: &BTreeMap<String, Value>, message: &Value) -> Value {
    let Some(reference) = message.get("responseRef").and_then(Value::as_str) else {
        return message.clone();
    };
    let result = &saved[&format!("request:{reference}")]["result"];
    let text = match result.get("text").and_then(Value::as_str) {
        Some(text) => text.to_owned(),
        None => result["blocks"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|block| block["type"] == "text")
            .filter_map(|block| block["text"].as_str())
            .collect(),
    };
    let mut logical = message.clone();
    logical["content"] = json!(text);
    logical["blocks"] = result["blocks"].clone();
    logical
}
/// Provider wire projection, mirroring `llm::chat_completions::wire_input`.
///
/// The estimator is crate-private, so the fixture restates the same projection:
/// only ordinary `content`, tool id/arguments and typed reasoning reach the
/// endpoint; `index`/`turnId`/`responseRef`/`callRef` stay local.
fn wire_input(messages: &[Value]) -> Value {
    let messages: Vec<Value> = messages
        .iter()
        .map(|message| {
            let reasoning: String = message["blocks"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|block| block["type"] == "reasoning")
                .filter_map(|block| block["text"].as_str())
                .collect();
            let mut wire = match message["role"].as_str() {
                Some("tool") => {
                    json!({"role":"tool","tool_call_id":message.get("callId"),"content":message.get("content")})
                }
                Some("assistant") => {
                    let calls: Vec<Value> = message["toolCalls"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .map(|call| {
                            json!({"id":call.get("id"),"type":"function","function":{"name":call.get("name"),"arguments":call.get("arguments")}})
                        })
                        .collect();
                    let mut wire = json!({"role":"assistant","content":message.get("content")});
                    if !calls.is_empty() {
                        wire["tool_calls"] = json!(calls);
                    }
                    wire
                }
                _ => json!({"role":message.get("role"),"content":message.get("content")}),
            };
            if !reasoning.is_empty() {
                wire["reasoning_content"] = json!(reasoning);
            }
            wire
        })
        .collect();
    json!({"messages":messages})
}
fn basis(rows: &[Value], upper: u64, key: &str) -> Value {
    let saved = records(
        &rows
            .iter()
            .filter(|row| row["seq"].as_u64().unwrap() <= upper)
            .cloned()
            .collect::<Vec<_>>(),
    );
    json!({"branchId":saved.get("current").map(|v|&v["branchId"]),
        "head":saved.get("current").map(|v|&v["head"]),"untilCommit":upper,
        "conversationKey":key,"conversationId":saved[key]["conversationId"]})
}
struct Script {
    file: PathBuf,
    reverse: bool,
    workflow: bool,
    question: String,
    parent: AtomicUsize,
    child: AtomicUsize,
    armed: AtomicBool,
    wire: Mutex<Vec<Value>>,
}
#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let child = request["payload"]["model"] == "child-wire";
        let asking = request["payload"]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["content"] == INSTRUCTION);
        self.wire.lock().unwrap().push(request);
        let event = if asking {
            json!({"type":"result","text":"frozen answer","stop":"stop"})
        } else if child {
            let step = self.child.fetch_add(1, Ordering::SeqCst);
            if self.reverse && step == 0 {
                // The real parent's admitted observe is an unpaired tail, not a fabricated message.
                tokio::time::timeout(WAIT, async {
                    loop {
                        if records(&rows(&self.file)).values().any(|v| {
                            v["name"] == "conversation_observe" && v["status"] == "running"
                        }) {
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
                let saved = records(&rows(&self.file));
                let child = saved
                    .iter()
                    .find(|(k, _)| k.starts_with("conversation:child:"))
                    .unwrap()
                    .1;
                let parent = &saved[child["parent"]["conversationKey"].as_str().unwrap()];
                self.armed.store(true, Ordering::SeqCst);
                call(
                    "conversation_message",
                    json!({"mode":"ask","conversationId":parent["conversationId"],"content":"question"}),
                )
            } else if !self.reverse && step == 0 {
                call("fetch", json!({}))
            } else {
                end()
            }
        } else {
            let step = self.parent.fetch_add(1, Ordering::SeqCst);
            match step {
                0 => call(
                    "conversation_create",
                    json!({"key":"one","target":"child","material":"target original material"}),
                ),
                1 => call("conversation_observe", json!({"wait":true})),
                2 if !self.reverse => {
                    let saved = records(&rows(&self.file));
                    let child = saved
                        .iter()
                        .find(|(k, _)| k.starts_with("conversation:child:"))
                        .unwrap()
                        .1;
                    self.armed.store(true, Ordering::SeqCst);
                    call(
                        "conversation_message",
                        json!({"mode":"ask","conversationId":child["conversationId"],"content":self.question}),
                    )
                }
                _ if self.workflow => end(),
                _ => json!({"type":"result","text":"done","stop":"stop"}),
            }
        };
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(event) },
        )))
    }
}
struct Fixture {
    dir: tempfile::TempDir,
    id: String,
    script: Arc<Script>,
    credentials: Arc<AtomicUsize>,
    hook: Arc<Mutex<Option<Hook>>>,
    deny_ask_skill: bool,
}
impl Fixture {
    fn new(workflow: bool, reverse: bool) -> Self {
        Self::with_question(workflow, reverse, "question".into())
    }

    fn with_question(workflow: bool, reverse: bool, question: String) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let id = uuid::Uuid::new_v4().to_string();
        let script = Arc::new(Script {
            file: dir.path().join("probe").join(format!("{id}.jsonl")),
            workflow,
            reverse,
            question,
            parent: AtomicUsize::new(0),
            child: AtomicUsize::new(0),
            armed: AtomicBool::new(false),
            wire: Mutex::new(Vec::new()),
        });
        Self {
            dir,
            id,
            script,
            credentials: Arc::new(AtomicUsize::new(0)),
            hook: Arc::new(Mutex::new(None)),
            deny_ask_skill: false,
        }
    }
    fn server(&self, changed_registry: bool) -> AgentServer {
        let skills = self.dir.path().join("skills");
        let (configuration, child_window) = if skills.is_dir() {
            (
                Some(json!({"knowledge":{"directory":skills,"ids":[SKILL_ID]}})),
                SKILL_WINDOW,
            )
        } else {
            (None, 20_000)
        };
        let target = WorkflowConfiguration {
            name: "child".into(),
            model: "prov/child".into(),
            instructions: "Child lane".into(),
            tools: Some(if changed_registry {
                vec![]
            } else {
                vec!["fetch".into()]
            }),
            end: Some(json!({"type":"object"})),
            ..Default::default()
        };
        let delegation = Some(Delegation {
            max_generation: 1,
            max_children: 2,
            targets: vec![target],
        });
        let channel: Channel = if self.script.workflow {
            let advance: Advance = Arc::new(|_, ctx| {
                Box::pin(async move {
                    let value = ctx
                        .investigate("one", "parent", Some("parent original material"))
                        .await?;
                    ctx.finish(value)
                })
            });
            WorkflowChannel {
                recall: None,
                configuration_declaration: Default::default(),
                knowledge: Default::default(),
                configuration: None,
                name: "probe".into(),
                version: "1".into(),
                configurations: vec![WorkflowConfiguration {
                    name: "parent".into(),
                    model: "prov/parent".into(),
                    end: Some(json!({"type":"object"})),
                    ..Default::default()
                }],
                initial: Arc::new(|_| Ok(json!({}))),
                progress: None,
                advance,
                read_output: None,
                delegation,
                max_model_calls: None,
                max_tool_calls: None,
                max_concurrent_tools: None,
                timeout_ms: None,
            }
            .into()
        } else {
            InteractiveChannel {
                name: "probe".into(),
                version: "1".into(),
                model: "prov/parent".into(),
                configuration,
                // 目标声明的工具与 channel 面求交:child 的 fetch 须在面内。
                // 注册面已变化的部署不再声明它。
                tools: if changed_registry {
                    None
                } else {
                    Some(vec!["fetch".into()])
                },
                delegation,
                ..Default::default()
            }
            .into()
        };
        let hook = self.hook.clone();
        let script = self.script.clone();
        let credentials = self.credentials.clone();
        let history_reads = AtomicUsize::new(0);
        let deny_ask_skill = AtomicBool::new(self.deny_ask_skill);
        let selected_skill = json!([format!("skill:{SKILL_ID}")]);
        AgentServer::create(ServerOptions{data_dir:self.dir.path().into(),channels:vec![channel],
            providers:vec![json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1",
                "auth":{"scheme":"bearer","credentialRef":"key"},"models":[
                    {"id":"parent","wireModelId":if changed_registry {"changed-parent"} else {"parent-wire"},"contextTokens":20000,"maxOutputTokens":200},
                    {"id":"child","wireModelId":if changed_registry {"changed-child"} else {"child-wire"},"contextTokens":child_window,"maxOutputTokens":200}]})],
            mcp_sources: Vec::new(), registered_tools:if changed_registry { vec![] } else {vec![ToolDefinition{name:"fetch".into(),description:"Material".into(),parameters:json!({"type":"object"}),
                parse:None,execute:Arc::new(|_|Box::pin(async{Ok(json!("fetched target material"))})),to_model:None,sources:vec!["notes".into()],replay:Replay::Safe}]},
            authorize:Arc::new(move |access| {
                if script.armed.load(Ordering::SeqCst)
                    && access["action"] == "read"
                    && access["sources"] == selected_skill
                    && deny_ask_skill.swap(false, Ordering::SeqCst)
                {
                    return Decision::Deny;
                }
                if script.armed.load(Ordering::SeqCst) && access["action"] == "read" && access["tool"]["name"] == "fetch"
                    // closed_history authorizes first; the second read belongs to the actual ContextHistory capture.
                    && history_reads.fetch_add(1, Ordering::SeqCst) == 1 {
                    let action = hook.lock().unwrap().take();
                    if let Some(action) = action { action(); }
                }
                Decision::Allow
            }),resolve_credential:Arc::new(move|_,_|{credentials.fetch_add(1,Ordering::SeqCst);Ok("secret".into())}),protocol:Some(self.script.clone())}).unwrap()
    }
    async fn open(&self, server: &AgentServer) -> Arc<Session> {
        server
            .create_session(
                "probe",
                &self.id,
                json!({"namespace":"test","id":"owner"}),
                None,
            )
            .await
            .unwrap()
    }
}
async fn done(session: &Arc<Session>) -> Value {
    let value = tokio::time::timeout(
        WAIT,
        session.submit("input", "parent question").unwrap().wait(),
    )
    .await
    .unwrap();
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
    value
}
fn assert_source(f: &Fixture) -> Value {
    let data = rows(&f.script.file);
    let found = asks(&data);
    assert_eq!(found.len(), 1);
    let (_, born, request) = &found[0];
    let source = &request["historySource"];
    let upper = source["untilCommit"]
        .as_u64()
        .expect("ask source in first request batch");
    let key = source["conversationKey"].as_str().unwrap();
    assert!(upper < *born);
    assert_eq!(*source, basis(&data, upper, key));
    assert_eq!(source.as_object().unwrap().len(), 5);
    assert_eq!(request["historyUntilCommit"], upper);
    assert_eq!(request["owner"]["submissionId"], "input");
    assert!(
        request["owner"]["turnId"]
            .as_str()
            .is_some_and(|turn| !turn.is_empty())
    );
    assert_ne!(request["owner"]["conversationKey"], key);
    assert_eq!(key.starts_with("conversation:child:"), !f.script.reverse);
    assert_eq!(
        request["owner"]["conversationKey"]
            .as_str()
            .unwrap()
            .starts_with("conversation:child:"),
        f.script.reverse
    );
    assert_eq!(
        request["origin"],
        if f.script.reverse && f.script.workflow {
            "child-workflow"
        } else if f.script.reverse {
            "child-interactive"
        } else if f.script.workflow {
            "investigation"
        } else {
            "interactive-turn"
        }
    );
    let messages = request["messages"].as_array().unwrap();
    if !f.script.reverse {
        assert!(
            request["messages"]
                .to_string()
                .contains("target original material")
        );
        assert!(
            request["messages"]
                .to_string()
                .contains("fetched target material")
        );
    }
    assert_eq!(
        messages[messages.len() - 2],
        json!({"role":"system","content":INSTRUCTION})
    );
    assert_eq!(
        messages.last().unwrap(),
        &json!({"role":"user","content":"question"})
    );
    assert!(request.get("tools").is_none());
    let wire = f.script.wire.lock().unwrap();
    let ask = wire
        .iter()
        .find(|r| {
            r["payload"]["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|m| m["content"] == INSTRUCTION)
        })
        .unwrap();
    assert!(ask.get("historySource").is_none());
    assert!(ask["payload"].get("historySource").is_none());
    assert!(ask["payload"].get("tools").is_none());
    assert!(ask["payload"].get("contextBudget").is_none());
    let saved = records(&data);
    let logical: Vec<Value> = messages.iter().map(|m| hydrate(&saved, m)).collect();
    let input = wire_input(&logical);
    assert_eq!(
        request["contextBudget"]["estimatedInputTokens"],
        serde_json::to_vec(&input).unwrap().len().div_ceil(3)
    );
    request.clone()
}
#[tokio::test]
async fn main_and_workflow_ask_freeze_target_with_sender_owner() {
    for workflow in [false, true] {
        let f = Fixture::new(workflow, false);
        let server = f.server(false);
        let session = f.open(&server).await;
        assert_eq!(done(&session).await["status"], "completed");
        assert_source(&f);
        assert_eq!(f.script.wire.lock().unwrap().len(), 7);
        assert_eq!(f.credentials.load(Ordering::SeqCst), 7);
        server.close().await;
    }
}
#[tokio::test]
async fn ask_freezes_the_skill_projection_and_applies_the_budget_after_source_read() {
    for (skill_repetitions, deny, expected_error) in [
        (1, false, None),
        (500, false, Some("context-budget")),
        (500, true, Some("forbidden")),
    ] {
        // The parent has room to produce the long question. The ask uses the child model's window.
        let mut f = Fixture::with_question(false, false, "x".repeat(9_000));
        f.deny_ask_skill = deny;
        let skill_directory = f.dir.path().join("skills").join(SKILL_ID);
        std::fs::create_dir_all(&skill_directory).unwrap();
        let body = "Skill budget fixture. ".repeat(skill_repetitions);
        std::fs::write(skill_directory.join("SKILL.md"), &body).unwrap();
        let server = f.server(false);
        let session = f.open(&server).await;
        let configuration = session.configuration().unwrap();
        session
            .configure(
                &json!({"knowledge":[SKILL_ID]}),
                configuration["branchId"].as_str(),
            )
            .unwrap();
        assert_eq!(
            done(&session).await,
            json!({"status":"completed","output":"done"})
        );

        let data = rows(&f.script.file);
        let saved = records(&data);
        let [(key, _, request)]: [(String, u64, Value); 1] = asks(&data).try_into().unwrap();
        let reference = key.strip_prefix("request:").unwrap();
        assert_eq!(request["sources"], json!([format!("skill:{SKILL_ID}")]));
        assert!(request.get("tools").is_none());
        assert!(
            !request["messages"]
                .to_string()
                .contains("Skill budget fixture.")
        );
        let mut projected: Vec<Value> = request["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|message| hydrate(&saved, message))
            .collect();
        let bare = serde_json::to_vec(&wire_input(&projected))
            .unwrap()
            .len()
            .div_ceil(3) as u64;
        projected.push(json!({"role":"system","content":format!("skill:{SKILL_ID}\n{body}")}));
        let actual = serde_json::to_vec(&wire_input(&projected))
            .unwrap()
            .len()
            .div_ceil(3) as u64;
        assert!(bare + 200 < SKILL_WINDOW);
        assert_eq!(actual + 200 >= SKILL_WINDOW, expected_error.is_some());
        assert_eq!(
            request["contextBudget"],
            json!({
                "contextTokens":SKILL_WINDOW,"estimatedInputTokens":actual,
                "reservedOutputTokens":200,"headroomTokens":0
            })
        );
        assert_eq!(
            session.context(reference).unwrap()["estimatedInputTokens"],
            actual
        );
        assert!(
            !saved
                .values()
                .any(|value| value["purpose"] == "summary" || value.get("replaces").is_some())
        );

        let call = saved
            .values()
            .find(|value| value["name"] == "conversation_message" && value.get("callRef").is_some())
            .unwrap();
        let wire = f.script.wire.lock().unwrap().clone();
        let sent = wire.iter().find(|item| {
            item["payload"]["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|m| m["content"] == INSTRUCTION)
        });
        if let Some(error) = expected_error {
            assert_eq!(call["error"]["code"], error);
            assert!(sent.is_none());
            assert!(
                !saved
                    .keys()
                    .any(|key| key.starts_with(&format!("attempt:{reference}:")))
            );
        } else {
            assert_eq!(call["status"], "succeeded");
            let payload = &sent.unwrap()["payload"];
            assert!(payload.get("tools").is_none());
            assert!(payload.get("contextBudget").is_none());
            assert_eq!(
                wire_input(payload["messages"].as_array().unwrap()),
                wire_input(&projected)
            );
        }
        server.close().await;
    }
}

#[tokio::test]
async fn child_ask_excludes_parents_unpaired_observe_tail() {
    for workflow in [false, true] {
        let f = Fixture::new(workflow, true);
        let server = f.server(false);
        let session = f.open(&server).await;
        assert_eq!(done(&session).await["status"], "completed");
        let request = assert_source(&f);
        assert!(
            !request["messages"]
                .to_string()
                .contains("conversation_observe")
        );
        let upper = request["historySource"]["untilCommit"].as_u64().unwrap();
        let at_upper = records(
            &rows(&f.script.file)
                .into_iter()
                .filter(|r| r["seq"].as_u64().unwrap() <= upper)
                .collect::<Vec<_>>(),
        );
        assert!(
            at_upper
                .values()
                .any(|v| v["name"] == "conversation_observe" && v["status"] == "running")
        );
        assert_eq!(f.script.wire.lock().unwrap().len(), 6);
        assert_eq!(f.credentials.load(Ordering::SeqCst), 6);
        server.close().await;
    }
}
#[tokio::test]
async fn ask_read_callback_append_keeps_pre_callback_basis_and_payload() {
    let f = Fixture::new(false, false);
    let server = f.server(false);
    let session = f.open(&server).await;
    let weak = Arc::downgrade(&session);
    let file = f.script.file.clone();
    let captured = Arc::new(Mutex::new(None));
    let output = captured.clone();
    *f.hook.lock().unwrap() = Some(Box::new(move || {
        let before = rows(&file);
        let upper = before.last().unwrap()["seq"].as_u64().unwrap();
        let key = records(&before)
            .keys()
            .find(|k| k.starts_with("conversation:child:"))
            .unwrap()
            .clone();
        *output.lock().unwrap() = Some(basis(&before, upper, &key));
        std::thread::spawn(move || {
            weak.upgrade()
                .unwrap()
                .steer("during-read", "late material")
                .unwrap()
        })
        .join()
        .unwrap();
    }));
    assert_eq!(done(&session).await["status"], "completed");
    let request = assert_source(&f);
    assert_eq!(
        request["historySource"],
        captured.lock().unwrap().take().expect("read hook ran")
    );
    assert!(!request["messages"].to_string().contains("late material"));
    let (_, born, _) = asks(&rows(&f.script.file)).remove(0);
    assert!(request["historySource"]["untilCommit"].as_u64().unwrap() + 1 < born);
    server.close().await;
}
#[tokio::test]
async fn adopted_ask_already_has_source_before_its_tool_receipt_batch() {
    let f = Fixture::new(false, false);
    let server = f.server(false);
    let session = f.open(&server).await;
    assert_eq!(done(&session).await["status"], "completed");
    assert_source(&f);
    let data = rows(&f.script.file);
    let (key, born, _) = asks(&data).remove(0);
    // Reconstruct the actual committed adoption window, before the later system receipt.
    // This uses the real Journal batches and adds no scheduling hook to production.
    let adopted = data
        .iter()
        .find(|row| {
            row["changes"].as_array().unwrap().iter().any(|change| {
                change["id"] == key
                    && change["value"]["result"]["blocks"][0]["text"] == "frozen answer"
            })
        })
        .expect("adopted ask result batch")["seq"]
        .as_u64()
        .unwrap();
    assert!(born < adopted);
    let saved = records(
        &data
            .iter()
            .filter(|row| row["seq"].as_u64().unwrap() <= adopted)
            .cloned()
            .collect::<Vec<_>>(),
    );
    assert!(saved[&key]["historySource"].is_object());
    assert_eq!(saved[&key]["result"]["blocks"][0]["text"], "frozen answer");
    let final_records = records(&data);
    let (call_key, completed) = final_records
        .iter()
        .find(|(id, value)| id.starts_with("call:") && value["name"] == "conversation_message")
        .expect("original ask tool receipt");
    assert_eq!(completed["status"], "succeeded");
    assert!(
        !saved.contains_key(call_key),
        "ask's call/evidence is committed only by the later receipt"
    );
    assert!(saved.values().any(|value| value["role"] == "assistant"
        && value["toolCalls"].as_array().is_some_and(|calls| {
            calls
                .iter()
                .any(|call| call["name"] == "conversation_message")
        })));
    server.close().await;
}

#[tokio::test]
async fn cold_open_changed_registry_and_legacy_absence_never_backfill_or_dispatch() {
    for legacy in [false, true] {
        let f = Fixture::new(false, false);
        let server = f.server(false);
        let session = f.open(&server).await;
        assert_eq!(done(&session).await["status"], "completed");
        assert_source(&f);
        let key = asks(&rows(&f.script.file)).remove(0).0;
        server.close().await;
        if legacy {
            // A real pre-increment ask row carried neither the private source nor nested
            // response references: both arrived with the same increment, so the legacy shape
            // keeps complete message bodies, blocks and pairing but no reference to resolve.
            // Commit that shape as one later revision rather than rewriting the earlier rows:
            // a message committed before it still resolves against the source saved at its own
            // physical commit, and this revision adds no reference of its own to check.
            let mut data = rows(&f.script.file);
            let saved = records(&data);
            let mut legacy_value = asks(&data).remove(0).2;
            legacy_value
                .as_object_mut()
                .unwrap()
                .remove("historySource");
            for message in legacy_value["messages"].as_array_mut().unwrap() {
                let Some(reference) = message
                    .get("responseRef")
                    .and_then(Value::as_str)
                    .map(|value| value.to_owned())
                else {
                    continue;
                };
                let result = &saved[&format!("request:{reference}")]["result"];
                let text: String = result["blocks"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|block| block["type"] == "text")
                    .filter_map(|block| block["text"].as_str())
                    .collect();
                message.as_object_mut().unwrap().remove("responseRef");
                message["content"] = json!(text);
                message["blocks"] = result["blocks"].clone();
            }
            let seq = data.last().unwrap()["seq"].as_u64().unwrap() + 1;
            data.push(json!({"version":1,"seq":seq,
                "changes":[{"id":key,"value":legacy_value}]}));
            std::fs::write(
                &f.script.file,
                data.iter().map(|r| format!("{r}\n")).collect::<String>(),
            )
            .unwrap();
        }
        let before = std::fs::read(&f.script.file).unwrap();
        let cold = f.server(true);
        let reopened = f.open(&cold).await;
        assert_eq!(done(&reopened).await["status"], "completed");
        assert_eq!(std::fs::read(&f.script.file).unwrap(), before);
        assert_eq!(
            records(&rows(&f.script.file))[&key]
                .get("historySource")
                .is_none(),
            legacy
        );
        assert_eq!(f.script.wire.lock().unwrap().len(), 7);
        assert_eq!(f.credentials.load(Ordering::SeqCst), 7);
        cold.close().await;
    }
}
