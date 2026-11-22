//! S5 main-step steer claim through real public Session APIs.

use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, CancelOptions, Channel, Clock, Decision, Delegation, Error,
    InteractiveChannel, MessageQuery, ModelStream, Protocol, Replay, ServerOptions, Session,
    Submission, ToolDefinition, WorkflowConfiguration, define_interactive_channel, define_tool,
    use_clock,
};
use tokio::sync::Notify;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(5);
// Clock is process-wide; all cases share this guard when a case installs it.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}
impl Gate {
    async fn entered(&self) {
        tokio::time::timeout(WAIT, self.entered.notified())
            .await
            .expect("model did not start");
    }
}

struct Step {
    gate: Option<Arc<Gate>>,
    result: Value,
}
fn answer(text: &str) -> Step {
    Step {
        gate: None,
        result: json!({"type":"result", "text":text, "stop":"stop"}),
    }
}
fn held(gate: &Arc<Gate>, text: &str) -> Step {
    Step {
        gate: Some(Arc::clone(gate)),
        ..answer(text)
    }
}

struct Script {
    steps: Mutex<VecDeque<Step>>,
    requests: Mutex<Vec<Value>>,
}
impl Script {
    fn new(steps: Vec<Step>) -> Arc<Self> {
        Arc::new(Self {
            steps: Mutex::new(steps.into()),
            requests: Mutex::new(Vec::new()),
        })
    }
    fn calls(&self) -> usize {
        self.requests.lock().unwrap().len()
    }
}
#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.requests.lock().unwrap().push(request);
        let step = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected model call");
        Ok(Box::pin(futures_util::stream::once(async move {
            if let Some(gate) = step.gate {
                gate.entered.notify_one();
                tokio::time::timeout(WAIT, gate.release.notified())
                    .await
                    .expect("model release timed out");
            }
            Ok(step.result)
        })))
    }
}
fn chat() -> InteractiveChannel {
    InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "chat".into(),
        ..Default::default()
    }
}
fn server(path: &Path, script: &Arc<Script>) -> AgentServer {
    configured(path, script, chat(), vec![], Arc::new(|_| Decision::Allow))
}
fn configured(
    path: &Path,
    script: &Arc<impl Protocol + 'static>,
    channel: InteractiveChannel,
    tools: Vec<ToolDefinition>,
    authorize: Authorize,
) -> AgentServer {
    let channel: Channel = define_interactive_channel(channel).unwrap().into();
    AgentServer::create(ServerOptions {
        data_dir: path.to_path_buf(), channels: vec![channel], mcp_sources: Vec::new(), registered_tools: tools,
        providers: vec![json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"text","contextTokens":8192,"maxOutputTokens":512}]})],
        authorize, resolve_credential: Arc::new(|_,_| Ok("secret".into())), protocol: Some(Arc::clone(script) as Arc<dyn Protocol>),
    }).unwrap()
}
async fn open(owner: &AgentServer, id: &str) -> Arc<Session> {
    owner
        .create_session("chat", id, json!({"namespace":"test","id":"alice"}), None)
        .await
        .unwrap()
}
async fn settled(submission: &Submission) -> Value {
    tokio::time::timeout(WAIT, submission.wait())
        .await
        .expect("submission did not settle")
}
async fn close(owner: AgentServer) {
    tokio::time::timeout(WAIT, owner.close())
        .await
        .expect("close timed out");
}
fn rows(path: &Path, id: &str) -> Vec<Value> {
    std::fs::read_to_string(path.join("chat").join(format!("{id}.jsonl")))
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
                change["id"].as_str().unwrap().to_owned(),
                change["value"].clone(),
            )
        })
        .collect()
}

#[tokio::test]
async fn a_held_answer_and_steer_share_the_original_turn_and_result() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let gate = Arc::new(Gate::default());
    let script = Script::new(vec![
        held(&gate, "stale candidate"),
        answer("shared answer"),
    ]);
    let owner = server(directory.path(), &script);
    let session = open(&owner, &id).await;
    let original = session.submit("owner", "original question").unwrap();
    gate.entered().await;
    let before = records(&rows(directory.path(), &id));
    let turn = before["input:owner"]["turnId"].as_str().unwrap();
    let steer = session.steer("steer", "new instruction").unwrap();
    let admitted = records(&rows(directory.path(), &id))["input:steer"].clone();
    assert_eq!(admitted["status"], "queued");
    assert!(admitted.get("turnId").is_none());
    gate.release.notify_one();
    let expected = json!({"status":"completed","output":"shared answer"});
    assert_eq!(settled(&original).await, expected);
    assert_eq!(settled(&steer).await, expected);
    assert_eq!(script.calls(), 2);
    let committed_rows = rows(directory.path(), &id);
    let committed = records(&committed_rows);
    assert_eq!(committed["input:steer"]["turnId"], turn);
    assert_eq!(committed["input:steer"]["delivery"], "claimed");
    assert_eq!(committed["input:steer"]["status"], "accepted");
    assert_eq!(
        committed["input:steer"]["acceptedAt"],
        admitted["acceptedAt"]
    );
    assert_eq!(committed[&format!("turn:{turn}")]["requestId"], "owner");
    assert_eq!(
        committed
            .keys()
            .filter(|id| id.starts_with("turn:"))
            .count(),
        1
    );
    assert!(committed_rows.iter().any(|row| {
        let changes = row["changes"].as_array().unwrap();
        changes
            .iter()
            .any(|change| change["id"] == "input:steer" && change["value"]["delivery"] == "claimed")
            && changes.iter().any(|change| {
                change["value"]["role"] == "user" && change["value"]["content"] == "new instruction"
            })
            && changes
                .iter()
                .any(|change| change["id"] == "conversation:main")
    }));
    let page = session.messages(MessageQuery::default()).unwrap();
    let texts: Vec<_> = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|message| message["content"].as_str())
        .collect();
    assert_eq!(
        texts,
        ["original question", "new instruction", "shared answer"]
    );
    for (request_id, frozen) in &before {
        if request_id.starts_with("request:") {
            assert!(
                frozen.get("result").is_none(),
                "the first request was frozen while pending"
            );
            let mut committed_request = committed[request_id].clone();
            let adopted_result = committed_request
                .as_object_mut()
                .unwrap()
                .remove("result")
                .unwrap();
            assert_eq!(
                &committed_request, frozen,
                "frozen request metadata remains unchanged"
            );
            assert_eq!(
                adopted_result,
                json!({"stop":"stop","blocks":[{"type":"text","text":"stale candidate"}]})
            );
            let request_ref = request_id.strip_prefix("request:").unwrap();
            let attempt_id = format!("attempt:{request_ref}:1");
            assert_eq!(committed[&attempt_id]["number"], 1);
            assert_eq!(committed[&attempt_id]["status"], "succeeded");
            assert_eq!(committed[&attempt_id]["stop"], "stop");
            assert_eq!(committed[&attempt_id]["responseRef"], request_ref);
            assert!(
                committed_rows.iter().any(|row| {
                    let changes = row["changes"].as_array().unwrap();
                    changes.iter().any(|change| {
                        change["id"].as_str() == Some(request_id.as_str())
                            && change["value"]["result"] == adopted_result
                    }) && changes.iter().any(|change| {
                        change["id"].as_str() == Some(attempt_id.as_str())
                            && change["value"]["number"] == 1
                            && change["value"]["status"] == "succeeded"
                            && change["value"]["stop"] == "stop"
                            && change["value"]["responseRef"] == request_ref
                    })
                }),
                "adopted request result and succeeded attempt share a revision batch"
            );
        }
    }
    assert!(
        script.requests.lock().unwrap()[1]["payload"]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| message["content"] == "new instruction")
    );
    close(owner).await;
}

fn tool_call(id: &str, name: &str, arguments: Value) -> Value {
    json!({"id":id,"name":name,"arguments":arguments.to_string()})
}
fn tools(calls: Vec<Value>, gate: Option<Arc<Gate>>) -> Step {
    Step {
        gate,
        result: json!({"type":"result","text":"","stop":"tools","toolCalls":calls}),
    }
}
fn echo(gate: Option<Arc<Gate>>, executed: &Arc<AtomicUsize>) -> ToolDefinition {
    let executed = Arc::clone(executed);
    define_tool(ToolDefinition {
        name: "echo".into(),
        description: "Echo".into(),
        parameters: json!({"type":"object"}),
        parse: None,
        execute: Arc::new(move |context| {
            let gate = gate.clone();
            let executed = Arc::clone(&executed);
            Box::pin(async move {
                executed.fetch_add(1, Ordering::SeqCst);
                if let Some(gate) = gate {
                    gate.entered.notify_one();
                    tokio::time::timeout(WAIT, gate.release.notified())
                        .await
                        .expect("tool release timed out");
                }
                Ok(context["arguments"].clone())
            })
        }),
        to_model: None,
        sources: vec!["test".into()],
        replay: Replay::Safe,
    })
    .unwrap()
}
fn page(session: &Session) -> Vec<Value> {
    session.messages(MessageQuery::default()).unwrap()["messages"]
        .as_array()
        .unwrap()
        .clone()
}

#[tokio::test]
async fn a_pending_standalone_end_is_paired_before_ordered_steer_and_does_not_reset_tool_budget() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let gate = Arc::new(Gate::default());
    let executed = Arc::new(AtomicUsize::new(0));
    let script = Script::new(vec![
        tools(
            vec![tool_call("end-1", "end", json!({"stale":true}))],
            Some(Arc::clone(&gate)),
        ),
        tools(vec![tool_call("echo-2", "echo", json!({"n":2}))], None),
    ]);
    let mut channel = chat();
    channel.tools = Some(vec!["echo".into()]);
    channel.max_tool_calls = Some(1);
    let owner = configured(
        directory.path(),
        &script,
        channel,
        vec![echo(None, &executed)],
        Arc::new(|_| Decision::Allow),
    );
    let session = open(&owner, &id).await;
    let original = session.submit("owner", "question").unwrap();
    gate.entered().await;
    let first = session.steer("z-first", "first steer").unwrap();
    let second = session.steer("a-second", "second steer").unwrap();
    gate.release.notify_one();
    let expected = json!({"status":"failed","code":"tool-limit"});
    assert_eq!(settled(&original).await, expected);
    assert_eq!(settled(&first).await, expected);
    assert_eq!(settled(&second).await, expected);
    assert_eq!(
        executed.load(Ordering::SeqCst),
        0,
        "old end must still spend the original turn's tool budget"
    );
    let messages = page(&session);
    assert_eq!(
        messages
            .iter()
            .map(|m| m["role"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["user", "assistant", "tool", "user", "user"]
    );
    assert_eq!(messages[2]["callId"], "end-1");
    assert_eq!(messages[3]["content"], "first steer");
    assert_eq!(messages[4]["content"], "second steer");
    for pair in messages.windows(2) {
        assert!(pair[0]["index"].as_u64().unwrap() < pair[1]["index"].as_u64().unwrap());
    }
    let committed_rows = rows(directory.path(), &id);
    let committed = records(&committed_rows);
    assert_eq!(
        committed
            .keys()
            .filter(|id| id.starts_with("turn:"))
            .count(),
        1
    );
    let claim = committed_rows
        .iter()
        .find(|row| {
            row["changes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c["id"] == "input:z-first" && c["value"]["delivery"] == "claimed")
        })
        .unwrap();
    assert!(
        claim["changes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["id"] == "input:a-second" && c["value"]["delivery"] == "claimed")
    );
    let tool_seq = committed_rows
        .iter()
        .find(|row| {
            row["changes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c["value"]["role"] == "tool" && c["value"]["callId"] == "end-1")
        })
        .unwrap()["seq"]
        .as_u64()
        .unwrap();
    assert!(
        tool_seq < claim["seq"].as_u64().unwrap(),
        "rejected end is paired before the ordered steer claim"
    );
    assert!(
        claim["changes"]
            .as_array()
            .unwrap()
            .iter()
            .all(|c| { !(c["value"]["role"] == "tool" && c["value"]["callId"] == "end-1") })
    );
    let requests = script.requests.lock().unwrap();
    let next = requests[1]["payload"]["messages"].as_array().unwrap();
    assert_eq!(next[next.len() - 3]["role"], "tool");
    assert_eq!(next[next.len() - 2]["content"], "first steer");
    assert_eq!(next[next.len() - 1]["content"], "second steer");
    drop(requests);
    close(owner).await;
}

#[tokio::test]
async fn steer_waits_for_the_fixed_tool_batch_and_claims_all_inputs_once_in_original_order() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let gate = Arc::new(Gate::default());
    let executed = Arc::new(AtomicUsize::new(0));
    let script = Script::new(vec![
        tools(
            vec![
                tool_call("one", "echo", json!({"n":1})),
                tool_call("two", "echo", json!({"n":2})),
            ],
            None,
        ),
        answer("shared"),
    ]);
    let mut channel = chat();
    channel.tools = Some(vec!["echo".into()]);
    channel.max_concurrent_tools = Some(2);
    let owner = configured(
        directory.path(),
        &script,
        channel,
        vec![echo(Some(Arc::clone(&gate)), &executed)],
        Arc::new(|_| Decision::Allow),
    );
    let session = open(&owner, &id).await;
    let original = session.submit("owner", "question").unwrap();
    gate.entered().await;
    let first = session.steer("z", "first").unwrap();
    let second = session.steer("a", "second").unwrap();
    assert_eq!(
        records(&rows(directory.path(), &id))["input:z"]["delivery"],
        "next-step"
    );
    assert_eq!(script.calls(), 1);
    assert_eq!(page(&session).len(), 2);
    gate.release.notify_waiters();
    gate.release.notify_one();
    let expected = json!({"status":"completed","output":"shared"});
    assert_eq!(settled(&original).await, expected);
    assert_eq!(settled(&first).await, expected);
    assert_eq!(settled(&second).await, expected);
    assert_eq!(executed.load(Ordering::SeqCst), 2);
    assert_eq!(script.calls(), 2);
    let messages = page(&session);
    assert_eq!(
        messages
            .iter()
            .map(|m| m["role"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "user",
            "assistant",
            "tool",
            "tool",
            "user",
            "user",
            "assistant"
        ]
    );
    assert_eq!(messages[2]["callId"], "one");
    assert_eq!(messages[3]["callId"], "two");
    assert_eq!(messages[4]["content"], "first");
    assert_eq!(messages[5]["content"], "second");
    close(owner).await;
}

#[tokio::test]
async fn claimed_inputs_share_blocked_and_cancelled_results_and_cold_open_never_reclaims() {
    let _serial = SERIAL.lock().await;
    for blocked in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let id = Uuid::new_v4().to_string();
        let first_gate = Arc::new(Gate::default());
        let second_gate = Arc::new(Gate::default());
        let script = Script::new(vec![held(&first_gate, "old"), held(&second_gate, "new")]);
        let execute = Arc::new(AtomicUsize::new(0));
        let checked = Arc::clone(&execute);
        let authorize: Authorize = Arc::new(move |access| {
            if access["action"] == "execute"
                && checked.fetch_add(usize::from(access["action"] == "execute"), Ordering::SeqCst)
                    > 0
                && blocked
            {
                Decision::Unknown
            } else {
                Decision::Allow
            }
        });
        let owner = configured(directory.path(), &script, chat(), vec![], authorize);
        let session = open(&owner, &id).await;
        let original = session.submit("owner", "question").unwrap();
        first_gate.entered().await;
        let steer = session.steer("member", "steer").unwrap();
        first_gate.release.notify_one();
        if blocked {
            let expected = json!({"status":"blocked","code":"authorization-unavailable"});
            assert_eq!(settled(&original).await, expected);
            assert_eq!(settled(&steer).await, expected);
            let turn = records(&rows(directory.path(), &id))["input:member"]["turnId"]
                .as_str()
                .unwrap()
                .to_owned();
            session
                .cancel_turn(&turn, CancelOptions::default())
                .await
                .unwrap();
            assert_eq!(settled(&original).await["status"], "cancelled");
            assert_eq!(settled(&steer).await["status"], "cancelled");
        } else {
            second_gate.entered().await;
        }
        let before = records(&rows(directory.path(), &id));
        let count = script.calls();
        assert_eq!(before["input:member"]["delivery"], "claimed");
        close(owner).await;
        let owner = server(directory.path(), &script);
        let session = open(&owner, &id).await;
        let replay = session.steer("member", "").unwrap();
        assert_eq!(script.calls(), count);
        assert_eq!(
            records(&rows(directory.path(), &id))["input:member"],
            before["input:member"]
        );
        assert_eq!(
            page(&session)
                .iter()
                .filter(|m| m["content"] == "steer")
                .count(),
            1
        );
        if !blocked {
            let turn = before["input:member"]["turnId"].as_str().unwrap();
            let original = session.submit("owner", "").unwrap();
            session
                .cancel_turn(turn, CancelOptions::default())
                .await
                .unwrap();
            assert_eq!(settled(&replay).await["status"], "cancelled");
            assert_eq!(settled(&original).await["status"], "cancelled");
            assert_eq!(
                records(&rows(directory.path(), &id))["stop"]["requestId"],
                "owner"
            );
        }
        close(owner).await;
    }
}

struct JoinProtocol {
    main: Arc<Script>,
    child: Arc<Script>,
}
#[async_trait]
impl Protocol for JoinProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        if request["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap_or_default()
            .contains("child lane")
        {
            self.child.stream(request).await
        } else {
            self.main.stream(request).await
        }
    }
}

#[tokio::test]
async fn a_main_candidate_waiting_for_child_join_notices_steer_and_continues_before_child_finishes()
{
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let old_candidate = Arc::new(Gate::default());
    let next_answer = Arc::new(Gate::default());
    let child_gate = Arc::new(Gate::default());
    let main = Script::new(vec![
        tools(
            vec![tool_call(
                "create",
                "conversation_create",
                json!({"key":"one","target":"probe","material":"work"}),
            )],
            None,
        ),
        held(&old_candidate, "old candidate"),
        held(&next_answer, "shared answer"),
    ]);
    let child = Script::new(vec![tools(
        vec![tool_call("child-end", "end", json!({"done":true}))],
        Some(Arc::clone(&child_gate)),
    )]);
    let protocol = Arc::new(JoinProtocol {
        main: Arc::clone(&main),
        child: Arc::clone(&child),
    });
    let mut channel = chat();
    channel.delegation = Some(Delegation {
        max_generation: 1,
        max_children: 2,
        targets: vec![WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            instructions: "child lane".into(),
            end: Some(json!({"type":"object"})),
            ..Default::default()
        }],
    });
    let owner = configured(
        directory.path(),
        &protocol,
        channel,
        vec![],
        Arc::new(|_| Decision::Allow),
    );
    let session = open(&owner, &id).await;
    let original = session.submit("owner", "question").unwrap();
    old_candidate.entered().await;
    child_gate.entered().await;
    old_candidate.release.notify_one();
    // Its successful attempt is committed immediately before the main join. The
    // single-thread runtime advances that driver to the child wait before this reader runs.
    tokio::time::timeout(WAIT, async {
        loop {
            if records(&rows(directory.path(), &id))
                .values()
                .filter(|v| v["status"] == "succeeded" && v["number"] == 1)
                .count()
                >= 2
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("old main candidate did not reach its completion gate");
    assert_eq!(main.calls(), 2);
    assert_eq!(child.calls(), 1);
    let steer = session.steer("member", "new instruction").unwrap();
    next_answer.entered().await;
    assert_eq!(
        main.calls(),
        3,
        "pending must interrupt the old candidate's join, not wait for the child"
    );
    let committed = records(&rows(directory.path(), &id));
    assert!(
        committed
            .iter()
            .any(|(id, c)| id.starts_with("conversation:child:") && c["status"] == "working")
    );
    assert_eq!(committed["input:member"]["delivery"], "claimed");
    assert!(
        tokio::time::timeout(Duration::from_millis(20), original.wait())
            .await
            .is_err()
    );
    child_gate.release.notify_one();
    next_answer.release.notify_one();
    let expected = json!({"status":"completed","output":"shared answer"});
    assert_eq!(settled(&original).await, expected);
    assert_eq!(settled(&steer).await, expected);
    assert!(
        !page(&session)
            .iter()
            .any(|m| m["content"] == "old candidate")
    );
    close(owner).await;
}

#[tokio::test]
async fn steer_preserves_an_admitted_observe_and_cold_recovery_reuses_claimed_members() {
    let _serial = SERIAL.lock().await;
    for reopen in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let id = Uuid::new_v4().to_string();
        let first_gate = Arc::new(Gate::default());
        let final_gate = Arc::new(Gate::default());
        let child_gate = Arc::new(Gate::default());
        let executed = Arc::new(AtomicUsize::new(0));
        let main = Script::new(vec![
            held(&first_gate, "old candidate"),
            tools(
                vec![tool_call(
                    "create",
                    "conversation_create",
                    json!({"key":"one","target":"probe","material":"work"}),
                )],
                None,
            ),
            tools(
                vec![
                    tool_call("observe", "conversation_observe", json!({"wait":true})),
                    tool_call("unstarted", "echo", json!({})),
                ],
                None,
            ),
            held(&final_gate, "shared answer"),
        ]);
        let child = Script::new(vec![tools(
            vec![tool_call("child-end", "end", json!({"done":true}))],
            Some(Arc::clone(&child_gate)),
        )]);
        let protocol = Arc::new(JoinProtocol {
            main: Arc::clone(&main),
            child: Arc::clone(&child),
        });
        let mut channel = chat();
        channel.tools = Some(vec!["echo".into()]);
        channel.max_concurrent_tools = Some(2);
        channel.delegation = Some(Delegation {
            max_generation: 1,
            max_children: 2,
            targets: vec![WorkflowConfiguration {
                name: "probe".into(),
                model: "prov/text".into(),
                instructions: "child lane".into(),
                end: Some(json!({"type":"object"})),
                ..Default::default()
            }],
        });
        let mut owner = configured(
            directory.path(),
            &protocol,
            channel.clone(),
            vec![echo(None, &executed)],
            Arc::new(|_| Decision::Allow),
        );
        let mut session = open(&owner, &id).await;
        let mut original = session.submit("owner", "question").unwrap();
        first_gate.entered().await;
        let mut claimed = session.steer("claimed", "earlier steer").unwrap();
        first_gate.release.notify_one();
        child_gate.entered().await;
        let observe = tokio::time::timeout(WAIT, async {
            loop {
                if let Some(call) = records(&rows(directory.path(), &id))
                    .values()
                    .find(|call| {
                        call["name"] == "conversation_observe"
                            && call["status"] == "running"
                            && call["prepared"]["wait"] == true
                    })
                    .cloned()
                {
                    break call;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("observe was not durably admitted");
        let turn = observe["turnId"].as_str().unwrap().to_owned();
        let mut pending = session.steer("pending", "later steer").unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(20), original.wait())
                .await
                .is_err()
        );
        let waiting = records(&rows(directory.path(), &id));
        assert_eq!(waiting["input:claimed"]["turnId"], turn);
        assert_eq!(waiting["input:pending"]["delivery"], "next-step");
        assert_eq!(
            waiting[&format!("call:{}", observe["callRef"].as_str().unwrap())],
            observe
        );
        assert!(!page(&session).iter().any(|m| m["content"] == "later steer"));
        assert_eq!(
            main.calls(),
            3,
            "steer must not release the original observe"
        );
        assert_eq!(executed.load(Ordering::SeqCst), 0);
        if reopen {
            close(owner).await;
            owner = configured(
                directory.path(),
                &protocol,
                channel,
                vec![echo(None, &executed)],
                Arc::new(|_| Decision::Allow),
            );
            session = open(&owner, &id).await;
            original = session.submit("owner", "").unwrap();
            claimed = session.steer("claimed", "").unwrap();
            pending = session.steer("pending", "").unwrap();
            assert_eq!(main.calls(), 3, "cold open must not drive or claim");
            assert_eq!(
                records(&rows(directory.path(), &id))["input:pending"],
                waiting["input:pending"]
            );
            assert!(session.recover().unwrap());
        } else {
            child_gate.release.notify_one();
        }
        final_gate.entered().await;
        let committed = records(&rows(directory.path(), &id));
        assert_eq!(committed["input:claimed"], waiting["input:claimed"]);
        assert_eq!(committed["input:pending"]["turnId"], turn);
        assert_eq!(committed[&format!("turn:{turn}")]["requestId"], "owner");
        assert_eq!(
            committed[&format!("call:{}", observe["callRef"].as_str().unwrap())]["status"],
            "succeeded"
        );
        assert_eq!(executed.load(Ordering::SeqCst), usize::from(!reopen));
        assert_eq!(main.calls(), 4);
        assert_eq!(
            child.calls(),
            1,
            "recovery must not repeat the child's model"
        );
        let messages = page(&session);
        for content in ["earlier steer", "later steer"] {
            assert_eq!(
                messages.iter().filter(|m| m["content"] == content).count(),
                1
            );
        }
        let receipt = messages
            .iter()
            .position(|m| m["callId"] == "observe")
            .unwrap();
        let later = messages
            .iter()
            .position(|m| m["content"] == "later steer")
            .unwrap();
        assert!(
            receipt < later,
            "the original observe receipt must precede claim"
        );
        assert_eq!(messages[receipt + 1]["callId"], "unstarted");
        let final_request = main.requests.lock().unwrap()[3]["payload"]["messages"].clone();
        let final_messages = final_request.as_array().unwrap();
        assert_eq!(
            final_messages[final_messages.len() - 3]["callId"],
            "observe"
        );
        assert_eq!(
            final_messages[final_messages.len() - 2]["callId"],
            "unstarted"
        );
        assert_eq!(final_messages.last().unwrap()["content"], "later steer");
        final_gate.release.notify_one();
        let expected = json!({"status":"completed","output":"shared answer"});
        assert_eq!(settled(&original).await, expected);
        assert_eq!(settled(&claimed).await, expected);
        assert_eq!(settled(&pending).await, expected);
        close(owner).await;
    }
}

struct InstalledClock {
    now: Arc<AtomicI64>,
    original: Arc<Clock>,
}
impl InstalledClock {
    fn new(at: i64) -> Self {
        let now = Arc::new(AtomicI64::new(at));
        let source = Arc::clone(&now);
        let original = use_clock(Arc::new(Clock::new(
            move || source.load(Ordering::SeqCst),
            |_, _| Box::new(|| {}),
        )));
        Self { now, original }
    }
    fn set(&self, at: i64) {
        self.now.store(at, Ordering::SeqCst);
    }
}
impl Drop for InstalledClock {
    fn drop(&mut self) {
        use_clock(Arc::clone(&self.original));
    }
}

#[tokio::test]
async fn expired_pending_is_discarded_without_messages_and_claimed_deadline_only_tightens() {
    let _serial = SERIAL.lock().await;
    const NOW: i64 = 1_700_000_000_000;
    for expire_pending in [true, false] {
        let clock = InstalledClock::new(NOW);
        let directory = tempfile::tempdir().unwrap();
        let id = Uuid::new_v4().to_string();
        let first_gate = Arc::new(Gate::default());
        let second_gate = Arc::new(Gate::default());
        let script = Script::new(vec![held(&first_gate, "old"), held(&second_gate, "new")]);
        let mut channel = chat();
        channel.timeout_ms = Some(60_000);
        let owner = configured(
            directory.path(),
            &script,
            channel,
            vec![],
            Arc::new(|_| Decision::Allow),
        );
        let session = open(&owner, &id).await;
        let original = session.submit("owner", "question").unwrap();
        first_gate.entered().await;
        clock.set(NOW - 30_000);
        let early = session.steer("early", "early").unwrap();
        clock.set(NOW);
        let later = session.steer("later", "later").unwrap();
        let admitted = records(&rows(directory.path(), &id));
        if expire_pending {
            clock.set(NOW + 40_000);
        }
        first_gate.release.notify_one();
        second_gate.entered().await;
        let claimed = records(&rows(directory.path(), &id));
        let turn = claimed["input:owner"]["turnId"].as_str().unwrap();
        assert_eq!(
            claimed["input:early"]["acceptedAt"],
            admitted["input:early"]["acceptedAt"]
        );
        assert_eq!(
            claimed["input:early"]["deadlineAt"],
            admitted["input:early"]["deadlineAt"]
        );
        if expire_pending {
            assert_eq!(
                settled(&early).await,
                json!({"status":"discarded","code":"deadline"})
            );
            assert!(claimed["input:early"].get("turnId").is_none());
            assert!(!page(&session).iter().any(|m| m["content"] == "early"));
            assert_eq!(
                claimed[&format!("turn:{turn}")]["deadlineAt"],
                admitted["input:owner"]["deadlineAt"]
            );
        } else {
            assert_eq!(
                claimed[&format!("turn:{turn}")]["deadlineAt"],
                admitted["input:early"]["deadlineAt"]
            );
            clock.set(NOW + 30_000);
        }
        second_gate.release.notify_one();
        if expire_pending {
            let expected = json!({"status":"completed","output":"new"});
            assert_eq!(settled(&original).await, expected);
            assert_eq!(settled(&later).await, expected);
        } else {
            let expected = json!({"status":"failed","code":"deadline"});
            assert_eq!(settled(&original).await, expected);
            assert_eq!(settled(&early).await, expected);
            assert_eq!(settled(&later).await, expected);
        }
        close(owner).await;
    }
}

#[tokio::test]
async fn a_stop_before_claim_never_binds_pending_to_the_cancelled_turn() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let gate = Arc::new(Gate::default());
    let script = Script::new(vec![held(&gate, "late"), answer("next turn answer")]);
    let owner = server(directory.path(), &script);
    let session = open(&owner, &id).await;
    let original = session.submit("owner", "question").unwrap();
    gate.entered().await;
    let pending = session.steer("pending", "next turn only").unwrap();
    session.cancel(CancelOptions::default()).await.unwrap();
    assert_eq!(settled(&original).await["status"], "cancelled");
    assert_eq!(settled(&pending).await["output"], "next turn answer");
    let batches = rows(directory.path(), &id);
    let committed = records(&batches);
    let old_turn = &committed["input:owner"]["turnId"];
    assert_ne!(committed["input:pending"]["turnId"], *old_turn);
    assert_ne!(committed["input:pending"]["delivery"], "claimed");
    assert!(!page(&session)
        .iter()
        .any(|message| message["content"] == "next turn only" && message["turnId"] == *old_turn));
    let stop = batches
        .iter()
        .find(|row| {
            row["changes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|change| change["id"] == "stop")
        })
        .unwrap();
    assert!(
        !stop["changes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|change| change["value"]["role"] == "user")
    );
    assert_eq!(script.calls(), 2);
    close(owner).await;
}

#[tokio::test]
async fn the_real_journal_limit_refuses_combined_claim_without_partial_old_turn_messages() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let gate = Arc::new(Gate::default());
    let script = Script::new(vec![held(&gate, "old")]);
    let owner = server(directory.path(), &script);
    let session = open(&owner, &id).await;
    let original = session.submit("owner", "question").unwrap();
    gate.entered().await;
    let first = session.steer("large-a", &"a".repeat(300_000)).unwrap();
    let second = session.steer("large-b", &"b".repeat(300_000)).unwrap();
    gate.release.notify_one();
    assert_eq!(
        settled(&original).await,
        json!({"status":"failed","code":"record-too-large"})
    );
    // Fallback starts a separate turn. Its large input still exceeds the declared
    // context budget; it must never enter the rejected original claim.
    assert_eq!(
        settled(&first).await,
        json!({"status":"failed","code":"context-budget","retryable":false})
    );
    assert_eq!(
        settled(&second).await,
        json!({"status":"discarded","code":"context-budget"})
    );
    let committed_rows = rows(directory.path(), &id);
    let committed = records(&committed_rows);
    let old_turn = &committed["input:owner"]["turnId"];
    for id in ["large-a", "large-b"] {
        assert_ne!(committed[&format!("input:{id}")]["turnId"], *old_turn);
        assert!(
            !committed_rows
                .iter()
                .flat_map(|r| r["changes"].as_array().unwrap())
                .any(|c| c["id"] == format!("input:{id}") && c["value"]["delivery"] == "claimed")
        );
    }
    assert_eq!(
        page(&session)
            .iter()
            .filter(|message| message["turnId"] == *old_turn)
            .count(),
        1
    );
    assert_eq!(script.calls(), 1);
    assert_eq!(
        committed.keys().filter(|k| k.starts_with("turn:")).count(),
        2
    );
    close(owner).await;
}
