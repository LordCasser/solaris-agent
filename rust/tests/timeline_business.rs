//! S3:真实业务提交与同批 timeline,只验接线,不引入分支读取或 continuation。

use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, CancelOptions, Channel, Decision, Delegation, Error, InteractiveChannel,
    ModelStream, Protocol, Replay, ServerOptions, Session, Submission, ToolDefinition,
    WorkflowChannel, WorkflowConfiguration, WorkflowContext, define_delegation,
    define_interactive_channel, define_tool, define_workflow_channel,
};
use tokio::sync::{Notify, oneshot};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(5);

#[derive(Default)]
struct Gate {
    started: Notify,
    release: Notify,
}

impl Gate {
    async fn started(&self) {
        tokio::time::timeout(WAIT, self.started.notified())
            .await
            .unwrap();
    }
}

enum Step {
    Result(Value),
    Hold(Arc<Gate>, Value),
    SendParent,
}

struct Script {
    main: Mutex<VecDeque<Step>>,
    child: Mutex<VecDeque<Step>>,
}

impl Script {
    fn new(steps: Vec<Step>) -> Arc<Self> {
        Arc::new(Self {
            main: Mutex::new(steps.into()),
            child: Mutex::new(VecDeque::new()),
        })
    }
}

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let prefix = request["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap();
        let lane = if prefix.contains("Child lane") {
            &self.child
        } else {
            &self.main
        };
        let step = lane
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected model call");
        let (gate, result) = match step {
            Step::Result(result) => (None, result),
            Step::Hold(gate, result) => (Some(gate), result),
            Step::SendParent => {
                let parent = prefix
                    .split("parent conversation ID is ")
                    .nth(1)
                    .unwrap()
                    .split('.')
                    .next()
                    .unwrap();
                (
                    None,
                    tools(
                        "conversation_message",
                        json!({"conversationId": parent, "mode": "send", "content": "child material"}),
                    ),
                )
            }
        };
        Ok(Box::pin(futures_util::stream::once(async move {
            if let Some(gate) = gate {
                gate.started.notify_one();
                tokio::time::timeout(WAIT, gate.release.notified())
                    .await
                    .unwrap();
            }
            Ok(result)
        })))
    }
}

fn text(value: &str) -> Value {
    json!({"type": "result", "text": value, "stop": "stop"})
}

fn tools(name: &str, arguments: Value) -> Value {
    json!({"type": "result", "text": "", "stop": "tools", "toolCalls": [
        {"id": "call_0", "name": name, "arguments": arguments.to_string()}
    ]})
}

fn chat(delegation: Option<Delegation>) -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Parent lane".into(),
        tools: Some(vec!["fetch".into()]),
        delegation,
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn flow(advance: Advance) -> Channel {
    define_workflow_channel(WorkflowChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            instructions: "Probe lane".into(),
            tools: Some(vec!["fetch".into()]),
            end: Some(json!({"type": "object"})),
            ..Default::default()
        }],
        progress: None,
        initial: Arc::new(|content| Ok(json!({"body": content}))),
        advance,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        read_output: None,
        delegation: None,
        timeout_ms: None,
    })
    .unwrap()
    .into()
}

fn server(path: &Path, channel: Channel, protocol: Arc<Script>) -> AgentServer {
    let fetch = define_tool(ToolDefinition {
        name: "fetch".into(),
        description: "Fetch material".into(),
        parameters: json!({"type": "object"}),
        parse: None,
        execute: Arc::new(|_| Box::pin(async { Ok(json!({"data": "D"})) })),
        to_model: None,
        sources: Vec::new(),
        replay: Replay::Safe,
    })
    .unwrap();
    AgentServer::create(ServerOptions {
        data_dir: path.to_path_buf(), channels: vec![channel], mcp_sources: Vec::new(), registered_tools: vec![fetch],
        providers: vec![json!({"id": "prov", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"}, "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}]})],
        authorize: Arc::new(|_| Decision::Allow), resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol),
    }).unwrap()
}

async fn open(server: &AgentServer, name: &str, id: &str) -> Arc<Session> {
    server
        .create_session(name, id, json!({"namespace": "test", "id": "alice"}), None)
        .await
        .unwrap()
}

async fn finished(submission: &Submission) -> Value {
    tokio::time::timeout(WAIT, submission.wait()).await.unwrap()
}

fn rows(path: &Path, name: &str, id: &str) -> Vec<Value> {
    std::fs::read_to_string(path.join(name).join(format!("{id}.jsonl")))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn entries(row: &Value) -> &[Value] {
    row["changes"].as_array().unwrap()
}

fn records(rows: &[Value]) -> BTreeMap<String, Value> {
    let mut records = BTreeMap::new();
    for entry in rows.iter().flat_map(entries) {
        records.insert(
            entry["id"].as_str().unwrap().to_owned(),
            entry["value"].clone(),
        );
    }
    records
}

fn points(rows: &[Value]) -> Vec<&Value> {
    rows.iter()
        .flat_map(entries)
        .filter(|entry| entry["id"].as_str().unwrap().starts_with("point:"))
        .map(|entry| &entry["value"])
        .collect()
}

/// 公开项 = 已提交 point，再加该 node 的 seq 与创建它的分支。
///
/// 创建分支是 chain 含该 node 且 `createdSeq` 不大于 node.seq 者中 `createdSeq`
/// 最大的一条，不是页上的查询分支，也不是页的 `untilCommit`。
fn published_points(rows: &[Value]) -> Vec<Value> {
    let stored = records(rows);
    points(rows)
        .into_iter()
        .map(|point| {
            let node_id = point["nodeId"].as_str().unwrap();
            let seq = stored[&format!("node:{node_id}")]["seq"].as_u64().unwrap();
            let mut item = point.clone();
            item["commitSeq"] = json!(seq);
            item["branchId"] = json!(creating_branch(&stored, node_id, seq));
            item
        })
        .collect()
}

fn creating_branch(stored: &BTreeMap<String, Value>, node_id: &str, seq: u64) -> String {
    let mut chosen: Option<(String, u64)> = None;
    for (id, branch) in stored {
        let Some(branch_id) = id.strip_prefix("branch:") else {
            continue;
        };
        let created = branch["createdSeq"].as_u64().unwrap();
        if created > seq || !chain_contains(stored, branch["head"].as_str().unwrap(), node_id) {
            continue;
        }
        if chosen.as_ref().is_none_or(|(_, best)| created > *best) {
            chosen = Some((branch_id.to_owned(), created));
        }
    }
    chosen.expect("a committed point has a creating branch").0
}

fn chain_contains(stored: &BTreeMap<String, Value>, head: &str, node_id: &str) -> bool {
    let mut cursor = Some(head);
    while let Some(current) = cursor {
        if current == node_id {
            return true;
        }
        cursor = stored[&format!("node:{current}")]["parent"].as_str();
    }
    false
}

/// 每个真实物理业务批恰好有一个 node,其 parent/head/seq/depth 在同一行闭合。
fn business_nodes(rows: &[Value]) {
    let mut parent = Value::Null;
    for (position, row) in rows.iter().enumerate() {
        let nodes: Vec<_> = entries(row)
            .iter()
            .filter(|entry| entry["id"].as_str().unwrap().starts_with("node:"))
            .collect();
        assert_eq!(nodes.len(), 1, "seq {}", row["seq"]);
        let node = &nodes[0]["value"];
        assert_eq!(node["seq"], row["seq"]);
        assert_eq!(node["parent"], parent);
        assert_eq!(node["depth"], position + 1);
        let current = entries(row)
            .iter()
            .find(|entry| entry["id"] == "current")
            .unwrap();
        let branch = entries(row)
            .iter()
            .find(|entry| {
                entry["id"] == format!("branch:{}", current["value"]["branchId"].as_str().unwrap())
            })
            .unwrap();
        assert_eq!(current["value"]["head"], node["nodeId"]);
        assert_eq!(branch["value"]["head"], node["nodeId"]);
        for point in points(std::slice::from_ref(row)) {
            assert_eq!(point["nodeId"], node["nodeId"]);
        }
        parent = node["nodeId"].clone();
    }
}

/// advance 真正保持开放,测试从它拿到公开 ctx 后驱动 request/investigate/save/finish。
fn capture_context() -> (Channel, oneshot::Receiver<WorkflowContext>, Arc<Notify>) {
    let (send, receive) = oneshot::channel();
    let send = Arc::new(Mutex::new(Some(send)));
    let done = Arc::new(Notify::new());
    let advance: Advance = {
        let done = Arc::clone(&done);
        Arc::new(move |_, ctx| {
            send.lock().unwrap().take().unwrap().send(ctx).unwrap();
            let done = Arc::clone(&done);
            Box::pin(async move {
                tokio::time::timeout(WAIT, done.notified()).await.unwrap();
                Ok(())
            })
        })
    };
    (flow(advance), receive, done)
}

#[tokio::test]
async fn interactive_tools_commit_nodes_and_points_and_reopen_rewinds_without_a_node() {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let protocol = Script::new(vec![
        Step::Result(tools("fetch", json!({}))),
        Step::Result(text("answer")),
    ]);
    let channel = chat(None);
    let owner = server(directory.path(), channel.clone(), Arc::clone(&protocol));
    let session = open(&owner, "chat", &id).await;
    let initial = rows(directory.path(), "chat", &id);
    assert_eq!(initial.len(), 1);
    assert_eq!(points(&initial)[0]["kind"], "interactive-start");
    assert!(
        entries(&initial[0])
            .iter()
            .any(|entry| entry["value"]["role"] == "system")
    );
    assert_eq!(
        finished(&session.submit("r1", "question").unwrap()).await["status"],
        "completed"
    );
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
    let committed = rows(directory.path(), "chat", &id);
    business_nodes(&committed);
    assert_eq!(
        points(&committed)
            .iter()
            .map(|point| point["kind"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["interactive-start", "interactive-turn"]
    );
    assert!(committed.iter().any(|row| {
        entries(row).iter().any(|entry| {
            entry["value"]["name"] == "fetch" && entry["value"]["status"] == "succeeded"
        }) && entries(row)
            .iter()
            .any(|entry| entry["value"]["role"] == "tool")
    }));
    let page = session.safe_points(None, None, None).unwrap();
    owner.close().await;
    let owner = server(directory.path(), channel.clone(), Arc::clone(&protocol));
    let session = open(&owner, "chat", &id).await;
    assert_eq!(session.safe_points(None, None, None).unwrap(), page);
    let receipt = session
        .rewind(
            "rewind-1",
            page["items"][1]["pointId"].as_str().unwrap(),
            page["branch"]["branchId"].as_str().unwrap(),
            page["branch"]["head"].as_str().unwrap(),
        )
        .unwrap();
    let after = rows(directory.path(), "chat", &id);
    assert_eq!(after.len(), committed.len() + 1);
    assert_eq!(
        entries(after.last().unwrap()).len(),
        4,
        "rewind 保留原四条控制批"
    );
    assert!(
        entries(after.last().unwrap())
            .iter()
            .all(|entry| !entry["id"].as_str().unwrap().starts_with("node:"))
    );
    let selected = session.safe_points(None, None, None).unwrap();
    owner.close().await;
    let owner = server(directory.path(), channel, protocol);
    let session = open(&owner, "chat", &id).await;
    assert_eq!(session.safe_points(None, None, None).unwrap(), selected);
    assert_eq!(selected["branch"], receipt["branch"]);
    owner.close().await;
}

#[tokio::test]
async fn queued_stop_and_recovery_batches_keep_every_seq_without_publishing_an_unsafe_point() {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let first = Arc::new(Gate::default());
    let second = Arc::new(Gate::default());
    let stopping = Arc::new(Gate::default());
    let interrupted = Arc::new(Gate::default());
    let protocol = Script::new(vec![
        Step::Hold(Arc::clone(&first), text("first")),
        Step::Hold(Arc::clone(&second), text("second")),
        Step::Hold(Arc::clone(&stopping), text("discard")),
        Step::Hold(Arc::clone(&interrupted), text("interrupted")),
    ]);
    let owner = server(directory.path(), chat(None), Arc::clone(&protocol));
    let session = open(&owner, "chat", &id).await;
    let first_submission = session.submit("r1", "one").unwrap();
    first.started().await;
    let queued = session.submit("r2", "two").unwrap();
    first.release.notify_one();
    assert_eq!(finished(&first_submission).await["status"], "completed");
    second.started().await;
    assert_eq!(
        points(&rows(directory.path(), "chat", &id)).len(),
        1,
        "前轮已完整收尾但有 queued 输入,不发中间点"
    );
    let busy_rows = rows(directory.path(), "chat", &id);
    let busy_point_count = points(&busy_rows).len();
    let expected_items = published_points(&busy_rows);
    let current_before_query = records(&busy_rows)["current"].clone();
    let journal_path = directory.path().join("chat").join(format!("{id}.jsonl"));
    let bytes_before_query = std::fs::read(&journal_path).unwrap();
    let remaining_model_steps = protocol.main.lock().unwrap().len();
    let page = session.safe_points(None, None, None).unwrap();
    assert_eq!(
        page["items"],
        json!(expected_items),
        "忙时仍精确列出已提交合法点"
    );
    assert_eq!(page["items"].as_array().unwrap().len(), busy_point_count);
    assert_eq!(page["branch"], current_before_query, "查询绑定原 current");
    let after_query = rows(directory.path(), "chat", &id);
    assert_eq!(
        std::fs::read(&journal_path).unwrap(),
        bytes_before_query,
        "safePoints 零写入"
    );
    assert_eq!(
        records(&after_query)["current"],
        current_before_query,
        "safePoints 不切 current"
    );
    assert_eq!(
        points(&after_query).len(),
        busy_point_count,
        "忙时不发布新点"
    );
    assert_eq!(
        protocol.main.lock().unwrap().len(),
        remaining_model_steps,
        "safePoints 不派发模型"
    );
    second.release.notify_one();
    assert_eq!(finished(&queued).await["status"], "completed");
    assert_eq!(points(&rows(directory.path(), "chat", &id)).len(), 2);
    session.submit("r3", "three").unwrap();
    stopping.started().await;
    let discarded = session.submit("r4", "four").unwrap();
    tokio::time::timeout(WAIT, session.cancel(CancelOptions::default()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(finished(&discarded).await["status"], "discarded");
    let stopped = rows(directory.path(), "chat", &id);
    business_nodes(&stopped);
    assert_eq!(
        points(&stopped).len(),
        2,
        "pending attempt 的停止批与后续辅助写账不发点"
    );
    session.submit("r5", "five").unwrap();
    interrupted.started().await;
    tokio::time::timeout(WAIT, owner.close()).await.unwrap();
    let owner = server(directory.path(), chat(None), Script::new(vec![]));
    let session = open(&owner, "chat", &id).await;
    assert!(session.recover().unwrap());
    let recovered = session.submit("r5", "ignored").unwrap();
    assert_eq!(
        finished(&recovered).await,
        json!({"status": "failed", "code": "result-unknown"})
    );
    let committed = rows(directory.path(), "chat", &id);
    business_nodes(&committed);
    assert_eq!(points(&committed).len(), 3, "完整恢复终态同批发点");
    assert_eq!(
        session.safe_points(None, None, None).unwrap()["items"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    owner.close().await;
}

#[tokio::test]
async fn workflow_points_require_initial_or_explicit_save_after_auxiliary_work_settles() {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let request_gate = Arc::new(Gate::default());
    let investigation_gate = Arc::new(Gate::default());
    let protocol = Script::new(vec![
        Step::Hold(Arc::clone(&request_gate), text("sample")),
        Step::Hold(
            Arc::clone(&investigation_gate),
            tools("end", json!({"answer": "found"})),
        ),
    ]);
    let (channel, receive, done) = capture_context();
    let owner = server(directory.path(), channel.clone(), Arc::clone(&protocol));
    let session = open(&owner, "flow", &id).await;
    assert!(
        points(&rows(directory.path(), "flow", &id)).is_empty(),
        "workflow create root 无 point"
    );
    let submission = session.submit("r1", "body").unwrap();
    let ctx = tokio::time::timeout(WAIT, receive).await.unwrap().unwrap();
    let request = {
        let ctx = ctx.clone();
        tokio::spawn(async move { ctx.request("q", "probe", None).await })
    };
    request_gate.started().await;
    ctx.save(json!({"phase": "request-pending"})).unwrap();
    assert_eq!(points(&rows(directory.path(), "flow", &id)).len(), 1);
    request_gate.release.notify_one();
    assert_eq!(
        tokio::time::timeout(WAIT, request)
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        "sample"
    );
    assert_eq!(
        points(&rows(directory.path(), "flow", &id)).len(),
        1,
        "request 缓存批只造 node"
    );
    ctx.save(json!({"phase": "requested"})).unwrap();
    assert_eq!(
        points(&rows(directory.path(), "flow", &id)).len(),
        2,
        "accepted 父 input 允许 save point"
    );
    let investigation = {
        let ctx = ctx.clone();
        tokio::spawn(async move { ctx.investigate("k", "probe", None).await })
    };
    investigation_gate.started().await;
    let journal_path = directory.path().join("flow").join(format!("{id}.jsonl"));
    let rows_before_pending_save = rows(directory.path(), "flow", &id);
    let bytes_before_pending_save = std::fs::read(&journal_path).unwrap();
    let page_before_pending_save = session.safe_points(None, None, None).unwrap();
    let points_before_pending_save: Vec<_> = points(&rows_before_pending_save)
        .into_iter()
        .cloned()
        .collect();
    let records_before_pending_save = records(&rows_before_pending_save);
    let checkpoint_before_pending_save = records_before_pending_save["workflow"].clone();
    let current_before_pending_save = records_before_pending_save["current"].clone();
    let branch_id_before_pending_save = current_before_pending_save["branchId"].as_str().unwrap();
    let branch_before_pending_save =
        records_before_pending_save[&format!("branch:{branch_id_before_pending_save}")].clone();
    let pending_save_error = ctx
        .save(json!({"phase": "investigation-pending"}))
        .unwrap_err();
    assert_eq!(pending_save_error.code, "invalid-workflow-call");
    assert_eq!(pending_save_error.status, 400);
    assert_eq!(
        rows(directory.path(), "flow", &id),
        rows_before_pending_save
    );
    assert_eq!(
        std::fs::read(&journal_path).unwrap(),
        bytes_before_pending_save
    );
    assert_eq!(
        session.safe_points(None, None, None).unwrap(),
        page_before_pending_save
    );
    let rows_after_pending_save = rows(directory.path(), "flow", &id);
    let records_after_pending_save = records(&rows_after_pending_save);
    assert_eq!(
        records_after_pending_save["workflow"],
        checkpoint_before_pending_save
    );
    assert_eq!(
        points(&rows_after_pending_save),
        points_before_pending_save.iter().collect::<Vec<_>>()
    );
    assert_eq!(
        records_after_pending_save["current"],
        current_before_pending_save
    );
    assert_eq!(
        records_after_pending_save[&format!("branch:{branch_id_before_pending_save}")],
        branch_before_pending_save
    );
    investigation_gate.release.notify_one();
    let candidate = tokio::time::timeout(WAIT, investigation)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        points(&rows(directory.path(), "flow", &id)).len(),
        2,
        "调查完成的 workflow revision 不能冒充 save"
    );
    let workflow_busy_rows = rows(directory.path(), "flow", &id);
    let workflow_point_count = points(&workflow_busy_rows).len();
    let expected_items = published_points(&workflow_busy_rows);
    let current_before_query = records(&workflow_busy_rows)["current"].clone();
    let journal_path = directory.path().join("flow").join(format!("{id}.jsonl"));
    let bytes_before_query = std::fs::read(&journal_path).unwrap();
    let remaining_model_steps = protocol.main.lock().unwrap().len();
    let busy_page = session.safe_points(None, None, None).unwrap();
    assert_eq!(
        busy_page["items"],
        json!(expected_items),
        "advance 等待时仍精确列出已提交 save 点"
    );
    assert_eq!(
        busy_page["items"].as_array().unwrap().len(),
        workflow_point_count
    );
    assert_eq!(
        busy_page["branch"], current_before_query,
        "查询绑定原 current"
    );
    let after_query = rows(directory.path(), "flow", &id);
    assert_eq!(
        std::fs::read(&journal_path).unwrap(),
        bytes_before_query,
        "safePoints 零写入"
    );
    assert_eq!(
        records(&after_query)["current"],
        current_before_query,
        "safePoints 不切 current"
    );
    assert_eq!(
        points(&after_query).len(),
        workflow_point_count,
        "调查完成与 advance 忙碌都不伪造 save 点"
    );
    assert_eq!(
        protocol.main.lock().unwrap().len(),
        remaining_model_steps,
        "safePoints 不派发模型"
    );
    ctx.save(json!({"adopted": candidate})).unwrap();
    let before_finish = rows(directory.path(), "flow", &id);
    assert_eq!(points(&before_finish).len(), 3);
    ctx.finish(json!({"answer": "done"})).unwrap();
    done.notify_one();
    assert_eq!(finished(&submission).await["status"], "completed");
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
    let committed = rows(directory.path(), "flow", &id);
    business_nodes(&committed);
    assert_eq!(points(&committed).len(), 3, "finish 只推进 node");
    assert_eq!(committed.len(), before_finish.len() + 1);
    assert_eq!(
        entries(committed.last().unwrap())
            .iter()
            .map(|entry| entry["id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "input:r1",
            &format!("node:n{}", committed.len()),
            "branch:b1",
            "current"
        ]
    );
    assert_eq!(points(&committed)[0]["kind"], "workflow-start");
    let page = session.safe_points(None, None, None).unwrap();
    assert_eq!(page["items"].as_array().unwrap().len(), 3);
    owner.close().await;
    let owner = server(directory.path(), channel, Script::new(vec![]));
    let session = open(&owner, "flow", &id).await;
    assert_eq!(session.safe_points(None, None, None).unwrap(), page);
    owner.close().await;
}

#[tokio::test]
async fn record_too_large_does_not_publish_candidate_head_or_checkpoint() {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let protocol = Script::new(vec![Step::Result(text("ok"))]);
    let owner = server(directory.path(), chat(None), protocol);
    let session = open(&owner, "chat", &id).await;
    let before = rows(directory.path(), "chat", &id);
    let page = session.safe_points(None, None, None).unwrap();
    let oversized = "x".repeat(1024 * 1024);
    assert_eq!(
        session.submit("large", &oversized).err().unwrap().code,
        "record-too-large"
    );
    assert_eq!(rows(directory.path(), "chat", &id), before);
    assert_eq!(session.safe_points(None, None, None).unwrap(), page);
    assert_eq!(
        finished(&session.submit("large", "retry").unwrap()).await["status"],
        "completed"
    );
    business_nodes(&rows(directory.path(), "chat", &id));
    owner.close().await;

    let (channel, receive, done) = capture_context();
    let owner = server(directory.path(), channel, Script::new(vec![]));
    let session = open(&owner, "flow", &id).await;
    let submission = session.submit("r1", "body").unwrap();
    let ctx = tokio::time::timeout(WAIT, receive).await.unwrap().unwrap();
    let before = rows(directory.path(), "flow", &id);
    let page = session.safe_points(None, None, None).unwrap();
    assert_eq!(
        ctx.save(json!({"large": oversized})).unwrap_err().code,
        "record-too-large"
    );
    assert_eq!(rows(directory.path(), "flow", &id), before);
    assert_eq!(session.safe_points(None, None, None).unwrap(), page);
    ctx.save(json!({"saved": "retry"})).unwrap();
    ctx.finish(json!({"ok": true})).unwrap();
    done.notify_one();
    assert_eq!(finished(&submission).await["status"], "completed");
    let committed = rows(directory.path(), "flow", &id);
    business_nodes(&committed);
    assert_eq!(
        records(&committed)["workflow"]["saved"],
        json!({"1": {"saved": "retry"}})
    );
    owner.close().await;
}

#[tokio::test]
async fn child_and_inbox_commits_share_the_parent_timeline_without_local_points() {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let protocol = Script::new(vec![
        Step::Result(tools(
            "conversation_create",
            json!({"key": "child", "target": "probe"}),
        )),
        Step::Result(tools("conversation_observe", json!({"wait": true}))),
        Step::Result(text("parent done")),
    ]);
    *protocol.child.lock().unwrap() = VecDeque::from([
        Step::SendParent,
        Step::Result(tools("end", json!({"answer": "child done"}))),
    ]);
    let delegation = define_delegation(Delegation {
        max_generation: 1,
        max_children: 1,
        targets: vec![WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            instructions: "Child lane".into(),
            end: Some(json!({"type": "object"})),
            ..Default::default()
        }],
    })
    .unwrap();
    let owner = server(directory.path(), chat(Some(delegation)), protocol);
    let session = open(&owner, "chat", &id).await;
    assert_eq!(
        finished(&session.submit("r1", "delegate").unwrap()).await["status"],
        "completed"
    );
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
    let committed = rows(directory.path(), "chat", &id);
    business_nodes(&committed);
    let facts = records(&committed);
    assert!(
        facts
            .iter()
            .any(|(id, value)| id.starts_with("conversation:child:")
                && value["status"] == "completed")
    );
    assert!(
        facts
            .iter()
            .any(|(id, value)| id.starts_with("inbox:") && value["delivery"] == "consumed")
    );
    assert_eq!(
        points(&committed).len(),
        2,
        "child end 与 inbox 批都不是主 turn point"
    );
    assert!(
        session.messages(Default::default()).unwrap()["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| message["content"]
                .as_str()
                .is_some_and(|text| text.contains("child material")))
    );
    owner.close().await;
}
