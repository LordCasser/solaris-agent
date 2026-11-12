//! rewind 命令(F9-2b)端到端测试。
//!
//! 场景:一次提交内冻结原分支并选中新分支(只准备起点,不派发、不接纳)、
//! operationId 幂等三态与两个操作竞争同一 expectedHead、七种忙源与 blocked/关闭
//! 不等于收尾、写入中断两形态(批次前不发布 / 批次后重开还原同一分支与回执)。
//!
//! 时间线记录由测试按 [records/timeline](../src/records/timeline/README.md) 的合同
//! 经日志批次写入,命令从冷重放后的已提交事实读它们:`rewind` 的持久提交与实时
//! 追加走同一条 `Journal::append` 路径,因此重开得到同一结论。
//!
//! 语言差异:`Session::rewind` 是同步命令入口(参数按位置,与 `safe_points` 同族);
//! 重开用 `drop(server)` 释放卷所有权后新建服务,冷加载走 `Session::restore`。

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, Channel, Decision, Delegation, Error, InteractiveChannel, ModelStream,
    Protocol, ResolveCredential, ServerOptions, Session, Submission, ToolDefinition,
    WorkflowConfiguration, define_delegation, define_interactive_channel, define_tool,
};
use uuid::Uuid;

fn provider() -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}],
    })
}

fn principal() -> Value {
    json!({"namespace": "test", "id": "alice"})
}

fn allow_all() -> Authorize {
    Arc::new(|_access: &Value| Decision::Allow)
}

fn secret() -> ResolveCredential {
    Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into()))
}

/// 按脚本次序出结果的协议替身;rewind 不该调用它,被调用即说明命令派发了执行。
struct ScriptProtocol {
    requests: Mutex<Vec<Value>>,
    results: Mutex<VecDeque<Value>>,
}

impl ScriptProtocol {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            requests: Mutex::new(Vec::new()),
            results: Mutex::new(VecDeque::from([
                json!({"type": "result", "text": "answer", "stop": "stop"}),
            ])),
        })
    }

    fn calls(&self) -> usize {
        self.requests.lock().unwrap().len()
    }
}

#[async_trait]
impl Protocol for ScriptProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.requests.lock().unwrap().push(request);
        let result = self
            .results
            .lock()
            .unwrap()
            .pop_front()
            .expect("rewind 只准备起点,不采样");
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

/// 一次性数据目录,drop 时删除。
struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-rewind-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn probe_configuration() -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: "probe".into(),
        model: "prov/text".into(),
        instructions: "Probe.".into(),
        end: Some(
            json!({"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]}),
        ),
        ..Default::default()
    }
}

fn probe_tool() -> ToolDefinition {
    define_tool(ToolDefinition {
        name: "fetch".into(),
        description: "Fetch material.".into(),
        parameters: json!({"type": "object", "properties": {"q": {"type": "string"}}, "required": ["q"]}),
        parse: None,
        execute: Arc::new(|_context: Value| Box::pin(async { Ok(json!({"data": "material"})) })),
        to_model: None,
        sources: vec!["notes".into()],
        replay: solaris_agent::Replay::Safe,
    })
    .unwrap()
}

fn chat_channel() -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        ..Default::default()
    })
    .unwrap()
    .into()
}

/// 声明了委派的 chat:未收尾 child 那条忙源要求 child 记录能被冷重放收养。
fn delegating_chat_channel() -> Channel {
    let delegation = define_delegation(Delegation {
        max_generation: 1,
        max_children: 4,
        targets: vec![probe_configuration()],
    })
    .unwrap();
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        delegation: Some(delegation),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn assemble(
    data_dir: &Path,
    channel: Channel,
    protocol: Arc<ScriptProtocol>,
    authorize: Authorize,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![channel],
        providers: vec![provider()],
        authorize,
        resolve_credential: secret(),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: vec![probe_tool()],
    })
    .unwrap()
}

// ---------------------------------------------------------------- 记录批次

fn change(id: &str, value: Value) -> Value {
    json!({"id": id, "value": value})
}

fn node(id: &str, parent: Option<&str>, seq: u64, depth: u64) -> Value {
    change(
        &format!("node:{id}"),
        json!({"nodeId": id, "parent": parent, "seq": seq, "depth": depth}),
    )
}

fn branch(id: &str, head: &str, base_head: &str, created_seq: u64) -> Value {
    change(
        &format!("branch:{id}"),
        json!({"branchId": id, "head": head, "baseHead": base_head, "createdSeq": created_seq}),
    )
}

fn point(id: &str, node_id: &str, kind: &str) -> Value {
    change(
        &format!("point:{id}"),
        json!({"pointId": id, "nodeId": node_id, "kind": kind}),
    )
}

fn current(branch_id: &str, head: &str) -> Value {
    change("current", json!({"branchId": branch_id, "head": head}))
}

/// 一条输入与(已纳入时的)它的 turn 记录;排队投递没有 turn。
///
/// 词表对齐 D2:turn 只在纳入时创建且开放状态是 running/blocked,输入不写
/// 终态——已收尾的输入按自身状态关闭它的 turn。
fn input(request_id: &str, status: &str, turn_id: &str) -> Vec<Value> {
    let mut input =
        json!({"requestId": request_id, "content": "hi", "status": status, "admittedSeq": 1});
    let mut batch = Vec::new();
    if status == "queued" {
        batch.push(change(&format!("input:{request_id}"), input));
        return batch;
    }
    let turn_status = match status {
        "accepted" => "running",
        "blocked" => "blocked",
        other => other,
    };
    input["turnId"] = json!(turn_id);
    batch.push(change(&format!("input:{request_id}"), input));
    batch.push(change(
        &format!("turn:{turn_id}"),
        json!({"turnId": turn_id, "requestId": request_id, "status": turn_status}),
    ));
    batch
}

fn call(call_ref: &str, turn_id: &str, status: &str) -> Value {
    change(
        &format!("call:{call_ref}"),
        json!({"callRef": call_ref, "name": "fetch", "rawArguments": "{}", "status": status, "turnId": turn_id, "requestId": "r1"}),
    )
}

fn attempt(reference: &str, status: &str) -> Value {
    change(
        &format!("attempt:{reference}:1"),
        json!({"number": 1, "status": status, "startedAt": "2026-01-01T00:00:00Z"}),
    )
}

/// 在途模型调用的真实形状:一条仍活着的输入拥有那次 `pending` 派发。
fn owned_attempt(request_id: &str, turn_id: &str, reference: &str, status: &str) -> Vec<Value> {
    let mut batch = input(request_id, "accepted", turn_id);
    batch.push(attempt(reference, status));
    batch
}

fn inbox(message_id: &str, delivery: &str) -> Value {
    change(
        &format!("inbox:{message_id}"),
        json!({"messageId": message_id, "delivery": delivery, "targetKey": "conversation:main", "targetTurn": "t1", "admittedSeq": 1, "content": "material"}),
    )
}

/// loop 调度记录:活动轮次仍持有调度。
fn schedule(active: Option<&str>) -> Value {
    change(
        "loop",
        json!({
            "anchorAt": "2026-01-01T10:00:00.000Z",
            "intervalMs": 3_600_000,
            "nextAt": "2026-01-01T11:00:00.000Z",
            "active": active,
            "rounds": 1,
            "first": "loop-1",
        }),
    )
}

/// 一条未收尾 child 与它仍在执行的父输入。
///
/// 记录形状取 `delegation::child::create` 写入的真实面:稳定 key 与占用它的
/// `delegationKey`、出生工具名、开口材料与完整父身份;缺任一项冷重放会按
/// 会话损坏拒绝,而不是把 child 当成忙源。
fn open_child() -> Vec<Value> {
    let key = "conversation:child:t1:k1";
    let mut batch = vec![
        change(
            key,
            json!({
                "key": key,
                "conversationId": "c-child",
                "messageCount": 1,
                "generation": 1,
                "status": "working",
                "requestId": "r1",
                "turnId": "t1",
                "target": "probe",
                "delegationKey": "k1",
                "birthTools": [],
                "material": "",
                "parent": {
                    "conversationKey": "conversation:main",
                    "conversationId": "c-main",
                    "turnId": "t1",
                },
            }),
        ),
        change(
            "message:c-child:0",
            json!({"index": 0, "role": "system", "content": "prefix"}),
        ),
    ];
    batch.extend(input("r1", "accepted", "t1"));
    batch
}

/// 一条线性时间线:n1←n2←n3,三个点,current 停在 n3。
fn linear_timeline() -> Vec<Value> {
    vec![
        node("n1", None, 1, 1),
        node("n2", Some("n1"), 2, 2),
        node("n3", Some("n2"), 3, 3),
        branch("b1", "n3", "n1", 1),
        current("b1", "n3"),
        point("p1", "n1", "interactive-start"),
        point("p2", "n2", "interactive-turn"),
        point("p3", "n3", "interactive-turn"),
    ]
}

/// 已收尾的输入:让"业务已收尾"这条路真的成立过一次,而不是空日志。
fn settled_input() -> Vec<Value> {
    input("r1", "completed", "t1")
}

// ------------------------------------------------------------ 日志与重开辅助

fn journal_path(data_dir: &Path, channel: &str, session_id: &str) -> PathBuf {
    data_dir.join(channel).join(format!("{session_id}.jsonl"))
}

fn journal_text(data_dir: &Path, channel: &str, session_id: &str) -> String {
    std::fs::read_to_string(journal_path(data_dir, channel, session_id)).unwrap()
}

/// 日志里出现过的全部变更(按写入次序)。
fn journal_changes(data_dir: &Path, channel: &str, session_id: &str) -> Vec<Value> {
    journal_text(data_dir, channel, session_id)
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .flat_map(|row| row["changes"].as_array().cloned().unwrap_or_default())
        .collect()
}

fn commit_count(data_dir: &Path, channel: &str, session_id: &str) -> u64 {
    journal_text(data_dir, channel, session_id)
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter_map(|row| row["seq"].as_u64())
        .max()
        .unwrap_or(0)
}

/// 在日志尾部追加一个批次,形状与真实提交一致(seq 续接、整行以换行结束)。
fn append_batch(data_dir: &Path, channel: &str, session_id: &str, changes: &[Value]) {
    let line = json!({"version": 1, "seq": commit_count(data_dir, channel, session_id) + 1, "changes": changes});
    use std::io::Write;
    let mut handle = std::fs::OpenOptions::new()
        .append(true)
        .open(journal_path(data_dir, channel, session_id))
        .unwrap();
    handle.write_all(format!("{line}\n").as_bytes()).unwrap();
    handle.sync_all().unwrap();
}

async fn reopen(
    data_dir: &Path,
    channel: Channel,
    name: &str,
    session_id: &str,
    authorize: Authorize,
    protocol: Arc<ScriptProtocol>,
) -> (AgentServer, Arc<Session>) {
    let server = assemble(data_dir, channel, protocol, authorize);
    let session = server
        .create_session(name, session_id, principal(), None)
        .await
        .unwrap();
    (server, session)
}

/// 一个 datum:建 session、写入若干批次、重开,把命令交给用例。
async fn seeded(
    name: &str,
    channel: Channel,
    batches: Vec<Vec<Value>>,
) -> (
    TempDir,
    Arc<ScriptProtocol>,
    String,
    AgentServer,
    Arc<Session>,
) {
    let data_dir = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let protocol = ScriptProtocol::new();
    let server = assemble(
        data_dir.path(),
        channel.clone(),
        Arc::clone(&protocol),
        allow_all(),
    );
    let session = server
        .create_session(name, &session_id, principal(), None)
        .await
        .unwrap();
    for batch in batches {
        append_batch(data_dir.path(), name, &session_id, &batch);
    }
    drop(session);
    drop(server);
    let (server, session) = reopen(
        data_dir.path(),
        channel,
        name,
        &session_id,
        allow_all(),
        Arc::clone(&protocol),
    )
    .await;
    (data_dir, protocol, session_id, server, session)
}

/// 提交并等待一条输入收尾(证明"业务已收尾"这条路真的走通了一次)。
async fn settle(session: &Arc<Session>, request_id: &str) -> Arc<Submission> {
    let submission = session.submit(request_id, "hi").unwrap();
    submission.wait().await;
    submission
}

// ---------------------------------------------------------------- 场景

/// 一次提交内冻结原分支、写下新分支起点、更新 current 并留下回执;只准备起点。
#[tokio::test]
async fn a_rewind_freezes_the_old_branch_and_selects_a_new_one() {
    use std::time::Duration;

    let data_dir = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let protocol = ScriptProtocol::new();
    protocol.results.lock().unwrap().extend(
        ["A2", "A3"].map(|answer| json!({"type": "result", "text": answer, "stop": "stop"})),
    );
    let server = assemble(
        data_dir.path(),
        chat_channel(),
        Arc::clone(&protocol),
        allow_all(),
    );
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let initial = session.safe_points(None, None, None).unwrap();
    assert_eq!(initial["items"].as_array().unwrap().len(), 1);
    assert_eq!(initial["items"][0]["kind"], "interactive-start");

    // 安全点由真实提交产生:初始化、A1、A2、A3 各保留自己的物理提交版本。
    let mut previous = initial["items"].as_array().unwrap().clone();
    let mut pages = Vec::new();
    for (index, request_id) in ["a1", "a2", "a3"].into_iter().enumerate() {
        let submission = tokio::time::timeout(Duration::from_secs(5), settle(&session, request_id))
            .await
            .unwrap();
        assert_eq!(
            submission.wait().await["status"],
            "completed",
            "{request_id} 必须真实完成"
        );
        let page = session.safe_points(None, None, None).unwrap();
        let items = page["items"].as_array().unwrap();
        assert_eq!(items.len(), index + 2, "每轮新增一个安全点");
        assert_eq!(
            &items[..previous.len()],
            previous.as_slice(),
            "保留初始化和共享前缀"
        );
        assert_eq!(items.last().unwrap()["kind"], "interactive-turn");
        assert_eq!(items.last().unwrap()["nodeId"], page["branch"]["head"]);
        assert_eq!(page["branch"]["branchId"], initial["branch"]["branchId"]);
        previous = items.clone();
        pages.push(page);
    }
    assert_eq!(protocol.calls(), 3, "A1/A2/A3 各调用模型一次");
    let selected = pages[1]["items"].as_array().unwrap().last().unwrap();
    let point_id = selected["pointId"].as_str().unwrap();
    let point_node = selected["nodeId"].as_str().unwrap();
    let old_branch = &pages[2]["branch"];
    let old_branch_id = old_branch["branchId"].as_str().unwrap();
    let old_head = old_branch["head"].as_str().unwrap();
    drop(session);
    drop(server);

    let (server, session) = reopen(
        data_dir.path(),
        chat_channel(),
        "chat",
        &session_id,
        allow_all(),
        Arc::clone(&protocol),
    )
    .await;
    assert_eq!(
        session.safe_points(None, None, None).unwrap(),
        pages[2],
        "冷开保留真实 A 的安全点"
    );
    let before = commit_count(data_dir.path(), "chat", &session_id);
    let inputs_before: Vec<Value> = journal_changes(data_dir.path(), "chat", &session_id)
        .into_iter()
        .filter(|entry| entry["id"].as_str().unwrap().starts_with("input:"))
        .collect();
    let sampled = protocol.calls();
    let receipt = session
        .rewind("op-1", point_id, old_branch_id, old_head)
        .unwrap();

    // 回执逐字段:原 head、新分支(起点 = A2 截点)、本次提交序号。
    assert_eq!(receipt["operationId"], "op-1");
    assert_eq!(receipt["pointId"], point_id);
    assert_eq!(receipt["from"], *old_branch);
    assert_eq!(receipt["branch"]["head"], point_node, "起点 = 截点 node");
    assert_eq!(receipt["created"], true);
    let branch_id = receipt["branch"]["branchId"].as_str().unwrap().to_owned();
    assert!(!branch_id.is_empty());
    assert_ne!(branch_id, old_branch_id, "新分支有独立身份");
    assert_eq!(
        receipt["commitSeq"],
        json!(before + 1),
        "回执记的是本次提交"
    );
    assert_eq!(
        commit_count(data_dir.path(), "chat", &session_id),
        before + 1,
        "整次切换只有一批"
    );

    // 同一批恰四条控制事实:原分支冻结点、新分支起点、current、回执。
    let recorded = journal_changes(data_dir.path(), "chat", &session_id);
    let last_batch: Vec<Value> = journal_text(data_dir.path(), "chat", &session_id)
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .last()
        .and_then(|row| row["changes"].as_array().cloned())
        .unwrap();
    assert_eq!(last_batch.len(), 4, "不夹带业务 node、point 或 input");
    let ids: Vec<&str> = last_batch
        .iter()
        .map(|entry| entry["id"].as_str().unwrap())
        .collect();
    let old_branch_key = format!("branch:{old_branch_id}");
    let new_branch_key = format!("branch:{branch_id}");
    assert_eq!(
        ids,
        vec![
            old_branch_key.as_str(),
            new_branch_key.as_str(),
            "current",
            "rewind:op-1"
        ]
    );
    assert_eq!(last_batch[0]["value"]["frozen"], true, "原分支被冻结");
    assert_eq!(last_batch[0]["value"]["head"], old_head, "冻结不回退 A3");
    assert_eq!(
        last_batch[1]["value"]["createdSeq"],
        json!(before + 1),
        "createdSeq = 创建提交"
    );
    assert_eq!(last_batch[1]["value"]["head"], point_node);
    assert_eq!(last_batch[1]["value"]["baseHead"], point_node);
    assert_eq!(
        last_batch[2]["value"], receipt["branch"],
        "current 指向新分支"
    );
    let mut stored_receipt = receipt.clone();
    stored_receipt.as_object_mut().unwrap().remove("created");
    assert_eq!(last_batch[3]["value"], stored_receipt);

    // 只准备起点:不采样、不接纳输入、不复活旧的。
    assert_eq!(protocol.calls(), sampled, "rewind 不派发模型调用");
    let page = session.safe_points(None, None, None).unwrap();
    assert_eq!(
        page["branch"],
        json!({"branchId": branch_id, "head": point_node}),
        "读取跟随新 current"
    );
    assert_eq!(
        page["items"], pages[1]["items"],
        "B 保留初始化、A1、A2,不含 A3"
    );
    assert_eq!(
        page["items"].as_array().unwrap().len(),
        3,
        "不能把共享前缀降成单点"
    );
    let frozen_page = session
        .safe_points(Some(old_branch_id), None, None)
        .unwrap();
    assert_eq!(frozen_page["branch"], *old_branch);
    assert_eq!(
        frozen_page["items"], pages[2]["items"],
        "冻结 A 仍保留全部原点"
    );
    let inputs_after: Vec<Value> = recorded
        .into_iter()
        .filter(|entry| entry["id"].as_str().unwrap().starts_with("input:"))
        .collect();
    assert_eq!(
        inputs_after, inputs_before,
        "所有 input 事实不变,没有接纳或复活输入"
    );
    let committed = journal_text(data_dir.path(), "chat", &session_id);
    drop(session);
    drop(server);

    let (server, session) = reopen(
        data_dir.path(),
        chat_channel(),
        "chat",
        &session_id,
        allow_all(),
        Arc::clone(&protocol),
    )
    .await;
    assert_eq!(
        session.safe_points(None, None, None).unwrap(),
        page,
        "冷开后 B 的点和 current 一致"
    );
    assert_eq!(
        session
            .safe_points(Some(old_branch_id), None, None)
            .unwrap(),
        frozen_page,
        "冷开后冻结 A 一致"
    );
    let replay = session
        .rewind("op-1", point_id, old_branch_id, old_head)
        .unwrap();
    let mut expected_replay = receipt;
    expected_replay["created"] = json!(false);
    assert_eq!(replay, expected_replay, "冷开后同参返回原回执");
    assert_eq!(
        journal_text(data_dir.path(), "chat", &session_id),
        committed,
        "冷开、读取与回执重试零写入"
    );
    assert_eq!(protocol.calls(), sampled, "冷开和重试也不派发模型");
    drop(session);
    drop(server);
}

/// operationId 三态:同参重放返回原回执、换参冲突、两个操作竞争同一 expectedHead 至多一个成功。
#[tokio::test]
async fn an_operation_id_is_idempotent_and_one_expected_head_switches_once() {
    let (data_dir, protocol, session_id, server, session) = seeded(
        "chat",
        chat_channel(),
        vec![settled_input(), linear_timeline()],
    )
    .await;

    let first = session.rewind("op-1", "p2", "b1", "n3").unwrap();
    let branch_id = first["branch"]["branchId"].as_str().unwrap().to_owned();
    let commits = commit_count(data_dir.path(), "chat", &session_id);

    // 同 ID 同参:原回执,created=false,不再切换也不新增提交。
    let replay = session.rewind("op-1", "p2", "b1", "n3").unwrap();
    assert_eq!(replay["created"], false);
    assert_eq!(replay["branch"], first["branch"], "回执表示原提交结果");
    assert_eq!(replay["commitSeq"], first["commitSeq"]);
    assert_eq!(
        commit_count(data_dir.path(), "chat", &session_id),
        commits,
        "重放不写日志"
    );

    // 同 ID 换任一参数:冲突,不切换。
    for (point, branch, head) in [("p1", "b1", "n3"), ("p2", "b1", "n2")] {
        let error = session.rewind("op-1", point, branch, head).unwrap_err();
        assert_eq!(
            (error.code.as_str(), error.status),
            ("rewind-id-conflict", 409),
            "{point}/{head}"
        );
    }

    // 另一个操作的旧 `{branchId, head}`:branchId 已变 → stale-branch,即使 head 仍是 n2。
    let error = session.rewind("op-2", "p1", "b1", "n3").unwrap_err();
    assert_eq!((error.code.as_str(), error.status), ("stale-branch", 409));
    assert_eq!(
        commit_count(data_dir.path(), "chat", &session_id),
        commits,
        "被拒的操作零写入"
    );

    // 当前分支是共享同一个 head 的空 B:带新 branchId 的第二个操作才可能继续。
    let error = session.rewind("op-2", "p2", "b1", "n2").unwrap_err();
    assert_eq!(error.code, "stale-branch", "只比 head 会让旧 A 复活");
    let second = session.rewind("op-2", "p1", &branch_id, "n2").unwrap();
    assert_eq!(second["from"], json!({"branchId": branch_id, "head": "n2"}));
    assert!(second["branch"]["branchId"] != branch_id, "从 B 再建一条 C");
    assert_eq!(protocol.calls(), 0, "全程没有派发");
    drop(session);
    drop(server);
    drop(data_dir);
}

/// 七种未闭合工作各自拒绝 rewind(不隐式取消、不等待),blocked 与关闭都不等于收尾。
#[tokio::test]
async fn each_open_source_of_work_rejects_the_rewind() {
    let cases: Vec<(&str, bool, Vec<Value>)> = vec![
        ("在途工具调用", false, vec![call("x1", "t1", "running")]),
        // 在途模型调用只由仍活着的输入拥有:那一条带着它的归属输入(Python 同一行同形)。
        (
            "在途模型调用",
            false,
            owned_attempt("r7", "t7", "a1", "pending"),
        ),
        ("排队输入", false, input("r9", "queued", "t9")),
        ("未终结输入", false, input("r8", "accepted", "t8")),
        ("未收尾 child", true, open_child()),
        ("待提交的辅助工作", false, vec![inbox("m1", "pending")]),
        ("活动 loop 调度", false, vec![schedule(Some("loop-1"))]),
        ("blocked 不是收尾", false, input("r7", "blocked", "t7")),
    ];
    for (name, delegating, busy) in cases {
        let channel = if delegating {
            delegating_chat_channel()
        } else {
            chat_channel()
        };
        let (data_dir, _protocol, session_id, server, session) =
            seeded("chat", channel, vec![settled_input(), linear_timeline()]).await;
        let before = journal_text(data_dir.path(), "chat", &session_id);

        append_batch(data_dir.path(), "chat", &session_id, &busy);
        let (server, session) = {
            drop(session);
            drop(server);
            let channel = if delegating {
                delegating_chat_channel()
            } else {
                chat_channel()
            };
            reopen(
                data_dir.path(),
                channel,
                "chat",
                &session_id,
                allow_all(),
                ScriptProtocol::new(),
            )
            .await
        };
        let error = session.rewind("op-1", "p2", "b1", "n3").unwrap_err();
        assert_eq!(
            (error.code.as_str(), error.status),
            ("rewind-busy", 409),
            "{name}"
        );
        assert_eq!(
            session.rewind("op-1", "p2", "b1", "n3").unwrap_err().code,
            "rewind-busy",
            "{name}:重试仍拒"
        );
        let after = journal_text(data_dir.path(), "chat", &session_id);
        assert_eq!(
            &after[..before.len()],
            before,
            "{name}:不创建分支、不写日志"
        );

        // 批次前失败即不发布:重开仍是原 current,没有半个事务。
        drop(session);
        drop(server);
        let channel = if delegating {
            delegating_chat_channel()
        } else {
            chat_channel()
        };
        let (server, session) = reopen(
            data_dir.path(),
            channel,
            "chat",
            &session_id,
            allow_all(),
            ScriptProtocol::new(),
        )
        .await;
        assert_eq!(
            session.safe_points(None, None, None).unwrap()["branch"],
            json!({"branchId": "b1", "head": "n3"}),
            "{name}:重开仍是原 current"
        );
        let error = session.rewind("op-1", "p2", "b1", "n3").unwrap_err();
        assert_eq!(error.code, "rewind-busy", "{name}:忙源仍在,不发布切换");
        drop(session);
        drop(server);
        drop(data_dir);
    }
}

/// pending attempt 只在仍有活输入拥有它时算在途:孤儿事实不挡分叉。
///
/// 两行对照共用同一份日志骨架(依次重开,冷重放后判据必须与实时追加一致):活输入
/// 拥有 pending 时 rewind 仍忙,但 safePoints 精确列出已提交点;把那条输入收尾、只留
/// pending attempt——被停止或崩溃打断的派发的孤儿事实,本地收尾已保存——不再忙,点仍
/// 可见且 rewind 成功。计孤儿会让被取消过的 session 永久不可分叉,合同明令禁止
/// (调用方先停止,之后仍可分叉)。
#[tokio::test]
async fn an_orphan_pending_attempt_leaves_the_timeline_foldable() {
    let orphan = || {
        let mut batch = input("r3", "cancelled", "t3");
        batch.push(attempt("a1", "pending"));
        batch
    };
    let cases: Vec<(&str, Vec<Value>, bool)> = vec![
        (
            "活输入拥有的 pending attempt",
            owned_attempt("r7", "t7", "a1", "pending"),
            true,
        ),
        ("已终结输入下的孤儿 pending attempt", orphan(), false),
    ];
    for (name, extra, busy) in cases {
        let (data_dir, protocol, session_id, server, session) = seeded(
            "chat",
            chat_channel(),
            vec![settled_input(), linear_timeline(), extra],
        )
        .await;
        if busy {
            let page = session.safe_points(None, None, None).unwrap();
            let recorded = journal_changes(data_dir.path(), "chat", &session_id);
            let items = page["items"].as_array().unwrap();
            assert_eq!(
                items
                    .iter()
                    .map(|item| item["pointId"].as_str().unwrap())
                    .collect::<Vec<_>>(),
                ["p1", "p2", "p3"],
                "{name}:busy 只阻 rewind，不隐藏任何已提交合法点"
            );
            for item in items {
                let point_id = item["pointId"].as_str().unwrap();
                let stored = recorded
                    .iter()
                    .find(|entry| entry["id"] == format!("point:{point_id}"))
                    .unwrap()["value"]
                    .clone();
                for (key, value) in stored.as_object().unwrap() {
                    assert_eq!(&item[key], value, "{name}:{point_id} keeps {key}");
                }
                let node_id = stored["nodeId"].as_str().unwrap();
                let node = recorded
                    .iter()
                    .find(|entry| entry["id"] == format!("node:{node_id}"))
                    .unwrap();
                assert_eq!(
                    item["commitSeq"], node["value"]["seq"],
                    "{name}:{point_id} uses the node seq"
                );
                assert_ne!(
                    item["commitSeq"], page["untilCommit"],
                    "{name}:{point_id} is not the page bound"
                );
                assert_eq!(
                    item["branchId"], "b1",
                    "{name}:{point_id} stays on its creating branch"
                );
            }
            let point_count = page["items"].as_array().unwrap().len();
            let branch_id = page["branch"]["branchId"].as_str().unwrap();
            let head = page["branch"]["head"].as_str().unwrap();
            let target_point = page["items"][1]["pointId"].as_str().unwrap();
            let path = journal_path(data_dir.path(), "chat", &session_id);
            let bytes_before_rewind = std::fs::read(&path).unwrap();
            let calls_before_rewind = protocol.calls();

            let error = session
                .rewind("op-1", target_point, branch_id, head)
                .unwrap_err();
            assert_eq!(
                (error.code.as_str(), error.status),
                ("rewind-busy", 409),
                "{name}"
            );
            let after_page = session.safe_points(None, None, None).unwrap();
            assert_eq!(
                after_page, page,
                "{name}:拒绝 rewind 后查询快照与 current 不变"
            );
            assert_eq!(
                after_page["items"].as_array().unwrap().len(),
                point_count,
                "{name}:原点数保留"
            );
            assert_eq!(
                std::fs::read(&path).unwrap(),
                bytes_before_rewind,
                "{name}:忙态查询与 rewind 零写入"
            );
            assert_eq!(protocol.calls(), calls_before_rewind, "{name}:不派发模型");
        } else {
            assert_eq!(
                session.safe_points(None, None, None).unwrap()["items"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|item| item["pointId"].as_str().unwrap())
                    .collect::<Vec<_>>(),
                ["p1", "p2", "p3"],
                "{name}:孤儿事实不挡点"
            );
            let receipt = session.rewind("op-1", "p2", "b1", "n3").unwrap();
            assert_eq!(receipt["created"], true, "{name}:被停止过的派发仍可分叉");
        }
        drop(session);
        drop(server);
        drop(data_dir);
    }
}

/// 关闭已开始同样拒绝:关闭不是业务收尾,不产生新的可分叉边界。
#[tokio::test]
async fn a_closing_session_refuses_the_rewind() {
    let (data_dir, _protocol, _session_id, server, session) = seeded(
        "chat",
        chat_channel(),
        vec![settled_input(), linear_timeline()],
    )
    .await;
    server.close().await;
    let error = session.rewind("op-1", "p2", "b1", "n3").unwrap_err();
    assert_eq!((error.code.as_str(), error.status), ("rewind-busy", 409));
    drop(session);
    drop(data_dir);
}

/// 写入中断两形态:批次前失败不发布;批次已保存而进程在返回前退出,重开得到同一分支与回执。
#[tokio::test]
async fn an_interrupted_write_never_publishes_half_a_switch() {
    // 形态一:切换没有被提交(这里的资格复核没有通过),重开保留旧 current 与旧路径。
    let (data_dir, _protocol, session_id, server, session) = seeded(
        "chat",
        chat_channel(),
        vec![settled_input(), linear_timeline()],
    )
    .await;
    let before = journal_text(data_dir.path(), "chat", &session_id);
    assert_eq!(
        session.rewind("op-1", "p2", "b1", "n2").unwrap_err().code,
        "stale-branch"
    );
    assert_eq!(
        journal_text(data_dir.path(), "chat", &session_id),
        before,
        "不发布任何记录"
    );
    drop(session);
    drop(server);
    let (server, session) = reopen(
        data_dir.path(),
        chat_channel(),
        "chat",
        &session_id,
        allow_all(),
        ScriptProtocol::new(),
    )
    .await;
    assert_eq!(
        session.safe_points(None, None, None).unwrap()["branch"],
        json!({"branchId": "b1", "head": "n3"}),
        "旧状态完整"
    );
    assert_eq!(
        session.safe_points(None, None, None).unwrap()["items"]
            .as_array()
            .unwrap()
            .len(),
        3,
        "原路径的三个点都在"
    );
    drop(session);
    drop(server);
    drop(data_dir);

    // 形态二:完整批次已落盘,进程在返回回执之前退出 —— 重开得到同一新分支与原回执。
    let (data_dir, _protocol, session_id, server, session) = seeded(
        "chat",
        chat_channel(),
        vec![settled_input(), linear_timeline()],
    )
    .await;
    let receipt = session.rewind("op-1", "p2", "b1", "n3").unwrap();
    let branch_id = receipt["branch"]["branchId"].as_str().unwrap().to_owned();
    drop(session);
    drop(server);

    let (server, session) = reopen(
        data_dir.path(),
        chat_channel(),
        "chat",
        &session_id,
        allow_all(),
        ScriptProtocol::new(),
    )
    .await;
    assert_eq!(
        session.safe_points(None, None, None).unwrap()["branch"],
        json!({"branchId": branch_id, "head": "n2"}),
        "重开得到同一新分支"
    );
    let recovered = session.rewind("op-1", "p2", "b1", "n3").unwrap();
    assert_eq!(recovered["created"], false, "重开按已提交回执回答,不再切换");
    assert_eq!(recovered["branch"], receipt["branch"]);
    assert_eq!(recovered["commitSeq"], receipt["commitSeq"]);
    // 没有半个冻结:原分支仍只读且 head 未动,当前只有一条 current。
    let markers: Vec<Value> = journal_changes(data_dir.path(), "chat", &session_id)
        .into_iter()
        .filter(|entry| entry["id"] == "current")
        .map(|entry| entry["value"].clone())
        .collect();
    assert_eq!(markers.len(), 3, "自动 root + 夹具原标记 + 切换后那条");
    assert_eq!(markers[0], json!({"branchId": "b1", "head": "n1"}));
    assert_eq!(markers[1], json!({"branchId": "b1", "head": "n3"}));
    assert_eq!(markers[2], json!({"branchId": branch_id, "head": "n2"}));
    drop(session);
    drop(server);
    drop(data_dir);
}
