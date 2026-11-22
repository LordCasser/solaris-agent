//! safePoints 只读查询(F9-2a)端到端测试。
//!
//! 场景:无时间线记录不虚构分支、固定快照按路径顺序列出点、四类 kind 各出现一次
//! (interactive 两种 + workflow 两种)、分叉后缺省只列当前分支路径上的点(冻结分支
//! 显式点名仍可列)、未知分支/坏记录各自的公开错误、有界分页与 opaque 游标、七种
//! 未闭合工作只令 rewind 拒绝而不再隐藏已提交的点(忙时批次也不产生新点)、关闭中
//! 仍可查旧点、generation/loop 按 kind 拒绝且不发起授权问询、`read` 授权逐次发起、
//! 查询零副作用。
//!
//! 时间线记录由测试按 [records/timeline](../src/records/timeline/README.md) 的合同
//! 追加成一个提交批次:F9-2a 只交付查询层,写下 node/branch/point/current 的那次持久
//! 提交归 F9-2b 的命令层。这里的批次就是命令层将来产出的形状,查询从冷重放后的已
//! 提交事实读它们,与实时追加得到同一投影(计数取的是日志记录,不是状态镜像)。
//!
//! 语言差异:`Session::safe_points` 是同步只读入口(参数按位置,与 `messages` 同族);
//! 重开用 `drop(server)` 释放卷所有权后新建服务,冷加载走 `Session::restore`。

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, Channel, Decision, Delegation, Error, GenerationChannel,
    Initial, InteractiveChannel, LoopChannel, ModelStream, Protocol, Replay, ResolveCredential,
    ServerOptions, Session, ToolDefinition, WorkflowChannel, WorkflowConfiguration,
    WorkflowContext, define_delegation, define_generation_channel, define_interactive_channel,
    define_loop_channel, define_tool, define_workflow_channel,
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

/// 按脚本次序出结果的协议替身;查询层不该调用它,耗尽即失败说明读路径做了工作。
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
            .expect("the read path must not sample");
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

/// 一次性数据目录,drop 时删除。
struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-safe-points-{}", Uuid::new_v4()));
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

fn idle_advance() -> Advance {
    Arc::new(|_checkpoint: Value, _context: WorkflowContext| Box::pin(async { Ok(()) }))
}

fn ask_initial() -> Initial {
    Arc::new(|content: &str| Ok(json!({"question": content})))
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
        replay: Replay::Safe,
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

/// 声明了委派的 chat:未收尾 child 那条来源要求 child 记录能被冷重放收养。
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

fn flow_channel() -> Channel {
    define_workflow_channel(WorkflowChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![probe_configuration()],
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        initial: ask_initial(),
        advance: idle_advance(),
        read_output: None,
        delegation: None,
        timeout_ms: None,
    })
    .unwrap()
    .into()
}

fn generation_channel() -> Channel {
    define_generation_channel(GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Answer briefly.".into(),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn loop_channel() -> Channel {
    define_loop_channel(LoopChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "tick".into(),
        version: "1".into(),
        interval_ms: 3_600_000,
        configurations: vec![probe_configuration()],
        timeout_ms: None,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        initial: ask_initial(),
        advance: idle_advance(),
        read_output: None,
        delegation: None,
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

fn branch(id: &str, head: &str, base_head: &str, created_seq: u64, frozen: bool) -> Value {
    let mut record =
        json!({"branchId": id, "head": head, "baseHead": base_head, "createdSeq": created_seq});
    if frozen {
        record["frozen"] = json!(true);
    }
    change(&format!("branch:{id}"), record)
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
fn input(request_id: &str, status: &str, turn_id: &str, admitted: u64) -> Vec<Value> {
    let mut input = json!({"requestId": request_id, "content": "hi", "status": status, "admittedSeq": admitted});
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
    let mut batch = input(request_id, "accepted", turn_id, 2);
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

/// 一条未收尾 child,且它是唯一未闭合的事实。
///
/// child 记录要求它的父对话仍在工作;主 conversation 在没有任何输入时按
/// `working` 投影(见委派索引的 `main_status`),所以这里刻意不带任何 input 记录,
/// 让"未收尾 child"这一条来源单独成立,不被别的计数掩盖。记录形状取
/// `delegation::child::create` 写入的真实面:稳定 key 与占用它的 `delegationKey`、
/// 出生工具名、开口材料与完整父身份;缺任一项冷重放会按会话损坏拒绝。
fn open_child() -> Vec<Value> {
    let key = "conversation:child:t1:k1";
    vec![
        change(
            key,
            json!({
                "key": key,
                "conversationId": "c-child",
                "messageCount": 1,
                "generation": 1,
                "status": "working",
                "requestId": "r-none",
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
    ]
}

/// 上面那条 child 的收尾事实:同一个日志 id 换成 completed。
fn closed_child() -> Vec<Value> {
    let key = "conversation:child:t1:k1";
    vec![change(
        key,
        json!({
            "key": key,
            "conversationId": "c-child",
            "messageCount": 1,
            "generation": 1,
            "status": "completed",
            "requestId": "r-none",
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
    )]
}

/// 一条线性时间线:n1←n2←n3,三个点。
fn linear_timeline() -> Vec<Value> {
    vec![
        node("n1", None, 1, 1),
        node("n2", Some("n1"), 2, 2),
        node("n3", Some("n2"), 3, 3),
        branch("b1", "n3", "n1", 1, false),
        current("b1", "n3"),
        point("p1", "n1", "interactive-start"),
        point("p2", "n2", "interactive-turn"),
        point("p3", "n3", "interactive-turn"),
    ]
}

/// A:n1←n2←n3(seq 1..3),在 n2 处分叉出 B:n2←n4(seq 5);A 已冻结。
fn forked_timeline() -> Vec<Value> {
    vec![
        node("n1", None, 1, 1),
        node("n2", Some("n1"), 2, 2),
        node("n3", Some("n2"), 3, 3),
        node("n4", Some("n2"), 5, 3),
        branch("b1", "n3", "n1", 1, true),
        branch("b2", "n4", "n2", 5, false),
        current("b2", "n4"),
        point("p1", "n1", "interactive-start"),
        point("p2", "n2", "interactive-turn"),
        point("p3", "n3", "interactive-turn"),
        point("p4", "n4", "interactive-turn"),
    ]
}

/// workflow 的两种 kind 各一个点:从 create 的 root n1 继续,各自的 point 与 node 同批。
fn flow_timeline() -> Vec<Value> {
    vec![
        node("n1", None, 1, 1),
        node("n2", Some("n1"), 2, 2),
        node("n3", Some("n2"), 3, 3),
        branch("b1", "n3", "n1", 1, false),
        current("b1", "n3"),
        point("p1", "n2", "workflow-start"),
        point("p2", "n3", "workflow-checkpoint"),
    ]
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

/// 在日志尾部追加一个批次,形状与真实提交一致(seq 续接、整行以换行结束)。
fn append_batch(data_dir: &Path, channel: &str, session_id: &str, changes: &[Value]) {
    let line = json!({"version": 1, "seq": last_commit(data_dir, channel, session_id) + 1, "changes": changes});
    use std::io::Write;
    let mut handle = std::fs::OpenOptions::new()
        .append(true)
        .open(journal_path(data_dir, channel, session_id))
        .unwrap();
    handle.write_all(format!("{line}\n").as_bytes()).unwrap();
    handle.sync_all().unwrap();
}

/// 把一份时间线夹具按真实提交形状追加:create 批已有 root(n1/p1/b1/current),这里
/// 从它继续——每个 node 与它自己的 point 各占一批,node 的 `seq` 写成该批的真实物理
/// 序号;branch/current 等其余记录附在最后一个只改写记录的批次,新分支的
/// `createdSeq` 取那一批(S3 的固定快照按祖先 node 的 seq 集合取版本,因此承载 point
/// 的批次必须真的在这些 seq 里,不能像旧夹具那样把整条链塞进一批却保留虚构序号)。
fn append_timeline(data_dir: &Path, channel: &str, session_id: &str, changes: &[Value]) {
    let mut batches: Vec<Vec<Value>> = Vec::new();
    let mut owners: std::collections::BTreeMap<String, usize> = std::collections::BTreeMap::new();
    let mut trailing: Vec<Value> = Vec::new();
    for change in changes {
        let id = change["id"].as_str().unwrap_or_default();
        if let Some(node_id) = id.strip_prefix("node:") {
            // create 批已提交 root node 与它的 point:从那里继续,不重复写。
            if node_id == "n1" {
                continue;
            }
            batches.push(vec![change.clone()]);
            owners.insert(node_id.to_owned(), batches.len() - 1);
        } else if id.starts_with("point:") {
            let node = change["value"]["nodeId"].as_str().unwrap_or_default();
            if node == "n1" {
                continue;
            }
            match owners.get(node).copied() {
                Some(index) => batches[index].push(change.clone()),
                None => batches.push(vec![change.clone()]),
            }
        } else {
            trailing.push(change.clone());
        }
    }
    for batch in batches {
        let seq = last_commit(data_dir, channel, session_id) + 1;
        let batch: Vec<Value> = batch
            .into_iter()
            .map(|mut change| {
                // 只有 node 携带"这一批的物理序号";point 记录保持三字段形状。
                if change["id"]
                    .as_str()
                    .is_some_and(|id| id.starts_with("node:"))
                {
                    change["value"]["seq"] = json!(seq);
                }
                change
            })
            .collect();
        append_batch(data_dir, channel, session_id, &batch);
    }
    if !trailing.is_empty() {
        let seq = last_commit(data_dir, channel, session_id) + 1;
        let batch: Vec<Value> = trailing
            .into_iter()
            .map(|mut change| {
                // b1 由 create 批建立,这些只是它的 head revision;新分支就是在承载它
                // 的这一批出生。
                if change["id"]
                    .as_str()
                    .is_some_and(|id| id.starts_with("branch:") && id != "branch:b1")
                {
                    change["value"]["createdSeq"] = json!(seq);
                }
                change
            })
            .collect();
        append_batch(data_dir, channel, session_id, &batch);
    }
}

/// 一次查询的 fixture:新建服务、按原身份冷加载,服务由调用方持有到用例结束。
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

/// 一个宿主裁决:除 `read` 外一律放行,并记下每一次 read 问询。
///
/// 冷加载本身要过 `create` 授权,因此只拦 `read`,否则拿不到 session。
fn read_gated(decision: Decision) -> (Authorize, Arc<Mutex<Vec<Value>>>) {
    let accesses: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let authorize = {
        let accesses = Arc::clone(&accesses);
        Arc::new(move |access: &Value| {
            if access["action"] != "read" {
                return Decision::Allow;
            }
            accesses.lock().unwrap().push(access.clone());
            decision
        }) as Authorize
    };
    (authorize, accesses)
}

/// 放行一切并记下每一次 read 问询。
fn read_recorded() -> (Authorize, Arc<Mutex<Vec<Value>>>) {
    read_gated(Decision::Allow)
}

/// 日志里最后一次的物理提交序号(批次数),即查询快照的 `untilCommit`。
fn last_commit(data_dir: &Path, channel: &str, session_id: &str) -> u64 {
    journal_text(data_dir, channel, session_id)
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter_map(|row| row["seq"].as_u64())
        .max()
        .unwrap_or(0)
}

/// 游标是不透明 hex JSON:测试按同一编码改字段,以验证绑定、耗尽与损坏语义。
fn token_value(token: &str) -> Value {
    let bytes: Vec<u8> = token
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect();
    serde_json::from_slice(&bytes).unwrap()
}

fn token(value: &Value) -> String {
    serde_json::to_vec(value)
        .unwrap()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// 查询返回的 pointId 列表(按返回顺序)。
fn ids(page: &Value) -> Vec<String> {
    page["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["pointId"].as_str().unwrap_or_default().to_owned())
        .collect()
}

// ---------------------------------------------------------------- 场景

/// 创建批已有真实 root 与 interactive-start,读取本身不生成任何记录。
#[tokio::test]
async fn a_new_session_lists_its_committed_root_point() {
    let data_dir = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let protocol = ScriptProtocol::new();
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

    let page = session.safe_points(None, None, None).unwrap();
    assert_eq!(
        page["items"],
        json!([{
            "pointId": "p1",
            "nodeId": "n1",
            "kind": "interactive-start",
            "branchId": "b1",
            "commitSeq": 1
        }])
    );
    assert_eq!(
        page["branch"],
        json!({"branchId": "b1", "head": "n1"}),
        "创建批已建立分支"
    );
    assert_eq!(page["untilCommit"], 1);
    assert!(page["cursor"].is_null());
    assert_eq!(protocol.calls(), 0, "读路径不采样");
    drop(session);
    drop(server);
}

/// 一次查询列出当前路径上的每个点,内容与 records 里的 point 记录逐字段相等。
#[tokio::test]
async fn a_quiet_timeline_lists_the_points_on_its_path() {
    let data_dir = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let protocol = ScriptProtocol::new();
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
    append_timeline(data_dir.path(), "chat", &session_id, &linear_timeline());
    let before = journal_text(data_dir.path(), "chat", &session_id);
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
    let page = session.safe_points(None, None, None).unwrap();
    assert_eq!(ids(&page), ["p1", "p2", "p3"], "根在前的路径顺序");
    assert_eq!(page["branch"], json!({"branchId": "b1", "head": "n3"}));
    assert_eq!(
        page["items"][0],
        json!({
            "pointId": "p1",
            "nodeId": "n1",
            "kind": "interactive-start",
            "branchId": "b1",
            "commitSeq": 1
        })
    );
    assert_eq!(
        page["untilCommit"],
        last_commit(data_dir.path(), "chat", &session_id),
        "快照取的是那一次物理提交序号"
    );

    // 已提交的 point 字段保持原记录。commitSeq 是该 node 的 seq，不是页上界。
    let recorded = journal_changes(data_dir.path(), "chat", &session_id);
    let mut seqs = Vec::new();
    for item in page["items"].as_array().unwrap() {
        let point_id = item["pointId"].as_str().unwrap();
        let stored = recorded
            .iter()
            .find(|entry| entry["id"] == format!("point:{point_id}"))
            .unwrap()["value"]
            .clone();
        for (key, value) in stored.as_object().unwrap() {
            assert_eq!(&item[key], value, "{point_id} keeps {key}");
        }
        let node_id = item["nodeId"].as_str().unwrap();
        let node = recorded
            .iter()
            .find(|entry| entry["id"] == format!("node:{node_id}"))
            .unwrap();
        assert_eq!(item["commitSeq"], node["value"]["seq"], "{point_id}");
        assert_ne!(
            item["commitSeq"], page["untilCommit"],
            "{point_id} is not the page bound"
        );
        assert_eq!(item["branchId"], "b1", "{point_id} was created on b1");
        assert!(item.get("requestId").is_none(), "{point_id}");
        seqs.push(item["commitSeq"].as_u64().unwrap());
    }
    assert_ne!(seqs[0], seqs[1]);
    assert_eq!(
        journal_text(data_dir.path(), "chat", &session_id),
        before,
        "只读:查询不改日志一个字节"
    );
    assert_eq!(protocol.calls(), 0, "只读查询没有发起模型调用");
    drop(session);
    drop(server);
}

/// 重复查询给完全相同的结果(固定快照),且零写入。
#[tokio::test]
async fn repeated_queries_are_identical_and_write_nothing() {
    let data_dir = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let protocol = ScriptProtocol::new();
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
    append_timeline(data_dir.path(), "chat", &session_id, &linear_timeline());
    let before = journal_text(data_dir.path(), "chat", &session_id);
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
    let first = session.safe_points(None, None, None).unwrap();
    let second = session.safe_points(None, None, None).unwrap();
    assert_eq!(first, second);
    assert_eq!(journal_text(data_dir.path(), "chat", &session_id), before);
    drop(session);
    drop(server);
}

/// 四类 kind 各出现一次:interactive 两种来自真实记录,workflow 两种同样。
#[tokio::test]
async fn all_four_kinds_are_reported() {
    let data_dir = TempDir::new();
    let chat_id = Uuid::new_v4().to_string();
    let protocol = ScriptProtocol::new();
    let server = assemble(
        data_dir.path(),
        chat_channel(),
        Arc::clone(&protocol),
        allow_all(),
    );
    let session = server
        .create_session("chat", &chat_id, principal(), None)
        .await
        .unwrap();
    append_timeline(data_dir.path(), "chat", &chat_id, &linear_timeline());
    drop(session);
    drop(server);
    let (server, session) = reopen(
        data_dir.path(),
        chat_channel(),
        "chat",
        &chat_id,
        allow_all(),
        Arc::clone(&protocol),
    )
    .await;
    let page = session.safe_points(None, None, None).unwrap();
    let kinds: Vec<&str> = page["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["kind"].as_str().unwrap())
        .collect();
    assert_eq!(
        kinds,
        ["interactive-start", "interactive-turn", "interactive-turn"]
    );
    drop(session);
    drop(server);

    let flow_id = Uuid::new_v4().to_string();
    let server = assemble(
        data_dir.path(),
        flow_channel(),
        Arc::clone(&protocol),
        allow_all(),
    );
    let session = server
        .create_session("flow", &flow_id, principal(), None)
        .await
        .unwrap();
    append_timeline(data_dir.path(), "flow", &flow_id, &flow_timeline());
    drop(session);
    drop(server);
    let (server, session) = reopen(
        data_dir.path(),
        flow_channel(),
        "flow",
        &flow_id,
        allow_all(),
        Arc::clone(&protocol),
    )
    .await;
    let flow_page = session.safe_points(None, None, None).unwrap();
    let flow_kinds: Vec<&str> = flow_page["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["kind"].as_str().unwrap())
        .collect();
    assert_eq!(flow_kinds, ["workflow-start", "workflow-checkpoint"]);
    drop(session);
    drop(server);
}

/// 缺省只列当前分支路径上的点;显式点名冻结分支时读到的是它自己的点。
#[tokio::test]
async fn a_query_covers_one_branch_path_at_a_time() {
    let data_dir = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let protocol = ScriptProtocol::new();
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
    append_timeline(data_dir.path(), "chat", &session_id, &forked_timeline());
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
    let page = session.safe_points(None, None, None).unwrap();
    assert_eq!(ids(&page), ["p1", "p2", "p4"], "B 的链不含 A3,所以 p3 不在");
    assert_eq!(page["branch"], json!({"branchId": "b2", "head": "n4"}));

    let frozen = session.safe_points(Some("b1"), None, None).unwrap();
    assert_eq!(ids(&frozen), ["p1", "p2", "p3"], "冻结分支只读但仍可列点");
    assert_eq!(frozen["branch"], json!({"branchId": "b1", "head": "n3"}));
    drop(session);
    drop(server);
}

/// 未知分支是读层自己的公开错误,不当作损坏,也不当作空结果。
#[tokio::test]
async fn an_unknown_branch_is_rejected() {
    let data_dir = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let protocol = ScriptProtocol::new();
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
    append_timeline(data_dir.path(), "chat", &session_id, &linear_timeline());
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
    let error = session.safe_points(Some("nope"), None, None).unwrap_err();
    assert_eq!(
        (error.code.as_str(), error.status),
        ("invalid-branch-id", 400)
    );
    drop(session);
    drop(server);
}

/// 时间线记录本身坏(点点名一个不存在的 node)时拒绝整次查询,不降级成空页。
#[tokio::test]
async fn a_damaged_timeline_is_damage_not_an_empty_page() {
    let data_dir = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let protocol = ScriptProtocol::new();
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
    let mut broken = linear_timeline();
    broken.retain(|entry| entry["id"] != "point:p3");
    broken.push(point("p3", "n-gone", "interactive-turn"));
    append_timeline(data_dir.path(), "chat", &session_id, &broken);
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
    let error = session.safe_points(None, None, None).unwrap_err();
    assert_eq!(
        (error.code.as_str(), error.status),
        ("corrupt-session", 503)
    );
    drop(session);
    drop(server);
}

/// 有界列表:缺省 50、1..=200、cursor 向后推进,位置达到或超过点数都按耗尽给空页,
/// 坏 limit 另有码。
#[tokio::test]
async fn the_page_is_bounded_and_cursor_forward_only() {
    let data_dir = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let protocol = ScriptProtocol::new();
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
    append_timeline(data_dir.path(), "chat", &session_id, &linear_timeline());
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
    let first = session.safe_points(None, None, Some(2)).unwrap();
    assert_eq!(ids(&first), ["p1", "p2"]);
    let cursor = first["cursor"]
        .as_str()
        .expect("还有更多时给出不透明游标")
        .to_owned();
    let bound = token_value(&cursor);
    assert_eq!(bound["kind"], "safe-points", "游标绑定读取种类");
    let second = session.safe_points(None, Some(&cursor), Some(2)).unwrap();
    assert_eq!(ids(&second), ["p3"]);
    assert!(second["cursor"].is_null(), "读完不再给游标");
    // 位置恰好等于点数以及超过点数(都按耗尽处理)是空页;坏游标只有格式/绑定/种类问题。
    let mut exhausted = bound.clone();
    exhausted["nextPosition"] = json!(3);
    let empty = session
        .safe_points(None, Some(&token(&exhausted)), None)
        .unwrap();
    assert_eq!(empty["items"], json!([]));
    assert!(empty["cursor"].is_null());
    let mut beyond = bound.clone();
    beyond["nextPosition"] = json!(9);
    let empty = session
        .safe_points(None, Some(&token(&beyond)), None)
        .unwrap();
    assert_eq!(empty["items"], json!([]), "超过点数按耗尽返回空页");
    assert!(empty["cursor"].is_null());
    for limit in [Some(0), Some(201)] {
        assert_eq!(
            session.safe_points(None, None, limit).unwrap_err().code,
            "invalid-input",
            "limit {limit:?}"
        );
    }
    assert_eq!(
        session.safe_points(None, None, Some(200)).unwrap()["items"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        session.safe_points(None, None, None).unwrap()["items"]
            .as_array()
            .unwrap()
            .len(),
        3,
        "缺省页大小 50"
    );
    drop(session);
    drop(server);
}

/// 七种未闭合工作各自让 rewind 忙而不再隐藏已提交的点:每条来源单独与"没有它"的
/// 同一份日志对照。
///
/// 每个用例自带基线批次与忙时批次:基线在冷重放后必须列出预期的点,追加那一条
/// 事实后点照旧列出、但不产生新点,同一快照上的 rewind 必须是 `rewind-busy`。
/// 这样任何一种计数被摘掉时,对应那一行必红(变异可杀)。
#[tokio::test]
async fn each_open_source_of_work_keeps_points_and_busy_rewind() {
    let settled = || input("r1", "completed", "t1", 1);
    let cases: Vec<(&str, bool, Vec<Value>, Vec<Value>)> = vec![
        (
            "在途工具调用",
            false,
            settled(),
            vec![call("x1", "t1", "running")],
        ),
        (
            "在途模型调用",
            false,
            settled(),
            owned_attempt("r7", "t7", "a1", "pending"),
        ),
        ("排队输入", false, settled(), input("r9", "queued", "t9", 2)),
        (
            "未终结输入",
            false,
            settled(),
            input("r8", "accepted", "t8", 2),
        ),
        // child 要求父对话仍在工作:基线不带任何 input,唯一未闭合事实就是这条 child。
        ("未收尾 child", true, Vec::new(), open_child()),
        (
            "待提交的辅助工作",
            false,
            settled(),
            vec![inbox("m1", "pending")],
        ),
        (
            "活动 loop 调度",
            false,
            settled(),
            vec![schedule(Some("loop-1"))],
        ),
    ];
    for (name, delegating, extra_quiet, busy) in cases {
        let data_dir = TempDir::new();
        let session_id = Uuid::new_v4().to_string();
        let protocol = ScriptProtocol::new();
        let channel = if delegating {
            delegating_chat_channel()
        } else {
            chat_channel()
        };
        let server = assemble(
            data_dir.path(),
            channel.clone(),
            Arc::clone(&protocol),
            allow_all(),
        );
        let session = server
            .create_session("chat", &session_id, principal(), None)
            .await
            .unwrap();
        let quiet = {
            let mut batch = linear_timeline();
            batch.extend(extra_quiet);
            batch
        };
        append_timeline(data_dir.path(), "chat", &session_id, &quiet);
        drop(session);
        drop(server);

        // 对照:同一份日志在追加那条事实之前列出全部三个点。
        let (server, session) = reopen(
            data_dir.path(),
            channel.clone(),
            "chat",
            &session_id,
            allow_all(),
            Arc::clone(&protocol),
        )
        .await;
        assert_eq!(
            ids(&session.safe_points(None, None, None).unwrap()),
            ["p1", "p2", "p3"],
            "{name}:对照"
        );
        drop(session);
        drop(server);

        append_batch(data_dir.path(), "chat", &session_id, &busy);
        let (server, session) = reopen(
            data_dir.path(),
            channel,
            "chat",
            &session_id,
            allow_all(),
            Arc::clone(&protocol),
        )
        .await;
        let page = session.safe_points(None, None, None).unwrap();
        assert_eq!(
            ids(&page),
            ["p1", "p2", "p3"],
            "{name}:已提交的点不因后来的忙态隐藏"
        );
        assert!(!page["branch"].is_null(), "{name}:忙时的分支快照仍成立");
        assert_eq!(
            ids(&session.safe_points(Some("b1"), None, None).unwrap()),
            ["p1", "p2", "p3"],
            "{name}:换分支同样只列已提交的点"
        );
        assert!(
            !busy.iter().any(|change| change["id"]
                .as_str()
                .is_some_and(|id| id.starts_with("point:"))),
            "{name}:忙时批次不产生新点"
        );
        let branch = page["branch"].clone();
        let journal = journal_text(data_dir.path(), "chat", &session_id);
        let refusal = session.compact("compact", &branch).await.unwrap_err();
        assert_eq!(
            (refusal.code.as_str(), refusal.status),
            ("compaction-busy", 409),
            "{name}"
        );
        let error = session
            .rewind(
                &Uuid::new_v4().to_string(),
                "p3",
                branch["branchId"].as_str().unwrap(),
                branch["head"].as_str().unwrap(),
            )
            .unwrap_err();
        assert_eq!(
            (error.code.as_str(), error.status),
            ("rewind-busy", 409),
            "{name}:分叉仍按当前忙态拒绝"
        );
        assert_eq!(
            journal_text(data_dir.path(), "chat", &session_id),
            journal,
            "{name}:查询与被拒的分叉都零写入"
        );
        drop(session);
        drop(server);
    }
}

/// 同一批 child 记录换成收尾状态后,点重新可见:排除它的是 child 的状态而非记录存在。
#[tokio::test]
async fn a_settled_child_is_no_longer_open_work() {
    let data_dir = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let protocol = ScriptProtocol::new();
    let server = assemble(
        data_dir.path(),
        delegating_chat_channel(),
        Arc::clone(&protocol),
        allow_all(),
    );
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    append_timeline(data_dir.path(), "chat", &session_id, &linear_timeline());
    append_batch(data_dir.path(), "chat", &session_id, &open_child());
    drop(session);
    drop(server);

    let (server, session) = reopen(
        data_dir.path(),
        delegating_chat_channel(),
        "chat",
        &session_id,
        allow_all(),
        Arc::clone(&protocol),
    )
    .await;
    let page = session.safe_points(None, None, None).unwrap();
    assert_eq!(
        ids(&page),
        ["p1", "p2", "p3"],
        "child 仍 working 时已提交的点照列"
    );
    let branch = page["branch"].clone();
    let error = session
        .rewind(
            &Uuid::new_v4().to_string(),
            "p3",
            branch["branchId"].as_str().unwrap(),
            branch["head"].as_str().unwrap(),
        )
        .unwrap_err();
    assert_eq!(
        (error.code.as_str(), error.status),
        ("rewind-busy", 409),
        "分叉仍按当前忙态拒绝"
    );
    drop(session);
    drop(server);

    append_batch(data_dir.path(), "chat", &session_id, &closed_child());
    let (server, session) = reopen(
        data_dir.path(),
        delegating_chat_channel(),
        "chat",
        &session_id,
        allow_all(),
        Arc::clone(&protocol),
    )
    .await;
    assert_eq!(
        ids(&session.safe_points(None, None, None).unwrap()),
        ["p1", "p2", "p3"],
        "child 收尾后同一条记录不再挡住分叉"
    );
    drop(session);
    drop(server);
}

/// 已收尾的事实不挡路:闭合的调用、失败的 attempt、已消费的收件与空闲调度仍给出点。
#[tokio::test]
async fn closed_facts_do_not_keep_the_timeline_busy() {
    let data_dir = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let protocol = ScriptProtocol::new();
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
    let mut quiet = linear_timeline();
    quiet.extend(input("r1", "completed", "t1", 1));
    append_timeline(data_dir.path(), "chat", &session_id, &quiet);
    drop(session);
    drop(server);

    append_batch(
        data_dir.path(),
        "chat",
        &session_id,
        &[
            call("x1", "t1", "succeeded"),
            attempt("a1", "failed"),
            inbox("m1", "consumed"),
            inbox("m2", "discarded"),
            schedule(None),
        ],
    );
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
        ids(&session.safe_points(None, None, None).unwrap()),
        ["p1", "p2", "p3"]
    );
    drop(session);
    drop(server);
}

/// pending attempt 只在仍有活输入拥有它时算在途:孤儿事实不挡查询也不挡分叉。
///
/// 三条对照同形于 Python `test_a_pending_attempt_is_in_flight_only_while_an_input_owns_it`
/// 与 TS 的 `orphan` 段:活输入拥有的 pending 忙;同一条 attempt 留在已终结的输入下
/// 就是孤儿事实(每次 attempt 的终态都先于它的输入终态写下,本地收尾已保存),不忙。
/// 判据在重开后必须一致——查询与命令读的都是冷重放后的同一份已提交记录。
#[tokio::test]
async fn an_orphan_pending_attempt_does_not_keep_the_timeline_busy() {
    let cases: Vec<(&str, Vec<Value>, bool)> = vec![
        (
            "活输入拥有的 pending attempt",
            owned_attempt("r7", "t7", "a1", "pending"),
            true,
        ),
        (
            "已终结输入下的孤儿 pending attempt",
            {
                let mut batch = input("r3", "cancelled", "t3", 2);
                batch.push(attempt("a1", "pending"));
                batch
            },
            false,
        ),
    ];
    for (name, extra, busy) in cases {
        let data_dir = TempDir::new();
        let session_id = Uuid::new_v4().to_string();
        let protocol = ScriptProtocol::new();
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
        let mut batch = linear_timeline();
        batch.extend(input("r1", "completed", "t1", 1));
        batch.extend(extra);
        append_timeline(data_dir.path(), "chat", &session_id, &batch);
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
        let page = session.safe_points(None, None, None).unwrap();
        assert_eq!(ids(&page), ["p1", "p2", "p3"], "{name}:已提交的点照列");
        let branch = page["branch"].clone();
        let outcome = session.rewind(
            &Uuid::new_v4().to_string(),
            "p3",
            branch["branchId"].as_str().unwrap(),
            branch["head"].as_str().unwrap(),
        );
        let expected_branch = if busy {
            let error = outcome.unwrap_err();
            assert_eq!(
                (error.code.as_str(), error.status),
                ("rewind-busy", 409),
                "{name}:活输入拥有的 pending 仍挡住分叉"
            );
            branch
        } else {
            let receipt = outcome.unwrap();
            json!({
                "branchId": receipt["branch"]["branchId"],
                "head": receipt["branch"]["head"]
            })
        };
        assert_eq!(
            session.safe_points(None, None, None).unwrap()["branch"],
            expected_branch,
            "{name}:查询反映原分支或成功 rewind 的新分支"
        );
        drop(session);
        drop(server);
    }
}

/// blocked 检查点不等于业务收尾:它挡住分叉,但 session 仍可查询。
#[tokio::test]
async fn a_blocked_checkpoint_is_not_closure() {
    let data_dir = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let protocol = ScriptProtocol::new();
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
    let timeline = linear_timeline();
    let current_branch_id = timeline
        .iter()
        .find(|record| record["id"] == "current")
        .and_then(|record| record["value"]["branchId"].as_str())
        .unwrap()
        .to_owned();
    append_timeline(data_dir.path(), "chat", &session_id, &timeline);
    drop(session);
    drop(server);

    let mut blocked_input = input("r7", "blocked", "t7", 1);
    blocked_input[0]["value"]["branchId"] = json!(current_branch_id.as_str());
    append_batch(data_dir.path(), "chat", &session_id, &blocked_input);
    let (server, session) = reopen(
        data_dir.path(),
        chat_channel(),
        "chat",
        &session_id,
        allow_all(),
        Arc::clone(&protocol),
    )
    .await;
    let journal = journal_text(data_dir.path(), "chat", &session_id);
    let page = session.safe_points(None, None, None).unwrap();
    assert_eq!(ids(&page), ["p1", "p2", "p3"], "blocked 不抹去已提交的点");
    let branch = page["branch"].clone();
    let error = session
        .rewind(
            &Uuid::new_v4().to_string(),
            "p3",
            branch["branchId"].as_str().unwrap(),
            branch["head"].as_str().unwrap(),
        )
        .unwrap_err();
    assert_eq!(
        (error.code.as_str(), error.status),
        ("rewind-busy", 409),
        "blocked 仍不是可分叉的边界"
    );
    let view = session.view().unwrap();
    assert_eq!(view["status"], "blocked", "查询仍可用");
    assert_eq!(view["active"], true, "blocked 输入仍活动");
    assert_eq!(
        view["branch"]["branchId"], current_branch_id,
        "view 仍投影当前分支"
    );
    assert_eq!(
        journal_text(data_dir.path(), "chat", &session_id),
        journal,
        "safePoints、被拒 rewind 与 view 查询零写入"
    );
    drop(session);
    drop(server);
}

/// 关闭已开始仍列出已提交的点:关闭不是业务收尾,抹掉历史点同样不是它的职责。
#[tokio::test]
async fn a_closing_session_keeps_its_committed_points() {
    let data_dir = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let protocol = ScriptProtocol::new();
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
    let mut quiet = linear_timeline();
    quiet.extend(input("r1", "completed", "t1", 1));
    append_timeline(data_dir.path(), "chat", &session_id, &quiet);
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
        ids(&session.safe_points(None, None, None).unwrap()),
        ["p1", "p2", "p3"],
        "关闭前仍可见"
    );
    let until = session.safe_points(None, None, None).unwrap()["untilCommit"].clone();
    server.close().await;
    let page = session.safe_points(None, None, None).unwrap();
    assert_eq!(ids(&page), ["p1", "p2", "p3"], "关闭中已提交的点仍可查");
    assert_eq!(
        page["untilCommit"], until,
        "关闭不新增提交,快照上界仍是那一次"
    );
    drop(session);
}

/// generation 与 loop 按 kind 拒绝:即使日志里已有时间线记录也不给出点,且不发起授权问询。
#[tokio::test]
async fn generation_and_loop_are_not_supported() {
    for (name, channel) in [("gen", generation_channel()), ("tick", loop_channel())] {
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
        append_timeline(data_dir.path(), name, &session_id, &linear_timeline());
        drop(session);
        drop(server);

        // 冷加载本身要过 create 授权,所以只记 read 问询:kind 判在授权之前。
        let (authorize, accesses) = read_recorded();
        let (server, session) = reopen(
            data_dir.path(),
            channel.clone(),
            name,
            &session_id,
            authorize,
            Arc::clone(&protocol),
        )
        .await;
        let error = session.safe_points(None, None, None).unwrap_err();
        assert_eq!(
            (error.code.as_str(), error.status),
            ("unsupported-capability", 400),
            "{name}"
        );
        assert!(
            accesses.lock().unwrap().is_empty(),
            "{name}:kind 先判,不发起 read 授权问询"
        );
        drop(session);
        drop(server);
    }
}

/// 读授权逐次在句柄层发起:拒绝是 `forbidden` 403,当前无法确认是 503,描述带动作与主体。
#[tokio::test]
async fn the_query_runs_under_the_current_read_authority() {
    for (decision, code, status) in [
        (Decision::Deny, "forbidden", 403_u16),
        (Decision::Unknown, "authorization-unavailable", 503),
    ] {
        let data_dir = TempDir::new();
        let session_id = Uuid::new_v4().to_string();
        let protocol = ScriptProtocol::new();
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
        append_timeline(data_dir.path(), "chat", &session_id, &linear_timeline());
        let before = journal_text(data_dir.path(), "chat", &session_id);
        drop(session);
        drop(server);

        let (authorize, accesses) = read_gated(decision);
        let (server, session) = reopen(
            data_dir.path(),
            chat_channel(),
            "chat",
            &session_id,
            authorize,
            Arc::clone(&protocol),
        )
        .await;
        let error = session.safe_points(None, None, None).unwrap_err();
        assert_eq!(
            (error.code.as_str(), error.status),
            (code, status),
            "{code}"
        );
        let asked = accesses.lock().unwrap();
        assert_eq!(asked.len(), 1, "一次查询一次 read 授权");
        assert_eq!(asked[0]["action"], "read");
        assert_eq!(asked[0]["channel"], "chat");
        assert_eq!(asked[0]["sessionId"], session_id.as_str());
        assert_eq!(asked[0]["principal"], principal());
        drop(asked);
        assert_eq!(
            journal_text(data_dir.path(), "chat", &session_id),
            before,
            "被拒的查询同样零写入"
        );
        drop(session);
        drop(server);
    }
}

/// 查询不切换分支、不恢复、不接纳输入:日志字节与 current 标记一字未动。
#[tokio::test]
async fn a_query_never_switches_branch_or_resumes_work() {
    let data_dir = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let protocol = ScriptProtocol::new();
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
    append_timeline(data_dir.path(), "chat", &session_id, &forked_timeline());
    let before = journal_text(data_dir.path(), "chat", &session_id);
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
        journal_text(data_dir.path(), "chat", &session_id),
        before,
        "冷重放不写日志"
    );
    let page = session.safe_points(None, None, None).unwrap();
    let frozen = session.safe_points(Some("b1"), None, None).unwrap();
    assert_eq!(
        page["branch"],
        json!({"branchId": "b2", "head": "n4"}),
        "列冻结分支的点不改变当前分支"
    );
    assert_eq!(ids(&frozen), ["p1", "p2", "p3"]);
    assert_eq!(
        journal_text(data_dir.path(), "chat", &session_id),
        before,
        "两次查询零写入"
    );

    let markers: Vec<Value> = journal_changes(data_dir.path(), "chat", &session_id)
        .iter()
        .filter(|entry| entry["id"] == "current")
        .map(|entry| entry["value"].clone())
        .collect();
    assert_eq!(
        markers,
        vec![
            json!({"branchId": "b1", "head": "n1"}),
            json!({"branchId": "b2", "head": "n4"})
        ],
        "自动 root 与夹具 current 各一条,查询未改写"
    );
    assert_eq!(protocol.calls(), 0, "查询不派发任何执行");
    drop(session);
    drop(server);
}
