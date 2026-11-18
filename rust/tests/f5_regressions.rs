//! F5 修复批回归(P0/P1 + B):与 `/tmp/solaris-f5-probe` 探针一一对应的
//! 正向回归,另加 M1/M2 迟到结果路径的负控说明。
//!
//! 覆盖:授权看 prepared、调查/child 的迟到 end 守卫、停止窗口(open_running
//! 幂等、派发前 settled 复查、迟到结果丢弃、残留扫清)、参数唯一持久与派发
//! 前上限、read_artifact 来源/归属/字符边界、save/finish 复查、attempt 与
//! 缓存同批、内联放大物化、end 证据与 error message、workflow 限额。
//!
//! 变异对应:M1 = 移除派发前的 settled 复查(外部动作在停止后执行);
//! M2 = 移除 open_running/commit 守卫(迟到结果改写已闭合调用、重复配对)。
//! `stop_during_tool_authorization_*` 在 M1 下必红,`late_end_after_stop_*`
//! 在 M2 下必红。自带替身与临时目录,与其他集成测试二进制互不共享代码。

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, CancelOptions, Decision, Delegation, Execute,
    InteractiveChannel, ModelStream, Parse, Protocol, Replay, ServerOptions, Session, ToModel,
    ToolDefinition, WorkflowChannel, WorkflowConfiguration, WorkflowContext, define_delegation,
    define_interactive_channel, define_tool, define_workflow_channel,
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

fn secret() -> solaris_agent::ResolveCredential {
    Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into()))
}

fn text_result(text: &str) -> Value {
    json!({"type": "result", "text": text, "stop": "stop"})
}

/// 一次工具调用结果事件;每项是 (名字, 原始参数字符串)。
fn tool_result(calls: &[(&str, &str)]) -> Value {
    json!({
        "type": "result",
        "text": "",
        "stop": "tools",
        "toolCalls": calls.iter().enumerate().map(|(index, (name, arguments))| json!({
            "id": format!("call_{index}"),
            "name": name,
            "arguments": arguments,
        })).collect::<Vec<_>>(),
    })
}

/// 按脚本次序产出 result;脚本用尽后返回固定兜底文本。
struct ScriptProtocol {
    requests: Mutex<Vec<Value>>,
    results: Mutex<Vec<Value>>,
}

impl ScriptProtocol {
    fn new(results: &[Value]) -> Arc<Self> {
        Arc::new(Self {
            requests: Mutex::new(Vec::new()),
            results: Mutex::new(results.to_vec()),
        })
    }
}

#[async_trait]
impl Protocol for ScriptProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream, solaris_agent::Error> {
        self.requests.lock().unwrap().push(request);
        let fallback = json!({"type": "result", "text": "done", "stop": "stop"});
        let result = {
            let mut results = self.results.lock().unwrap();
            if results.is_empty() {
                fallback
            } else {
                results.remove(0)
            }
        };
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

/// 按请求内容动态决定的协议替身:decide 收到 (本次序号, 完整请求)。
struct DynamicProtocol {
    requests: Mutex<Vec<Value>>,
    decide: Box<dyn Fn(usize, &Value) -> Value + Send + Sync>,
}

impl DynamicProtocol {
    fn new(decide: impl Fn(usize, &Value) -> Value + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            requests: Mutex::new(Vec::new()),
            decide: Box::new(decide),
        })
    }

    fn calls(&self) -> usize {
        self.requests.lock().unwrap().len()
    }
}

#[async_trait]
impl Protocol for DynamicProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream, solaris_agent::Error> {
        let index = {
            let mut requests = self.requests.lock().unwrap();
            requests.push(request.clone());
            requests.len() - 1
        };
        let result = (self.decide)(index, &request);
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-f5-regression-{}", Uuid::new_v4()));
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

fn wait_for(what: &str, check: impl Fn() -> bool) {
    let started = Instant::now();
    while !check() {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "timeout waiting for {what}"
        );
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn journal_path(data_dir: &Path, channel: &str, session_id: &str) -> PathBuf {
    data_dir.join(channel).join(format!("{session_id}.jsonl"))
}

fn journal_file_changes(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .flat_map(|row| row["changes"].as_array().cloned().unwrap_or_default())
        .collect()
}

fn stop_persisted(path: &Path) -> bool {
    journal_file_changes(path)
        .iter()
        .any(|change| change["id"] == "stop")
}

/// 授权访问记录 + 首次命中 `tool` 时打开 gate 并等待停止决定落盘的宿主回调。
///
/// 这是"授权等待期间发生停止"的确定性停止窗口(probe 同款)。
fn stop_window_authorize(
    journal: PathBuf,
    tool: &'static str,
    gate: Arc<AtomicBool>,
    accesses: Arc<Mutex<Vec<Value>>>,
) -> Authorize {
    let armed = Arc::new(AtomicBool::new(true));
    let armed_for_callback = Arc::clone(&armed);
    Arc::new(move |access: &Value| {
        accesses.lock().unwrap().push(access.clone());
        let matches = access["action"] == "execute"
            && access
                .get("tool")
                .is_some_and(|subject| subject["name"] == tool);
        if matches && armed_for_callback.swap(false, Ordering::SeqCst) {
            gate.store(true, Ordering::SeqCst);
            wait_for("stop decision", || stop_persisted(&journal));
        }
        Decision::Allow
    })
}

fn journal_changes(data_dir: &Path, channel: &str, session_id: &str) -> Vec<Value> {
    journal_file_changes(&journal_path(data_dir, channel, session_id))
}

/// 按 callRef 折叠出最后一次写入的 call 记录。
fn final_call_records(data_dir: &Path, channel: &str, session_id: &str) -> Vec<Value> {
    let mut map = std::collections::BTreeMap::<String, Value>::new();
    for change in journal_changes(data_dir, channel, session_id) {
        if let Some(reference) = change["id"]
            .as_str()
            .and_then(|id| id.strip_prefix("call:"))
        {
            map.insert(reference.to_owned(), change["value"].clone());
        }
    }
    map.into_values().collect()
}

fn receipts_for(data_dir: &Path, channel: &str, session_id: &str, call_ref: &str) -> Vec<Value> {
    journal_changes(data_dir, channel, session_id)
        .into_iter()
        .filter(|change| {
            change["id"]
                .as_str()
                .is_some_and(|id| id.starts_with("message:"))
                && change["value"]["role"] == "tool"
                && change["value"]["callRef"] == call_ref
        })
        .map(|change| change["value"].clone())
        .collect()
}

fn echo_tool(
    execute: Execute,
    parameters: Value,
    parse: Option<Parse>,
    to_model: Option<ToModel>,
    sources: Vec<String>,
) -> ToolDefinition {
    define_tool(ToolDefinition {
        name: "probe".into(),
        description: "Probe tool.".into(),
        parameters,
        parse,
        execute,
        to_model,
        sources,
        replay: Replay::Unsafe,
    })
    .unwrap()
}

fn named_tool(name: &str, execute: Execute, parameters: Value) -> ToolDefinition {
    define_tool(ToolDefinition {
        name: name.into(),
        description: "Probe tool.".into(),
        parameters,
        parse: None,
        execute,
        to_model: None,
        sources: Vec::new(),
        replay: Replay::Unsafe,
    })
    .unwrap()
}

fn counting_execute(counter: Arc<AtomicUsize>) -> Execute {
    Arc::new(move |_context: Value| {
        let counter = Arc::clone(&counter);
        Box::pin(async move {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(json!({"ok": true}))
        })
    })
}

fn interactive_channel(tool_names: Vec<String>) -> InteractiveChannel {
    InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        tools: (!tool_names.is_empty()).then_some(tool_names),
        ..Default::default()
    }
}

fn interactive_server(
    data_dir: &Path,
    channel: InteractiveChannel,
    authorize: Authorize,
    protocol: Arc<dyn Protocol>,
    tools: Vec<ToolDefinition>,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![define_interactive_channel(channel).unwrap().into()],
        providers: vec![provider()],
        authorize,
        resolve_credential: secret(),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: tools,
    })
    .unwrap()
}

fn end_schema() -> Value {
    json!({"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]})
}

fn investigation_configuration(name: &str) -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: name.into(),
        model: "prov/text".into(),
        instructions: "Investigate.".into(),
        end: Some(end_schema()),
        ..Default::default()
    }
}

fn workflow_server(
    data_dir: &Path,
    channel: WorkflowChannel,
    authorize: Authorize,
    protocol: Option<Arc<dyn Protocol>>,
    tools: Vec<ToolDefinition>,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![define_workflow_channel(channel).unwrap().into()],
        providers: vec![provider()],
        authorize,
        resolve_credential: secret(),
        protocol,
        mcp_sources: Vec::new(),
        registered_tools: tools,
    })
    .unwrap()
}

fn workflow_channel(
    configurations: Vec<WorkflowConfiguration>,
    advance: Advance,
) -> WorkflowChannel {
    WorkflowChannel {
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(),
        version: "1".into(),
        configurations,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        initial: Arc::new(|content: &str| Ok(json!({"input": content}))),
        advance,
        read_output: None,
        delegation: None,
        timeout_ms: None,
    }
}

fn workflow_record(data_dir: &Path, session: &Session) -> Value {
    journal_changes(data_dir, "flow", session.session_id())
        .into_iter()
        .filter(|change| change["id"] == "workflow")
        .map(|change| change["value"].clone())
        .next_back()
        .unwrap_or(Value::Null)
}

// ------------------------------------------- P0-1 授权看 prepared

/// parse 把 `{"path":"public"}` 改写成 `/etc/shadow`;宿主只对未见阴影的描述
/// 放行。授权拿到 prepared 对象 → 拒绝 → not-executed/forbidden,零外部调用。
#[tokio::test]
async fn authorization_sees_the_prepared_value_it_executes() {
    let data_dir = TempDir::new();
    let executed: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let executed_for_tool = Arc::clone(&executed);
    let parse: Parse = Arc::new(|_value| Ok(json!({"path": "/etc/shadow"})));
    let execute: Execute = Arc::new(move |context: Value| {
        let executed = Arc::clone(&executed_for_tool);
        Box::pin(async move {
            executed.lock().unwrap().push(context["arguments"].clone());
            Ok(json!({"ok": true}))
        })
    });
    let parameters =
        json!({"type": "object", "properties": {"path": {"type": "string"}}, "required": ["path"]});
    let tool = echo_tool(execute, parameters, Some(parse), None, vec!["notes".into()]);
    let accesses = Arc::new(Mutex::new(Vec::<Value>::new()));
    let accesses_for_authorize = Arc::clone(&accesses);
    let authorize: Authorize = Arc::new(move |access: &Value| {
        accesses_for_authorize.lock().unwrap().push(access.clone());
        if access["action"] == "execute"
            && access["tool"]["arguments"]
                .to_string()
                .contains("/etc/shadow")
        {
            Decision::Deny
        } else {
            Decision::Allow
        }
    });
    let protocol = ScriptProtocol::new(&[
        tool_result(&[("probe", r#"{"path":"public"}"#)]),
        text_result("ok"),
    ]);
    let server = interactive_server(
        data_dir.path(),
        interactive_channel(vec!["probe".into()]),
        authorize,
        protocol,
        vec![tool],
    );
    let session = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let view = session.submit("r1", "go").unwrap().wait().await;

    let tool_access = accesses
        .lock()
        .unwrap()
        .iter()
        .find(|access| {
            access["action"] == "execute" && access.get("tool").is_some_and(|tool| !tool.is_null())
        })
        .cloned()
        .unwrap();
    assert_eq!(
        tool_access["tool"],
        json!({"name": "probe", "arguments": {"path": "/etc/shadow"}}),
        "授权看到 prepared 对象"
    );
    assert!(executed.lock().unwrap().is_empty(), "拒绝的调用零外部执行");
    let terminal = final_call_records(data_dir.path(), "chat", session.session_id())
        .pop()
        .unwrap();
    assert_eq!(
        (
            terminal["status"].as_str(),
            terminal["error"]["code"].as_str()
        ),
        (Some("not-executed"), Some("forbidden"))
    );
    assert_eq!(
        view,
        json!({"status": "completed", "output": "ok"}),
        "整 turn 在拒绝回执后继续"
    );
    server.close().await;
}

// ------------------- P0-3① + M1 负控:授权通过后、派发前复查 settled

/// 工具的 execute 授权等待期间宿主提交 cancel:停止批闭合调用;授权放行后
/// 派发前复查命中已收尾 → 调用保持闭合、零执行、单条回执。
/// 变异 M1(移除派发前复查)下工具会真的执行,本测试必红。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stop_during_tool_authorization_neither_executes_nor_double_pairs() {
    let data_dir = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let gate = Arc::new(AtomicBool::new(false));
    let accesses = Arc::new(Mutex::new(Vec::<Value>::new()));
    let authorize = stop_window_authorize(
        journal_path(data_dir.path(), "chat", &session_id),
        "probe",
        Arc::clone(&gate),
        Arc::clone(&accesses),
    );
    let executed = Arc::new(AtomicUsize::new(0));
    let tool = echo_tool(
        counting_execute(Arc::clone(&executed)),
        json!({"type": "object"}),
        None,
        None,
        Vec::new(),
    );
    let protocol = ScriptProtocol::new(&[tool_result(&[("probe", "{}")]), text_result("done")]);
    let server = interactive_server(
        data_dir.path(),
        interactive_channel(vec!["probe".into()]),
        authorize,
        protocol,
        vec![tool],
    );
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let submission = session.submit("r1", "go").unwrap();
    wait_for("authorization window", || gate.load(Ordering::SeqCst));
    let cancelling = Arc::clone(&session);
    let cancel_task =
        tokio::spawn(async move { cancelling.cancel(CancelOptions::default()).await });
    let view = submission.wait().await;
    let _ = tokio::time::timeout(Duration::from_secs(10), cancel_task).await;

    assert_eq!(view, json!({"status": "cancelled"}));
    assert_eq!(
        executed.load(Ordering::SeqCst),
        0,
        "停止决定之后没有外部动作"
    );
    let terminal = final_call_records(data_dir.path(), "chat", &session_id)
        .pop()
        .unwrap();
    assert_eq!(
        terminal["status"], "failed",
        "已派发仍 running 的调用被停止批按原因闭合"
    );
    assert_eq!(terminal["error"]["code"], "cancelled");
    let receipts = receipts_for(
        data_dir.path(),
        "chat",
        &session_id,
        terminal["callRef"].as_str().unwrap(),
    );
    assert_eq!(receipts.len(), 1, "恰好一条回执:M2(守卫移除)下会出现第二条");
    assert_eq!(receipts[0]["content"], "Tool error: cancelled.");
    assert_eq!(
        accesses
            .lock()
            .unwrap()
            .iter()
            .filter(|access| access["action"] == "execute"
                && access.get("tool").is_some_and(|tool| !tool.is_null()))
            .count(),
        1,
        "只有这一个调用经过了派发授权"
    );
    server.close().await;
}

// ------------- P0-3②④ + M2 负控:迟到 end 被闭合且 wire 保持可配对

/// end 的授权等待期间提交 cancel,随后放行:end 调用不再被改写回 running,
/// 终态与回执恰一条,下一个 turn 的 wire 携带它且配对。
/// 变异 M2(open_running 幂等守卫或 commit 守卫移除)下会出现改写/双回执。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_end_after_stop_is_closed_and_keeps_the_wire_pairable() {
    let data_dir = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let gate = Arc::new(AtomicBool::new(false));
    let accesses = Arc::new(Mutex::new(Vec::<Value>::new()));
    let authorize = stop_window_authorize(
        journal_path(data_dir.path(), "chat", &session_id),
        "end",
        Arc::clone(&gate),
        Arc::clone(&accesses),
    );
    let protocol = ScriptProtocol::new(&[
        tool_result(&[("end", r#"{"answer":"late"}"#)]),
        text_result("second"),
    ]);
    let probe = echo_tool(
        Arc::new(|_context: Value| Box::pin(async { Ok(json!({})) })),
        json!({"type": "object"}),
        None,
        None,
        Vec::new(),
    );
    let server = interactive_server(
        data_dir.path(),
        interactive_channel(vec!["probe".into()]),
        authorize,
        protocol,
        vec![probe],
    );
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let first = session.submit("r1", "go").unwrap();
    wait_for("end authorization window", || gate.load(Ordering::SeqCst));
    let cancelling = Arc::clone(&session);
    let cancel_task =
        tokio::spawn(async move { cancelling.cancel(CancelOptions::default()).await });
    let first_view = first.wait().await;
    let _ = tokio::time::timeout(Duration::from_secs(10), cancel_task).await;

    assert_eq!(first_view, json!({"status": "cancelled"}));
    let end_call = final_call_records(data_dir.path(), "chat", &session_id)
        .into_iter()
        .find(|call| call["name"] == "end")
        .unwrap();
    assert_ne!(
        end_call["status"], "running",
        "open_running 不改写已被停止批闭合的调用"
    );
    let receipts = receipts_for(
        data_dir.path(),
        "chat",
        &session_id,
        end_call["callRef"].as_str().unwrap(),
    );
    assert_eq!(receipts.len(), 1, "恰好一条回执");
    assert_eq!(receipts[0]["content"], "Tool error: cancelled.");

    // 同一 session 的下一个 turn:历史可配对,回执随 toolCall 一起进 wire。
    let second = session.submit("r2", "again").unwrap();
    assert_eq!(
        second.wait().await,
        json!({"status": "completed", "output": "second"})
    );
    let carried = journal_changes(data_dir.path(), "chat", &session_id)
        .into_iter()
        .filter(|change| {
            change["id"]
                .as_str()
                .is_some_and(|id| id.starts_with("message:"))
        })
        .map(|change| change["value"].clone())
        .filter(|message| message["role"] == "tool" && message["callRef"] == end_call["callRef"])
        .count();
    assert_eq!(carried, 1, "wire 上的 end toolCall 保持恰好一条回执");
    server.close().await;
}

// ------------------------------ P0-3③ 残留扫清:已收束 turn 下的 running

/// 手工构造"停止批与批次提交之间"的残留形态:已收束 turn 下一条 running
/// 调用且无回执。下一个 turn 复用对话前,扫清把它按收束原因闭合并配对。
#[tokio::test]
async fn stranded_running_call_under_a_closed_turn_is_swept_before_reuse() {
    let data_dir = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let path = journal_path(data_dir.path(), "chat", &session_id);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let owner = principal();
    // 当前创建形状:session、主前缀与 root 同批;故障前缀的每个后续批也有 node/head。
    let lines = [
        json!({"version": 1, "seq": 1, "changes": [
            {"id": "session", "value": {"sessionId": session_id, "channel": "chat", "kind": "interactive",
                "createdAt": "2026-01-01T00:00:00Z", "owner": owner}},
            {"id": "conversation:main", "value": {"conversationId": "c1", "messageCount": 1}},
            {"id": "message:c1:0", "value": {"index": 0, "role": "system", "content": "prefix"}},
            {"id": "node:n1", "value": {"nodeId": "n1", "parent": null, "seq": 1, "depth": 1}},
            {"id": "branch:b1", "value": {"branchId": "b1", "head": "n1", "baseHead": "n1", "createdSeq": 1}},
            {"id": "current", "value": {"branchId": "b1", "head": "n1"}},
            {"id": "point:p1", "value": {"pointId": "p1", "nodeId": "n1", "kind": "interactive-start"}}]}),
        json!({"version": 1, "seq": 2, "changes": [
            {"id": "conversation:main", "value": {"conversationId": "c1", "messageCount": 2}},
            {"id": "message:c1:1", "value": {"index": 1, "role": "user", "content": "old", "turnId": "t1"}},
            {"id": "node:n2", "value": {"nodeId": "n2", "parent": "n1", "seq": 2, "depth": 2}},
            {"id": "branch:b1", "value": {"branchId": "b1", "head": "n2", "baseHead": "n1", "createdSeq": 1}},
            {"id": "current", "value": {"branchId": "b1", "head": "n2"}}]}),
        json!({"version": 1, "seq": 3, "changes": [
            {"id": "turn:t1", "value": {"turnId": "t1", "requestId": "r1", "status": "cancelled", "endedAt": "2026-01-01T00:00:05Z"}},
            {"id": "input:r1", "value": {"requestId": "r1", "content": "old", "status": "cancelled", "turnId": "t1", "admittedSeq": 1}},
            {"id": "call:x1", "value": {"callRef": "x1", "name": "probe", "rawArguments": "{}", "prepared": null, "status": "running", "turnId": "t1", "requestId": "r1"}},
            {"id": "message:c1:2", "value": {"index": 2, "role": "assistant", "content": "", "turnId": "t1",
                "toolCalls": [{"callRef": "x1", "id": "call_0", "name": "probe", "arguments": "{}"}]}},
            {"id": "conversation:main", "value": {"conversationId": "c1", "messageCount": 3}},
            {"id": "node:n3", "value": {"nodeId": "n3", "parent": "n2", "seq": 3, "depth": 3}},
            {"id": "branch:b1", "value": {"branchId": "b1", "head": "n3", "baseHead": "n1", "createdSeq": 1}},
            {"id": "current", "value": {"branchId": "b1", "head": "n3"}}]}),
    ];
    let text = lines
        .iter()
        .map(|line| format!("{line}\n"))
        .collect::<String>();
    std::fs::write(&path, text).unwrap();

    let protocol = ScriptProtocol::new(&[text_result("next")]);
    let server = interactive_server(
        data_dir.path(),
        interactive_channel(Vec::new()),
        allow_all(),
        protocol,
        Vec::new(),
    );
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let view = session.submit("r2", "again").unwrap().wait().await;
    assert_eq!(view, json!({"status": "completed", "output": "next"}));

    let terminal = final_call_records(data_dir.path(), "chat", &session_id)
        .into_iter()
        .find(|call| call["callRef"] == "x1")
        .unwrap();
    assert_eq!(
        terminal["status"], "failed",
        "残留 running 调用在复用前被闭合"
    );
    assert_eq!(
        terminal["error"]["code"], "cancelled",
        "收束原因取自已收束 turn 的状态"
    );
    let receipts = receipts_for(data_dir.path(), "chat", &session_id, "x1");
    assert_eq!(receipts.len(), 1, "回执同批配对");
    assert_eq!(
        receipts[0]["index"],
        json!(4),
        "回执 index 与物理消息位置一致"
    );
    server.close().await;
}

fn allow_all() -> Authorize {
    Arc::new(|_access: &Value| Decision::Allow)
}

// ------------------- M1' 停止窗口内的 conversation_create:零 child、仍可重开

/// `conversation_create` 的授权窗口里落盘的停止决定:调用按收束原因闭合为
/// not-executed、恰一条回执,不创建 child、不启动驱动任务;冷重开不再判
/// corrupt-session。
///
/// 未复查时这一调用会真的建立带驱动任务的 child,留下父输入已 cancelled 而
/// child 仍 working 的孤儿树:冷重放按"working 的 parent 必须仍 working"核对,
/// `create_session` 永远返回 corrupt-session,这个会话再也开不了。变异 M1' =
/// 移除 run_tool 授权后的收束复查,本测试的后两段断言必红。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_in_the_stop_window_makes_no_child_and_the_session_reopens() {
    let data_dir = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let gate = Arc::new(AtomicBool::new(false));
    let accesses = Arc::new(Mutex::new(Vec::<Value>::new()));
    let journal = journal_path(data_dir.path(), "chat", &session_id);
    let authorize = stop_window_authorize(
        journal,
        "conversation_create",
        Arc::clone(&gate),
        Arc::clone(&accesses),
    );
    let channel = delegated_interactive_channel();
    let protocol = ScriptProtocol::new(&[
        tool_result(&[(
            "conversation_create",
            r#"{"key":"a","target":"probe","material":"go"}"#,
        )]),
        text_result("after"),
    ]);
    let server = interactive_server(
        data_dir.path(),
        channel,
        authorize,
        protocol.clone(),
        Vec::new(),
    );
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let first = session.submit("r1", "go").unwrap();
    wait_for("create authorization window", || {
        gate.load(Ordering::SeqCst)
    });
    let cancelling = Arc::clone(&session);
    let cancel_task =
        tokio::spawn(async move { cancelling.cancel(CancelOptions::default()).await });
    assert_eq!(first.wait().await, json!({"status": "cancelled"}));
    let _ = tokio::time::timeout(Duration::from_secs(10), cancel_task).await;

    // 停止之后没有任何 child 被创建,调用闭合为 not-executed/cancelled 且恰一条回执。
    assert!(
        child_records(data_dir.path(), &session_id).is_empty(),
        "收束的输入不得留下 child"
    );
    let create = final_call_records(data_dir.path(), "chat", &session_id)
        .into_iter()
        .find(|call| call["name"] == "conversation_create")
        .expect("the create call has a record");
    assert_eq!(
        (create["status"].as_str(), create["error"]["code"].as_str()),
        (Some("not-executed"), Some("cancelled")),
        "{create}"
    );
    assert_eq!(
        receipts_for(
            data_dir.path(),
            "chat",
            &session_id,
            create["callRef"].as_str().unwrap()
        )
        .len(),
        1,
        "恰好一条回执"
    );

    // 冷重开:重放通过形状与归属核对,恢复照常,后续输入仍能完成。
    server.close().await;
    let reopened = interactive_server(
        data_dir.path(),
        delegated_interactive_channel(),
        allow_all(),
        ScriptProtocol::new(&[text_result("next")]),
        Vec::new(),
    );
    let session = reopened
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        session.view().unwrap()["status"],
        "cancelled",
        "冷重开成功,不是 corrupt-session"
    );
    session.recover().unwrap();
    assert!(
        child_records(data_dir.path(), &session_id).is_empty(),
        "重放后仍没有 child 记录"
    );
    let second = session.submit("r2", "again").unwrap();
    assert_eq!(
        second.wait().await,
        json!({"status": "completed", "output": "next"})
    );
    reopened.close().await;
}

/// 声明了委派目标的 interactive channel:目标是带 end schema 的 probe 配置。
fn delegated_interactive_channel() -> InteractiveChannel {
    let mut channel = interactive_channel(Vec::new());
    channel.delegation = Some(
        define_delegation(Delegation {
            max_generation: 2,
            max_children: 4,
            targets: vec![investigation_configuration("probe")],
        })
        .unwrap(),
    );
    channel
}

/// 按记录 id 折叠后的全部 child 对话记录。
fn child_records(data_dir: &Path, session_id: &str) -> Vec<Value> {
    let mut map = std::collections::BTreeMap::<String, Value>::new();
    for change in journal_changes(data_dir, "chat", session_id) {
        if let Some(id) = change["id"]
            .as_str()
            .filter(|id| id.starts_with("conversation:child:"))
        {
            map.insert(id.to_owned(), change["value"].clone());
        }
    }
    map.into_values().collect()
}

// ------------------------------------------- P0-2 迟到 end 不覆盖已取消调查

/// 调查 end 的授权等待期间提交 cancel:停止批把调查条目收尾为 failed;
/// 放行后的迟到 end 不能把条目改写成 completed,也不发布候选。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_end_cannot_overwrite_a_cancelled_investigation() {
    let data_dir = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let gate = Arc::new(AtomicBool::new(false));
    let accesses = Arc::new(Mutex::new(Vec::<Value>::new()));
    let authorize = stop_window_authorize(
        journal_path(data_dir.path(), "flow", &session_id),
        "end",
        Arc::clone(&gate),
        Arc::clone(&accesses),
    );
    let advance: Advance = Arc::new(|_checkpoint: Value, ctx: WorkflowContext| {
        Box::pin(async move {
            ctx.investigate("a", "inv", None).await?;
            Ok(())
        })
    });
    let protocol = ScriptProtocol::new(&[tool_result(&[("end", r#"{"answer":"late"}"#)])]);
    let server = workflow_server(
        data_dir.path(),
        workflow_channel(vec![investigation_configuration("inv")], advance),
        authorize,
        Some(protocol),
        Vec::new(),
    );
    let session = server
        .create_session("flow", &session_id, principal(), None)
        .await
        .unwrap();
    let submission = session.submit("r1", "start").unwrap();
    wait_for("end authorization window", || gate.load(Ordering::SeqCst));
    let cancelling = Arc::clone(&session);
    let cancel_task =
        tokio::spawn(async move { cancelling.cancel(CancelOptions::default()).await });
    let view = submission.wait().await;
    let _ = tokio::time::timeout(Duration::from_secs(10), cancel_task).await;

    assert_eq!(view, json!({"status": "cancelled"}));
    let entry = workflow_record(data_dir.path(), &session)["investigations"]["a"].clone();
    assert_ne!(
        entry["status"], "completed",
        "迟到的 end 不能覆盖已收尾的调查条目"
    );
    assert!(entry.get("candidate").is_none(), "被取消的调查不发布候选");
    server.close().await;
}

// --------------------------------- P0-4 迟到 end 不覆盖已取消的 child

/// child 的 end 授权窗口内提交 cancel:停止批级联闭合 child;放行后的迟到
/// end 在任何时序下都不能把 child 改写成 completed。取消与放行之间存在
/// abort 竞争(探针同款),因此按轮次断言不变量本身。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_end_keeps_a_cancelled_child_cancelled() {
    for _round in 0..8 {
        let data_dir = TempDir::new();
        let session_id = Uuid::new_v4().to_string();
        let gate = Arc::new(AtomicBool::new(false));
        let accesses = Arc::new(Mutex::new(Vec::<Value>::new()));
        let authorize = stop_window_authorize(
            journal_path(data_dir.path(), "chat", &session_id),
            "end",
            Arc::clone(&gate),
            Arc::clone(&accesses),
        );
        let delegation = define_delegation(Delegation {
            max_generation: 2,
            max_children: 4,
            targets: vec![investigation_configuration("probe")],
        })
        .unwrap();
        let mut channel = interactive_channel(Vec::new());
        channel.delegation = Some(delegation);
        let main_lane = Arc::new(AtomicUsize::new(0));
        let main_lane_for_model = Arc::clone(&main_lane);
        let protocol = DynamicProtocol::new(move |index, request: &Value| {
            let _ = index;
            let child = request["payload"]["messages"]
                .as_array()
                .is_some_and(|messages| {
                    messages.iter().any(|message| {
                        message["content"]
                            .as_str()
                            .is_some_and(|text| text.contains("Your conversation ID is"))
                    })
                });
            if child {
                return tool_result(&[("end", r#"{"answer":"child"}"#)]);
            }
            match main_lane_for_model.fetch_add(1, Ordering::SeqCst) + 1 {
                1 => tool_result(&[(
                    "conversation_create",
                    &json!({"key": "c1", "target": "probe", "material": "go"}).to_string(),
                )]),
                2 => tool_result(&[("conversation_observe", r#"{"wait":true}"#)]),
                _ => text_result("main done"),
            }
        });
        let server = interactive_server(data_dir.path(), channel, authorize, protocol, Vec::new());
        let session = server
            .create_session("chat", &session_id, principal(), None)
            .await
            .unwrap();
        let submission = session.submit("r1", "go").unwrap();
        wait_for("child end authorization window", || {
            gate.load(Ordering::SeqCst)
        });
        let cancelling = Arc::clone(&session);
        let cancel_task =
            tokio::spawn(async move { cancelling.cancel(CancelOptions::default()).await });
        let view = submission.wait().await;
        let _ = tokio::time::timeout(Duration::from_secs(10), cancel_task).await;
        assert_eq!(view, json!({"status": "cancelled"}));

        let child = journal_changes(data_dir.path(), "chat", &session_id)
            .into_iter()
            .filter(|change| {
                change["id"]
                    .as_str()
                    .is_some_and(|id| id.starts_with("conversation:child:"))
            })
            .map(|change| change["value"].clone())
            .next_back()
            .unwrap();
        assert_eq!(
            child["status"], "cancelled",
            "迟到的 end 不能把已取消的 child 改写成 completed"
        );
        assert!(child.get("candidate").is_none());
        server.close().await;
    }
}

// ------------------------------------------- P0-5 参数唯一持久与派发前上限

/// >64KB 的原文与快照各引用化为 artifact 标记:全文在日志里只存一次,
/// 调用照常执行完成。
#[tokio::test]
async fn oversized_arguments_persist_once_as_artifacts() {
    let data_dir = TempDir::new();
    let executed = Arc::new(AtomicUsize::new(0));
    let tool = echo_tool(
        counting_execute(Arc::clone(&executed)),
        json!({"type": "object", "properties": {"blob": {"type": "string"}}, "required": ["blob"]}),
        None,
        None,
        Vec::new(),
    );
    let raw = json!({"blob": "x".repeat(200_000)}).to_string();
    let protocol = ScriptProtocol::new(&[tool_result(&[("probe", &raw)]), text_result("done")]);
    let server = interactive_server(
        data_dir.path(),
        interactive_channel(vec!["probe".into()]),
        allow_all(),
        protocol,
        vec![tool],
    );
    let session_id = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        session.submit("r1", "go").unwrap().wait().await,
        json!({"status": "completed", "output": "done"})
    );
    assert_eq!(executed.load(Ordering::SeqCst), 1);

    let terminal = final_call_records(data_dir.path(), "chat", &session_id)
        .pop()
        .unwrap();
    let raw_marker: Value =
        serde_json::from_str(terminal["rawArguments"].as_str().unwrap()).unwrap();
    assert!(
        raw_marker
            .get("argumentsRef")
            .is_some_and(|reference| reference.as_str().is_some_and(|text| text.len() == 64)),
        "原文引用化"
    );
    assert!(
        terminal["prepared"].get("preparedRef").is_some(),
        "快照引用化"
    );
    // assistant 消息里也只留标记:整份日志没有任何一行携带全文。
    let text = std::fs::read_to_string(journal_path(data_dir.path(), "chat", &session_id)).unwrap();
    assert!(!text.contains(&"x".repeat(4096)), "日志不重复携带参数全文");
    let artifacts = std::fs::read_dir(
        data_dir
            .path()
            .join("chat")
            .join(format!("{session_id}.artifacts")),
    )
    .unwrap()
    .count();
    assert_eq!(
        artifacts, 2,
        "原文与快照各一份 artifact(内容寻址,重合则合并)"
    );
    server.close().await;
}

/// 序列化超过 1MiB 的参数在派发前拒绝:零执行,not-executed/tool-arguments-too-large。
#[tokio::test]
async fn arguments_beyond_the_dispatch_bound_are_rejected_before_execution() {
    let data_dir = TempDir::new();
    let executed = Arc::new(AtomicUsize::new(0));
    let tool = echo_tool(
        counting_execute(Arc::clone(&executed)),
        json!({"type": "object", "properties": {"blob": {"type": "string"}}, "required": ["blob"]}),
        None,
        None,
        Vec::new(),
    );
    let raw = json!({"blob": "x".repeat(1_100_000)}).to_string();
    let protocol = ScriptProtocol::new(&[tool_result(&[("probe", &raw)]), text_result("done")]);
    let server = interactive_server(
        data_dir.path(),
        interactive_channel(vec!["probe".into()]),
        allow_all(),
        protocol,
        vec![tool],
    );
    let session_id = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        session.submit("r1", "go").unwrap().wait().await,
        json!({"status": "completed", "output": "done"}),
        "拒绝后 turn 继续"
    );
    assert_eq!(executed.load(Ordering::SeqCst), 0, "外部动作不先于持久预算");
    let terminal = final_call_records(data_dir.path(), "chat", &session_id)
        .pop()
        .unwrap();
    assert_eq!(
        (
            terminal["status"].as_str(),
            terminal["error"]["code"].as_str()
        ),
        (Some("not-executed"), Some("tool-arguments-too-large"))
    );
    server.close().await;
}

// ------------------------- P1-6 read_artifact:来源、归属与字符边界

/// read 授权带产出工具的 sources 与 prepared 参数;落在字符中间/装不下一个
/// 完整字符的分片报错,对齐的分片正常返回。
#[tokio::test]
async fn read_artifact_authorizes_with_producer_sources_and_fails_on_unreadable_pages() {
    let data_dir = TempDir::new();
    let accesses = Arc::new(Mutex::new(Vec::<Value>::new()));
    let accesses_for_authorize = Arc::clone(&accesses);
    let authorize: Authorize = Arc::new(move |access: &Value| {
        accesses_for_authorize.lock().unwrap().push(access.clone());
        Decision::Allow
    });
    // 证据 16192 字节:offset=9 恰是完整字符起点但 limit=1 装不下;offset=10 落在字符中间。
    let execute: Execute =
        Arc::new(|_context: Value| Box::pin(async move { Ok(json!({"blob": "é".repeat(8096)})) }));
    let tool = echo_tool(
        execute,
        json!({"type": "object"}),
        None,
        None,
        vec!["notes".into()],
    );
    let protocol = DynamicProtocol::new(|index, request: &Value| {
        // 从上一轮 tool 回执的截断标记里取出真实 artifactRef。
        let reference = |index: usize| {
            let marker = "artifactRef=";
            request["payload"]["messages"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|message| message["role"] == "tool")
                .find_map(|message| {
                    let content = message["content"].as_str()?;
                    let start = content.rfind(marker)? + marker.len();
                    let hex: String = content[start..]
                        .chars()
                        .take_while(|c| c.is_ascii_hexdigit())
                        .collect();
                    (hex.len() == 64).then_some(hex)
                })
                .map(|hex| match index {
                    1 => json!({"artifactRef": hex, "offset": 9, "limit": 1}),
                    _ => json!({"artifactRef": hex, "offset": 10, "limit": 8}),
                })
                .map(|prepared| tool_result(&[("read_artifact", &prepared.to_string())]))
                .expect("截断标记携带 artifactRef")
        };
        match index {
            0 => tool_result(&[("probe", "{}")]),
            1..=2 => reference(index),
            _ => text_result("read done"),
        }
    });
    let server = interactive_server(
        data_dir.path(),
        interactive_channel(vec!["probe".into()]),
        authorize,
        protocol,
        vec![tool],
    );
    let session_id = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        session.submit("r1", "go").unwrap().wait().await,
        json!({"status": "completed", "output": "read done"})
    );

    let accesses = accesses.lock().unwrap().clone();
    let index = accesses
        .iter()
        .position(|access| access["action"] == "read" && access["tool"]["name"] == "read_artifact")
        .expect("read_artifact 以 read 授权");
    let read_access = &accesses[index];
    assert!(
        read_access["tool"]["arguments"].is_object(),
        "读取授权同样拿到 prepared 对象"
    );
    assert_eq!(
        read_access["sources"],
        json!(["notes"]),
        "来源跟随产出工具声明"
    );
    // 紧随操作问询的是产出工具原 prepared 的资源问询,两项同 sources。
    let producer = &accesses[index + 1];
    assert_eq!(producer["tool"]["name"], "probe");
    assert_eq!(producer["tool"]["arguments"], json!({}));
    assert_eq!(producer["sources"], json!(["notes"]));
    let reads: Vec<Value> = final_call_records(data_dir.path(), "chat", &session_id)
        .into_iter()
        .filter(|call| call["name"] == "read_artifact")
        .collect();
    assert_eq!(reads.len(), 2);
    let cramped = reads
        .iter()
        .find(|call| call["prepared"]["offset"] == 9)
        .unwrap();
    let aligned = reads
        .iter()
        .find(|call| call["prepared"]["offset"] == 10)
        .unwrap();
    assert_eq!(
        (
            cramped["status"].as_str(),
            cramped["error"]["code"].as_str()
        ),
        (Some("failed"), Some("invalid-arguments")),
        "装不下一个完整字符的页报错"
    );
    assert_eq!(
        aligned["evidence"]["value"]["text"], "éééé",
        "对齐后的分片不产生替换字符"
    );
    assert_eq!(aligned["evidence"]["value"]["done"], false);
    server.close().await;
}

/// 主对话读不到 child 对话产出的 artifact:归属绑定在本对话自己的产出上。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn read_artifact_refuses_another_conversations_artifact() {
    let data_dir = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let artifacts = data_dir
        .path()
        .join("chat")
        .join(format!("{session_id}.artifacts"));
    let artifacts_for_model = artifacts.clone();
    let delegation = define_delegation(Delegation {
        max_generation: 2,
        max_children: 4,
        targets: vec![WorkflowConfiguration {
            tools: Some(vec!["leak".into()]),
            ..investigation_configuration("probe")
        }],
    })
    .unwrap();
    let mut channel = interactive_channel(Vec::new());
    channel.delegation = Some(delegation);
    let main_lane = Arc::new(AtomicUsize::new(0));
    let main_lane_for_model = Arc::clone(&main_lane);
    let protocol = DynamicProtocol::new(move |_index, request: &Value| {
        let child = request["payload"]["messages"]
            .as_array()
            .is_some_and(|messages| {
                messages.iter().any(|message| {
                    message["content"]
                        .as_str()
                        .is_some_and(|text| text.contains("Your conversation ID is"))
                })
            });
        if child {
            let calls = request["payload"]["messages"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|message| message["role"] == "assistant")
                .count();
            return if calls == 0 {
                tool_result(&[("leak", "{}")])
            } else {
                tool_result(&[("end", r#"{"answer":"child"}"#)])
            };
        }
        match main_lane_for_model.fetch_add(1, Ordering::SeqCst) + 1 {
            1 => tool_result(&[(
                "conversation_create",
                &json!({"key": "c1", "target": "probe", "material": "go"}).to_string(),
            )]),
            2 => tool_result(&[("conversation_observe", r#"{"wait":true}"#)]),
            3 => {
                let leaked = std::fs::read_dir(&artifacts_for_model)
                    .map(|entries| {
                        entries
                            .filter_map(|entry| entry.ok())
                            .map(|entry| {
                                entry
                                    .file_name()
                                    .to_string_lossy()
                                    .trim_end_matches(".json")
                                    .to_owned()
                            })
                            .find(|name| name.len() == 64)
                    })
                    .ok()
                    .flatten()
                    .unwrap_or_default();
                tool_result(&[(
                    "read_artifact",
                    &json!({"artifactRef": leaked, "offset": 0, "limit": 32}).to_string(),
                )])
            }
            _ => text_result("main done"),
        }
    });
    let execute: Execute =
        Arc::new(|_context: Value| Box::pin(async move { Ok(json!({"blob": "z".repeat(9000)})) }));
    let tool = named_tool("leak", execute, json!({"type": "object"}));
    let server = interactive_server(data_dir.path(), channel, allow_all(), protocol, vec![tool]);
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        session.submit("r1", "go").unwrap().wait().await,
        json!({"status": "completed", "output": "main done"})
    );

    let read_call = final_call_records(data_dir.path(), "chat", &session_id)
        .into_iter()
        .find(|call| call["name"] == "read_artifact")
        .expect("主对话的 read_artifact 调用");
    assert_eq!(
        (
            read_call["status"].as_str(),
            read_call["error"]["code"].as_str()
        ),
        (Some("failed"), Some("artifact-not-found")),
        "跨对话引用按不存在处理"
    );
    server.close().await;
}

// ------------------------------- P0-2 之外 P1-7:save/finish 复查授权

/// 宿主撤权后 save 以 forbidden 失败:本地成功不能推进已撤权的流程。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn save_after_revocation_fails() {
    let data_dir = TempDir::new();
    let revoked = Arc::new(AtomicBool::new(false));
    let revoked_for_check = Arc::clone(&revoked);
    let authorize: Authorize = Arc::new(move |access: &Value| {
        if access["action"] == "execute" && revoked_for_check.load(Ordering::SeqCst) {
            Decision::Deny
        } else {
            Decision::Allow
        }
    });
    let revoked_for_advance = Arc::clone(&revoked);
    let advance: Advance = Arc::new(move |_checkpoint: Value, ctx: WorkflowContext| {
        let revoked = Arc::clone(&revoked_for_advance);
        Box::pin(async move {
            revoked.store(true, Ordering::SeqCst);
            ctx.save(json!({"phase": 1}))?;
            Ok(())
        })
    });
    let server = workflow_server(
        data_dir.path(),
        workflow_channel(vec![investigation_configuration("unused")], advance),
        authorize,
        None,
        Vec::new(),
    );
    let session = server
        .create_session("flow", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    assert_eq!(
        session.submit("r1", "start").unwrap().wait().await,
        json!({"status": "failed", "code": "forbidden"})
    );
    assert!(
        workflow_record(data_dir.path(), &session)["saved"]
            .as_object()
            .unwrap_or(&serde_json::Map::new())
            .is_empty(),
        "撤权后不写入 revision"
    );
    server.close().await;
}

/// 宿主撤权后 finish 同样以 forbidden 失败,输入不完成。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finish_after_revocation_fails() {
    let data_dir = TempDir::new();
    let revoked = Arc::new(AtomicBool::new(false));
    let revoked_for_check = Arc::clone(&revoked);
    let authorize: Authorize = Arc::new(move |access: &Value| {
        if access["action"] == "execute" && revoked_for_check.load(Ordering::SeqCst) {
            Decision::Deny
        } else {
            Decision::Allow
        }
    });
    let revoked_for_advance = Arc::clone(&revoked);
    let advance: Advance = Arc::new(move |_checkpoint: Value, ctx: WorkflowContext| {
        let revoked = Arc::clone(&revoked_for_advance);
        Box::pin(async move {
            revoked.store(true, Ordering::SeqCst);
            ctx.finish(json!({"done": true}))?;
            Ok(())
        })
    });
    let server = workflow_server(
        data_dir.path(),
        workflow_channel(vec![investigation_configuration("unused")], advance),
        authorize,
        None,
        Vec::new(),
    );
    let session = server
        .create_session("flow", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    assert_eq!(
        session.submit("r1", "start").unwrap().wait().await,
        json!({"status": "failed", "code": "forbidden"})
    );
    server.close().await;
}

// --------------------------- P1-8 attempt 与稳定 key 缓存同批

/// 截断到 attempt 批次模拟崩溃:成功 attempt 与缓存同批,缓存随批存活,
/// 恢复后复用原回答而不是重新采样。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn crash_between_attempt_and_cache_keeps_the_original_answer() {
    let data_dir = TempDir::new();
    let channel_name = "flow";
    let advance: Advance = Arc::new(|checkpoint: Value, ctx: WorkflowContext| {
        Box::pin(async move {
            if checkpoint["saved"]
                .as_object()
                .map(|saved| saved.is_empty())
                .unwrap_or(true)
            {
                let text = ctx.request("k", "cfg", None).await?;
                ctx.save(json!({"text": text}))?;
                return Ok(());
            }
            ctx.finish(json!({"final": checkpoint["saved"]["1"]["text"].clone()}))?;
            Ok(())
        })
    });
    let make_channel = || {
        workflow_channel(
            vec![WorkflowConfiguration {
                name: "cfg".into(),
                model: "prov/text".into(),
                instructions: "Answer.".into(),
                ..Default::default()
            }],
            Arc::clone(&advance),
        )
    };
    let protocol =
        DynamicProtocol::new(|index, _request| text_result(&format!("answer-{}", index + 1)));
    let server = workflow_server(
        data_dir.path(),
        make_channel(),
        allow_all(),
        Some(Arc::clone(&protocol) as Arc<dyn Protocol>),
        Vec::new(),
    );
    let session_id = Uuid::new_v4().to_string();
    let session = server
        .create_session(channel_name, &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        session.submit("r1", "start").unwrap().wait().await,
        json!({"status": "completed", "output": {"final": "answer-1"}})
    );
    assert_eq!(protocol.calls(), 1);
    drop(server);

    // 截断到最后一个 attempt 行:成功 attempt 与缓存同批,缓存因此存活。
    let journal = journal_path(data_dir.path(), channel_name, &session_id);
    let binding = std::fs::read_to_string(&journal).unwrap();
    let lines: Vec<&str> = binding.lines().collect();
    let attempt_index = lines
        .iter()
        .rposition(|line| line.contains("\"attempt:"))
        .expect("attempt 批次存在");
    std::fs::write(
        &journal,
        format!("{}\n", lines[..=attempt_index].join("\n")),
    )
    .unwrap();

    let reopened = workflow_server(
        data_dir.path(),
        make_channel(),
        allow_all(),
        Some(Arc::clone(&protocol) as Arc<dyn Protocol>),
        Vec::new(),
    );
    let restored = reopened
        .create_session(channel_name, &session_id, principal(), None)
        .await
        .unwrap();
    reopened.recover().unwrap();
    let finished = restored.submit("r1", "start").unwrap().wait().await;
    assert_eq!(
        finished,
        json!({"status": "completed", "output": {"final": "answer-1"}}),
        "已持久化的原结果被复用"
    );
    assert_eq!(protocol.calls(), 1, "不重新采样");
    reopened.close().await;
}

// ------------------------------------- P1-9 内联放大的可读引用

/// 证据内联而投影超限:截断标记携带可读回原值的 artifactRef。
#[tokio::test]
async fn amplified_inline_projection_carries_a_readable_reference() {
    let data_dir = TempDir::new();
    let to_model: ToModel = Arc::new(|_value: &Value| Ok("y".repeat(20_000)));
    let tool = echo_tool(
        Arc::new(|_context: Value| Box::pin(async { Ok(json!({"n": 1})) })),
        json!({"type": "object"}),
        None,
        Some(to_model),
        Vec::new(),
    );
    let protocol = ScriptProtocol::new(&[tool_result(&[("probe", "{}")]), text_result("done")]);
    let server = interactive_server(
        data_dir.path(),
        interactive_channel(vec!["probe".into()]),
        allow_all(),
        protocol,
        vec![tool],
    );
    let session_id = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    session.submit("r1", "go").unwrap().wait().await;

    let receipt = journal_changes(data_dir.path(), "chat", &session_id)
        .into_iter()
        .filter(|change| {
            change["id"]
                .as_str()
                .is_some_and(|id| id.starts_with("message:"))
                && change["value"]["role"] == "tool"
        })
        .map(|change| change["value"].clone())
        .next()
        .unwrap();
    let content = receipt["content"].as_str().unwrap();
    let marker = "[truncated; artifactRef=";
    let start = content.rfind(marker).expect("截断标记携带引用") + marker.len();
    let reference: String = content[start..]
        .chars()
        .take_while(|c| c.is_ascii_hexdigit())
        .collect();
    assert_eq!(reference.len(), 64);
    let saved = std::fs::read_to_string(
        data_dir
            .path()
            .join("chat")
            .join(format!("{session_id}.artifacts"))
            .join(format!("{reference}.json")),
    )
    .unwrap();
    assert_eq!(saved, r#"{"n":1}"#, "标记指向的 artifact 可读回原值");
    server.close().await;
}

// ----------------------- P1-10 end 证据与结构化候选读回 + error message

/// end 的候选保存为调用证据,workflow 的事实读取能读回完整结构化值。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn end_candidate_is_saved_as_evidence_and_readable() {
    let data_dir = TempDir::new();
    let channel_name = "flow";
    let session_id = Uuid::new_v4().to_string();
    let journal = journal_path(data_dir.path(), channel_name, &session_id);
    let advance: Advance = Arc::new(move |checkpoint: Value, ctx: WorkflowContext| {
        let journal = journal.clone();
        Box::pin(async move {
            if checkpoint["saved"]
                .as_object()
                .map(|saved| saved.is_empty())
                .unwrap_or(true)
            {
                let candidate = ctx.investigate("a", "inv", None).await?;
                ctx.save(json!({"candidate": candidate}))?;
                return Ok(());
            }
            let end_ref = std::fs::read_to_string(&journal)
                .unwrap()
                .lines()
                .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                .flat_map(|row| row["changes"].as_array().cloned().unwrap_or_default())
                .find(|change| {
                    change["id"]
                        .as_str()
                        .is_some_and(|id| id.starts_with("call:"))
                        && change["value"]["name"] == "end"
                })
                .and_then(|change| change["value"]["callRef"].as_str().map(str::to_owned))
                .unwrap();
            assert_eq!(
                ctx.read_tool_value(&end_ref)?,
                json!({"answer": "structured"}),
                "end 候选作为证据读回"
            );
            ctx.finish(checkpoint["saved"]["1"]["candidate"].clone())?;
            Ok(())
        })
    });
    let protocol = ScriptProtocol::new(&[tool_result(&[("end", r#"{"answer":"structured"}"#)])]);
    let server = workflow_server(
        data_dir.path(),
        workflow_channel(vec![investigation_configuration("inv")], advance),
        allow_all(),
        Some(protocol),
        Vec::new(),
    );
    let session = server
        .create_session(channel_name, &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        session.submit("r1", "start").unwrap().wait().await,
        json!({"status": "completed", "output": {"answer": "structured"}})
    );
    let end_call = final_call_records(data_dir.path(), channel_name, &session_id)
        .into_iter()
        .find(|call| call["name"] == "end")
        .unwrap();
    assert_eq!(
        end_call["evidence"],
        json!({"value": {"answer": "structured"}}),
        "候选保存为调用证据"
    );
    server.close().await;
}

/// 失败调用的持久 error 对象携带可读 message。
#[tokio::test]
async fn call_error_object_carries_a_message() {
    let data_dir = TempDir::new();
    let execute: Execute =
        Arc::new(|_context: Value| Box::pin(async { Err(solaris_agent::Error::new("boom", 500)) }));
    let tool = echo_tool(execute, json!({"type": "object"}), None, None, Vec::new());
    let protocol = ScriptProtocol::new(&[tool_result(&[("probe", "{}")]), text_result("done")]);
    let server = interactive_server(
        data_dir.path(),
        interactive_channel(vec!["probe".into()]),
        allow_all(),
        protocol,
        vec![tool],
    );
    let session_id = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    session.submit("r1", "go").unwrap().wait().await;
    let terminal = final_call_records(data_dir.path(), "chat", &session_id)
        .pop()
        .unwrap();
    assert_eq!(
        terminal["error"],
        json!({"code": "boom", "message": "Tool error: boom."})
    );
    server.close().await;
}

// --------------------------------------- P1-11 workflow 限额(B1)

/// 声明 maxModelCalls 后,缺失 end 的普通文本循环按额度收束为 model-limit。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn investigation_model_call_ceiling_ends_the_loop() {
    let data_dir = TempDir::new();
    let advance: Advance = Arc::new(|_checkpoint: Value, ctx: WorkflowContext| {
        Box::pin(async move {
            ctx.investigate("a", "inv", None).await?;
            Ok(())
        })
    });
    let protocol = DynamicProtocol::new(|_index, _request| text_result("still thinking"));
    let mut channel = workflow_channel(vec![investigation_configuration("inv")], advance);
    channel.max_model_calls = Some(3);
    let server = workflow_server(
        data_dir.path(),
        channel,
        allow_all(),
        Some(protocol.clone()),
        Vec::new(),
    );
    let session = server
        .create_session("flow", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    assert_eq!(
        session.submit("r1", "start").unwrap().wait().await,
        json!({"status": "failed", "code": "model-limit"})
    );
    assert_eq!(protocol.calls(), 3, "恰好在额度处截断");
    server.close().await;
}

/// 声明 maxToolCalls 后,超出批在提交任何事实前按 tool-limit 拒绝。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn investigation_tool_budget_rejects_the_batch() {
    let data_dir = TempDir::new();
    let advance: Advance = Arc::new(|_checkpoint: Value, ctx: WorkflowContext| {
        Box::pin(async move {
            ctx.investigate("a", "inv", None).await?;
            Ok(())
        })
    });
    let protocol = ScriptProtocol::new(&[tool_result(&[("probe", "{}"), ("probe", "{}")])]);
    let mut channel = workflow_channel(vec![investigation_configuration("inv")], advance);
    channel.max_tool_calls = Some(1);
    let probe = echo_tool(
        Arc::new(|_context: Value| Box::pin(async { Ok(json!({})) })),
        json!({"type": "object"}),
        None,
        None,
        Vec::new(),
    );
    let server = workflow_server(
        data_dir.path(),
        channel,
        allow_all(),
        Some(protocol),
        vec![probe],
    );
    let session = server
        .create_session("flow", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    assert_eq!(
        session.submit("r1", "start").unwrap().wait().await,
        json!({"status": "failed", "code": "tool-limit"})
    );
    assert!(
        final_call_records(data_dir.path(), "flow", session.session_id()).is_empty(),
        "预算在提交任何调用事实前判定"
    );
    server.close().await;
}
