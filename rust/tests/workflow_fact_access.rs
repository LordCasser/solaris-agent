//! workflow 事实读取的归属绑定与来源授权(A10)。
//!
//! 三条验收对齐 Python `tests/test_p1b.py` 与 TS `test/ts-fact-ownership.test.ts`:
//! ①别的输入(或被伪造成本输入的 turn)的 call 记录不可寻址,调用 facts API 本身不发 read
//! 授权问询;冷重放旧 ID 的合法 read 单独观察;②本调查产出的调用可读,read 授权带产出工具的 `name`+
//! `arguments`(prepared)与该工具**声明的** `sources`;③宿主拒绝该 read 时
//! 值是 `forbidden`,事实与证据都不返回。
//!
//! 语言差异:Rust 的 workflow session 只接纳一条外部输入,所以"别人的 call 记录"
//! 按冷重放会持有的形状构造——同一份日志里追加属于另一个 requestId 的 call 与
//! turn 记录,以及一条 call 自称本输入但挂在别人 turn 上的记录,再重开 server。
//! 因此拒绝来自归属核对,不是"记录不存在":两条记录都真在提交记录里。

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, Channel, Decision, Error, Execute, Initial, ModelStream,
    Protocol, Replay, ServerOptions, ToolDefinition, WorkflowChannel, WorkflowConfiguration,
    WorkflowContext, define_tool, define_workflow_channel,
};
use tokio::sync::Notify;
use uuid::Uuid;

/// 产出工具声明的材料来源;read 授权必须把它原样交给宿主。
fn declared_sources() -> Vec<String> {
    vec!["artifact:report".into()]
}

fn end_schema() -> Value {
    json!({"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]})
}

fn fetch_schema() -> Value {
    json!({"type": "object", "properties": {"q": {"type": "string"}}, "required": ["q"]})
}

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

/// 按脚本次序产出完整 result 事件的协议替身。
struct ScriptProtocol {
    requests: Mutex<Vec<Value>>,
    results: Mutex<VecDeque<Value>>,
}

impl ScriptProtocol {
    fn new(results: &[Value]) -> Arc<Self> {
        Arc::new(Self {
            requests: Mutex::new(Vec::<Value>::new()),
            results: Mutex::new(results.iter().cloned().collect()),
        })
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
            .unwrap_or_else(|| text_result("answer"));
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

/// 一次性闩锁:释放后一直保持释放。
#[derive(Default)]
struct Latch {
    open: AtomicBool,
    notify: Notify,
}

impl Latch {
    fn open(&self) {
        self.open.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    async fn wait(&self) {
        while !self.open.load(Ordering::SeqCst) {
            self.notify.notified().await;
        }
    }
}

/// 一次性数据目录,drop 时删除。
struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-fact-access-{}", Uuid::new_v4()));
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

fn initial() -> Initial {
    Arc::new(|content: &str| Ok(serde_json::from_str(content).unwrap_or(Value::Null)))
}

/// 两条命名配置:`probe` 带产出 fetch 工具与 end 候选,`ask` 是纯采样配置。
fn channel(advance: Advance) -> Channel {
    define_workflow_channel(WorkflowChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![
            WorkflowConfiguration {
                name: "probe".into(),
                model: "prov/text".into(),
                instructions: "Probe.".into(),
                tools: Some(vec!["fetch".into()]),
                end: Some(end_schema()),
                ..Default::default()
            },
            WorkflowConfiguration {
                name: "ask".into(),
                model: "prov/text".into(),
                instructions: "Ask.".into(),
                ..Default::default()
            },
        ],
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        initial: initial(),
        advance,
        read_output: None,
        delegation: None,
        timeout_ms: None,
    })
    .unwrap()
    .into()
}

/// 产出工具:它声明了证据的材料来源,read 授权必须带上这个声明。
fn fetch_tool() -> ToolDefinition {
    let execute: Execute = Arc::new(|_context: Value| Box::pin(async { Ok(json!({"data": "D"})) }));
    define_tool(ToolDefinition {
        name: "fetch".into(),
        description: "Fetch material.".into(),
        parameters: fetch_schema(),
        parse: None,
        execute,
        to_model: None,
        sources: declared_sources(),
        replay: Replay::Unsafe,
    })
    .unwrap()
}

fn server(
    data_dir: &Path,
    advance: Advance,
    protocol: Arc<ScriptProtocol>,
    authorize: Authorize,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![channel(advance)],
        providers: vec![provider()],
        authorize,
        resolve_credential: Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into())),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: vec![fetch_tool()],
    })
    .unwrap()
}

fn journal_path(data_dir: &Path, session_id: &str) -> PathBuf {
    data_dir.join("flow").join(format!("{session_id}.jsonl"))
}

/// 日志里出现过的全部变更(按写入次序,同一 id 的多个 revision 都保留)。
fn journal_changes(data_dir: &Path, session_id: &str) -> Vec<Value> {
    std::fs::read_to_string(journal_path(data_dir, session_id))
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .flat_map(|row| row["changes"].as_array().cloned().unwrap_or_default())
        .collect()
}

/// 一条已提交调用记录的形状:带着它自己的 requestId 与所属 turn,证据可读回。
fn stray_call(call_ref: &str, request_id: &str, turn: &str) -> Value {
    json!({
        "callRef": call_ref,
        "name": "fetch",
        "rawArguments": r#"{"q":"SECRET"}"#,
        "prepared": {"q": "SECRET"},
        "status": "succeeded",
        "evidence": {"value": {"data": "LEAKED"}},
        "turnId": turn,
        "requestId": request_id,
    })
}

/// 在日志尾部追加一个批次,形状与真实提交一致(seq 续接、整行以换行结束)。
///
/// 用来构造冷重放会持有的"别的输入的调用记录":workflow session 只接纳一条
/// 外部输入,因此另一条输入的已提交事实只能以重放投影的形态出现在同一份日志里。
fn append_batch(data_dir: &Path, session_id: &str, changes: &[Value]) {
    let path = journal_path(data_dir, session_id);
    let text = std::fs::read_to_string(&path).unwrap();
    let seq = text
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter_map(|row| row["seq"].as_u64())
        .max()
        .unwrap_or(0);
    let line = json!({"version": 1, "seq": seq + 1, "changes": changes});
    use std::io::Write;
    let mut handle = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    handle.write_all(format!("{line}\n").as_bytes()).unwrap();
    handle.sync_all().unwrap();
}

/// 追加另一条输入的 turn 与两条按它寻址的 call 记录:一条整体属于别人,
/// 一条 call 自称本输入却挂在别人的 turn 上。
fn stage_foreign_records(data_dir: &Path, session_id: &str) {
    append_batch(
        data_dir,
        session_id,
        &[
            json!({"id": "turn:turn-foreign", "value": {
                "turnId": "turn-foreign", "requestId": "other-input", "status": "failed",
                "startedAt": "2026-01-01T00:00:00Z", "endedAt": "2026-01-01T00:00:01Z",
            }}),
            json!({"id": "call:foreign-call", "value": stray_call("foreign-call", "other-input", "turn-foreign")}),
            json!({"id": "call:forged-call", "value": stray_call("forged-call", "r1", "turn-foreign")}),
        ],
    );
}

/// ①归属不符 → `invalid-workflow-call`,且 tool_facts/read_tool_value 本身不发 read 问询。
#[tokio::test]
async fn a_call_of_another_input_is_not_addressable_and_never_authorized() {
    let data_dir = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let accesses: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let codes: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let saved = Arc::new(Latch::default());
    let gate = Arc::new(Latch::default());

    // 第一阶段(第一个进程):保存进度后停在 gate 上,模拟进程崩溃。
    let first_advance: Advance = {
        let saved = Arc::clone(&saved);
        let gate = Arc::clone(&gate);
        Arc::new(move |state: Value, ctx: WorkflowContext| {
            let saved = Arc::clone(&saved);
            let gate = Arc::clone(&gate);
            Box::pin(async move {
                if state["saved"].get("1").is_none() {
                    ctx.save(json!({"phase": 1}))?;
                    saved.open();
                }
                gate.wait().await;
                Ok(())
            })
        })
    };
    let first = server(
        data_dir.path(),
        first_advance,
        ScriptProtocol::new(&[]),
        record_into(&accesses),
    );
    let created = first
        .create_session("flow", &session_id, principal(), None)
        .await
        .unwrap();
    let _submission = created.submit("r1", "{}").unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), saved.wait())
        .await
        .unwrap();
    drop(first);

    // 崩溃期间别人的已提交记录落进同一份日志:重启后它们真在提交记录里。
    stage_foreign_records(data_dir.path(), &session_id);

    // 第二阶段:重开、恢复、从检查点续行,尝试读那两条记录。
    let resumed_advance: Advance = {
        let codes = Arc::clone(&codes);
        let accesses = Arc::clone(&accesses);
        Arc::new(move |_state: Value, ctx: WorkflowContext| {
            let codes = Arc::clone(&codes);
            let accesses = Arc::clone(&accesses);
            Box::pin(async move {
                for reference in ["foreign-call", "forged-call"] {
                    let access_start = accesses.lock().unwrap().len();
                    let facts = error_of(ctx.tool_facts(reference));
                    let value = error_of(ctx.read_tool_value(reference));
                    let api_accesses = accesses.lock().unwrap()[access_start..].to_vec();
                    codes.lock().unwrap().push(json!({
                        "facts": facts,
                        "value": value,
                        "apiAccesses": api_accesses,
                    }));
                }
                ctx.finish(json!({"answer": "ok"}))?;
                Ok(())
            })
        })
    };
    let reopened = server(
        data_dir.path(),
        resumed_advance,
        ScriptProtocol::new(&[]),
        record_into(&accesses),
    );
    let restored = reopened
        .create_session("flow", &session_id, principal(), None)
        .await
        .unwrap();
    // 检查点是恢复锚:被打断的输入不判失败,从最后 revision 重入 advance。
    assert!(restored.recover().unwrap());
    let submission = restored.submit("r1", "{}").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": {"answer": "ok"}})
    );

    let seen = codes.lock().unwrap().clone();
    assert_eq!(seen.len(), 2);
    for entry in &seen {
        assert_eq!(
            entry["facts"],
            json!("invalid-workflow-call"),
            "别人的 call 记录不可寻址"
        );
        assert_eq!(
            entry["value"],
            json!("invalid-workflow-call"),
            "证据读取同样不可寻址"
        );
    }
    // 两条记录确实已被这个 session 收养(不是"记录不存在"):拒绝来自归属核对。
    let stored = journal_changes(data_dir.path(), &session_id);
    let adopted: Vec<&str> = stored
        .iter()
        .filter_map(|change| change["id"].as_str())
        .filter(|id| *id == "call:foreign-call" || *id == "call:forged-call")
        .collect();
    assert_eq!(
        adopted,
        ["call:foreign-call", "call:forged-call"],
        "两条记录都在本 session 的日志里"
    );
    let (total, reads, raw) = {
        let binding = accesses.lock().unwrap();
        let reads: Vec<Value> = binding
            .iter()
            .filter(|access| access["action"] == "read")
            .cloned()
            .collect();
        let raw = binding
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n");
        (binding.len(), reads, raw)
    };
    assert!(
        total > 0,
        "宿主回调确实被调用过(至少 create 授权):零 read 不是回调没跑过的假象"
    );
    // 冷重放后提交旧 requestId 有自己的合法 read;只对 facts API 调用窗口断言零 read。
    let mut api_reads = Vec::new();
    for entry in &seen {
        api_reads.extend(
            entry["apiAccesses"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|access| access["action"] == "read")
                .cloned(),
        );
    }
    assert_eq!(
        reads.len(),
        1,
        "旧 requestId 的合法 read 与 facts API 问询分开观察"
    );
    assert!(
        api_reads.is_empty(),
        "归属不符时 tool_facts/read_tool_value 本身不发起 read 授权问询"
    );
    assert!(
        !raw.contains("SECRET") && !raw.contains("LEAKED"),
        "被拒读取的参数与证据值都不外泄"
    );
    reopened.close().await;
}

/// ②本调查产出的调用可读,read 授权带 tool.name + prepared + 该工具声明的 sources。
#[tokio::test]
async fn an_own_call_reads_with_the_producing_tool_and_its_declared_sources() {
    let data_dir = TempDir::new();
    let call_refs: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let accesses: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let projection: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));

    let execute: Execute = {
        let call_refs = Arc::clone(&call_refs);
        Arc::new(move |context: Value| {
            let call_refs = Arc::clone(&call_refs);
            Box::pin(async move {
                call_refs
                    .lock()
                    .unwrap()
                    .push(context["callRef"].as_str().unwrap_or_default().to_owned());
                Ok(json!({"data": "D"}))
            })
        })
    };
    let tool = define_tool(ToolDefinition {
        name: "fetch".into(),
        description: "Fetch material.".into(),
        parameters: fetch_schema(),
        parse: None,
        execute,
        to_model: None,
        sources: declared_sources(),
        replay: Replay::Unsafe,
    })
    .unwrap();

    let advance: Advance = {
        let projection = Arc::clone(&projection);
        let call_refs = Arc::clone(&call_refs);
        let accesses = Arc::clone(&accesses);
        Arc::new(move |_state: Value, ctx: WorkflowContext| {
            let projection = Arc::clone(&projection);
            let call_refs = Arc::clone(&call_refs);
            let accesses = Arc::clone(&accesses);
            Box::pin(async move {
                let candidate = ctx.investigate("lookup", "probe", Some("find it")).await?;
                let reference = call_refs.lock().unwrap()[0].clone();
                let (fact_access_start, history_reads) = {
                    let accesses = accesses.lock().unwrap();
                    (
                        accesses.len(),
                        accesses
                            .iter()
                            .filter(|access| access["action"] == "read")
                            .cloned()
                            .collect::<Vec<_>>(),
                    )
                };
                let facts = ctx.tool_facts(&reference)?;
                let value = ctx.read_tool_value(&reference)?;
                let fact_accesses = accesses.lock().unwrap()[fact_access_start..].to_vec();
                projection.lock().unwrap().push(json!({
                    "facts": facts,
                    "value": value,
                    "historyReads": history_reads,
                    "factAccesses": fact_accesses,
                }));
                ctx.finish(candidate)?;
                Ok(())
            })
        })
    };
    let protocol = ScriptProtocol::new(&[
        tool_result(&[("fetch", r#"{"q":"x"}"#)]),
        tool_result(&[("end", r#"{"answer":"found"}"#)]),
    ]);
    let server = AgentServer::create(ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![channel(advance)],
        providers: vec![provider()],
        authorize: record_into(&accesses),
        resolve_credential: Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into())),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: vec![tool],
    })
    .unwrap();
    let session = server
        .create_session("flow", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    assert_eq!(
        session.submit("r1", "{}").unwrap().wait().await,
        json!({"status": "completed", "output": {"answer": "found"}})
    );

    let seen = projection.lock().unwrap()[0].clone();
    let history_reads = seen["historyReads"].as_array().unwrap();
    // 每轮 History 授权之外,派发前窗口对同一冻结 History 复核一次材料当前
    // 读取权(design-f12 D4):第一轮 1 次会话 read + 窗口 1 次;第二轮 2 次
    // (会话 + fetch 调用来源)+ 窗口 2 次,共 6 次。
    assert_eq!(history_reads.len(), 6);
    let read: Vec<Value> = seen["factAccesses"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|access| access["action"] == "read")
        .cloned()
        .collect();
    assert_eq!(read.len(), 2, "事实读取与证据读取各发起一次授权");
    for access in &read {
        assert_eq!(access["tool"]["name"], "fetch", "授权描述带产出工具的名字");
        assert_eq!(
            access["tool"]["arguments"],
            json!({"q": "x"}),
            "授权描述带该调用的 prepared 快照"
        );
        assert_eq!(
            access["sources"],
            json!(["artifact:report"]),
            "来源是该工具声明的 sources"
        );
        assert_eq!(access["channel"], "flow");
        assert_eq!(access["sessionId"], session.session_id());
        assert_eq!(access["principal"], principal());
    }
    assert_eq!(
        seen["facts"],
        json!({"callRef": seen["facts"]["callRef"], "name": "fetch", "status": "succeeded", "prepared": {"q": "x"}}),
        "事实投影形状不变"
    );
    assert_eq!(seen["value"], json!({"data": "D"}), "本树的证据值正常返回");
    server.close().await;
}

/// ③宿主拒绝该 read → `forbidden` 403,事实与证据都不返回。
#[tokio::test]
async fn a_denied_read_keeps_the_fact_and_evidence_unreadable() {
    let data_dir = TempDir::new();
    let call_refs: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let outcome: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let deny_fact_reads = Arc::new(AtomicBool::new(false));
    let denied_fact_reads: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let history_reads: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));

    let execute: Execute = {
        let call_refs = Arc::clone(&call_refs);
        Arc::new(move |context: Value| {
            let call_refs = Arc::clone(&call_refs);
            Box::pin(async move {
                call_refs
                    .lock()
                    .unwrap()
                    .push(context["callRef"].as_str().unwrap_or_default().to_owned());
                Ok(json!({"data": "D"}))
            })
        })
    };
    let tool = define_tool(ToolDefinition {
        name: "fetch".into(),
        description: "Fetch material.".into(),
        parameters: fetch_schema(),
        parse: None,
        execute,
        to_model: None,
        sources: declared_sources(),
        replay: Replay::Unsafe,
    })
    .unwrap();

    let advance: Advance = {
        let outcome = Arc::clone(&outcome);
        let call_refs = Arc::clone(&call_refs);
        let deny_fact_reads = Arc::clone(&deny_fact_reads);
        Arc::new(move |_state: Value, ctx: WorkflowContext| {
            let outcome = Arc::clone(&outcome);
            let call_refs = Arc::clone(&call_refs);
            let deny_fact_reads = Arc::clone(&deny_fact_reads);
            Box::pin(async move {
                let candidate = ctx.investigate("lookup", "probe", Some("find it")).await?;
                let reference = call_refs.lock().unwrap()[0].clone();
                deny_fact_reads.store(true, Ordering::SeqCst);
                let facts = error_of(ctx.tool_facts(&reference));
                let value = error_of(ctx.read_tool_value(&reference));
                deny_fact_reads.store(false, Ordering::SeqCst);
                outcome.lock().unwrap().push(json!({
                    "facts": facts,
                    "value": value,
                }));
                ctx.finish(candidate)?;
                Ok(())
            })
        })
    };
    // History 仍默认放行;只在这两个事实 API 的同步调用窗口拒绝 read。
    let authorize: Authorize = {
        let deny_fact_reads = Arc::clone(&deny_fact_reads);
        let denied_fact_reads = Arc::clone(&denied_fact_reads);
        let history_reads = Arc::clone(&history_reads);
        Arc::new(move |access: &Value| {
            if access["action"] != "read" {
                return Decision::Allow;
            }
            if deny_fact_reads.load(Ordering::SeqCst) {
                denied_fact_reads.lock().unwrap().push(access.clone());
                Decision::Deny
            } else {
                history_reads.lock().unwrap().push(access.clone());
                Decision::Allow
            }
        })
    };
    let protocol = ScriptProtocol::new(&[
        tool_result(&[("fetch", r#"{"q":"x"}"#)]),
        tool_result(&[("end", r#"{"answer":"found"}"#)]),
    ]);
    let server = AgentServer::create(ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![channel(advance)],
        providers: vec![provider()],
        authorize,
        resolve_credential: Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into())),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: vec![tool],
    })
    .unwrap();
    let session = server
        .create_session("flow", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    assert_eq!(
        session.submit("r1", "{}").unwrap().wait().await,
        json!({"status": "completed", "output": {"answer": "found"}})
    );

    let seen = outcome.lock().unwrap().clone();
    assert_eq!(
        seen[0],
        json!({"facts": "forbidden", "value": "forbidden"}),
        "宿主拒 read 时两个入口都是 forbidden"
    );
    {
        let history_reads = history_reads.lock().unwrap();
        // 撤权阶段之外合法放行;每轮 History 授权外,派发前窗口复核一次
        // (design-f12 D4),两轮共 1+1+2+2=6 次。
        assert_eq!(history_reads.len(), 6);
        let denied_fact_reads = denied_fact_reads.lock().unwrap();
        assert_eq!(
            denied_fact_reads.len(),
            2,
            "两个 facts API 各自询问一次被拒的 read"
        );
        for access in denied_fact_reads.iter() {
            assert_eq!(access["tool"]["name"], "fetch", "拒绝问询仍指向产出工具");
            assert_eq!(
                access["tool"]["arguments"],
                json!({"q": "x"}),
                "拒绝问询仍携带原 prepared 快照"
            );
            assert_eq!(
                access["sources"],
                json!(["artifact:report"]),
                "拒绝问询仍携带工具声明的 sources"
            );
        }
    }
    server.close().await;
}

/// 记录宿主收到的每一次访问描述并放行。
fn record_into(accesses: &Arc<Mutex<Vec<Value>>>) -> Authorize {
    let accesses = Arc::clone(accesses);
    Arc::new(move |access: &Value| {
        accesses.lock().unwrap().push(access.clone());
        Decision::Allow
    })
}

/// 把一次读取的结果压成它的错误 code;成功时返回值本身。
fn error_of(outcome: Result<Value, Error>) -> Value {
    match outcome {
        Ok(value) => value,
        Err(error) => json!(error.code),
    }
}
