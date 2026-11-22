//! workflow channel 端到端测试(F6):检查点、隔离调查与恢复。
//!
//! 十四场景对齐 `python/tests/test_workflow.py`,另加三条本语言补强场景(单次
//! 输入上限、无进度保护、空 session 重开)。自带替身与临时目录,与其他集成测试二进制互不共享代码。
//! 语言差异:`define_workflow_channel` 以结构体
//! 字面量声明回调(`advance` 返回装箱 future),`initial`/`read_output` 直接返回
//! `Result`(没有异常→`invalid-input`/`invalid-output` 的映射),崩溃用
//! `drop(server)` 模拟(host 自行 await 的等待点不是协作取消点)。

use std::collections::{BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, CancelOptions, Channel, Decision, Error, Execute, Initial, ModelStream,
    Protocol, Replay, ServerOptions, Session, ToolDefinition, ValidateOutput, WorkflowChannel,
    WorkflowConfiguration, WorkflowContext, define_tool, define_workflow_channel,
};
use tokio::sync::Notify;
use uuid::Uuid;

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

    fn calls(&self) -> usize {
        self.requests.lock().unwrap().len()
    }

    fn payload(&self, index: usize) -> Value {
        self.requests.lock().unwrap()[index]["payload"].clone()
    }

    fn messages(&self, index: usize) -> Vec<Value> {
        self.payload(index)["messages"]
            .as_array()
            .cloned()
            .unwrap_or_default()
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
        let path = std::env::temp_dir().join(format!("solaris-workflow-{}", Uuid::new_v4()));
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

fn configurations() -> Vec<WorkflowConfiguration> {
    vec![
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
    ]
}

fn channel(advance: Advance, read_output: Option<ValidateOutput>) -> Channel {
    define_workflow_channel(WorkflowChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(),
        version: "1".into(),
        configurations: configurations(),
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        initial: initial(),
        advance,
        read_output,
        delegation: None,
        timeout_ms: None,
    })
    .unwrap()
    .into()
}

fn bare_channel(advance: Advance) -> Channel {
    define_workflow_channel(WorkflowChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![WorkflowConfiguration {
            name: "bare".into(),
            model: "prov/text".into(),
            instructions: "Bare.".into(),
            // 省略 tools 会继承已注册的 fetch;显式空名单才是"无用户工具"。
            tools: Some(Vec::new()),
            end: Some(end_schema()),
            ..Default::default()
        }],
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

fn fetch_tool() -> ToolDefinition {
    let execute: Execute = Arc::new(|_context: Value| Box::pin(async { Ok(json!({"data": "D"})) }));
    define_tool(ToolDefinition {
        name: "fetch".into(),
        description: "Fetch material.".into(),
        parameters: fetch_schema(),
        parse: None,
        execute,
        to_model: None,
        sources: Vec::new(),
        replay: Replay::Unsafe,
    })
    .unwrap()
}

fn server(
    data_dir: &Path,
    channel: Channel,
    protocol: Arc<ScriptProtocol>,
    tools: Vec<ToolDefinition>,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![channel],
        providers: vec![provider()],
        authorize: Arc::new(|_access: &Value| Decision::Allow),
        resolve_credential: Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into())),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: tools,
    })
    .unwrap()
}

async fn open(server: &AgentServer, session_id: &str) -> Arc<Session> {
    server
        .create_session("flow", session_id, principal(), None)
        .await
        .unwrap()
}

fn journal_changes(data_dir: &Path, session: &Session) -> Vec<Value> {
    let path = data_dir
        .join("flow")
        .join(format!("{}.jsonl", session.session_id()));
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .flat_map(|line| {
            let row: Value = serde_json::from_str(line).unwrap();
            row["changes"].as_array().cloned().unwrap_or_default()
        })
        .collect()
}

fn records(data_dir: &Path, session: &Session, prefix: &str) -> Vec<Value> {
    journal_changes(data_dir, session)
        .into_iter()
        .filter(|change| {
            change["id"]
                .as_str()
                .unwrap_or_default()
                .starts_with(prefix)
        })
        .map(|change| change["value"].clone())
        .collect()
}

/// 一个前缀下的不同记录 id(revision 折叠成一个)。
fn ids(data_dir: &Path, session: &Session, prefix: &str) -> BTreeSet<String> {
    journal_changes(data_dir, session)
        .into_iter()
        .map(|change| change["id"].as_str().unwrap_or_default().to_owned())
        .filter(|id| id.starts_with(prefix))
        .collect()
}

fn roles(messages: &[Value]) -> Vec<&str> {
    messages
        .iter()
        .map(|message| message["role"].as_str().unwrap_or_default())
        .collect()
}

#[tokio::test]
async fn two_phase_workflow_saves_each_checkpoint() {
    let data_dir = TempDir::new();
    let seen: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let advance: Advance = {
        let seen = Arc::clone(&seen);
        Arc::new(move |state: Value, ctx: WorkflowContext| {
            let seen = Arc::clone(&seen);
            Box::pin(async move {
                seen.lock().unwrap().push(state["saved"].clone());
                let saved = state["saved"].as_object().map_or(0, serde_json::Map::len);
                if saved < 2 {
                    ctx.save(json!({"phase": saved + 1}))?;
                } else {
                    ctx.finish(json!({"done": true}))?;
                }
                Ok(())
            })
        })
    };
    let read_output: ValidateOutput = Arc::new(|output: &Value, state: &Value| {
        Ok(json!({"output": output, "question": state["question"]}))
    });
    let session = open(
        &server(
            data_dir.path(),
            channel(advance, Some(read_output)),
            ScriptProtocol::new(&[]),
            vec![fetch_tool()],
        ),
        &Uuid::new_v4().to_string(),
    )
    .await;
    let submission = session.submit("r1", r#"{"question": "q"}"#).unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": {"output": {"done": true}, "question": "q"}})
    );
    assert_eq!(
        *seen.lock().unwrap(),
        vec![
            json!({}),
            json!({"1": {"phase": 1}}),
            json!({"1": {"phase": 1}, "2": {"phase": 2}})
        ],
        "每次 advance 都能看到上一阶段保存的结果"
    );
    let revisions = records(data_dir.path(), &session, "workflow");
    assert_eq!(revisions.len(), 3);
    assert_eq!(revisions[0]["state"], json!({"question": "q"}));
    assert_eq!(
        revisions.last().unwrap()["saved"],
        json!({"1": {"phase": 1}, "2": {"phase": 2}})
    );
    assert_eq!(session.view().unwrap()["kind"], "workflow");
    assert_eq!(session.view().unwrap()["status"], "completed");
}

#[tokio::test]
async fn investigate_runs_the_full_tool_chain_to_end() {
    let data_dir = TempDir::new();
    let executed: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let candidates: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let facts: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let values: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let execute: Execute = {
        let executed = Arc::clone(&executed);
        Arc::new(move |context: Value| {
            executed.lock().unwrap().push(context);
            Box::pin(async { Ok(json!({"data": "D"})) })
        })
    };
    let tool = define_tool(ToolDefinition {
        name: "fetch".into(),
        description: "Fetch material.".into(),
        parameters: fetch_schema(),
        parse: None,
        execute,
        to_model: None,
        sources: Vec::new(),
        replay: Replay::Unsafe,
    })
    .unwrap();
    let advance: Advance = {
        let candidates = Arc::clone(&candidates);
        let facts = Arc::clone(&facts);
        let values = Arc::clone(&values);
        let executed = Arc::clone(&executed);
        Arc::new(move |_state: Value, ctx: WorkflowContext| {
            let candidates = Arc::clone(&candidates);
            let facts = Arc::clone(&facts);
            let values = Arc::clone(&values);
            let executed = Arc::clone(&executed);
            Box::pin(async move {
                let candidate = ctx
                    .investigate("lookup", "probe", Some("find the answer"))
                    .await?;
                candidates.lock().unwrap().push(candidate.clone());
                let call_ref = {
                    let executed = executed.lock().unwrap();
                    executed[0]["callRef"].as_str().unwrap().to_owned()
                };
                facts.lock().unwrap().push(ctx.tool_facts(&call_ref)?);
                values.lock().unwrap().push(ctx.read_tool_value(&call_ref)?);
                ctx.finish(candidate)?;
                Ok(())
            })
        })
    };
    let protocol = ScriptProtocol::new(&[
        tool_result(&[("fetch", r#"{"q": "x"}"#)]),
        tool_result(&[("end", r#"{"answer": "found"}"#)]),
    ]);
    let session = open(
        &server(
            data_dir.path(),
            channel(advance, None),
            Arc::clone(&protocol),
            vec![tool],
        ),
        &Uuid::new_v4().to_string(),
    )
    .await;
    let submission = session.submit("r1", "{}").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": {"answer": "found"}})
    );
    assert_eq!(
        *candidates.lock().unwrap(),
        vec![json!({"answer": "found"})]
    );
    assert_eq!(facts.lock().unwrap()[0]["name"], "fetch");
    assert_eq!(facts.lock().unwrap()[0]["status"], "succeeded");
    assert_eq!(facts.lock().unwrap()[0]["prepared"], json!({"q": "x"}));
    assert_eq!(*values.lock().unwrap(), vec![json!({"data": "D"})]);

    // 隔离 conversation 已持久化,系统前缀带 end 完成义务,开口为材料消息。
    let conversations = records(data_dir.path(), &session, "conversation:investigation:");
    assert_eq!(conversations[0]["configuration"], "probe");
    let first = protocol.messages(0);
    assert_eq!(roles(&first), ["system", "user"]);
    assert!(
        first[0]["content"]
            .as_str()
            .unwrap()
            .contains("must call end")
    );
    assert_eq!(first[1]["content"], "find the answer");
    let specs = protocol.payload(0)["tools"].clone();
    let names: Vec<&str> = specs
        .as_array()
        .unwrap()
        .iter()
        .map(|spec| spec["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["fetch", "read_artifact", "end"]);
    assert_eq!(specs.as_array().unwrap()[2]["parameters"], end_schema());

    // 工具在调查 conversation 上下文里执行,end 候选登记入检查点。
    assert_eq!(executed.lock().unwrap().len(), 1);
    assert_eq!(executed.lock().unwrap()[0]["channel"], "flow");
    assert_eq!(
        executed.lock().unwrap()[0]["conversationId"],
        conversations[0]["conversationId"]
    );
    let calls = records(data_dir.path(), &session, "call:");
    let statuses: Vec<(&str, &str)> = calls
        .iter()
        .map(|call| {
            (
                call["name"].as_str().unwrap(),
                call["status"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        statuses,
        [
            ("fetch", "running"),
            ("fetch", "succeeded"),
            ("end", "running"),
            ("end", "succeeded")
        ]
    );
    let final_checkpoint = records(data_dir.path(), &session, "workflow")
        .pop()
        .unwrap();
    assert_eq!(
        final_checkpoint["investigations"]["lookup"],
        json!({"conversationKey": "conversation:investigation:lookup", "status": "completed", "candidate": {"answer": "found"}})
    );
    // 调查对话不属于公开消息面。
    assert_eq!(
        session.messages(Default::default()).unwrap_err().code,
        "unsupported-capability"
    );
}

#[tokio::test]
async fn same_key_investigate_returns_the_saved_candidate() {
    let data_dir = TempDir::new();
    let equal: Arc<Mutex<Vec<bool>>> = Arc::new(Mutex::new(Vec::new()));
    let advance: Advance = {
        let equal = Arc::clone(&equal);
        Arc::new(move |_state: Value, ctx: WorkflowContext| {
            let equal = Arc::clone(&equal);
            Box::pin(async move {
                let first = ctx.investigate("k", "probe", Some("material")).await?;
                let second = ctx
                    .investigate("k", "probe", Some("different material"))
                    .await?;
                equal.lock().unwrap().push(first == second);
                ctx.finish(first)?;
                Ok(())
            })
        })
    };
    let protocol = ScriptProtocol::new(&[tool_result(&[("end", r#"{"answer": "same"}"#)])]);
    let session = open(
        &server(
            data_dir.path(),
            channel(advance, None),
            Arc::clone(&protocol),
            vec![fetch_tool()],
        ),
        &Uuid::new_v4().to_string(),
    )
    .await;
    let submission = session.submit("r1", "{}").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": {"answer": "same"}})
    );
    assert_eq!(*equal.lock().unwrap(), vec![true]);
    assert_eq!(protocol.calls(), 1, "同 key 只采样一次");
    assert_eq!(
        ids(data_dir.path(), &session, "conversation:investigation:"),
        BTreeSet::from(["conversation:investigation:k".to_owned()])
    );
    let final_checkpoint = records(data_dir.path(), &session, "workflow")
        .pop()
        .unwrap();
    assert_eq!(
        final_checkpoint["investigations"]
            .as_object()
            .unwrap()
            .keys()
            .collect::<Vec<_>>(),
        ["k"]
    );
}

#[tokio::test]
async fn request_samples_directly_without_tools() {
    let data_dir = TempDir::new();
    let texts: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let advance: Advance = {
        let texts = Arc::clone(&texts);
        Arc::new(move |_state: Value, ctx: WorkflowContext| {
            let texts = Arc::clone(&texts);
            Box::pin(async move {
                let text = ctx.request("q1", "ask", Some("material")).await?;
                texts.lock().unwrap().push(text.clone());
                let again = ctx.request("q1", "ask", Some("material")).await?;
                texts.lock().unwrap().push(again.clone());
                ctx.finish(Value::String(text))?;
                Ok(())
            })
        })
    };
    let protocol = ScriptProtocol::new(&[text_result("direct")]);
    let session = open(
        &server(
            data_dir.path(),
            channel(advance, None),
            Arc::clone(&protocol),
            vec![fetch_tool()],
        ),
        &Uuid::new_v4().to_string(),
    )
    .await;
    let submission = session.submit("r1", "{}").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": "direct"})
    );
    assert_eq!(
        *texts.lock().unwrap(),
        vec!["direct".to_owned(), "direct".to_owned()]
    );
    assert_eq!(protocol.calls(), 1, "缓存命中不再采样");
    let payload = protocol.payload(0);
    assert!(payload.get("tools").is_none());
    assert_eq!(roles(&protocol.messages(0)), ["system", "user"]);
    assert_eq!(protocol.messages(0)[1]["content"], "material");
    let final_checkpoint = records(data_dir.path(), &session, "workflow")
        .pop()
        .unwrap();
    let path = data_dir
        .path()
        .join("flow")
        .join(format!("{}.jsonl", session.session_id()));
    let rows: Vec<Value> = std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let row = rows
        .iter()
        .find(|row| {
            row["changes"].as_array().unwrap().iter().any(|change| {
                change["id"].as_str().unwrap().starts_with("attempt:")
                    && change["value"]["status"] == "succeeded"
            })
        })
        .unwrap();
    let changes = row["changes"].as_array().unwrap();
    let attempt = changes
        .iter()
        .find(|change| change["id"].as_str().unwrap().starts_with("attempt:"))
        .unwrap();
    let reference = attempt["value"]["responseRef"].as_str().unwrap();
    let request_id = format!("request:{reference}");
    let request = changes
        .iter()
        .find(|change| change["id"] == request_id)
        .unwrap();
    assert_eq!(
        request["value"]["result"],
        json!({"blocks":[{"type":"text","text":"direct"}],"stop":"stop"})
    );
    assert!(!reference.is_empty());
    // 同一成功批里的检查点只登记实际采样引用,正文留在 request:<ref>。
    let committed = &changes
        .iter()
        .find(|change| change["id"] == "workflow")
        .unwrap()["value"]["requests"]["q1"];
    assert_eq!(committed["status"], "completed");
    assert_eq!(committed["responseRef"], reference);
    assert!(committed.get("text").is_none());
    assert_eq!(*committed, final_checkpoint["requests"]["q1"]);
    // 逻辑读取按该引用取回完整原正文。
    assert_eq!(session.response(reference).unwrap()["text"], "direct");
    let business: BTreeSet<_> = changes
        .iter()
        .map(|change| change["id"].as_str().unwrap())
        .filter(|id| *id != "current" && !id.starts_with("node:") && !id.starts_with("branch:"))
        .collect();
    assert_eq!(
        business,
        BTreeSet::from([
            request_id.as_str(),
            attempt["id"].as_str().unwrap(),
            "workflow"
        ])
    );
}

#[tokio::test]
async fn finish_rejection_fails_the_input() {
    let data_dir = TempDir::new();
    let advance: Advance = Arc::new(|_state: Value, ctx: WorkflowContext| {
        Box::pin(async move {
            ctx.save(json!({"phase": 1}))?;
            ctx.finish(json!({"answer": "nope"}))?;
            Ok(())
        })
    });
    let read_output: ValidateOutput =
        Arc::new(|_output: &Value, _state: &Value| Err(Error::new("invalid-output", 400)));
    let session = open(
        &server(
            data_dir.path(),
            channel(advance, Some(read_output)),
            ScriptProtocol::new(&[]),
            vec![fetch_tool()],
        ),
        &Uuid::new_v4().to_string(),
    )
    .await;
    let submission = session.submit("r1", "{}").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "failed", "code": "invalid-output"})
    );
    let final_checkpoint = records(data_dir.path(), &session, "workflow")
        .pop()
        .unwrap();
    assert_eq!(final_checkpoint["saved"], json!({"1": {"phase": 1}}));
}

#[tokio::test]
async fn recovery_resumes_advance_from_the_last_checkpoint() {
    let data_dir = TempDir::new();
    let gate = Arc::new(Latch::default());
    let saved = Arc::new(Latch::default());
    let seen: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let advance: Advance = {
        let seen = Arc::clone(&seen);
        let gate = Arc::clone(&gate);
        let saved = Arc::clone(&saved);
        Arc::new(move |state: Value, ctx: WorkflowContext| {
            let seen = Arc::clone(&seen);
            let gate = Arc::clone(&gate);
            let saved = Arc::clone(&saved);
            Box::pin(async move {
                seen.lock().unwrap().push(state["saved"].clone());
                if state["saved"].get("1").is_none() {
                    ctx.save(json!({"phase": 1}))?;
                    saved.open();
                    gate.wait().await;
                }
                ctx.finish(json!({"resumed": true}))?;
                Ok(())
            })
        })
    };
    let first = server(
        data_dir.path(),
        channel(advance.clone(), None),
        ScriptProtocol::new(&[]),
        vec![fetch_tool()],
    );
    let session = open(&first, &Uuid::new_v4().to_string()).await;
    let session_id = session.session_id().to_owned();
    let _submission = session.submit("r1", "{}").unwrap();
    tokio::time::timeout(Duration::from_secs(1), saved.wait())
        .await
        .unwrap();
    // 崩在 advance 中间:宿主自己的等待点不是协作取消点,这里按进程崩溃处理。
    drop(first);

    let reopened = server(
        data_dir.path(),
        channel(advance, None),
        ScriptProtocol::new(&[]),
        vec![fetch_tool()],
    );
    let restored = open(&reopened, &session_id).await;
    assert_eq!(restored.view().unwrap()["status"], "accepted");
    assert!(restored.recover().unwrap());
    let resumed = restored.submit("r1", "{}").unwrap();
    assert_eq!(
        resumed.wait().await,
        json!({"status": "completed", "output": {"resumed": true}})
    );
    assert_eq!(
        *seen.lock().unwrap(),
        vec![json!({}), json!({"1": {"phase": 1}})]
    );
    reopened.close().await;
}

#[tokio::test]
async fn recovery_closes_interrupted_investigations_and_reruns() {
    let data_dir = TempDir::new();
    let blocker = Arc::new(Latch::default());
    let release = Arc::new(Latch::default());
    let executions: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let execute: Execute = {
        let blocker = Arc::clone(&blocker);
        let release = Arc::clone(&release);
        let executions = Arc::clone(&executions);
        Arc::new(move |context: Value| {
            let blocker = Arc::clone(&blocker);
            let release = Arc::clone(&release);
            let executions = Arc::clone(&executions);
            Box::pin(async move {
                let first = {
                    let mut executions = executions.lock().unwrap();
                    executions.push(context);
                    executions.len() == 1
                };
                if first {
                    blocker.open();
                    release.wait().await;
                }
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
        sources: Vec::new(),
        replay: Replay::Unsafe,
    })
    .unwrap();
    let advance: Advance = Arc::new(|_state: Value, ctx: WorkflowContext| {
        Box::pin(async move {
            let candidate = ctx.investigate("k", "probe", Some("material")).await?;
            ctx.finish(candidate)?;
            Ok(())
        })
    });
    let first_protocol = ScriptProtocol::new(&[tool_result(&[("fetch", r#"{"q": "x"}"#)])]);
    let first = server(
        data_dir.path(),
        channel(advance.clone(), None),
        first_protocol,
        vec![tool.clone()],
    );
    let session = open(&first, &Uuid::new_v4().to_string()).await;
    let session_id = session.session_id().to_owned();
    let _submission = session.submit("r1", "{}").unwrap();
    tokio::time::timeout(Duration::from_secs(1), blocker.wait())
        .await
        .unwrap();
    first.close().await;
    // 重启:被打断的调查以 result-unknown 收尾,advance 从检查点续行重建调查。
    let second_protocol = ScriptProtocol::new(&[
        tool_result(&[("fetch", r#"{"q": "x"}"#)]),
        tool_result(&[("end", r#"{"answer": "late"}"#)]),
    ]);
    let reopened = server(
        data_dir.path(),
        channel(advance, None),
        second_protocol,
        vec![tool],
    );
    let restored = open(&reopened, &session_id).await;
    assert!(restored.recover().unwrap());
    let resumed = restored.submit("r1", "{}").unwrap();
    assert_eq!(
        resumed.wait().await,
        json!({"status": "completed", "output": {"answer": "late"}})
    );
    let fetches: Vec<Value> = records(data_dir.path(), &restored, "call:")
        .into_iter()
        .filter(|call| call["name"] == "fetch")
        .collect();
    let statuses: Vec<&str> = fetches
        .iter()
        .map(|call| call["status"].as_str().unwrap())
        .collect();
    assert_eq!(statuses, ["running", "failed", "running", "succeeded"]);
    assert_eq!(fetches[1]["error"]["code"], "result-unknown");
    assert_eq!(fetches[3]["evidence"], json!({"value": {"data": "D"}}));
    let final_checkpoint = records(data_dir.path(), &restored, "workflow")
        .pop()
        .unwrap();
    assert_eq!(
        final_checkpoint["investigations"]["k"]["status"],
        "completed"
    );
    assert_eq!(
        final_checkpoint["investigations"]["k"]["candidate"],
        json!({"answer": "late"})
    );
    reopened.close().await;
}

#[tokio::test]
async fn cancel_mid_investigation_closes_it_with_priority() {
    let data_dir = TempDir::new();
    let blocker = Arc::new(Latch::default());
    let release = Arc::new(Latch::default());
    let execute: Execute = {
        let blocker = Arc::clone(&blocker);
        let release = Arc::clone(&release);
        Arc::new(move |_context: Value| {
            let blocker = Arc::clone(&blocker);
            let release = Arc::clone(&release);
            Box::pin(async move {
                blocker.open();
                release.wait().await;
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
        sources: Vec::new(),
        replay: Replay::Unsafe,
    })
    .unwrap();
    let advance: Advance = Arc::new(|_state: Value, ctx: WorkflowContext| {
        Box::pin(async move {
            let candidate = ctx.investigate("k", "probe", Some("material")).await?;
            ctx.finish(candidate)?;
            Ok(())
        })
    });
    let protocol = ScriptProtocol::new(&[tool_result(&[("fetch", r#"{"q": "x"}"#)])]);
    let server = server(
        data_dir.path(),
        channel(advance, None),
        protocol,
        vec![tool],
    );
    let session = open(&server, &Uuid::new_v4().to_string()).await;
    let submission = session.submit("r1", "{}").unwrap();
    tokio::time::timeout(Duration::from_secs(1), blocker.wait())
        .await
        .unwrap();
    // 停止决定与调用闭合同批提交,迟到的候选不能覆盖 cancelled。
    assert_eq!(
        session.cancel(CancelOptions::default()).await.unwrap(),
        json!({"status": "cancelled"})
    );
    assert_eq!(submission.wait().await, json!({"status": "cancelled"}));
    let fetches: Vec<Value> = records(data_dir.path(), &session, "call:")
        .into_iter()
        .filter(|call| call["name"] == "fetch")
        .collect();
    assert_eq!(fetches.last().unwrap()["status"], "failed");
    assert_eq!(fetches.last().unwrap()["error"]["code"], "cancelled");
    let final_checkpoint = records(data_dir.path(), &session, "workflow")
        .pop()
        .unwrap();
    assert_eq!(final_checkpoint["investigations"]["k"]["status"], "failed");
    assert_eq!(final_checkpoint["investigations"]["k"]["code"], "cancelled");
    release.open();
    server.close().await;
}

#[tokio::test]
async fn completed_workflow_survives_restart_without_rerun() {
    let data_dir = TempDir::new();
    let runs: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let advance: Advance = {
        let runs = Arc::clone(&runs);
        Arc::new(move |state: Value, ctx: WorkflowContext| {
            let runs = Arc::clone(&runs);
            Box::pin(async move {
                runs.lock().unwrap().push(state["saved"].clone());
                ctx.finish(json!({"done": true}))?;
                Ok(())
            })
        })
    };
    let opened = server(
        data_dir.path(),
        channel(advance.clone(), None),
        ScriptProtocol::new(&[]),
        vec![fetch_tool()],
    );
    let session = open(&opened, &Uuid::new_v4().to_string()).await;
    let session_id = session.session_id().to_owned();
    let submission = session.submit("r1", "{}").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": {"done": true}})
    );
    opened.close().await;

    let reopened = server(
        data_dir.path(),
        channel(advance, None),
        ScriptProtocol::new(&[]),
        vec![fetch_tool()],
    );
    let restored = open(&reopened, &session_id).await;
    let replayed = restored.submit("r1", "{}").unwrap();
    assert_eq!(
        replayed.wait().await,
        json!({"status": "completed", "output": {"done": true}})
    );
    assert_eq!(*runs.lock().unwrap(), vec![json!({})], "已收尾输入不重跑");
    assert_eq!(restored.view().unwrap()["status"], "completed");
    reopened.close().await;
}

#[tokio::test]
async fn advance_failure_fails_the_input() {
    let data_dir = TempDir::new();
    let advance: Advance = Arc::new(|_state: Value, ctx: WorkflowContext| {
        Box::pin(async move {
            ctx.save(json!({"phase": 1}))?;
            panic!("host bug");
        })
    });
    let session = open(
        &server(
            data_dir.path(),
            channel(advance, None),
            ScriptProtocol::new(&[]),
            vec![fetch_tool()],
        ),
        &Uuid::new_v4().to_string(),
    )
    .await;
    let submission = session.submit("r1", "{}").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "failed", "code": "internal-error"})
    );
    let final_checkpoint = records(data_dir.path(), &session, "workflow")
        .pop()
        .unwrap();
    assert_eq!(final_checkpoint["saved"], json!({"1": {"phase": 1}}));
}

#[tokio::test]
async fn investigating_without_an_end_schema_is_rejected() {
    let data_dir = TempDir::new();
    let advance: Advance = Arc::new(|_state: Value, ctx: WorkflowContext| {
        Box::pin(async move {
            ctx.investigate("k", "ask", Some("material")).await?;
            Ok(())
        })
    });
    let protocol = ScriptProtocol::new(&[]);
    let session = open(
        &server(
            data_dir.path(),
            channel(advance, None),
            Arc::clone(&protocol),
            vec![fetch_tool()],
        ),
        &Uuid::new_v4().to_string(),
    )
    .await;
    let submission = session.submit("r1", "{}").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "failed", "code": "missing-end-schema"})
    );
    assert_eq!(protocol.calls(), 0, "无效定义在模型调用前拒绝");
}

#[tokio::test]
async fn toolless_investigation_still_offers_end() {
    let data_dir = TempDir::new();
    let advance: Advance = Arc::new(|_state: Value, ctx: WorkflowContext| {
        Box::pin(async move {
            let candidate = ctx.investigate("k", "bare", Some("material")).await?;
            ctx.finish(candidate)?;
            Ok(())
        })
    });
    let protocol = ScriptProtocol::new(&[tool_result(&[("end", r#"{"answer": "ok"}"#)])]);
    let session = open(
        &server(
            data_dir.path(),
            bare_channel(advance),
            Arc::clone(&protocol),
            vec![fetch_tool()],
        ),
        &Uuid::new_v4().to_string(),
    )
    .await;
    let submission = session.submit("r1", "{}").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": {"answer": "ok"}})
    );
    let payload = protocol.payload(0);
    let names: Vec<&str> = payload["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|spec| spec["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["read_artifact", "end"]);
}

#[tokio::test]
async fn plain_text_stop_feeds_back_until_end() {
    let data_dir = TempDir::new();
    let advance: Advance = Arc::new(|_state: Value, ctx: WorkflowContext| {
        Box::pin(async move {
            let candidate = ctx.investigate("k", "probe", Some("material")).await?;
            ctx.finish(candidate)?;
            Ok(())
        })
    });
    let protocol = ScriptProtocol::new(&[
        text_result("not done yet"),
        tool_result(&[("end", r#"{"answer": "ok"}"#)]),
    ]);
    let session = open(
        &server(
            data_dir.path(),
            channel(advance, None),
            Arc::clone(&protocol),
            vec![fetch_tool()],
        ),
        &Uuid::new_v4().to_string(),
    )
    .await;
    let submission = session.submit("r1", "{}").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": {"answer": "ok"}})
    );
    assert_eq!(protocol.calls(), 2);
    let second = protocol.messages(1);
    assert_eq!(roles(&second), ["system", "user", "assistant", "user"]);
    assert_eq!(second[2]["content"], "not done yet");
    assert!(
        second[3]["content"]
            .as_str()
            .unwrap()
            .contains("end was not called")
    );
}

#[tokio::test]
async fn a_second_input_is_rejected_by_the_single_submission_rule() {
    let data_dir = TempDir::new();
    let advance: Advance = Arc::new(|_state: Value, ctx: WorkflowContext| {
        Box::pin(async move {
            ctx.finish(json!({"done": true}))?;
            Ok(())
        })
    });
    let session = open(
        &server(
            data_dir.path(),
            channel(advance, None),
            ScriptProtocol::new(&[]),
            vec![fetch_tool()],
        ),
        &Uuid::new_v4().to_string(),
    )
    .await;
    assert_eq!(
        session.submit("r1", "{}").unwrap().wait().await,
        json!({"status": "completed", "output": {"done": true}})
    );
    assert_eq!(session.submit("r2", "{}").unwrap_err().code, "input-limit");
    assert_eq!(
        session.submit("r1", "{}").unwrap().wait().await,
        json!({"status": "completed", "output": {"done": true}})
    );
}

#[tokio::test]
async fn an_advance_without_progress_cannot_loop_forever() {
    let data_dir = TempDir::new();
    let advance: Advance =
        Arc::new(|_state: Value, _ctx: WorkflowContext| Box::pin(async { Ok(()) }));
    let session = open(
        &server(
            data_dir.path(),
            channel(advance, None),
            ScriptProtocol::new(&[]),
            vec![fetch_tool()],
        ),
        &Uuid::new_v4().to_string(),
    )
    .await;
    assert_eq!(
        session.submit("r1", "{}").unwrap().wait().await,
        json!({"status": "failed", "code": "workflow-no-progress"})
    );
}

#[tokio::test]
async fn an_idle_session_reopens_before_any_input() {
    let data_dir = TempDir::new();
    let advance: Advance = Arc::new(|_state: Value, ctx: WorkflowContext| {
        Box::pin(async move {
            ctx.finish(json!({"done": true}))?;
            Ok(())
        })
    });
    let opened = server(
        data_dir.path(),
        channel(advance.clone(), None),
        ScriptProtocol::new(&[]),
        vec![fetch_tool()],
    );
    let session = open(&opened, &Uuid::new_v4().to_string()).await;
    let session_id = session.session_id().to_owned();
    assert_eq!(session.view().unwrap()["status"], "open");
    opened.close().await;

    let reopened = server(
        data_dir.path(),
        channel(advance, None),
        ScriptProtocol::new(&[]),
        vec![fetch_tool()],
    );
    let restored = open(&reopened, &session_id).await;
    assert_eq!(restored.view().unwrap()["status"], "open");
    assert_eq!(
        restored.submit("r1", "{}").unwrap().wait().await,
        json!({"status": "completed", "output": {"done": true}})
    );
    reopened.close().await;
}

#[test]
fn workflow_channel_declaration_validation() {
    let advance: Advance = Arc::new(|_state: Value, ctx: WorkflowContext| {
        Box::pin(async move {
            let _ = &ctx;
            Ok(())
        })
    });
    let declared = |configurations: Vec<WorkflowConfiguration>| WorkflowChannel {
        recall: None,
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
        initial: initial(),
        advance: Arc::clone(&advance),
        read_output: None,
        delegation: None,
        timeout_ms: None,
    };
    let error = |channel: WorkflowChannel| define_workflow_channel(channel).unwrap_err().code;
    assert_eq!(error(declared(Vec::new())), "invalid-channel");
    let mut string_end = configurations();
    string_end[0].end = Some(json!({"type": "string"}));
    assert_eq!(error(declared(string_end)), "invalid-channel");
    let mut bad_model = configurations();
    bad_model[1].model = "prov".into();
    assert_eq!(error(declared(bad_model)), "invalid-model");
    let defined = define_workflow_channel(declared(configurations())).unwrap();
    assert_eq!(defined.kind(), "workflow");
    let names: Vec<&str> = defined
        .configurations
        .iter()
        .map(|configuration| configuration.name.as_str())
        .collect();
    assert_eq!(names, ["probe", "ask"]);
    assert!(defined.configuration("probe").unwrap().end.is_some());
}
