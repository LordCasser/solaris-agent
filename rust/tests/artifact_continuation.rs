//! 截断展示的续读标记、与回执同批提交的生产者关联，以及 `p1.` 读侧完整分页与恢复。
//!
//! 对齐 TypeScript `artifact-continuation` 的写侧与读侧：两种 kind 的标记逐字节、
//! 复用或另存展示字节、`to_model` 只求值一次、`p1` 由 session 与 callRef 决定、
//! JSONL 同一行同时带 continuation 和回执；以及转义密集全量分页（limit=8192/4/EOF/码点边界）、
//! 双门与同字节异生产者隔离、`artifact-unavailable` 三情形、`producerCallRef` 严格校验
//! 与协调恢复截断回执带 `p1.` 续读。自带替身与临时目录。

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use solaris_agent::{
    AgentServer, Authorize, Decision, Delegation, Error, Execute, InteractiveChannel, MessageQuery,
    ModelStream, Protocol, Replay, ServerOptions, Session, ToModel, ToolDefinition,
    WorkflowConfiguration, define_delegation, define_interactive_channel, define_tool,
};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(15);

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

struct ScriptProtocol {
    results: Mutex<std::collections::VecDeque<Value>>,
}

impl ScriptProtocol {
    fn new(results: &[Value]) -> Arc<Self> {
        Arc::new(Self {
            results: Mutex::new(results.iter().cloned().collect()),
        })
    }
}

#[async_trait]
impl Protocol for ScriptProtocol {
    async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
        let result = self
            .results
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| text_result("continued"));
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-continuation-{}", Uuid::new_v4()));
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

fn echo_tool(execute: Execute, to_model: Option<ToModel>) -> ToolDefinition {
    define_tool(ToolDefinition {
        name: "echo".into(),
        description: "Echo.".into(),
        parameters: json!({"type": "object"}),
        parse: None,
        execute,
        to_model,
        sources: vec!["notes".into()],
        replay: Replay::Safe,
    })
    .unwrap()
}

fn server(path: &Path, results: &[Value], tool: ToolDefinition) -> AgentServer {
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        tools: Some(vec!["echo".into()]),
        ..Default::default()
    })
    .unwrap();
    let authorize: Authorize = Arc::new(|_access: &Value| Decision::Allow);
    AgentServer::create(ServerOptions {
        data_dir: path.to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![provider()],
        authorize,
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(ScriptProtocol::new(results)),
        mcp_sources: Vec::new(),
        registered_tools: vec![tool],
    })
    .unwrap()
}

async fn submitted(
    path: &Path,
    results: &[Value],
    tool: ToolDefinition,
) -> (AgentServer, Arc<Session>) {
    let server = server(path, results, tool);
    let session = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let view = tokio::time::timeout(WAIT, session.submit("r1", "hello").unwrap().wait())
        .await
        .expect("submission finished");
    assert_eq!(view["status"], "completed", "{view}");
    (server, session)
}

fn journal_lines(path: &Path, session_id: &str) -> Vec<Value> {
    std::fs::read_to_string(path.join("chat").join(format!("{session_id}.jsonl")))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn artifacts_dir(path: &Path, session_id: &str) -> PathBuf {
    path.join("chat").join(format!("{session_id}.artifacts"))
}

fn digest_of(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// 独立拼出定位符，不调用库里的 `producer_ref`。
fn producer_ref(session_id: &str, call_ref: &str, kind: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(format!("p1\0{session_id}\0{call_ref}\0{kind}").as_bytes());
    format!("p1.{:x}", hasher.finalize())
}

fn echo_calls(lines: &[Value]) -> Vec<Value> {
    let mut records = std::collections::BTreeMap::new();
    for change in lines
        .iter()
        .flat_map(|line| line["changes"].as_array().unwrap())
    {
        let id = change["id"].as_str().unwrap_or_default();
        if id.starts_with("call:") && change["value"]["name"] == "echo" {
            records.insert(id.to_owned(), change["value"].clone());
        }
    }
    records.into_values().collect()
}

fn receipt_line<'a>(lines: &'a [Value], call_ref: &str) -> &'a Value {
    lines
        .iter()
        .find(|line| {
            line["changes"].as_array().unwrap().iter().any(|change| {
                change["value"]["role"] == "tool" && change["value"]["callRef"] == call_ref
            })
        })
        .expect("tool receipt batch")
}

fn assert_marker(content: &str, full: &str, kind: &str, reference: &str) {
    let marker = format!("\n[truncated model text; source={kind}]\n");
    let start = content.find(&marker).expect("continuation marker");
    let prefix = &content[..start];
    let tail = format!(
        "read_artifact({{\"artifactRef\":\"{reference}\",\"offset\":{},\"limit\":8192}})",
        prefix.len()
    );
    assert_eq!(&content[start + marker.len()..], tail);
    assert!(!content.ends_with('\n'));
    assert!(content.len() <= 8192, "receipt is {} bytes", content.len());
    assert!(prefix.len() < full.len());
    assert_eq!(&full.as_bytes()[..prefix.len()], prefix.as_bytes());
    assert_ne!(full.as_bytes()[prefix.len()] & 0xC0, 0x80);
    assert_eq!(content, format!("{prefix}{marker}{tail}"));
}

fn same_batch(line: &Value, call_ref: &str) {
    let changes = line["changes"].as_array().unwrap();
    let call = changes
        .iter()
        .find(|change| change["id"] == format!("call:{call_ref}"))
        .expect("call record");
    let message = changes
        .iter()
        .find(|change| change["value"]["role"] == "tool" && change["value"]["callRef"] == call_ref)
        .expect("receipt");
    assert!(call["value"]["continuation"].is_object());
    assert!(
        message["value"]["content"]
            .as_str()
            .unwrap()
            .contains("[truncated model text;")
    );
}

#[tokio::test]
async fn reused_evidence_commits_the_link_with_the_receipt() {
    let data_dir = TempDir::new();
    let value = json!({"data": "x".repeat(9000)});
    let stored = serde_json::to_vec(&value).unwrap();
    let formats = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&formats);
    let to_model: ToModel = Arc::new(move |copy: &Value| {
        seen.fetch_add(1, Ordering::SeqCst);
        Ok(serde_json::to_string(copy).unwrap())
    });
    let execute: Execute = Arc::new(move |_| {
        let value = value.clone();
        Box::pin(async move { Ok(value) })
    });
    let (server, session) = submitted(
        data_dir.path(),
        &[
            tool_result(&[("echo", "{}"), ("echo", "{}")]),
            text_result("continued"),
        ],
        echo_tool(execute, Some(to_model)),
    )
    .await;
    assert_eq!(
        formats.load(Ordering::SeqCst),
        2,
        "each result is formatted once"
    );

    let lines = journal_lines(data_dir.path(), session.session_id());
    let calls = echo_calls(&lines);
    assert_eq!(calls.len(), 2);
    let mut locators = Vec::new();
    for record in &calls {
        let call_ref = record["callRef"].as_str().unwrap();
        let link = &record["continuation"];
        assert_eq!(link["kind"], "evidence");
        assert_eq!(link["digest"], digest_of(&stored));
        assert_eq!(link["bytes"], stored.len() as u64);
        assert_eq!(record["evidence"]["artifactRef"], link["digest"]);
        let p1 = producer_ref(session.session_id(), call_ref, "evidence");
        assert_eq!(link["p1"], p1);
        locators.push(p1);
        let line = receipt_line(&lines, call_ref);
        same_batch(line, call_ref);
        let content = line["changes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|change| {
                change["value"]["callRef"] == call_ref && change["value"]["role"] == "tool"
            })
            .unwrap()["value"]["content"]
            .as_str()
            .unwrap();
        assert_marker(
            content,
            std::str::from_utf8(&stored).unwrap(),
            "evidence",
            link["p1"].as_str().unwrap(),
        );
    }
    assert_ne!(locators[0], locators[1], "a different callRef changes p1");
    let directory = artifacts_dir(data_dir.path(), session.session_id());
    let mut names: Vec<_> = std::fs::read_dir(&directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    assert_eq!(names, vec![format!("{}.json", digest_of(&stored))]);
    assert_eq!(std::fs::read(directory.join(&names[0])).unwrap(), stored);

    server.close().await;
    let reopened = server_only(data_dir.path());
    reopened
        .open_session("chat", session.session_id(), principal())
        .await
        .expect("a committed continuation reopens");
    reopened.close().await;
}

#[tokio::test]
async fn stored_projection_keeps_original_evidence_and_the_exact_marker() {
    let data_dir = TempDir::new();
    let report = format!("\u{FEFF}报告\n\"引号\"\\反斜线😀{}", "中".repeat(3000));
    let formats = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&formats);
    let display = report.clone();
    let to_model: ToModel = Arc::new(move |_value: &Value| {
        seen.fetch_add(1, Ordering::SeqCst);
        Ok(display.clone())
    });
    let execute: Execute = Arc::new(|_| Box::pin(async { Ok(json!({"n": 1})) }));
    let (server, session) = submitted(
        data_dir.path(),
        &[tool_result(&[("echo", "{}")]), text_result("continued")],
        echo_tool(execute, Some(to_model)),
    )
    .await;
    assert_eq!(formats.load(Ordering::SeqCst), 1);

    let lines = journal_lines(data_dir.path(), session.session_id());
    let record = echo_calls(&lines).pop().unwrap();
    assert_eq!(record["evidence"], json!({"value": {"n": 1}}));
    let link = &record["continuation"];
    assert_eq!(link["kind"], "projection");
    assert_eq!(link["digest"], digest_of(report.as_bytes()));
    assert_eq!(link["bytes"], report.len() as u64);
    let call_ref = record["callRef"].as_str().unwrap();
    assert_eq!(
        link["p1"],
        producer_ref(session.session_id(), call_ref, "projection")
    );
    let directory = artifacts_dir(data_dir.path(), session.session_id());
    let saved = std::fs::read(directory.join(format!("{}.json", link["digest"].as_str().unwrap())))
        .unwrap();
    assert_eq!(saved, report.as_bytes());
    let original = digest_of(&serde_json::to_vec(&json!({"n": 1})).unwrap());
    assert!(!directory.join(format!("{original}.json")).exists());
    let content = receipt_line(&lines, call_ref)["changes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|change| change["value"]["role"] == "tool")
        .unwrap()["value"]["content"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(content.starts_with('\u{FEFF}'));
    assert_eq!(&content.as_bytes()[..3], &[0xEF, 0xBB, 0xBF]);
    assert_marker(
        &content,
        &report,
        "projection",
        link["p1"].as_str().unwrap(),
    );
    same_batch(receipt_line(&lines, call_ref), call_ref);
    server.close().await;
}

#[tokio::test]
async fn a_different_formatter_stores_display_beside_the_evidence_file() {
    let data_dir = TempDir::new();
    let value = json!({"data": "y".repeat(9000)});
    let stored = serde_json::to_vec(&value).unwrap();
    let report = format!("其他{}", "z".repeat(9000));
    let display = report.clone();
    let execute: Execute = Arc::new(move |_| {
        let value = value.clone();
        Box::pin(async move { Ok(value) })
    });
    let to_model: ToModel = Arc::new(move |_| Ok(display.clone()));
    let (server, session) = submitted(
        data_dir.path(),
        &[tool_result(&[("echo", "{}")]), text_result("continued")],
        echo_tool(execute, Some(to_model)),
    )
    .await;

    let lines = journal_lines(data_dir.path(), session.session_id());
    let record = echo_calls(&lines).pop().unwrap();
    let evidence = record["evidence"]["artifactRef"].as_str().unwrap();
    assert_eq!(evidence, digest_of(&stored));
    assert_eq!(record["evidence"]["bytes"], stored.len() as u64);
    let link = &record["continuation"];
    assert_eq!(link["kind"], "projection");
    assert_eq!(link["digest"], digest_of(report.as_bytes()));
    assert_ne!(link["digest"], evidence);
    let directory = artifacts_dir(data_dir.path(), session.session_id());
    assert_eq!(
        std::fs::read(directory.join(format!("{evidence}.json"))).unwrap(),
        stored
    );
    assert_eq!(
        std::fs::read(directory.join(format!("{}.json", link["digest"].as_str().unwrap())))
            .unwrap(),
        report.as_bytes()
    );
    let call_ref = record["callRef"].as_str().unwrap();
    let content = receipt_line(&lines, call_ref)["changes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|change| change["value"]["role"] == "tool")
        .unwrap()["value"]["content"]
        .as_str()
        .unwrap();
    assert_marker(content, &report, "projection", link["p1"].as_str().unwrap());
    server.close().await;
}

#[tokio::test]
async fn fitting_and_failed_receipts_do_not_grow_a_continuation() {
    let fitting = TempDir::new();
    let execute: Execute = Arc::new(|_| Box::pin(async { Ok(json!({"ok": true})) }));
    let (server, session) = submitted(
        fitting.path(),
        &[tool_result(&[("echo", "{}")]), text_result("continued")],
        echo_tool(execute, None),
    )
    .await;
    let lines = journal_lines(fitting.path(), session.session_id());
    let record = echo_calls(&lines).pop().unwrap();
    let call_ref = record["callRef"].as_str().unwrap().to_owned();
    assert!(record.get("continuation").is_none());
    let content = receipt_line(&lines, &call_ref)["changes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|change| change["value"]["role"] == "tool")
        .unwrap()["value"]["content"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(content, r#"{"ok":true}"#);
    assert!(!artifacts_dir(fitting.path(), session.session_id()).exists());
    server.close().await;

    let summary = TempDir::new();
    let value = json!({"data": "x".repeat(9000)});
    let stored = serde_json::to_vec(&value).unwrap();
    let execute: Execute = Arc::new(move |_| {
        let value = value.clone();
        Box::pin(async move { Ok(value) })
    });
    let to_model: ToModel = Arc::new(|_| Ok("short".into()));
    let (server, session) = submitted(
        summary.path(),
        &[tool_result(&[("echo", "{}")]), text_result("continued")],
        echo_tool(execute, Some(to_model)),
    )
    .await;
    let lines = journal_lines(summary.path(), session.session_id());
    let record = echo_calls(&lines).pop().unwrap();
    assert!(record.get("continuation").is_none());
    assert_eq!(record["evidence"]["artifactRef"], digest_of(&stored));
    let call_ref = record["callRef"].as_str().unwrap();
    let content = receipt_line(&lines, call_ref)["changes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|change| change["value"]["role"] == "tool")
        .unwrap()["value"]["content"]
        .as_str()
        .unwrap();
    // 放得下的短摘要保持 Rust 既有正文，不学习 TypeScript 的 `[artifact:]` 行。
    assert_eq!(content, "short");
    let directory = artifacts_dir(summary.path(), session.session_id());
    assert_eq!(
        std::fs::read(directory.join(format!("{}.json", digest_of(&stored)))).unwrap(),
        stored
    );
    server.close().await;

    let failed = TempDir::new();
    let execute: Execute = Arc::new(|_| Box::pin(async { Err(Error::new("tool-failed", 400)) }));
    let (server, session) = submitted(
        failed.path(),
        &[tool_result(&[("echo", "{}")]), text_result("continued")],
        echo_tool(execute, None),
    )
    .await;
    let lines = journal_lines(failed.path(), session.session_id());
    let record = echo_calls(&lines).pop().unwrap();
    assert_eq!(record["status"], "failed");
    assert!(record.get("continuation").is_none());
    let call_ref = record["callRef"].as_str().unwrap();
    let content = receipt_line(&lines, call_ref)["changes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|change| change["value"]["role"] == "tool")
        .unwrap()["value"]["content"]
        .as_str()
        .unwrap();
    assert_eq!(content, "Tool error: tool-failed.");
    assert!(!content.contains("read_artifact"));
    assert!(!artifacts_dir(failed.path(), session.session_id()).exists());
    server.close().await;
}

#[tokio::test]
async fn a_garbage_continuation_is_corrupt_on_reopen_and_absence_is_not() {
    let data_dir = TempDir::new();
    let execute: Execute = Arc::new(|_| Box::pin(async { Ok(json!({"ok": true})) }));
    let (server, session) = submitted(
        data_dir.path(),
        &[tool_result(&[("echo", "{}")]), text_result("continued")],
        echo_tool(execute, None),
    )
    .await;
    let session_id = session.session_id().to_owned();
    server.close().await;

    let clean = server_only(data_dir.path());
    clean
        .open_session("chat", &session_id, principal())
        .await
        .expect("old records without continuation stay valid");
    clean.close().await;

    let path = data_dir
        .path()
        .join("chat")
        .join(format!("{session_id}.jsonl"));
    let rewritten: Vec<String> = std::fs::read_to_string(&path)
        .unwrap()
        .lines()
        .map(|line| {
            let mut row: Value = serde_json::from_str(line).unwrap();
            for change in row["changes"].as_array_mut().unwrap() {
                if change["id"]
                    .as_str()
                    .unwrap_or_default()
                    .starts_with("call:")
                    && change["value"]["status"] == "succeeded"
                {
                    change["value"]["continuation"] = json!({"p1": "p1.ab"});
                }
            }
            serde_json::to_string(&row).unwrap()
        })
        .collect();
    std::fs::write(&path, rewritten.join("\n") + "\n").unwrap();

    let broken = server_only(data_dir.path());
    let error = match broken.open_session("chat", &session_id, principal()).await {
        Err(error) => error,
        Ok(_) => panic!("garbage continuation must not reopen"),
    };
    assert_eq!(error.code, "corrupt-session");
    assert_eq!(error.status, 503);
    broken.close().await;
}

fn server_only(path: &Path) -> AgentServer {
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        tools: Some(vec!["echo".into()]),
        ..Default::default()
    })
    .unwrap();
    AgentServer::create(ServerOptions {
        data_dir: path.to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![provider()],
        authorize: Arc::new(|_access: &Value| Decision::Allow),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(ScriptProtocol::new(&[])),
        mcp_sources: Vec::new(),
        registered_tools: vec![echo_tool(
            Arc::new(|_| Box::pin(async { Ok(json!({})) })),
            None,
        )],
    })
    .unwrap()
}

fn roomy_provider() -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": 128000, "maxOutputTokens": 512}],
    })
}

struct FnProtocol<F>(F);

#[async_trait]
impl<F> Protocol for FnProtocol<F>
where
    F: Fn(Value) -> Value + Send + Sync + 'static,
{
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let result = (self.0)(request);
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

fn latest_calls(path: &Path, session_id: &str) -> BTreeMap<String, Value> {
    let mut records = BTreeMap::new();
    for change in journal_lines(path, session_id)
        .iter()
        .flat_map(|line| line["changes"].as_array().unwrap())
    {
        if let Some(call_ref) = change["id"]
            .as_str()
            .and_then(|id| id.strip_prefix("call:"))
        {
            records.insert(call_ref.to_owned(), change["value"].clone());
        }
    }
    records
}

/// 解析两行续读标记，返回 `(prefix, kind, p1_ref, offset)`。
fn parse_marker(content: &str) -> Option<(String, String, String, usize)> {
    let (prefix, rest) = content.split_once("\n[truncated model text; source=")?;
    let (kind, call_line) = rest.split_once("]\n")?;
    let args_json = call_line
        .strip_prefix("read_artifact(")?
        .strip_suffix(')')?;
    let args: Value = serde_json::from_str(args_json).ok()?;
    Some((
        prefix.to_owned(),
        kind.to_owned(),
        args["artifactRef"].as_str()?.to_owned(),
        usize::try_from(args["offset"].as_u64()?).ok()?,
    ))
}

fn read_call_result(id: &str, artifact_ref: &str, offset: i64, limit: i64) -> Value {
    json!({
        "type": "result",
        "text": "",
        "stop": "tools",
        "toolCalls": [{
            "id": id,
            "name": "read_artifact",
            "arguments": json!({
                "artifactRef": artifact_ref,
                "offset": offset,
                "limit": limit,
            }).to_string(),
        }],
    })
}

fn open_roomy(
    path: &Path,
    protocol: Arc<dyn Protocol>,
    tools: Vec<ToolDefinition>,
    authorize: Authorize,
) -> AgentServer {
    let names = tools.iter().map(|tool| tool.name.clone()).collect();
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        tools: Some(names),
        ..Default::default()
    })
    .unwrap();
    AgentServer::create(ServerOptions {
        data_dir: path.to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![roomy_provider()],
        authorize,
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: tools,
    })
    .unwrap()
}

#[tokio::test]
async fn escape_dense_p1_paging_reassembles_byte_for_byte_across_limits_and_eof() {
    let data_dir = TempDir::new();
    let unit = "\"\\\n\r\t\x00\x07\x1f中😀\u{FEFF}";
    let report = format!("\u{FEFF}{}", unit.repeat(900));
    let report_len = report.len();
    let report_for_model = report.clone();
    let executions = Arc::new(AtomicUsize::new(0));
    let formats = Arc::new(AtomicUsize::new(0));
    let exec_count = Arc::clone(&executions);
    let fmt_count = Arc::clone(&formats);

    let tool = echo_tool(
        Arc::new(move |_| {
            exec_count.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(json!({"raw": 1})) })
        }),
        Some(Arc::new(move |_| {
            fmt_count.fetch_add(1, Ordering::SeqCst);
            Ok(report_for_model.clone())
        })),
    );

    #[derive(Default)]
    struct PagingState {
        mode: &'static str,
        p1: String,
        prompt_prefix: String,
        from_prompt_collected: String,
        from_zero_collected: String,
        limit4_collected: String,
        limit4_offset: usize,
        limit4_pages: usize,
        next_offset: usize,
        page_count: usize,
    }

    let state = Arc::new(Mutex::new(PagingState {
        mode: "start",
        ..Default::default()
    }));
    let state_for_proto = Arc::clone(&state);
    let protocol = Arc::new(FnProtocol(move |request: Value| {
        let mut st = state_for_proto.lock().unwrap();
        let messages = request["payload"]["messages"].as_array().unwrap();
        if st.mode == "start" {
            st.mode = "after-echo";
            return tool_result(&[("echo", "{}")]);
        }
        let last = messages.last().unwrap();
        assert_eq!(last["role"], "tool");
        let content = last["content"].as_str().unwrap();
        assert!(content.len() <= 8192, "tool receipt exceeded 8192 bytes");

        if st.mode == "after-echo" {
            let (prefix, kind, p1, offset) =
                parse_marker(content).expect("truncated projection receipt must carry p1 marker");
            assert_eq!(kind, "projection");
            st.prompt_prefix = prefix;
            st.p1 = p1.clone();
            st.next_offset = offset;
            st.mode = "from-prompt";
            return read_call_result("p-0", &p1, offset as i64, 8192);
        }

        let page: Value = serde_json::from_str(content).expect("read_artifact page must be JSON");
        assert_eq!(page["artifactRef"], st.p1);
        let text = page["text"].as_str().unwrap();
        let next = usize::try_from(page["nextOffset"].as_u64().unwrap()).unwrap();
        let done = page["done"].as_bool().unwrap();
        st.page_count += 1;

        match st.mode {
            "from-prompt" => {
                assert!(done || next > st.next_offset);
                st.from_prompt_collected.push_str(text);
                if !done {
                    st.next_offset = next;
                    return read_call_result(
                        &format!("p-{}", st.page_count),
                        &st.p1,
                        next as i64,
                        8192,
                    );
                }
                assert_eq!(next, report_len);
                st.mode = "from-zero";
                st.next_offset = 0;
                read_call_result("z-0", &st.p1, 0, 8192)
            }
            "from-zero" => {
                assert!(done || next > st.next_offset);
                st.from_zero_collected.push_str(text);
                if !done {
                    st.next_offset = next;
                    return read_call_result(
                        &format!("z-{}", st.page_count),
                        &st.p1,
                        next as i64,
                        8192,
                    );
                }
                assert_eq!(next, report_len);
                st.mode = "limit4";
                st.limit4_offset = 0;
                read_call_result("l4-0", &st.p1, 0, 4)
            }
            "limit4" => {
                assert!(next > st.limit4_offset);
                st.limit4_collected.push_str(text);
                st.limit4_offset = next;
                st.limit4_pages += 1;
                if st.limit4_pages < 12 {
                    return read_call_result(
                        &format!("l4-{}", st.limit4_pages),
                        &st.p1,
                        next as i64,
                        4,
                    );
                }
                st.mode = "eof";
                read_call_result("eof", &st.p1, report_len as i64, 8192)
            }
            "eof" => {
                assert_eq!(text, "");
                assert_eq!(next, report_len);
                assert!(done);
                st.mode = "done";
                text_result("all paged")
            }
            other => panic!("unexpected mode: {other}"),
        }
    }));

    let server = open_roomy(
        data_dir.path(),
        protocol,
        vec![tool],
        Arc::new(|_| Decision::Allow),
    );
    let session_id = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let view = tokio::time::timeout(WAIT, session.submit("r1", "go").unwrap().wait())
        .await
        .expect("completed");
    assert_eq!(view, json!({"status": "completed", "output": "all paged"}));

    assert_eq!(executions.load(Ordering::SeqCst), 1, "原工具恰执行一次");
    assert_eq!(formats.load(Ordering::SeqCst), 1, "to_model 恰求值一次");
    let st = state.lock().unwrap();
    assert_eq!(
        format!("{}{}", st.prompt_prefix, st.from_prompt_collected),
        report,
        "前缀 + 提示偏移起分页逐字节等于完整展示正文"
    );
    assert_eq!(
        st.from_zero_collected, report,
        "从 0 起分页逐字节等于完整展示正文（含页首与中途 U+FEFF）"
    );
    assert!(st.from_zero_collected.starts_with('\u{FEFF}'));
    assert_eq!(
        st.limit4_collected.as_bytes(),
        &report.as_bytes()[..st.limit4_offset],
        "limit=4 逐页精确拼接"
    );
    assert!(st.limit4_collected.starts_with('\u{FEFF}'));
    assert!(st.page_count >= 16);

    let calls = latest_calls(data_dir.path(), &session_id);
    let producer = calls
        .values()
        .find(|record| record["name"] == "echo")
        .unwrap();
    let digest = producer["continuation"]["digest"].as_str().unwrap();
    let files: Vec<String> = std::fs::read_dir(artifacts_dir(data_dir.path(), &session_id))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(
        files,
        vec![format!("{digest}.json")],
        "读页不得生成额外附件文件"
    );
    let page_calls: Vec<&Value> = calls
        .values()
        .filter(|record| record["name"] == "read_artifact")
        .collect();
    assert_eq!(page_calls.len(), st.page_count);
    for page_call in page_calls {
        assert_eq!(page_call["status"], "succeeded");
        assert_eq!(page_call["producerCallRef"], producer["callRef"]);
        assert!(page_call["evidence"]["value"].is_object());
        assert!(page_call.get("continuation").is_none());
    }
    let public_pages = session.messages(MessageQuery::default()).unwrap()["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|m| m["name"] == "read_artifact" && m["isError"] == false)
        .count();
    assert_eq!(public_pages, st.page_count);
    drop(st);
    server.close().await;

    // 冷重开应通过 producerCallRef 与 continuation 校验。
    let reopened = server_only(data_dir.path());
    reopened
        .open_session("chat", &session_id, principal())
        .await
        .expect("succeeded read_artifact with producerCallRef reopens cleanly");
    reopened.close().await;
}

#[tokio::test]
async fn read_artifact_edge_cases_and_malformed_p1_trigger_expected_errors() {
    let data_dir = TempDir::new();
    let report = format!("中{}", "a".repeat(9000));
    let report_len = report.len() as i64;
    let report_for_model = report.clone();
    let tool = echo_tool(
        Arc::new(|_| Box::pin(async { Ok(json!({"n": 1})) })),
        Some(Arc::new(move |_| Ok(report_for_model.clone()))),
    );

    let step = Arc::new(AtomicUsize::new(0));
    let p1_holder = Arc::new(Mutex::new(String::new()));
    let bad_p1_auths = Arc::new(Mutex::new(Vec::<Value>::new()));
    let checking_bad_p1 = Arc::new(AtomicBool::new(false));

    let step_proto = Arc::clone(&step);
    let p1_proto = Arc::clone(&p1_holder);
    let checking_proto = Arc::clone(&checking_bad_p1);
    let protocol = Arc::new(FnProtocol(move |request: Value| {
        let round = step_proto.fetch_add(1, Ordering::SeqCst);
        let messages = request["payload"]["messages"].as_array().unwrap();
        match round {
            0 => tool_result(&[("echo", "{}")]),
            1 => {
                let content = messages.last().unwrap()["content"].as_str().unwrap();
                let (_, _, p1, _) = parse_marker(content).unwrap();
                *p1_proto.lock().unwrap() = p1.clone();
                // 码点中间起点(offset=1 落在 3 字节 '中' 内)应向前对齐到 offset=3 的 'a'。
                read_call_result("mid", &p1, 1, 4)
            }
            2 => {
                let page: Value =
                    serde_json::from_str(messages.last().unwrap()["content"].as_str().unwrap())
                        .unwrap();
                assert_eq!(page["text"], "aaaa");
                assert_eq!(page["nextOffset"], 7);
                let p1 = p1_proto.lock().unwrap().clone();
                // 越界、装不下首码点(limit=1 对 3 字节 '中')、非法参数(limit=0/8193, offset=-1)。
                json!({
                    "type": "result",
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [
                        {"id": "oob", "name": "read_artifact", "arguments": json!({"artifactRef": p1, "offset": report_len + 1, "limit": 8}).to_string()},
                        {"id": "tiny", "name": "read_artifact", "arguments": json!({"artifactRef": p1, "offset": 0, "limit": 1}).to_string()},
                        {"id": "lim0", "name": "read_artifact", "arguments": json!({"artifactRef": p1, "offset": 0, "limit": 0}).to_string()},
                        {"id": "limhi", "name": "read_artifact", "arguments": json!({"artifactRef": p1, "offset": 0, "limit": 8193}).to_string()},
                        {"id": "neg", "name": "read_artifact", "arguments": json!({"artifactRef": p1, "offset": -1, "limit": 8}).to_string()},
                    ],
                })
            }
            3 => {
                checking_proto.store(true, Ordering::SeqCst);
                json!({
                    "type": "result",
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [
                        {"id": "bad1", "name": "read_artifact", "arguments": json!({"artifactRef": "p1.bad", "offset": 0, "limit": 8}).to_string()},
                        {"id": "bad2", "name": "read_artifact", "arguments": json!({"artifactRef": format!("p1.{}", "AA".repeat(32)), "offset": 0, "limit": 8}).to_string()},
                    ],
                })
            }
            _ => {
                checking_proto.store(false, Ordering::SeqCst);
                text_result("checked")
            }
        }
    }));

    let session_id = Uuid::new_v4().to_string();
    let checking_auth = Arc::clone(&checking_bad_p1);
    let bad_auth_log = Arc::clone(&bad_p1_auths);
    let data_dir_auth = data_dir.path().to_path_buf();
    let sid_auth = session_id.clone();
    let authorize: Authorize = Arc::new(move |access: &Value| {
        if checking_auth.load(Ordering::SeqCst)
            && access["action"] == "read"
            && access["tool"]["name"] == "read_artifact"
        {
            let target = access["tool"]["arguments"]["artifactRef"]
                .as_str()
                .unwrap_or_default();
            if target == "p1.bad" || target.starts_with("p1.AA") {
                // 只记录派发期的授权问询；失败回执落盘后下一轮 readContext 对历史消息的复核不计入派发问询。
                let finished = latest_calls(&data_dir_auth, &sid_auth).values().any(|c| {
                    c["name"] == "read_artifact"
                        && c["prepared"]["artifactRef"].as_str() == Some(target)
                        && c["status"] != "running"
                });
                if !finished {
                    bad_auth_log.lock().unwrap().push(access.clone());
                }
            }
        }
        Decision::Allow
    });

    let server = open_roomy(data_dir.path(), protocol, vec![tool], authorize);
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let view = tokio::time::timeout(WAIT, session.submit("r1", "go").unwrap().wait())
        .await
        .expect("completed");
    assert_eq!(view, json!({"status": "completed", "output": "checked"}));

    assert!(
        bad_p1_auths.lock().unwrap().is_empty(),
        "形状非法的 p1. 引用不得发起宿主授权问询"
    );
    let calls = latest_calls(data_dir.path(), &session_id);
    let failed_codes: Vec<&str> = calls
        .values()
        .filter(|c| c["name"] == "read_artifact" && c["status"] == "failed")
        .map(|c| c["error"]["code"].as_str().unwrap())
        .collect();
    assert_eq!(
        failed_codes
            .iter()
            .filter(|code| **code == "invalid-arguments")
            .count(),
        5
    );
    assert_eq!(
        failed_codes
            .iter()
            .filter(|code| **code == "artifact-not-found")
            .count(),
        2
    );
    for call in calls
        .values()
        .filter(|c| c["name"] == "read_artifact" && c["status"] == "failed")
    {
        assert!(call.get("producerCallRef").is_none());
    }
    server.close().await;
}

#[tokio::test]
async fn p1_two_gate_auth_and_same_bytes_distinct_producers_stay_isolated() {
    let data_dir = TempDir::new();
    let shared_report = format!("SHARED_{}", "s".repeat(9000));
    let alpha_report = shared_report.clone();
    let beta_report = shared_report.clone();

    let alpha = define_tool(ToolDefinition {
        name: "alpha".into(),
        description: "Alpha.".into(),
        parameters: json!({"type": "object"}),
        parse: None,
        execute: Arc::new(|_| Box::pin(async { Ok(json!({"from": "a"})) })),
        to_model: Some(Arc::new(move |_| Ok(alpha_report.clone()))),
        sources: vec!["src:alpha".into()],
        replay: Replay::Safe,
    })
    .unwrap();
    let beta = define_tool(ToolDefinition {
        name: "beta".into(),
        description: "Beta.".into(),
        parameters: json!({"type": "object"}),
        parse: None,
        execute: Arc::new(|_| Box::pin(async { Ok(json!({"from": "b"})) })),
        to_model: Some(Arc::new(move |_| Ok(beta_report.clone()))),
        sources: vec!["src:beta".into()],
        replay: Replay::Safe,
    })
    .unwrap();

    let round = Arc::new(AtomicUsize::new(0));
    let alpha_p1 = Arc::new(Mutex::new(String::new()));
    let beta_p1 = Arc::new(Mutex::new(String::new()));
    let deny_alpha = Arc::new(AtomicBool::new(false));
    let deny_op_beta = Arc::new(AtomicBool::new(false));
    let undecided_beta = Arc::new(AtomicBool::new(false));
    let auth_log = Arc::new(Mutex::new(Vec::<String>::new()));

    let round_p = Arc::clone(&round);
    let alpha_p = Arc::clone(&alpha_p1);
    let beta_p = Arc::clone(&beta_p1);
    let deny_a_p = Arc::clone(&deny_alpha);
    let deny_op_p = Arc::clone(&deny_op_beta);
    let undec_p = Arc::clone(&undecided_beta);
    let log_p = Arc::clone(&auth_log);
    let protocol = Arc::new(FnProtocol(move |request: Value| {
        let r = round_p.fetch_add(1, Ordering::SeqCst);
        let messages = request["payload"]["messages"].as_array().unwrap();
        match r {
            0 => tool_result(&[("alpha", "{}"), ("beta", "{}")]),
            1 => {
                let tool_msgs: Vec<&Value> =
                    messages.iter().filter(|m| m["role"] == "tool").collect();
                let (_, _, a_ref, _) =
                    parse_marker(tool_msgs[0]["content"].as_str().unwrap()).unwrap();
                let (_, _, b_ref, _) =
                    parse_marker(tool_msgs[1]["content"].as_str().unwrap()).unwrap();
                assert_ne!(a_ref, b_ref, "同字节不同生产者必须拥有不同 p1");
                *alpha_p.lock().unwrap() = a_ref.clone();
                *beta_p.lock().unwrap() = b_ref;
                read_call_result("r-a1", &a_ref, 0, 64)
            }
            2 => {
                // 撤销 alpha 后：读 alpha p1 必须被拒（不得回退 beta），同时读 beta p1 成功。
                deny_a_p.store(true, Ordering::SeqCst);
                let a_ref = alpha_p.lock().unwrap().clone();
                let b_ref = beta_p.lock().unwrap().clone();
                json!({
                    "type": "result",
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [
                        {"id": "r-a2", "name": "read_artifact", "arguments": json!({"artifactRef": a_ref, "offset": 64, "limit": 64}).to_string()},
                        {"id": "r-b1", "name": "read_artifact", "arguments": json!({"artifactRef": b_ref, "offset": 0, "limit": 64}).to_string()},
                    ],
                })
            }
            3 => {
                // r2 首轮：Gate 1 拒绝 beta p1（不得问 Gate 2）。
                deny_op_p.store(true, Ordering::SeqCst);
                log_p.lock().unwrap().clear();
                let b_ref = beta_p.lock().unwrap().clone();
                read_call_result("r-b-op", &b_ref, 64, 64)
            }
            4 => {
                // r2 次轮：Gate 1 允许，Gate 2 返回 Unknown -> 阻塞。
                deny_op_p.store(false, Ordering::SeqCst);
                undec_p.store(true, Ordering::SeqCst);
                let b_ref = beta_p.lock().unwrap().clone();
                read_call_result("r-b-null", &b_ref, 64, 64)
            }
            _ => text_result("done"),
        }
    }));

    let deny_a_auth = Arc::clone(&deny_alpha);
    let deny_op_auth = Arc::clone(&deny_op_beta);
    let undec_auth = Arc::clone(&undecided_beta);
    let log_auth = Arc::clone(&auth_log);
    let authorize: Authorize = Arc::new(move |access: &Value| {
        if access["action"] == "read" && access["tool"].is_object() {
            let tool_name = access["tool"]["name"].as_str().unwrap_or_default();
            let sources = access["sources"].as_array();
            let has_source = |s: &str| {
                sources.is_some_and(|list| list.iter().any(|item| item.as_str() == Some(s)))
            };
            let read_offset = if tool_name == "read_artifact" {
                access["tool"]["arguments"]["offset"].as_u64()
            } else {
                None
            };
            if deny_op_auth.load(Ordering::SeqCst)
                && tool_name == "read_artifact"
                && read_offset == Some(64)
                && has_source("src:beta")
            {
                log_auth.lock().unwrap().push(tool_name.to_owned());
                return Decision::Deny;
            }
            if undec_auth.load(Ordering::SeqCst)
                && has_source("src:beta")
                && (tool_name == "beta" || read_offset == Some(64))
            {
                log_auth.lock().unwrap().push(tool_name.to_owned());
                if tool_name == "beta" {
                    return Decision::Unknown;
                }
            }
            if deny_a_auth.load(Ordering::SeqCst) && has_source("src:alpha") {
                return Decision::Deny;
            }
        }
        if deny_a_auth.load(Ordering::SeqCst)
            && access["action"] == "read"
            && access["sources"]
                .as_array()
                .is_some_and(|list| list.iter().any(|item| item.as_str() == Some("src:alpha")))
        {
            return Decision::Deny;
        }
        Decision::Allow
    });

    let server = open_roomy(data_dir.path(), protocol, vec![alpha, beta], authorize);
    let session_id = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();

    // r1 在第 2 轮把 deny_alpha 置 true，导致第 3 轮前读上下文即触发 forbidden。
    let outcome1 = tokio::time::timeout(WAIT, session.submit("r1", "go").unwrap().wait())
        .await
        .expect("r1 finished");
    assert_eq!(outcome1["status"], "failed");
    assert_eq!(outcome1["code"], "forbidden");

    deny_alpha.store(false, Ordering::SeqCst);
    let read_msgs: Vec<Value> = session.messages(MessageQuery::default()).unwrap()["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|m| m["name"] == "read_artifact")
        .cloned()
        .collect();
    assert_eq!(read_msgs.len(), 3);
    assert_eq!(read_msgs[0]["isError"], false);
    assert_eq!(read_msgs[1]["isError"], true);
    assert!(
        read_msgs[1]["content"]
            .as_str()
            .unwrap()
            .contains("forbidden")
    );
    assert_eq!(read_msgs[2]["isError"], false);
    let b_page: Value = serde_json::from_str(read_msgs[2]["content"].as_str().unwrap()).unwrap();
    assert_eq!(b_page["artifactRef"], *beta_p1.lock().unwrap());

    // r2：测 Gate 1 拒绝（零 Gate 2）与 Gate 2 Unknown（blocked）。
    round.store(3, Ordering::SeqCst);
    let outcome2 = tokio::time::timeout(WAIT, session.submit("r2", "next").unwrap().wait())
        .await
        .expect("r2 finished");
    assert_eq!(outcome2["status"], "blocked");
    let calls = latest_calls(data_dir.path(), &session_id);
    assert!(calls.values().any(|c| {
        c["requestId"] == "r2"
            && c["name"] == "read_artifact"
            && c["status"] == "not-executed"
            && c["error"]["code"] == "forbidden"
    }));
    assert!(calls.values().any(|c| {
        c["requestId"] == "r2"
            && c["name"] == "read_artifact"
            && c["status"] == "not-executed"
            && c["error"]["code"] == "authorization-unavailable"
    }));
    assert_eq!(
        *auth_log.lock().unwrap(),
        vec!["read_artifact", "read_artifact", "beta"]
    );
    server.close().await;
}

#[tokio::test]
async fn authorized_p1_read_returns_artifact_unavailable_on_corrupt_missing_or_length_mismatch() {
    let data_dir = TempDir::new();
    let report = format!("TARGET_{}", "k".repeat(9000));
    let report_for_model = report.clone();
    let tool = echo_tool(
        Arc::new(|_| Box::pin(async { Ok(json!({"n": 1})) })),
        Some(Arc::new(move |_| Ok(report_for_model.clone()))),
    );

    let target_p1 = Arc::new(Mutex::new(String::new()));
    let active_req = Arc::new(Mutex::new(Option::<String>::None));
    let rounds = Arc::new(Mutex::new(BTreeMap::<String, usize>::new()));

    let make_protocol = |target_p1: Arc<Mutex<String>>,
                         active_req: Arc<Mutex<Option<String>>>,
                         rounds: Arc<Mutex<BTreeMap<String, usize>>>| {
        Arc::new(FnProtocol(move |request: Value| {
            let input = request["payload"]["messages"]
                .as_array()
                .unwrap()
                .iter()
                .rev()
                .find(|m| m["role"] == "user")
                .and_then(|m| m["content"].as_str())
                .unwrap_or_default()
                .to_owned();
            let mut map = rounds.lock().unwrap();
            let r = *map.get(&input).unwrap_or(&0);
            map.insert(input.clone(), r + 1);
            drop(map);
            if input == "produce" && r == 0 {
                return tool_result(&[("echo", "{}")]);
            }
            if input.starts_with("read-") && r == 0 {
                let reference = if input == "read-unknown" {
                    format!("p1.{}", "ff".repeat(32))
                } else {
                    target_p1.lock().unwrap().clone()
                };
                *active_req.lock().unwrap() = Some(input.clone());
                return read_call_result(&format!("c-{input}"), &reference, 0, 64);
            }
            *active_req.lock().unwrap() = None;
            text_result(&format!("{input} ok"))
        }))
    };

    let session_id = Uuid::new_v4().to_string();
    let read_auths = Arc::new(Mutex::new(Vec::<String>::new()));
    let make_authorize = |active_req: Arc<Mutex<Option<String>>>,
                          read_auths: Arc<Mutex<Vec<String>>>,
                          dir: PathBuf,
                          sid: String|
     -> Authorize {
        Arc::new(move |access: &Value| {
            let active = active_req.lock().unwrap().clone();
            if let Some(req_id) = active {
                if access["action"] == "read" && access["tool"].is_object() {
                    let finished = latest_calls(&dir, &sid).values().any(|c| {
                        c["requestId"].as_str() == Some(req_id.as_str())
                            && c["name"] == "read_artifact"
                            && c["status"] != "running"
                    });
                    if !finished {
                        read_auths.lock().unwrap().push(
                            access["tool"]["name"]
                                .as_str()
                                .unwrap_or_default()
                                .to_owned(),
                        );
                    }
                }
            }
            Decision::Allow
        })
    };

    let server = open_roomy(
        data_dir.path(),
        make_protocol(
            Arc::clone(&target_p1),
            Arc::clone(&active_req),
            Arc::clone(&rounds),
        ),
        vec![tool.clone()],
        make_authorize(
            Arc::clone(&active_req),
            Arc::clone(&read_auths),
            data_dir.path().to_path_buf(),
            session_id.clone(),
        ),
    );
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();

    assert_eq!(
        session.submit("produce", "produce").unwrap().wait().await["status"],
        "completed"
    );
    let prod = latest_calls(data_dir.path(), &session_id)
        .into_values()
        .find(|c| c["name"] == "echo")
        .unwrap();
    let p1 = prod["continuation"]["p1"].as_str().unwrap().to_owned();
    let digest = prod["continuation"]["digest"].as_str().unwrap().to_owned();
    *target_p1.lock().unwrap() = p1.clone();
    let file_path = artifacts_dir(data_dir.path(), &session_id).join(format!("{digest}.json"));
    assert!(file_path.exists());

    // 0) 不可寻址 p1 -> artifact-not-found 且零宿主授权问询。
    read_auths.lock().unwrap().clear();
    assert_eq!(
        session
            .submit("read-unknown", "read-unknown")
            .unwrap()
            .wait()
            .await["status"],
        "completed"
    );
    let unknown_call = latest_calls(data_dir.path(), &session_id)
        .into_values()
        .find(|c| c["requestId"] == "read-unknown" && c["name"] == "read_artifact")
        .unwrap();
    assert_eq!(unknown_call["status"], "failed");
    assert_eq!(unknown_call["error"]["code"], "artifact-not-found");
    assert!(read_auths.lock().unwrap().is_empty());

    // 1) 摘要不符 -> 通过双门后返回 artifact-unavailable，零正文、无 producerCallRef。
    std::fs::write(&file_path, b"CORRUPTED_BYTES").unwrap();
    read_auths.lock().unwrap().clear();
    assert_eq!(
        session
            .submit("read-digest", "read-digest")
            .unwrap()
            .wait()
            .await["status"],
        "completed"
    );
    let digest_call = latest_calls(data_dir.path(), &session_id)
        .into_values()
        .find(|c| c["requestId"] == "read-digest" && c["name"] == "read_artifact")
        .unwrap();
    assert_eq!(digest_call["status"], "failed");
    assert_eq!(digest_call["error"]["code"], "artifact-unavailable");
    assert!(digest_call.get("producerCallRef").is_none());
    assert_eq!(*read_auths.lock().unwrap(), vec!["read_artifact", "echo"]);
    let digest_receipt = session.messages(MessageQuery::default()).unwrap()["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["callRef"] == digest_call["callRef"])
        .unwrap()
        .clone();
    assert_eq!(digest_receipt["isError"], true);
    let digest_text = digest_receipt["content"].as_str().unwrap();
    assert!(digest_text.contains("artifact-unavailable"));
    assert!(!digest_text.contains("CORRUPTED_BYTES"));
    assert!(!digest_text.contains("TARGET_"));

    // 2) 文件缺失 -> 通过双门后返回 artifact-unavailable。
    std::fs::remove_file(&file_path).unwrap();
    read_auths.lock().unwrap().clear();
    assert_eq!(
        session
            .submit("read-missing", "read-missing")
            .unwrap()
            .wait()
            .await["status"],
        "completed"
    );
    let missing_call = latest_calls(data_dir.path(), &session_id)
        .into_values()
        .find(|c| c["requestId"] == "read-missing" && c["name"] == "read_artifact")
        .unwrap();
    assert_eq!(missing_call["status"], "failed");
    assert_eq!(missing_call["error"]["code"], "artifact-unavailable");
    assert_eq!(*read_auths.lock().unwrap(), vec!["read_artifact", "echo"]);

    // 3) 恢复有效文件，篡改 call 记录 continuation.bytes (+1) 后冷重开再读 -> 通过双门后 artifact-unavailable。
    std::fs::write(&file_path, report.as_bytes()).unwrap();
    server.close().await;

    let journal_path = data_dir
        .path()
        .join("chat")
        .join(format!("{session_id}.jsonl"));
    let rewritten: Vec<String> = std::fs::read_to_string(&journal_path)
        .unwrap()
        .lines()
        .map(|line| {
            let mut row: Value = serde_json::from_str(line).unwrap();
            for change in row["changes"].as_array_mut().unwrap() {
                if change["id"] == format!("call:{}", prod["callRef"].as_str().unwrap())
                    && change["value"]["continuation"].is_object()
                {
                    let bytes = change["value"]["continuation"]["bytes"].as_u64().unwrap();
                    change["value"]["continuation"]["bytes"] = json!(bytes + 1);
                }
            }
            serde_json::to_string(&row).unwrap()
        })
        .collect();
    std::fs::write(&journal_path, rewritten.join("\n") + "\n").unwrap();

    let server2 = open_roomy(
        data_dir.path(),
        make_protocol(
            Arc::clone(&target_p1),
            Arc::clone(&active_req),
            Arc::clone(&rounds),
        ),
        vec![tool],
        make_authorize(
            Arc::clone(&active_req),
            Arc::clone(&read_auths),
            data_dir.path().to_path_buf(),
            session_id.clone(),
        ),
    );
    let session2 = server2
        .open_session("chat", &session_id, principal())
        .await
        .unwrap();
    read_auths.lock().unwrap().clear();
    assert_eq!(
        session2
            .submit("read-length", "read-length")
            .unwrap()
            .wait()
            .await["status"],
        "completed"
    );
    let length_call = latest_calls(data_dir.path(), &session_id)
        .into_values()
        .find(|c| c["requestId"] == "read-length" && c["name"] == "read_artifact")
        .unwrap();
    assert_eq!(length_call["status"], "failed");
    assert_eq!(length_call["error"]["code"], "artifact-unavailable");
    assert_eq!(*read_auths.lock().unwrap(), vec!["read_artifact", "echo"]);
    let length_receipt = session2.messages(MessageQuery::default()).unwrap()["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["callRef"] == length_call["callRef"])
        .unwrap()
        .clone();
    assert_eq!(length_receipt["isError"], true);
    let length_text = length_receipt["content"].as_str().unwrap();
    assert!(length_text.contains("artifact-unavailable"));
    assert!(!length_text.contains("TARGET_"));
    server2.close().await;
}

#[tokio::test]
async fn producer_call_ref_replay_and_contradictory_evidence_continuation_are_corrupt() {
    // 1) 重放校验非法 producerCallRef -> corrupt-session (503)。
    let data_dir = TempDir::new();
    let blob = "z".repeat(9000);
    let value = json!({"blob": blob});
    let serialized = serde_json::to_vec(&value).unwrap();
    let bare_ref = digest_of(&serialized);
    let tool = echo_tool(
        Arc::new(move |_| {
            let value = value.clone();
            Box::pin(async move { Ok(value) })
        }),
        None,
    );
    let (server, session) = submitted(
        data_dir.path(),
        &[
            tool_result(&[("echo", "{}")]),
            read_call_result("r0", &bare_ref, 0, 32),
            text_result("ok"),
        ],
        tool,
    )
    .await;
    let session_id = session.session_id().to_owned();
    let calls = latest_calls(data_dir.path(), &session_id);
    let prod_call = calls
        .values()
        .find(|c| c["name"] == "echo")
        .unwrap()
        .clone();
    let read_call = calls
        .values()
        .find(|c| c["name"] == "read_artifact")
        .unwrap()
        .clone();
    assert_eq!(read_call["producerCallRef"], prod_call["callRef"]);
    server.close().await;

    let journal_path = data_dir
        .path()
        .join("chat")
        .join(format!("{session_id}.jsonl"));
    let original = std::fs::read_to_string(&journal_path).unwrap();
    let read_ref = read_call["callRef"].as_str().unwrap().to_owned();
    let prod_ref = prod_call["callRef"].as_str().unwrap().to_owned();

    let tamper_cases: Vec<(&str, Value)> = vec![
        (&read_ref, json!("")),
        (&read_ref, json!("bad ref")),
        (&read_ref, json!(read_ref)),
        (&read_ref, Value::Null),
        (&prod_ref, json!("other-call")),
    ];
    for (target_ref, bad_producer) in tamper_cases {
        let rewritten: Vec<String> = original
            .lines()
            .map(|line| {
                let mut row: Value = serde_json::from_str(line).unwrap();
                for change in row["changes"].as_array_mut().unwrap() {
                    if change["id"] == format!("call:{target_ref}")
                        && change["value"]["status"] == "succeeded"
                    {
                        change["value"]["producerCallRef"] = bad_producer.clone();
                    }
                }
                serde_json::to_string(&row).unwrap()
            })
            .collect();
        std::fs::write(&journal_path, rewritten.join("\n") + "\n").unwrap();
        let broken = server_only(data_dir.path());
        let err = broken
            .open_session("chat", &session_id, principal())
            .await
            .err()
            .expect("invalid producerCallRef must fail reopen");
        assert_eq!(err.code, "corrupt-session");
        assert_eq!(err.status, 503);
        broken.close().await;
    }

    // 2) kind=evidence 的 continuation.bytes 与 evidence.bytes 矛盾 -> p1 读时报 corrupt-session。
    let p1 = prod_call["continuation"]["p1"].as_str().unwrap().to_owned();
    let contradictory: Vec<String> = original
        .lines()
        .map(|line| {
            let mut row: Value = serde_json::from_str(line).unwrap();
            for change in row["changes"].as_array_mut().unwrap() {
                if change["id"] == format!("call:{prod_ref}")
                    && change["value"]["continuation"].is_object()
                {
                    let bytes = change["value"]["continuation"]["bytes"].as_u64().unwrap();
                    change["value"]["continuation"]["bytes"] = json!(bytes + 1);
                }
            }
            serde_json::to_string(&row).unwrap()
        })
        .collect();
    std::fs::write(&journal_path, contradictory.join("\n") + "\n").unwrap();

    let server2 = open_roomy(
        data_dir.path(),
        Arc::new(FnProtocol(move |_| read_call_result("c-bad", &p1, 0, 32))),
        vec![echo_tool(
            Arc::new(|_| Box::pin(async { Ok(json!({})) })),
            None,
        )],
        Arc::new(|_| Decision::Allow),
    );
    let session2 = server2
        .open_session("chat", &session_id, principal())
        .await
        .unwrap();
    let outcome = tokio::time::timeout(WAIT, session2.submit("r2", "read").unwrap().wait())
        .await
        .expect("finished");
    assert_eq!(outcome["status"], "failed");
    assert_eq!(outcome["code"], "corrupt-session");
    server2.close().await;
}

#[tokio::test]
async fn coordination_recovery_publishes_p1_continuation_and_supports_read_artifact_paging() {
    let data_dir = TempDir::new();
    let child_count = 65usize;
    let held = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new(tokio::sync::Notify::new());

    let held_for_tool = Arc::clone(&held);
    let gate_for_tool = Arc::clone(&gate);
    let hold_tool = define_tool(ToolDefinition {
        name: "hold".into(),
        description: "Hold until released.".into(),
        parameters: json!({"type": "object"}),
        parse: None,
        execute: Arc::new(move |_| {
            let held_c = Arc::clone(&held_for_tool);
            let gate_c = Arc::clone(&gate_for_tool);
            Box::pin(async move {
                held_c.fetch_add(1, Ordering::SeqCst);
                gate_c.notified().await;
                Ok(json!({"ok": true}))
            })
        }),
        to_model: None,
        sources: Vec::new(),
        replay: Replay::Safe,
    })
    .unwrap();

    let end_schema = json!({
        "type": "object",
        "properties": {"answer": {"type": "string"}},
        "required": ["answer"],
    });
    let make_channel = || {
        let delegation = define_delegation(Delegation {
            max_generation: 1,
            max_children: child_count as u64,
            targets: vec![WorkflowConfiguration {
                name: "worker".into(),
                model: "prov/text".into(),
                instructions: "COORD_CHILD".into(),
                tools: Some(vec!["hold".into()]),
                end: Some(end_schema.clone()),
                ..Default::default()
            }],
        })
        .unwrap();
        define_interactive_channel(InteractiveChannel {
            name: "chat".into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "COORD_PARENT".into(),
            tools: Some(vec!["hold".into()]),
            delegation: Some(delegation),
            ..Default::default()
        })
        .unwrap()
    };

    // 第一进程：创建 65 个阻塞在 hold 的 child，并挂起 conversation_observe(wait=true)。
    let main_step = Arc::new(AtomicUsize::new(0));
    let main_step_p = Arc::clone(&main_step);
    let first_protocol = Arc::new(FnProtocol(move |request: Value| {
        let sys = request["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap_or_default();
        if sys.contains("COORD_CHILD") {
            return json!({
                "type": "result",
                "text": "",
                "stop": "tools",
                "toolCalls": [{"id": Uuid::new_v4().to_string(), "name": "hold", "arguments": "{}"}],
            });
        }
        if main_step_p.fetch_add(1, Ordering::SeqCst) == 0 {
            let mut calls: Vec<Value> = (0..child_count)
                .map(|i| {
                    json!({
                        "id": format!("cc-{i}"),
                        "name": "conversation_create",
                        "arguments": json!({"key": format!("k{i}"), "target": "worker"}).to_string(),
                    })
                })
                .collect();
            calls.push(json!({
                "id": "obs",
                "name": "conversation_observe",
                "arguments": r#"{"wait":true}"#,
            }));
            return json!({
                "type": "result",
                "text": "",
                "stop": "tools",
                "toolCalls": calls,
            });
        }
        text_result("unexpected")
    }));

    let server1 = AgentServer::create(ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![make_channel().into()],
        providers: vec![roomy_provider()],
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(first_protocol),
        mcp_sources: Vec::new(),
        registered_tools: vec![hold_tool.clone()],
    })
    .unwrap();
    let session_id = Uuid::new_v4().to_string();
    let session1 = server1
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let _in_flight = session1.submit("r1", "start").unwrap();

    let deadline = tokio::time::Instant::now() + WAIT;
    let observe_call_ref = loop {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for 65 children and running observe"
        );
        let calls = latest_calls(data_dir.path(), &session_id);
        let observe = calls.values().find(|c| {
            c["name"] == "conversation_observe"
                && c["status"] == "running"
                && c["prepared"]["wait"] == true
        });
        if held.load(Ordering::SeqCst) == child_count {
            if let Some(obs) = observe {
                break obs["callRef"].as_str().unwrap().to_owned();
            }
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    gate.notify_waiters();
    server1.close().await;

    // 第二进程：重开并 recover，children 调用 end 收尾；恢复的 observe 超过 8192 字节，
    // 必须发布两行 p1. 标记并落 continuation，父模型用 read_artifact 翻完所有页。
    #[derive(Default)]
    struct ResumeState {
        p1: String,
        prefix: String,
        collected: String,
    }
    let resume_state = Arc::new(Mutex::new(ResumeState::default()));
    let resume_p = Arc::clone(&resume_state);
    let second_protocol = Arc::new(FnProtocol(move |request: Value| {
        let messages = request["payload"]["messages"].as_array().unwrap();
        let sys = messages[0]["content"].as_str().unwrap_or_default();
        if sys.contains("COORD_CHILD") {
            return json!({
                "type": "result",
                "text": "",
                "stop": "tools",
                "toolCalls": [{"id": Uuid::new_v4().to_string(), "name": "end", "arguments": r#"{"answer":"child-done"}"#}],
            });
        }
        let last = messages.last().unwrap();
        assert_eq!(last["role"], "tool");
        let content = last["content"].as_str().unwrap();
        let mut st = resume_p.lock().unwrap();
        if last["callId"] == "obs" {
            let (prefix, kind, p1, offset) = parse_marker(content)
                .unwrap_or_else(|| panic!("resumed observe must carry p1 marker, got: {content}"));
            assert_eq!(kind, "evidence");
            st.prefix = prefix;
            st.p1 = p1.clone();
            return read_call_result("obs-p1", &p1, offset as i64, 8192);
        }
        assert!(content.len() <= 8192);
        let page: Value = serde_json::from_str(content).unwrap();
        assert_eq!(page["artifactRef"], st.p1);
        st.collected.push_str(page["text"].as_str().unwrap());
        if !page["done"].as_bool().unwrap() {
            let next = page["nextOffset"].as_u64().unwrap() as i64;
            return read_call_result(&format!("obs-p-{next}"), &st.p1, next, 8192);
        }
        text_result("resumed-and-paged")
    }));

    let server2 = AgentServer::create(ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![make_channel().into()],
        providers: vec![roomy_provider()],
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(second_protocol),
        mcp_sources: Vec::new(),
        registered_tools: vec![hold_tool],
    })
    .unwrap();
    let session2 = server2
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert!(session2.recover().unwrap());
    let outcome = tokio::time::timeout(WAIT, session2.submit("r1", "start").unwrap().wait())
        .await
        .expect("resumed completed");
    assert_eq!(
        outcome,
        json!({"status": "completed", "output": "resumed-and-paged"})
    );

    let calls = latest_calls(data_dir.path(), &session_id);
    let completed_observe = calls.get(&observe_call_ref).unwrap();
    assert_eq!(completed_observe["status"], "succeeded");
    let link = &completed_observe["continuation"];
    assert_eq!(link["kind"], "evidence");
    let expected_p1 = producer_ref(&session_id, &observe_call_ref, "evidence");
    assert_eq!(link["p1"], expected_p1);

    let st = resume_state.lock().unwrap();
    assert_eq!(st.p1, expected_p1);
    let reassembled = format!("{}{}", st.prefix, st.collected);
    assert_eq!(reassembled.len() as u64, link["bytes"].as_u64().unwrap());
    let parsed_observe: Value = serde_json::from_str(&reassembled).unwrap();
    assert_eq!(
        parsed_observe["items"].as_array().unwrap().len(),
        child_count
    );
    assert_eq!(parsed_observe["reason"], "completed");
    server2.close().await;
}

#[tokio::test]
async fn observe_recovery_published_p1_reauthorizes_child_sources_on_parent_consumption() {
    use solaris_agent::{ToolFactsQuery, ToolValueQuery};

    let data_dir = TempDir::new();
    let child_count = 65usize;
    let held = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new(tokio::sync::Notify::new());

    let held_for_tool = Arc::clone(&held);
    let gate_for_tool = Arc::clone(&gate);
    let hold_tool = define_tool(ToolDefinition {
        name: "hold".into(),
        description: "Hold until released with child source.".into(),
        parameters: json!({"type": "object"}),
        parse: None,
        execute: Arc::new(move |_| {
            let held_c = Arc::clone(&held_for_tool);
            let gate_c = Arc::clone(&gate_for_tool);
            Box::pin(async move {
                held_c.fetch_add(1, Ordering::SeqCst);
                gate_c.notified().await;
                Ok(json!({"ok": true}))
            })
        }),
        to_model: None,
        sources: vec!["child-secret".into()],
        replay: Replay::Safe,
    })
    .unwrap();

    let end_schema = json!({
        "type": "object",
        "properties": {"answer": {"type": "string"}},
        "required": ["answer"],
    });
    let make_channel = || {
        let delegation = define_delegation(Delegation {
            max_generation: 1,
            max_children: child_count as u64,
            targets: vec![WorkflowConfiguration {
                name: "worker".into(),
                model: "prov/text".into(),
                instructions: "OBS_REAUTH_CHILD".into(),
                tools: Some(vec!["hold".into()]),
                end: Some(end_schema.clone()),
                ..Default::default()
            }],
        })
        .unwrap();
        define_interactive_channel(InteractiveChannel {
            name: "chat".into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "OBS_REAUTH_PARENT".into(),
            tools: Some(vec!["hold".into()]),
            delegation: Some(delegation),
            ..Default::default()
        })
        .unwrap()
    };

    let main_step = Arc::new(AtomicUsize::new(0));
    let main_step_p = Arc::clone(&main_step);
    let first_protocol = Arc::new(FnProtocol(move |request: Value| {
        let sys = request["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap_or_default();
        if sys.contains("OBS_REAUTH_CHILD") {
            return json!({
                "type": "result",
                "text": "",
                "stop": "tools",
                "toolCalls": [{"id": Uuid::new_v4().to_string(), "name": "hold", "arguments": r#"{"resource":"child-secret-res"}"#}],
            });
        }
        if main_step_p.fetch_add(1, Ordering::SeqCst) == 0 {
            let mut calls: Vec<Value> = (0..child_count)
                .map(|i| {
                    json!({
                        "id": format!("cc-{i}"),
                        "name": "conversation_create",
                        "arguments": json!({"key": format!("k{i}"), "target": "worker"}).to_string(),
                    })
                })
                .collect();
            calls.push(json!({
                "id": "obs",
                "name": "conversation_observe",
                "arguments": r#"{"wait":true}"#,
            }));
            return json!({
                "type": "result",
                "text": "",
                "stop": "tools",
                "toolCalls": calls,
            });
        }
        text_result("unexpected")
    }));

    let server1 = AgentServer::create(ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![make_channel().into()],
        providers: vec![roomy_provider()],
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(first_protocol),
        mcp_sources: Vec::new(),
        registered_tools: vec![hold_tool.clone()],
    })
    .unwrap();
    let session_id = Uuid::new_v4().to_string();
    let session1 = server1
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let _in_flight = session1.submit("r1", "start").unwrap();

    let deadline = tokio::time::Instant::now() + WAIT;
    let observe_call_ref = loop {
        assert!(tokio::time::Instant::now() < deadline);
        let calls = latest_calls(data_dir.path(), &session_id);
        let observe = calls.values().find(|c| {
            c["name"] == "conversation_observe"
                && c["status"] == "running"
                && c["prepared"]["wait"] == true
        });
        if held.load(Ordering::SeqCst) == child_count {
            if let Some(obs) = observe {
                break obs["callRef"].as_str().unwrap().to_owned();
            }
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    gate.notify_waiters();
    server1.close().await;

    // 第二进程：recover 发布 observe 的 p1.，父对话通过 read_artifact 消费该 p1.。
    #[derive(Default)]
    struct PolicyFlags {
        deny_child_res: AtomicBool,
        unknown_child_res: AtomicBool,
        deny_read_op: AtomicBool,
        observe_checked: AtomicBool,
    }
    let flags = Arc::new(PolicyFlags::default());
    let flags_auth = Arc::clone(&flags);
    let authorize: Authorize = Arc::new(move |access: &Value| {
        if access["action"] != "read" {
            return Decision::Allow;
        }
        let name = access["tool"]["name"].as_str().unwrap_or_default();
        if name == "read_artifact" && flags_auth.deny_read_op.load(Ordering::SeqCst) {
            return Decision::Deny;
        }
        if name == "conversation_observe" {
            flags_auth.observe_checked.store(true, Ordering::SeqCst);
        }
        if name == "hold" && access["tool"]["arguments"]["resource"] == "child-secret-res" {
            if flags_auth.unknown_child_res.load(Ordering::SeqCst) {
                return Decision::Unknown;
            }
            if flags_auth.deny_child_res.load(Ordering::SeqCst) {
                return Decision::Deny;
            }
        }
        Decision::Allow
    });

    let provider_calls = Arc::new(AtomicUsize::new(0));
    let provider_calls_p = Arc::clone(&provider_calls);
    let second_protocol = Arc::new(FnProtocol(move |request: Value| {
        provider_calls_p.fetch_add(1, Ordering::SeqCst);
        let messages = request["payload"]["messages"].as_array().unwrap();
        let sys = messages[0]["content"].as_str().unwrap_or_default();
        if sys.contains("OBS_REAUTH_CHILD") {
            return json!({
                "type": "result",
                "text": "",
                "stop": "tools",
                "toolCalls": [{"id": Uuid::new_v4().to_string(), "name": "end", "arguments": r#"{"answer":"done"}"#}],
            });
        }
        let last = messages.last().unwrap();
        if last["role"] == "tool" && last["callId"] == "obs" {
            let content = last["content"].as_str().unwrap();
            let (_, _, p1, offset) = parse_marker(content).expect("resumed observe p1 marker");
            return read_call_result("obs-read-1", &p1, offset as i64, 128);
        }
        text_result("parent-consumed-p1")
    }));

    let server2 = AgentServer::create(ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![make_channel().into()],
        providers: vec![roomy_provider()],
        authorize,
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(second_protocol),
        mcp_sources: Vec::new(),
        registered_tools: vec![hold_tool],
    })
    .unwrap();
    let session2 = server2
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert!(session2.recover().unwrap());
    let outcome = tokio::time::timeout(WAIT, session2.submit("r1", "start").unwrap().wait())
        .await
        .expect("resumed completed");
    assert_eq!(
        outcome,
        json!({"status": "completed", "output": "parent-consumed-p1"})
    );

    let calls = latest_calls(data_dir.path(), &session_id);
    let read_call = calls
        .values()
        .find(|c| c["name"] == "read_artifact" && c["status"] == "succeeded")
        .expect("read_artifact page on resumed observe p1");
    assert_eq!(read_call["producerCallRef"], observe_call_ref);
    let read_call_ref = read_call["callRef"].as_str().unwrap().to_owned();
    let main_cid = journal_lines(data_dir.path(), &session_id)
        .iter()
        .flat_map(|line| line["changes"].as_array().unwrap())
        .find(|c| c["id"] == "conversation:main")
        .unwrap()["value"]["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();

    // 找到仅包含 read_artifact 这一条的游标，验证从该页单独出发也会递归复核 observe → child hold。
    let mut cursor = None;
    let read_cursor = loop {
        let page = session2
            .tool_facts(ToolFactsQuery {
                request_id: "r1",
                conversation_id: Some(&main_cid),
                limit: Some(1),
                cursor: cursor.as_deref(),
                ..Default::default()
            })
            .unwrap();
        if page["items"][0]["callRef"] == read_call_ref {
            break cursor;
        }
        cursor = page["nextCursor"].as_str().map(str::to_owned);
        assert!(
            cursor.is_some(),
            "read_artifact call must exist in tool_facts"
        );
    };
    let single_fact = ToolFactsQuery {
        request_id: "r1",
        conversation_id: Some(&main_cid),
        limit: Some(1),
        cursor: read_cursor.as_deref(),
        ..Default::default()
    };
    let single_val = ToolValueQuery {
        request_id: "r1",
        call_ref: &read_call_ref,
        field: "evidence",
        conversation_id: Some(&main_cid),
        ..Default::default()
    };

    // 1) 撤子对话 hold 资源：父消费历史、单条 read_artifact 事实/值读取及新轮次全部拒绝且零 provider 发送。
    let calls_before = provider_calls.load(Ordering::SeqCst);
    flags.deny_child_res.store(true, Ordering::SeqCst);
    assert_eq!(
        session2.messages(MessageQuery::default()).unwrap_err().code,
        "forbidden"
    );
    assert_eq!(
        session2.tool_facts(single_fact).unwrap_err().code,
        "forbidden"
    );
    assert_eq!(
        session2.read_tool_value(single_val).unwrap_err().code,
        "forbidden"
    );
    let r2 = tokio::time::timeout(WAIT, session2.submit("r2-deny", "next").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(r2["status"], "failed");
    assert_eq!(r2["code"], "forbidden");
    assert_eq!(provider_calls.load(Ordering::SeqCst), calls_before);

    // 2) 子对话 hold 授权不明 -> 503 / blocked 且零 provider 发送。
    flags.unknown_child_res.store(true, Ordering::SeqCst);
    assert_eq!(
        session2.messages(MessageQuery::default()).unwrap_err().code,
        "authorization-unavailable"
    );
    assert_eq!(
        session2.tool_facts(single_fact).unwrap_err().code,
        "authorization-unavailable"
    );
    let r3 = tokio::time::timeout(WAIT, session2.submit("r3-unk", "next").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(r3["status"], "blocked");
    assert_eq!(provider_calls.load(Ordering::SeqCst), calls_before);
    flags.unknown_child_res.store(false, Ordering::SeqCst);
    flags.deny_child_res.store(false, Ordering::SeqCst);

    // 3) 仅拒 read_artifact 操作 -> Gate 1 拒绝，不进入 conversation_observe 第二道门。
    flags.observe_checked.store(false, Ordering::SeqCst);
    flags.deny_read_op.store(true, Ordering::SeqCst);
    assert_eq!(
        session2.tool_facts(single_fact).unwrap_err().code,
        "forbidden"
    );
    assert!(
        !flags.observe_checked.load(Ordering::SeqCst),
        "Gate 1 拒绝时不得进入原生产者 conversation_observe"
    );
    assert_eq!(
        session2.messages(MessageQuery::default()).unwrap_err().code,
        "forbidden"
    );
    assert!(
        !flags.observe_checked.load(Ordering::SeqCst),
        "history 第一道门拒绝时不得进入原生产者 conversation_observe"
    );
    server2.close().await;
}

#[tokio::test]
async fn p1_cross_conversation_producer_call_ref_is_corrupt_without_fallback() {
    use solaris_agent::{ToolFactsQuery, ToolValueQuery};

    let data_dir = TempDir::new();
    let long_value = json!({"blob": "x".repeat(9000)});
    let val_c = long_value.clone();
    let echo = echo_tool(
        Arc::new(move |_| {
            let v = val_c.clone();
            Box::pin(async move { Ok(v) })
        }),
        None,
    );
    let end_schema = json!({
        "type": "object",
        "properties": {"ok": {"type": "boolean"}},
        "required": ["ok"],
    });
    let make_channel = || {
        let delegation = define_delegation(Delegation {
            max_generation: 1,
            max_children: 1,
            targets: vec![WorkflowConfiguration {
                name: "worker".into(),
                model: "prov/text".into(),
                instructions: "CROSS_CHILD".into(),
                tools: Some(vec!["echo".into()]),
                end: Some(end_schema.clone()),
                ..Default::default()
            }],
        })
        .unwrap();
        define_interactive_channel(InteractiveChannel {
            name: "chat".into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "CROSS_MAIN".into(),
            tools: Some(vec!["echo".into()]),
            delegation: Some(delegation),
            ..Default::default()
        })
        .unwrap()
    };

    let main_round = Arc::new(AtomicUsize::new(0));
    let child_round = Arc::new(AtomicUsize::new(0));
    let mr = Arc::clone(&main_round);
    let cr = Arc::clone(&child_round);
    let proto = Arc::new(FnProtocol(move |request: Value| {
        let msgs = request["payload"]["messages"].as_array().unwrap();
        let sys = msgs[0]["content"].as_str().unwrap_or_default();
        if sys.contains("CROSS_CHILD") {
            return match cr.fetch_add(1, Ordering::SeqCst) {
                0 => tool_result(&[("echo", "{}")]),
                _ => tool_result(&[("end", r#"{"ok":true}"#)]),
            };
        }
        match mr.fetch_add(1, Ordering::SeqCst) {
            0 => json!({
                "type": "result", "text": "", "stop": "tools",
                "toolCalls": [
                    {"id": "c-child", "name": "conversation_create", "arguments": r#"{"key":"w1","target":"worker"}"#},
                    {"id": "c-main", "name": "echo", "arguments": "{}"},
                ],
            }),
            1 => {
                let receipt = msgs
                    .iter()
                    .rev()
                    .find(|m| m["role"] == "tool" && m["name"] == "echo")
                    .unwrap()["content"]
                    .as_str()
                    .unwrap();
                let (_, _, p1, offset) = parse_marker(receipt).unwrap();
                read_call_result("c-read", &p1, offset as i64, 64)
            }
            2 => json!({
                "type": "result", "text": "", "stop": "tools",
                "toolCalls": [{"id": "c-obs", "name": "conversation_observe", "arguments": r#"{"wait":true}"#}],
            }),
            _ => text_result("done"),
        }
    }));

    let server1 = AgentServer::create(ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![make_channel().into()],
        providers: vec![roomy_provider()],
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(proto),
        mcp_sources: Vec::new(),
        registered_tools: vec![echo.clone()],
    })
    .unwrap();
    let session_id = Uuid::new_v4().to_string();
    let s1 = server1
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, s1.submit("r1", "go").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );

    let calls = latest_calls(data_dir.path(), &session_id);
    let read_call = calls
        .values()
        .find(|c| c["name"] == "read_artifact" && c["status"] == "succeeded")
        .unwrap()
        .clone();
    let main_echo_ref = read_call["producerCallRef"].as_str().unwrap().to_owned();
    let child_echo_ref = calls
        .values()
        .find(|c| c["name"] == "echo" && c["callRef"].as_str() != Some(main_echo_ref.as_str()))
        .unwrap()["callRef"]
        .as_str()
        .unwrap()
        .to_owned();
    let read_ref = read_call["callRef"].as_str().unwrap().to_owned();
    let main_cid = journal_lines(data_dir.path(), &session_id)
        .iter()
        .flat_map(|line| line["changes"].as_array().unwrap())
        .find(|c| c["id"] == "conversation:main")
        .unwrap()["value"]["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    server1.close().await;

    // 篡改主对话 read_artifact.producerCallRef 指向子对话的 echo 调用 -> 跨对话 corrupt-session，不得回退。
    let jpath = data_dir
        .path()
        .join("chat")
        .join(format!("{session_id}.jsonl"));
    let rewritten: Vec<String> = std::fs::read_to_string(&jpath)
        .unwrap()
        .lines()
        .map(|raw| {
            let mut row: Value = serde_json::from_str(raw).unwrap();
            for change in row["changes"].as_array_mut().unwrap() {
                if change["id"] == format!("call:{read_ref}")
                    && change["value"]["status"] == "succeeded"
                {
                    change["value"]["producerCallRef"] = json!(child_echo_ref);
                }
            }
            serde_json::to_string(&row).unwrap()
        })
        .collect();
    std::fs::write(&jpath, rewritten.join("\n") + "\n").unwrap();

    let server2 = AgentServer::create(ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![make_channel().into()],
        providers: vec![roomy_provider()],
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(ScriptProtocol::new(&[])),
        mcp_sources: Vec::new(),
        registered_tools: vec![echo],
    })
    .unwrap();
    let cold = server2
        .open_session("chat", &session_id, principal())
        .await
        .unwrap();
    assert_eq!(
        cold.messages(MessageQuery::default()).unwrap_err().code,
        "corrupt-session"
    );
    assert_eq!(
        cold.tool_facts(ToolFactsQuery {
            request_id: "r1",
            conversation_id: Some(&main_cid),
            ..Default::default()
        })
        .unwrap_err()
        .code,
        "corrupt-session"
    );
    assert_eq!(
        cold.read_tool_value(ToolValueQuery {
            request_id: "r1",
            call_ref: &read_ref,
            field: "evidence",
            conversation_id: Some(&main_cid),
            ..Default::default()
        })
        .unwrap_err()
        .code,
        "corrupt-session"
    );
    let r2 = tokio::time::timeout(WAIT, cold.submit("r2", "after").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(r2["status"], "failed");
    assert_eq!(r2["code"], "corrupt-session");
    server2.close().await;
}

#[tokio::test]
async fn milestone_main_chain_compaction_cold_reopen_refresh_and_revoke() {
    use solaris_agent::ToolFactsQuery;

    let data_dir = TempDir::new();
    let escape_unit = "A\"\\中\u{0007}\n😀";
    let full_report = format!("\u{feff}{}END", escape_unit.repeat(1100));
    assert!(full_report.len() > 12_000);
    let short_summary = [
        "任务与约束",
        "事实与证据",
        "已完成动作",
        "未决问题",
        "当时的工作位置",
    ]
    .map(|h| format!("{h}\n无记录"))
    .join("\n");

    let executions = Arc::new(AtomicUsize::new(0));
    let formats = Arc::new(AtomicUsize::new(0));
    let exec_c = Arc::clone(&executions);
    let fmt_c = Arc::clone(&formats);
    let full_c = full_report.clone();
    let report_tool = define_tool(ToolDefinition {
        name: "report".into(),
        description: "Produce an escape-dense report.".into(),
        parameters: json!({
            "type": "object",
            "properties": {"id": {"type": "string"}},
            "required": ["id"],
        }),
        sources: vec!["vault".into()],
        replay: Replay::Unsafe,
        parse: None,
        execute: Arc::new(move |_| {
            let n = exec_c.fetch_add(1, Ordering::SeqCst) + 1;
            Box::pin(async move { Ok(json!({"id": "rep-1", "seq": n})) })
        }),
        to_model: Some(Arc::new(move |_| {
            let n = fmt_c.fetch_add(1, Ordering::SeqCst) + 1;
            if n == 1 {
                Ok(full_c.clone())
            } else {
                Ok(format!("REFRESHED_{n}_{full_c}"))
            }
        })),
    })
    .unwrap();

    let compact_provider = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": 20_000, "maxOutputTokens": 200}],
    });
    let make_channel = || {
        define_interactive_channel(InteractiveChannel {
            name: "chat".into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "Main milestone chain.".into(),
            tools: Some(vec!["report".into()]),
            ..Default::default()
        })
        .unwrap()
    };

    #[derive(Default)]
    struct ChainState {
        phase: String,
        p1: String,
        prefix: String,
        offset: usize,
        collected: String,
        refreshed_p1: String,
        compactions: usize,
        pages: usize,
        revoked_calls: usize,
    }
    let state = Arc::new(Mutex::new(ChainState {
        phase: "produce".into(),
        ..Default::default()
    }));
    let deny_prepared = Arc::new(AtomicBool::new(false));
    let unknown_prepared = Arc::new(AtomicBool::new(false));

    let dp = Arc::clone(&deny_prepared);
    let up = Arc::clone(&unknown_prepared);
    let authorize: Authorize = Arc::new(move |access| {
        if access["action"] == "read"
            && access["tool"]["name"] == "report"
            && access["tool"]["arguments"]["id"] == "rep-1"
        {
            if up.load(Ordering::SeqCst) {
                return Decision::Unknown;
            }
            if dp.load(Ordering::SeqCst) {
                return Decision::Deny;
            }
        }
        Decision::Allow
    });

    let st_proto = Arc::clone(&state);
    let sum_c = short_summary.clone();
    let proto = Arc::new(FnProtocol(move |request: Value| {
        let mut st = st_proto.lock().unwrap();
        if st.phase == "revoked" {
            st.revoked_calls += 1;
            return text_result("must-not-send");
        }
        let tools = request["payload"].get("tools").and_then(|v| v.as_array());
        if tools.is_none() || tools.is_some_and(|t| t.is_empty()) {
            st.compactions += 1;
            return text_result(&sum_c);
        }
        let msgs = request["payload"]["messages"].as_array().unwrap();
        let last = msgs.last().unwrap();
        match st.phase.as_str() {
            "produce" => {
                if last["role"] == "user" {
                    return tool_result(&[("report", r#"{"id":"rep-1"}"#)]);
                }
                assert_eq!(last["role"], "tool");
                assert!(
                    tools
                        .unwrap()
                        .iter()
                        .any(|t| t["function"]["name"] == "read_artifact"
                            || t["name"] == "read_artifact"),
                    "read_artifact must be declared on next request"
                );
                let (prefix, kind, p1, offset) =
                    parse_marker(last["content"].as_str().unwrap()).expect("two-line p1 marker");
                assert_eq!(kind, "projection");
                assert_eq!(prefix.len(), offset);
                st.prefix = prefix;
                st.p1 = p1;
                st.offset = offset;
                text_result(&format!("produced_{}", "a".repeat(36_000)))
            }
            "compact" => text_result("compacted"),
            "page" => {
                if last["role"] == "user" {
                    return read_call_result("pg0", &st.p1, st.offset as i64, 8192);
                }
                assert_eq!(last["role"], "tool");
                let raw = last["content"].as_str().unwrap();
                assert!(raw.len() <= 8192);
                assert!(!raw.contains("[truncated model text"));
                let page: Value = serde_json::from_str(raw).unwrap();
                assert_eq!(page["artifactRef"], st.p1);
                st.pages += 1;
                st.collected.push_str(page["text"].as_str().unwrap());
                if page["done"] == false {
                    let next = page["nextOffset"].as_u64().unwrap() as usize;
                    assert!(!page["text"].as_str().unwrap().is_empty() && next > st.offset);
                    return read_call_result(&format!("pg{}", st.pages), &st.p1, next as i64, 8192);
                }
                text_result("paged-to-done")
            }
            "cold-page" => {
                if last["role"] == "user" {
                    return read_call_result("cpg0", &st.p1, 0, 64);
                }
                let page: Value = serde_json::from_str(last["content"].as_str().unwrap()).unwrap();
                assert_eq!(page["artifactRef"], st.p1);
                assert!(page["text"].as_str().unwrap().starts_with('\u{feff}'));
                assert_eq!(page["done"], false);
                text_result("cold-paged")
            }
            "refresh" => {
                if last["role"] == "user" {
                    return tool_result(&[("report", r#"{"id":"rep-1"}"#)]);
                }
                let (_, _, p1, _) = parse_marker(last["content"].as_str().unwrap()).unwrap();
                st.refreshed_p1 = p1;
                text_result("refreshed")
            }
            other => panic!("unexpected phase {other}"),
        }
    }));

    let session_id = Uuid::new_v4().to_string();
    let server1 = AgentServer::create(ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![make_channel().into()],
        providers: vec![compact_provider.clone()],
        authorize: Arc::clone(&authorize),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(proto.clone()),
        mcp_sources: Vec::new(),
        registered_tools: vec![report_tool.clone()],
    })
    .unwrap();
    let s1 = server1
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, s1.submit("r1", "make report").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    assert_eq!(executions.load(Ordering::SeqCst), 1);
    assert_eq!(formats.load(Ordering::SeqCst), 1);

    state.lock().unwrap().phase = "compact".into();
    assert_eq!(
        tokio::time::timeout(WAIT, s1.submit("r2", &"u".repeat(28_000)).unwrap().wait())
            .await
            .unwrap(),
        json!({"status": "completed", "output": "compacted"})
    );
    assert_eq!(state.lock().unwrap().compactions, 1);
    let has_replacement = journal_lines(data_dir.path(), &session_id)
        .iter()
        .flat_map(|line| line["changes"].as_array().unwrap())
        .any(|c| {
            c["id"]
                .as_str()
                .is_some_and(|k| k.starts_with("compaction:"))
                && c["value"].get("replacement").is_some_and(|v| !v.is_null())
        });
    assert!(has_replacement, "W-05 compaction must adopt replacement");

    state.lock().unwrap().phase = "page".into();
    assert_eq!(
        tokio::time::timeout(WAIT, s1.submit("r3", "read rest").unwrap().wait())
            .await
            .unwrap(),
        json!({"status": "completed", "output": "paged-to-done"})
    );
    {
        let st = state.lock().unwrap();
        assert!(st.pages >= 2);
        assert_eq!(format!("{}{}", st.prefix, st.collected), full_report);
    }
    assert_eq!(executions.load(Ordering::SeqCst), 1);
    assert_eq!(formats.load(Ordering::SeqCst), 1);
    let main_cid = journal_lines(data_dir.path(), &session_id)
        .iter()
        .flat_map(|line| line["changes"].as_array().unwrap())
        .find(|c| c["id"] == "conversation:main")
        .unwrap()["value"]["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    server1.close().await;

    let server2 = AgentServer::create(ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![make_channel().into()],
        providers: vec![compact_provider],
        authorize,
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(proto),
        mcp_sources: Vec::new(),
        registered_tools: vec![report_tool],
    })
    .unwrap();
    let s2 = server2
        .open_session("chat", &session_id, principal())
        .await
        .unwrap();
    state.lock().unwrap().phase = "cold-page".into();
    assert_eq!(
        tokio::time::timeout(WAIT, s2.submit("r4", "cold continue").unwrap().wait())
            .await
            .unwrap(),
        json!({"status": "completed", "output": "cold-paged"})
    );
    assert_eq!(executions.load(Ordering::SeqCst), 1);
    assert_eq!(formats.load(Ordering::SeqCst), 1);

    state.lock().unwrap().phase = "refresh".into();
    assert_eq!(
        tokio::time::timeout(WAIT, s2.submit("r5", "refresh").unwrap().wait())
            .await
            .unwrap(),
        json!({"status": "completed", "output": "refreshed"})
    );
    assert_eq!(executions.load(Ordering::SeqCst), 2);
    assert_eq!(formats.load(Ordering::SeqCst), 2);
    {
        let st = state.lock().unwrap();
        assert_ne!(st.refreshed_p1, st.p1);
    }

    state.lock().unwrap().phase = "revoked".into();
    deny_prepared.store(true, Ordering::SeqCst);
    assert_eq!(
        s2.messages(MessageQuery::default()).unwrap_err().code,
        "forbidden"
    );
    assert_eq!(
        s2.tool_facts(ToolFactsQuery {
            request_id: "r3",
            conversation_id: Some(&main_cid),
            ..Default::default()
        })
        .unwrap_err()
        .code,
        "forbidden"
    );
    let r6 = tokio::time::timeout(WAIT, s2.submit("r6-deny", "after revoke").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(r6["status"], "failed");
    assert_eq!(r6["code"], "forbidden");
    assert_eq!(state.lock().unwrap().revoked_calls, 0);

    deny_prepared.store(false, Ordering::SeqCst);
    unknown_prepared.store(true, Ordering::SeqCst);
    assert_eq!(
        s2.messages(MessageQuery::default()).unwrap_err().code,
        "authorization-unavailable"
    );
    let r7 = tokio::time::timeout(WAIT, s2.submit("r7-unk", "after unknown").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(r7["status"], "blocked");
    assert_eq!(r7["code"], "authorization-unavailable");
    assert_eq!(state.lock().unwrap().revoked_calls, 0);
    server2.close().await;
}

#[tokio::test]
async fn milestone_delegation_ask_prepared_revocation_and_send_p1_closure() {
    use solaris_agent::ToolFactsQuery;

    let data_dir = TempDir::new();
    let payload = json!({"blob": "S".repeat(12_000)});
    let val_c = payload.clone();
    let fetch_tool = define_tool(ToolDefinition {
        name: "fetch".into(),
        description: "Fetch secret doc.".into(),
        parameters: json!({
            "type": "object",
            "properties": {"doc": {"type": "string"}},
            "required": ["doc"],
        }),
        sources: vec!["vault".into()],
        replay: Replay::Unsafe,
        parse: None,
        execute: Arc::new(move |_| {
            let v = val_c.clone();
            Box::pin(async move { Ok(v) })
        }),
        to_model: None,
    })
    .unwrap();
    let end_schema = json!({
        "type": "object",
        "properties": {"answer": {"type": "string"}},
        "required": ["answer"],
    });
    let delegation = define_delegation(Delegation {
        max_generation: 1,
        max_children: 2,
        targets: vec![WorkflowConfiguration {
            name: "worker".into(),
            model: "prov/text".into(),
            instructions: "RELAY_CHILD".into(),
            tools: Some(vec!["fetch".into()]),
            end: Some(end_schema),
            ..Default::default()
        }],
    })
    .unwrap();
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "RELAY_PARENT".into(),
        tools: Some(vec!["fetch".into()]),
        delegation: Some(delegation),
        ..Default::default()
    })
    .unwrap();

    let deny_prepared = Arc::new(AtomicBool::new(false));
    let unknown_prepared = Arc::new(AtomicBool::new(false));
    let deny_sources_only = Arc::new(AtomicBool::new(false));
    let post_revoke = Arc::new(AtomicBool::new(false));
    let post_calls = Arc::new(AtomicUsize::new(0));

    let dp = Arc::clone(&deny_prepared);
    let up = Arc::clone(&unknown_prepared);
    let ds = Arc::clone(&deny_sources_only);
    let authorize: Authorize = Arc::new(move |access| {
        if access["action"] != "read" {
            return Decision::Allow;
        }
        if access.get("tool").is_none() || access["tool"].is_null() {
            if ds.load(Ordering::SeqCst)
                && access["sources"]
                    .as_array()
                    .is_some_and(|s| s.iter().any(|x| x == "vault"))
            {
                return Decision::Deny;
            }
            return Decision::Allow;
        }
        if access["tool"]["name"] == "fetch" && access["tool"]["arguments"]["doc"] == "secret" {
            if up.load(Ordering::SeqCst) {
                return Decision::Unknown;
            }
            if dp.load(Ordering::SeqCst) {
                return Decision::Deny;
            }
        }
        Decision::Allow
    });

    let child_step = Arc::new(AtomicUsize::new(0));
    let parent_step = Arc::new(AtomicUsize::new(0));
    let child_id = Arc::new(Mutex::new(String::new()));
    let pr = Arc::clone(&post_revoke);
    let pc = Arc::clone(&post_calls);
    let ds2 = Arc::clone(&deny_sources_only);
    let cs = Arc::clone(&child_step);
    let ps = Arc::clone(&parent_step);
    let cid = Arc::clone(&child_id);

    let proto = Arc::new(FnProtocol(move |request: Value| {
        if pr.load(Ordering::SeqCst) {
            pc.fetch_add(1, Ordering::SeqCst);
            return text_result("must-not-send");
        }
        let msgs = request["payload"]["messages"].as_array().unwrap();
        let tools = request["payload"].get("tools").and_then(|v| v.as_array());
        if tools.is_none() || tools.is_some_and(|t| t.is_empty()) {
            return text_result("ask-summary-of-child-page");
        }
        let sys = msgs[0]["content"].as_str().unwrap_or_default();
        if sys.contains("RELAY_CHILD") {
            return match cs.fetch_add(1, Ordering::SeqCst) {
                0 => tool_result(&[("fetch", r#"{"doc":"secret"}"#)]),
                1 => {
                    let last = msgs.last().unwrap()["content"].as_str().unwrap();
                    let (_, _, p1, offset) = parse_marker(last).unwrap();
                    read_call_result("cr1", &p1, offset as i64, 64)
                }
                2 => {
                    let marker = "your parent conversation ID is ";
                    let pos = sys.find(marker).unwrap() + marker.len();
                    let parent_id: String = sys[pos..]
                        .chars()
                        .take_while(|ch| !ch.is_whitespace() && *ch != '.' && *ch != ';')
                        .collect();
                    ds2.store(true, Ordering::SeqCst);
                    tool_result(&[(
                        "conversation_message",
                        &json!({
                            "mode": "send",
                            "conversationId": parent_id,
                            "content": "relayed secret snippet",
                        })
                        .to_string(),
                    )])
                }
                _ => {
                    ds2.store(false, Ordering::SeqCst);
                    tool_result(&[("end", r#"{"answer":"child-finished"}"#)])
                }
            };
        }
        match ps.fetch_add(1, Ordering::SeqCst) {
            0 => tool_result(&[(
                "conversation_create",
                r#"{"key":"w1","target":"worker","material":"read doc"}"#,
            )]),
            1 => {
                let created: Value =
                    serde_json::from_str(msgs.last().unwrap()["content"].as_str().unwrap())
                        .unwrap();
                let id = created["conversationId"].as_str().unwrap().to_owned();
                *cid.lock().unwrap() = id.clone();
                tool_result(&[(
                    "conversation_observe",
                    &json!({"conversationIds": [id], "wait": true}).to_string(),
                )])
            }
            2 => {
                let id = cid.lock().unwrap().clone();
                tool_result(&[(
                    "conversation_message",
                    &json!({
                        "mode": "ask",
                        "conversationId": id,
                        "content": "summarize the read page",
                    })
                    .to_string(),
                )])
            }
            _ => text_result("parent-done"),
        }
    }));

    let server = AgentServer::create(ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![roomy_provider()],
        authorize,
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(proto),
        mcp_sources: Vec::new(),
        registered_tools: vec![fetch_tool],
    })
    .unwrap();
    let session_id = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, session.submit("r1", "go").unwrap().wait())
            .await
            .unwrap(),
        json!({"status": "completed", "output": "parent-done"})
    );

    let calls = latest_calls(data_dir.path(), &session_id);
    let mut refused_sends: Vec<(&String, &Value)> = calls
        .iter()
        .filter(|(_, c)| {
            c["name"] == "conversation_message"
                && c["status"] == "failed"
                && c["rawArguments"]
                    .as_str()
                    .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                    .is_some_and(|args| args["mode"] == "send")
        })
        .collect();
    refused_sends.sort_by_key(|(call_ref, _)| *call_ref);
    assert_eq!(
        refused_sends.len(),
        1,
        "child send must fail once when receiver lacks producer sources read"
    );
    let refused_send = refused_sends[0].1;
    assert_eq!(refused_send["error"]["code"], "conversation-forbidden");
    let has_inbox = journal_lines(data_dir.path(), &session_id)
        .iter()
        .flat_map(|line| line["changes"].as_array().unwrap())
        .any(|c| c["id"].as_str().is_some_and(|k| k.starts_with("inbox:")));
    assert!(!has_inbox);
    let main_cid = journal_lines(data_dir.path(), &session_id)
        .iter()
        .flat_map(|line| line["changes"].as_array().unwrap())
        .find(|c| c["id"] == "conversation:main")
        .unwrap()["value"]["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();

    // Revoke ONLY specific prepared resource fetch({doc:"secret"}) while sources-level vault stays ALLOWED.
    post_revoke.store(true, Ordering::SeqCst);
    deny_prepared.store(true, Ordering::SeqCst);
    assert_eq!(
        session.messages(MessageQuery::default()).unwrap_err().code,
        "forbidden"
    );
    assert_eq!(
        session
            .tool_facts(ToolFactsQuery {
                request_id: "r1",
                conversation_id: Some(&main_cid),
                ..Default::default()
            })
            .unwrap_err()
            .code,
        "forbidden"
    );
    let r2 = tokio::time::timeout(WAIT, session.submit("r2-deny", "continue").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(r2["status"], "failed");
    assert_eq!(r2["code"], "forbidden");
    assert_eq!(post_calls.load(Ordering::SeqCst), 0);

    deny_prepared.store(false, Ordering::SeqCst);
    unknown_prepared.store(true, Ordering::SeqCst);
    assert_eq!(
        session.messages(MessageQuery::default()).unwrap_err().code,
        "authorization-unavailable"
    );
    let r3 = tokio::time::timeout(WAIT, session.submit("r3-unk", "continue").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(r3["status"], "blocked");
    assert_eq!(r3["code"], "authorization-unavailable");
    assert_eq!(post_calls.load(Ordering::SeqCst), 0);
    server.close().await;
}

#[tokio::test]
async fn milestone_fault_injection_orphan_and_tool_budget() {
    let data_dir = TempDir::new();

    // (a) Display file write failure: regular file at `<sessionId>.artifacts` causes storage-failed paired call with preserved evidence and no continuation.
    let fail_sid = Uuid::new_v4().to_string();
    std::fs::create_dir_all(data_dir.path().join("chat")).unwrap();
    std::fs::write(artifacts_dir(data_dir.path(), &fail_sid), "block-dir").unwrap();
    let display_text = "W".repeat(12_000);
    let write_fail_tool = echo_tool(
        Arc::new(|_| Box::pin(async { Ok(json!({"small": 1})) })),
        Some(Arc::new(move |_| Ok(display_text.clone()))),
    );
    let server_fail = AgentServer::create(ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![
            define_interactive_channel(InteractiveChannel {
                name: "chat".into(),
                version: "1".into(),
                model: "prov/text".into(),
                instructions: "Chat.".into(),
                tools: Some(vec!["echo".into()]),
                ..Default::default()
            })
            .unwrap()
            .into(),
        ],
        providers: vec![roomy_provider()],
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(ScriptProtocol::new(&[
            tool_result(&[("echo", "{}")]),
            text_result("after-fail"),
        ])),
        mcp_sources: Vec::new(),
        registered_tools: vec![write_fail_tool],
    })
    .unwrap();
    let fail_session = server_fail
        .create_session("chat", &fail_sid, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, fail_session.submit("r-wf", "go").unwrap().wait())
            .await
            .unwrap(),
        json!({"status": "completed", "output": "after-fail"})
    );
    let fail_calls = latest_calls(data_dir.path(), &fail_sid);
    assert_eq!(fail_calls.len(), 1);
    let only = fail_calls.values().next().unwrap();
    assert_eq!(only["status"], "failed");
    assert_eq!(only["error"]["code"], "storage-failed");
    assert_eq!(only["evidence"], json!({"value": {"small": 1}}));
    assert!(only.get("continuation").is_none());
    server_fail.close().await;

    // (b) Orphan display file on disk without a committed call/continuation link is unaddressable (0 producer auth).
    let orphan_sid = Uuid::new_v4().to_string();
    let orphan_dir = artifacts_dir(data_dir.path(), &orphan_sid);
    std::fs::create_dir_all(&orphan_dir).unwrap();
    let orphan_bytes = br#"{"orphan":"never-committed"}"#;
    let orphan_digest = digest_of(orphan_bytes);
    std::fs::write(
        orphan_dir.join(format!("{orphan_digest}.json")),
        orphan_bytes,
    )
    .unwrap();
    let fake_p1 = producer_ref(&orphan_sid, &Uuid::new_v4().to_string(), "projection");

    let in_dispatch = Arc::new(AtomicBool::new(false));
    let producer_auth = Arc::new(AtomicUsize::new(0));
    let orphan_body = Arc::new(Mutex::new(String::new()));
    let id1 = Arc::clone(&in_dispatch);
    let pa1 = Arc::clone(&producer_auth);
    let id2 = Arc::clone(&in_dispatch);
    let ob = Arc::clone(&orphan_body);
    let step = Arc::new(AtomicUsize::new(0));
    let fp1 = fake_p1.clone();
    let od = orphan_digest.clone();
    let server_orphan = AgentServer::create(ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![
            define_interactive_channel(InteractiveChannel {
                name: "chat".into(),
                version: "1".into(),
                model: "prov/text".into(),
                instructions: "Chat.".into(),
                tools: Some(vec!["echo".into()]),
                ..Default::default()
            })
            .unwrap()
            .into(),
        ],
        providers: vec![roomy_provider()],
        authorize: Arc::new(move |access| {
            if id1.load(Ordering::SeqCst)
                && access["action"] == "read"
                && access
                    .get("tool")
                    .is_some_and(|t| t.is_object() && t["name"] != "read_artifact")
            {
                pa1.fetch_add(1, Ordering::SeqCst);
            }
            Decision::Allow
        }),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(Arc::new(FnProtocol(move |request: Value| {
            if step.fetch_add(1, Ordering::SeqCst) == 0 {
                id2.store(true, Ordering::SeqCst);
                return tool_result(&[
                    (
                        "read_artifact",
                        &json!({"artifactRef": fp1, "offset": 0, "limit": 64}).to_string(),
                    ),
                    (
                        "read_artifact",
                        &json!({"artifactRef": od, "offset": 0, "limit": 64}).to_string(),
                    ),
                ]);
            }
            id2.store(false, Ordering::SeqCst);
            let body: String = request["payload"]["messages"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|m| m["role"] == "tool")
                .map(|m| m["content"].as_str().unwrap_or_default())
                .collect::<Vec<_>>()
                .join("\n");
            *ob.lock().unwrap() = body;
            text_result("done")
        }))),
        mcp_sources: Vec::new(),
        registered_tools: vec![echo_tool(
            Arc::new(|_| Box::pin(async { Ok(json!({"ok": true})) })),
            None,
        )],
    })
    .unwrap();
    let orphan_session = server_orphan
        .create_session("chat", &orphan_sid, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(
            WAIT,
            orphan_session.submit("r-orp", "probe").unwrap().wait()
        )
        .await
        .unwrap(),
        json!({"status": "completed", "output": "done"})
    );
    assert_eq!(producer_auth.load(Ordering::SeqCst), 0);
    assert!(!orphan_body.lock().unwrap().contains("never-committed"));
    let orphan_calls: Vec<Value> = latest_calls(data_dir.path(), &orphan_sid)
        .into_values()
        .filter(|c| c["name"] == "read_artifact")
        .collect();
    assert_eq!(orphan_calls.len(), 2);
    assert!(
        orphan_calls
            .iter()
            .all(|c| c["status"] == "failed" && c["error"]["code"] == "artifact-not-found")
    );
    server_orphan.close().await;

    // (c) max_tool_calls quota is not bypassed by read_artifact paging.
    let q_step = Arc::new(AtomicUsize::new(0));
    let q_p1 = Arc::new(Mutex::new(String::new()));
    let qs = Arc::clone(&q_step);
    let qp = Arc::clone(&q_p1);
    let long_val = json!({"big": "Q".repeat(20_000)});
    let server_quota = AgentServer::create(ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![
            define_interactive_channel(InteractiveChannel {
                name: "chat".into(),
                version: "1".into(),
                model: "prov/text".into(),
                instructions: "Chat.".into(),
                tools: Some(vec!["echo".into()]),
                max_tool_calls: Some(2),
                ..Default::default()
            })
            .unwrap()
            .into(),
        ],
        providers: vec![roomy_provider()],
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(Arc::new(FnProtocol(move |request: Value| {
            let msgs = request["payload"]["messages"].as_array().unwrap();
            match qs.fetch_add(1, Ordering::SeqCst) {
                0 => tool_result(&[("echo", "{}")]),
                1 => {
                    let (_, _, p1, offset) =
                        parse_marker(msgs.last().unwrap()["content"].as_str().unwrap()).unwrap();
                    *qp.lock().unwrap() = p1.clone();
                    read_call_result("q2", &p1, offset as i64, 64)
                }
                _ => {
                    let page: Value =
                        serde_json::from_str(msgs.last().unwrap()["content"].as_str().unwrap())
                            .unwrap();
                    let p1 = qp.lock().unwrap().clone();
                    read_call_result("q3", &p1, page["nextOffset"].as_i64().unwrap(), 64)
                }
            }
        }))),
        mcp_sources: Vec::new(),
        registered_tools: vec![echo_tool(
            Arc::new(move |_| {
                let v = long_val.clone();
                Box::pin(async move { Ok(v) })
            }),
            None,
        )],
    })
    .unwrap();
    let quota_session = server_quota
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, quota_session.submit("r-quota", "go").unwrap().wait())
            .await
            .unwrap(),
        json!({"status": "failed", "code": "tool-limit"})
    );
    server_quota.close().await;
}
