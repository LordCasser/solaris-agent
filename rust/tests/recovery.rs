//! 恢复端到端测试:冷重放幂等、中断收尾、损坏分级、卷锁。
//!
//! 五个场景对齐 `python/tests/test_recovery.py`;本文件自带替身与临时目录,
//! 与其他集成测试二进制互不共享代码。

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Decision, Error, GenerationChannel, ModelStream, Protocol, ReadOutput,
    ServerOptions, define_generation_channel,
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

/// 可注入协议替身:记录发送次数,按配置产出正文。
struct FakeProtocol {
    calls: AtomicUsize,
    text: String,
}

impl FakeProtocol {
    fn new() -> Self {
        Self {
            calls: AtomicUsize::new(0),
            text: "answer".into(),
        }
    }

    fn with_text(text: &str) -> Self {
        Self {
            calls: AtomicUsize::new(0),
            text: text.into(),
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Protocol for FakeProtocol {
    async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let result = json!({"type": "result", "text": self.text, "stop": "stop"});
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

/// 把正文转大写的输出校验,等同 Python 用例的 read_output。
fn uppercase() -> ReadOutput {
    Arc::new(|text: &str, _content: &Value| Ok(json!({"text": text.to_uppercase()})))
}

fn channel() -> GenerationChannel {
    GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Answer briefly.".into(),
        read_output: Some(uppercase()),
        ..Default::default()
    }
}

fn options(data_dir: &Path, protocol: Arc<FakeProtocol>) -> ServerOptions {
    ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![define_generation_channel(channel()).unwrap().into()],
        providers: vec![provider()],
        authorize: Arc::new(|_access: &Value| Decision::Allow),
        resolve_credential: Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into())),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    }
}

/// 装配失败时返回错误,供卷锁场景断言。
fn open(data_dir: &Path, protocol: Arc<FakeProtocol>) -> Result<AgentServer, Error> {
    AgentServer::create(options(data_dir, protocol))
}

fn server(data_dir: &Path, protocol: Arc<FakeProtocol>) -> AgentServer {
    open(data_dir, protocol).unwrap()
}

fn journal_path(data_dir: &Path, session_id: &str) -> PathBuf {
    data_dir.join("gen").join(format!("{session_id}.jsonl"))
}

fn line(record: &Value) -> String {
    format!("{record}\n")
}

/// 手工写入的一条 session 初始化批次。
fn session_line(session_id: &str) -> String {
    let value = json!({
        "sessionId": session_id,
        "channel": "gen",
        "kind": "generation",
        "createdAt": "2026-01-01T00:00:00Z",
    });
    line(&json!({"version": 1, "seq": 1, "changes": [{"id": "session", "value": value}]}))
}

/// 手工写入的一条 input 批次。
fn input_line(seq: u64, request_id: &str, value: Value) -> String {
    line(
        &json!({"version": 1, "seq": seq, "changes": [{"id": format!("input:{request_id}"), "value": value}]}),
    )
}

fn write_journal(data_dir: &Path, session_id: &str, text: &str) {
    let path = journal_path(data_dir, session_id);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

fn journal_records(data_dir: &Path, session_id: &str) -> Vec<Value> {
    let text = std::fs::read_to_string(journal_path(data_dir, session_id)).unwrap();
    text.lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn completed_record() -> Value {
    json!({
        "requestId": "r1",
        "content": "hello",
        "status": "completed",
        "output": {"text": "ANSWER"},
        "completedAt": "2026-01-01T00:00:02Z",
    })
}

#[tokio::test]
async fn completed_input_survives_restart_without_rerun() {
    let data_dir = tempfile::tempdir().unwrap();
    let session_id = Uuid::new_v4().to_string();
    let first_protocol = Arc::new(FakeProtocol::new());
    let first = server(data_dir.path(), Arc::clone(&first_protocol));
    let session = first
        .create_session("gen", &session_id, principal(), None)
        .await
        .unwrap();
    let submission = session.submit("r1", "hello").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": {"text": "ANSWER"}})
    );
    first.close().await;

    let second_protocol = Arc::new(FakeProtocol::with_text("other"));
    let reopened = server(data_dir.path(), Arc::clone(&second_protocol));
    let restored = reopened
        .create_session("gen", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(restored.view().unwrap()["status"], "completed");
    let again = restored.submit("r1", "hello").unwrap();
    assert_eq!(
        again.wait().await,
        json!({"status": "completed", "output": {"text": "ANSWER"}})
    );
    let Err(limit) = restored.submit("r2", "again") else {
        panic!("a restored input still holds the single-input slot");
    };
    assert_eq!(limit.code, "input-limit");
    assert_eq!(first_protocol.calls(), 1);
    assert_eq!(second_protocol.calls(), 0);
    reopened.close().await;
}

#[tokio::test]
async fn interrupted_input_fails_on_recover() {
    let data_dir = tempfile::tempdir().unwrap();
    let session_id = Uuid::new_v4().to_string();
    let accepted = json!({
        "requestId": "r1",
        "content": "hello",
        "status": "accepted",
        "acceptedAt": "2026-01-01T00:00:01Z",
    });
    write_journal(
        data_dir.path(),
        &session_id,
        &(session_line(&session_id) + &input_line(2, "r1", accepted)),
    );

    let server = server(data_dir.path(), Arc::new(FakeProtocol::new()));
    let session = server
        .create_session("gen", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(session.view().unwrap()["status"], "accepted");
    let submission = session.submit("r1", "hello").unwrap();
    server.recover().unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "failed", "code": "result-unknown"})
    );
    assert_eq!(session.view().unwrap()["status"], "failed");

    let records = journal_records(data_dir.path(), &session_id);
    let seqs: Vec<u64> = records
        .iter()
        .map(|record| record["seq"].as_u64().unwrap())
        .collect();
    assert_eq!(seqs, vec![1, 2, 3]);
    let terminal = &records[2]["changes"][0]["value"];
    assert_eq!(terminal["status"], "failed");
    assert_eq!(terminal["code"], "result-unknown");

    server.recover().unwrap();
    assert_eq!(session.view().unwrap()["status"], "failed");
    server.close().await;
}

#[tokio::test]
async fn incomplete_tail_line_is_truncated_on_reopen() {
    let data_dir = tempfile::tempdir().unwrap();
    let session_id = Uuid::new_v4().to_string();
    let complete = session_line(&session_id) + &input_line(2, "r1", completed_record());
    let torn = "{\"version\":1,\"seq\":3,\"chang";
    write_journal(data_dir.path(), &session_id, &format!("{complete}{torn}"));

    let server = server(data_dir.path(), Arc::new(FakeProtocol::new()));
    let session = server
        .create_session("gen", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(session.view().unwrap()["status"], "completed");
    let submission = session.submit("r1", "hello").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": {"text": "ANSWER"}})
    );

    let repaired = std::fs::read_to_string(journal_path(data_dir.path(), &session_id)).unwrap();
    assert!(repaired.starts_with(&complete));
    assert!(!repaired.contains(torn));
    assert_eq!(repaired.lines().count(), 2);
    server.close().await;
}

#[tokio::test]
async fn mid_file_corruption_is_rejected_without_repair() {
    let data_dir = tempfile::tempdir().unwrap();
    let session_id = Uuid::new_v4().to_string();
    let complete =
        session_line(&session_id) + "{\"broken\":\n" + &input_line(3, "r1", completed_record());
    write_journal(data_dir.path(), &session_id, &complete);

    let server = server(data_dir.path(), Arc::new(FakeProtocol::new()));
    let Err(error) = server
        .create_session("gen", &session_id, principal(), None)
        .await
    else {
        panic!("a corrupt journal must be rejected");
    };
    assert_eq!(error.code, "corrupt-session");
    assert_eq!(error.status, 503);
    assert_eq!(
        std::fs::read_to_string(journal_path(data_dir.path(), &session_id)).unwrap(),
        complete
    );
    server.close().await;
}

#[tokio::test]
async fn second_server_on_same_volume_is_rejected() {
    let data_dir = tempfile::tempdir().unwrap();
    let first = server(data_dir.path(), Arc::new(FakeProtocol::new()));
    let Err(error) = open(data_dir.path(), Arc::new(FakeProtocol::new())) else {
        panic!("a second owner must be rejected");
    };
    assert_eq!(error.code, "volume-already-open");
    assert_eq!(error.status, 409);
    assert_eq!(error.details, Some(json!({"constraint": "storage-owner"})));

    first.close().await;
    let lock_file = data_dir.path().join(".solaris-agent.lock");
    assert!(
        lock_file.exists(),
        "ownership is the OS lock, the lock file stays"
    );
    let third = server(data_dir.path(), Arc::new(FakeProtocol::new()));
    third.close().await;
}

#[tokio::test]
async fn legacy_bare_64hex_read_artifact_without_continuation_or_producer_call_ref_reopens_and_reauthorizes()
 {
    use sha2::{Digest, Sha256};
    use solaris_agent::{
        Authorize, InteractiveChannel, MessageQuery, Replay, ToolDefinition, ToolFactsQuery,
        ToolValueQuery, define_interactive_channel, define_tool,
    };
    use std::sync::Mutex;
    use std::sync::atomic::AtomicBool;

    let data_dir = tempfile::tempdir().unwrap();
    let session_id = Uuid::new_v4().to_string();
    let payload = json!({"blob": "legacy-".repeat(1600)});
    let bare_digest = format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&payload).unwrap())
    );

    struct StepProto {
        steps: Mutex<std::collections::VecDeque<Value>>,
        calls: AtomicUsize,
    }
    #[async_trait]
    impl Protocol for StepProto {
        async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let next =
                self.steps.lock().unwrap().pop_front().unwrap_or_else(
                    || json!({"type": "result", "text": "legacy-ok", "stop": "stop"}),
                );
            Ok(Box::pin(futures_util::stream::once(
                async move { Ok(next) },
            )))
        }
    }

    let make_fetch = |payload: Value| {
        define_tool(ToolDefinition {
            name: "fetch".into(),
            description: "Legacy producer.".into(),
            parameters: json!({"type": "object"}),
            parse: None,
            execute: Arc::new(move |_| {
                let value = payload.clone();
                Box::pin(async move { Ok(value) })
            }),
            to_model: None,
            sources: vec!["legacy-docs".into()],
            replay: Replay::Safe,
        })
        .unwrap()
    };
    let make_channel = || {
        define_interactive_channel(InteractiveChannel {
            name: "chat".into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "Legacy chat.".into(),
            tools: Some(vec!["fetch".into()]),
            ..Default::default()
        })
        .unwrap()
        .into()
    };

    let proto1 = Arc::new(StepProto {
        steps: Mutex::new(
            vec![
                json!({
                    "type": "result", "text": "", "stop": "tools",
                    "toolCalls": [{"id": "c0", "name": "fetch", "arguments": r#"{"resource":"legacy-doc"}"#}],
                }),
                json!({
                    "type": "result", "text": "", "stop": "tools",
                    "toolCalls": [{"id": "c1", "name": "read_artifact", "arguments": json!({"artifactRef": bare_digest, "offset": 0, "limit": 32}).to_string()}],
                }),
                json!({"type": "result", "text": "done", "stop": "stop"}),
            ]
            .into(),
        ),
        calls: AtomicUsize::new(0),
    });
    let server1 = AgentServer::create(ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![make_channel()],
        providers: vec![provider()],
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(proto1),
        mcp_sources: Vec::new(),
        registered_tools: vec![make_fetch(payload.clone())],
    })
    .unwrap();
    let s1 = server1
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        s1.submit("r1", "hi").unwrap().wait().await["status"],
        "completed"
    );
    server1.close().await;

    // 剥离 continuation、producerCallRef 与 read_artifact 的 sources，构造真实旧格式裸 64-hex 日志。
    let jpath = data_dir
        .path()
        .join("chat")
        .join(format!("{session_id}.jsonl"));
    let mut read_call_ref = String::new();
    let mut main_cid = String::new();
    let rewritten: Vec<String> = std::fs::read_to_string(&jpath)
        .unwrap()
        .lines()
        .map(|raw| {
            let mut row: Value = serde_json::from_str(raw).unwrap();
            for change in row["changes"].as_array_mut().unwrap() {
                if change["id"] == "conversation:main" {
                    main_cid = change["value"]["conversationId"]
                        .as_str()
                        .unwrap()
                        .to_owned();
                }
                if change["id"]
                    .as_str()
                    .unwrap_or_default()
                    .starts_with("call:")
                {
                    let obj = change["value"].as_object_mut().unwrap();
                    if obj.get("name").and_then(Value::as_str) == Some("fetch") {
                        obj.remove("continuation");
                    } else if obj.get("name").and_then(Value::as_str) == Some("read_artifact") {
                        obj.remove("producerCallRef");
                        obj.remove("sources");
                        if obj.get("status").and_then(Value::as_str) == Some("succeeded") {
                            read_call_ref = obj["callRef"].as_str().unwrap().to_owned();
                        }
                    }
                }
            }
            serde_json::to_string(&row).unwrap()
        })
        .collect();
    std::fs::write(&jpath, rewritten.join("\n") + "\n").unwrap();
    assert!(!read_call_ref.is_empty());

    let deny_legacy = Arc::new(AtomicBool::new(false));
    let deny_auth = Arc::clone(&deny_legacy);
    let authorize: Authorize = Arc::new(move |access: &Value| {
        if access["action"] == "read"
            && deny_auth.load(Ordering::SeqCst)
            && access["tool"]["name"] == "fetch"
            && access["tool"]["arguments"]["resource"] == "legacy-doc"
        {
            return Decision::Deny;
        }
        Decision::Allow
    });
    let proto2 = Arc::new(StepProto {
        steps: Mutex::new(
            vec![json!({"type": "result", "text": "legacy-next-ok", "stop": "stop"})].into(),
        ),
        calls: AtomicUsize::new(0),
    });
    let server2 = AgentServer::create(ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![make_channel()],
        providers: vec![provider()],
        authorize,
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(proto2.clone()),
        mcp_sources: Vec::new(),
        registered_tools: vec![make_fetch(payload)],
    })
    .unwrap();
    let cold = server2
        .open_session("chat", &session_id, principal())
        .await
        .unwrap();

    // 允许时：旧裸 64-hex 日志的历史、事实读取、大值读取与新轮次全通。
    assert!(cold.messages(MessageQuery::default()).is_ok());
    assert!(
        cold.tool_facts(ToolFactsQuery {
            request_id: "r1",
            conversation_id: Some(&main_cid),
            ..Default::default()
        })
        .is_ok()
    );
    assert!(
        cold.read_tool_value(ToolValueQuery {
            request_id: "r1",
            call_ref: &read_call_ref,
            field: "evidence",
            conversation_id: Some(&main_cid),
            ..Default::default()
        })
        .is_ok()
    );
    assert_eq!(
        cold.submit("r2", "follow up").unwrap().wait().await,
        json!({"status": "completed", "output": "legacy-next-ok"})
    );
    assert_eq!(proto2.calls.load(Ordering::SeqCst), 1);

    // 撤原生产者资源后：沿 owned_refs 递归同样拒绝全部入口且零 provider 发送。
    deny_legacy.store(true, Ordering::SeqCst);
    assert_eq!(
        cold.messages(MessageQuery::default()).unwrap_err().code,
        "forbidden"
    );
    assert_eq!(
        cold.tool_facts(ToolFactsQuery {
            request_id: "r1",
            conversation_id: Some(&main_cid),
            ..Default::default()
        })
        .unwrap_err()
        .code,
        "forbidden"
    );
    assert_eq!(
        cold.read_tool_value(ToolValueQuery {
            request_id: "r1",
            call_ref: &read_call_ref,
            field: "evidence",
            conversation_id: Some(&main_cid),
            ..Default::default()
        })
        .unwrap_err()
        .code,
        "forbidden"
    );
    let blocked = cold.submit("r3", "denied").unwrap().wait().await;
    assert_eq!(blocked["status"], "failed");
    assert_eq!(blocked["code"], "forbidden");
    assert_eq!(proto2.calls.load(Ordering::SeqCst), 1);
    server2.close().await;
}
