//! 提交者断言的 stdio MCP 里程碑。
//!
//! 本文件只在 `mcp` feature 下编译。默认 `cargo test` 不启动 Python。只有显式
//! `SOLARIS_SUBMITTER_STDIO=1 cargo test --features mcp --test submitter_mcp`
//! 才连接 `scripts/submitter-mcp-fixture.py`。签名与 sqlite 读取都走
//! 标准库 Python，不增加 Cargo 依赖。
#![cfg(feature = "mcp")]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicI64, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, Channel, Clock, Decision, Error, InteractiveChannel, ModelStream,
    Protocol, Replay, ResolveCredential, ServerOptions, Session, Submitter, ToolDefinition,
    define_interactive_channel, define_tool, use_clock,
};
use uuid::Uuid;

/// 进程时钟与真实 stdio 不能并行：两个测试在换时钟或连接 fixture 之前持有它。
static SDK_CLOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test]
async fn submitter_stdio_is_opt_in() {
    if std::env::var("SOLARIS_SUBMITTER_STDIO").ok().as_deref() != Some("1") {
        return;
    }
    attested_register_keeps_each_follow_up().await;
}

/// 签发器在构造 execute future 时同步把时钟推过原 deadline：future 已造出，但不得轮询。
#[tokio::test]
async fn signer_clock_reentry_does_not_poll_the_tool() {
    let _clock = SDK_CLOCK.lock().await;
    let now = Arc::new(AtomicI64::new(1_700_000_000_000));
    let clock_now = Arc::clone(&now);
    let previous = use_clock(Arc::new(Clock::new(
        move || clock_now.load(Ordering::SeqCst),
        |_delay, _wake| Box::new(|| {}),
    )));
    let restore = ClockRestore(previous);
    for width in [1u64, 2] {
        drive_past_deadline(width, Arc::clone(&now)).await;
    }
    drop(restore);
    drop(_clock);
}

async fn drive_past_deadline(width: u64, now: Arc<AtomicI64>) {
    now.store(1_700_000_000_000, Ordering::SeqCst);
    let polls = Arc::new(AtomicU32::new(0));
    let signs = Arc::new(AtomicU32::new(0));
    let tool = {
        let polls = Arc::clone(&polls);
        let signs = Arc::clone(&signs);
        let now = Arc::clone(&now);
        define_tool(ToolDefinition {
            name: "probe".into(),
            description: "Probe.".into(),
            parameters: json!({"type": "object", "properties": {}}),
            parse: None,
            execute: Arc::new(move |_context| {
                signs.fetch_add(1, Ordering::SeqCst);
                now.store(1_700_000_000_000 + 60_000, Ordering::SeqCst);
                let polls = Arc::clone(&polls);
                Box::pin(async move {
                    polls.fetch_add(1, Ordering::SeqCst);
                    Ok(json!({"ok": true}))
                }) as futures_util::future::BoxFuture<'static, Result<Value, Error>>
            }),
            to_model: None,
            sources: vec!["notes".into()],
            replay: Replay::Safe,
        })
        .unwrap()
    };
    let data_dir = TempDir::new("solaris-submitter-deadline-");
    let server = AgentServer::create(ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![Channel::Interactive(
            define_interactive_channel(InteractiveChannel {
                name: "chat".into(),
                version: "1".into(),
                model: "prov/text".into(),
                instructions: "Chat briefly.".into(),
                tools: Some(vec!["probe".into()]),
                max_tool_calls: Some(2),
                max_concurrent_tools: Some(width),
                timeout_ms: Some(1_000),
                ..Default::default()
            })
            .unwrap(),
        )],
        providers: vec![provider()],
        authorize: allow(),
        resolve_credential: secret(),
        protocol: Some(Arc::new(ProbeScript { width }) as Arc<dyn Protocol>),
        mcp_sources: Vec::new(),
        registered_tools: vec![tool],
    })
    .unwrap();
    let session = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let submission = session
        .submit_with_submitter("r-deadline", "ask", None, actor("a"))
        .unwrap();
    let done = submission.wait().await;
    assert_eq!(done["status"], "failed", "width {width}: {done}");
    assert_eq!(done["code"], "deadline", "width {width}: {done}");
    assert!(
        signs.load(Ordering::SeqCst) >= 1,
        "width {width}: signer must run while constructing the future"
    );
    assert_eq!(
        polls.load(Ordering::SeqCst),
        0,
        "width {width}: moving past the original deadline must drop the unpolled future"
    );
    server.close().await;
}

struct ProbeScript {
    width: u64,
}

#[async_trait]
impl Protocol for ProbeScript {
    async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
        let calls = (0..self.width)
            .map(|index| {
                json!({
                    "id": format!("call_{index}"),
                    "name": "probe",
                    "arguments": "{}",
                })
            })
            .collect::<Vec<_>>();
        let answer = json!({
            "type": "result",
            "text": "",
            "stop": "tools",
            "toolCalls": calls,
        });
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(answer) },
        )))
    }
}

struct ClockRestore(Arc<Clock>);

impl Drop for ClockRestore {
    fn drop(&mut self) {
        use_clock(Arc::clone(&self.0));
    }
}

async fn attested_register_keeps_each_follow_up() {
    use solaris_agent::{McpSubmitterAttestation, define_mcp_tools_with_submitter_attestations};

    let _clock = SDK_CLOCK.lock().await;
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let fixture = root.join("../scripts/submitter-mcp-fixture.py");
    let data_dir = TempDir::new("solaris-submitter-mcp-");
    let database = data_dir.path().join("registrations.sqlite");
    let mut policies = BTreeMap::new();
    policies.insert(
        "register".to_owned(),
        McpSubmitterAttestation {
            audience: "fixture:register".into(),
            sign: Arc::new(|claims: &Value| sign_claims(claims)),
            project_result: Arc::new(|text: &str| project_receipt(text)),
        },
    );
    let source = define_mcp_tools_with_submitter_attestations(
        vec![
            "python3".into(),
            fixture.to_string_lossy().into_owned(),
            database.to_string_lossy().into_owned(),
        ],
        None,
        Some("mcp_"),
        policies,
    )
    .unwrap();
    source.connect().await.unwrap();

    let protocol = Script::new();
    let server = AgentServer::create(ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![Channel::Interactive(
            define_interactive_channel(InteractiveChannel {
                name: "chat".into(),
                version: "1".into(),
                model: "prov/text".into(),
                instructions: "Chat briefly.".into(),
                tools: Some(vec!["mcp_register".into(), "mcp_echo".into()]),
                max_tool_calls: Some(1),
                ..Default::default()
            })
            .unwrap(),
        )],
        providers: vec![provider()],
        authorize: allow(),
        resolve_credential: secret(),
        protocol: Some(Arc::clone(&protocol) as Arc<dyn Protocol>),
        mcp_sources: vec![source],
        registered_tools: Vec::new(),
    })
    .unwrap();
    let session_id = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();

    let first = session
        .submit_with_submitter("ra", "from-a", None, actor("a"))
        .unwrap();
    let second = session
        .submit_with_submitter("rb", "from-b", None, actor("b"))
        .unwrap();
    assert_eq!(first.wait().await["status"], "completed");
    assert_eq!(second.wait().await["status"], "completed");

    let rows = registrations(&database);
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(rows[0]["session_id"], session_id);
    assert_eq!(rows[1]["session_id"], session_id);
    assert_eq!(rows[0]["request_id"], "ra");
    assert_eq!(rows[1]["request_id"], "rb");
    assert_eq!(rows[0]["submitter_id"], "a");
    assert_eq!(rows[1]["submitter_id"], "b");
    assert_eq!(rows[0]["arguments_json"], r#"{"operation":"alpha"}"#);
    assert_eq!(rows[1]["arguments_json"], r#"{"operation":"beta"}"#);
    let receipts = tool_receipts(&session);
    assert_eq!(receipts.len(), 2, "{receipts:?}");
    assert_ne!(receipt_id(&receipts[0]), receipt_id(&receipts[1]));

    let unbound = session.submit("rc", "from-c").unwrap();
    let _ = unbound.wait().await;
    let mismatched = session
        .submit_with_submitter("rd", "from-d", None, actor("d"))
        .unwrap();
    let _ = mismatched.wait().await;
    assert_eq!(
        registrations(&database),
        rows,
        "空身份或参数摘要不符不得追加登记"
    );

    for request in protocol.requests.lock().unwrap().iter() {
        hides_identity(request);
    }
    hides_identity(&session.view().unwrap());
    hides_identity(&session.messages(Default::default()).unwrap());
    hides_identity(&first.wait().await);
    hides_identity(&second.wait().await);
    server.close().await;
}

fn actor(id: &str) -> Submitter {
    Submitter {
        namespace: "chat-test".into(),
        id: id.into(),
    }
}

fn sign_claims(claims: &Value) -> Result<String, Error> {
    let mut attested = claims.clone();
    if attested["requestId"] == "rd" {
        attested["arguments"]["operation"] = json!("not-the-wire-arguments");
    }
    attested["exp"] = json!(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
            + 120
    );
    let mut child = Command::new("python3");
    child
        .arg("-c")
        .arg(SIGNER)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let mut child = child
        .spawn()
        .map_err(|_| Error::new("submitter-attestation-failed", 400))?;
    {
        let input = child.stdin.as_mut().unwrap();
        use std::io::Write;
        input
            .write_all(attested.to_string().as_bytes())
            .map_err(|_| Error::new("submitter-attestation-failed", 400))?;
    }
    let output = child
        .wait_with_output()
        .map_err(|_| Error::new("submitter-attestation-failed", 400))?;
    if !output.status.success() {
        return Err(Error::new("submitter-attestation-failed", 400));
    }
    let token = String::from_utf8(output.stdout)
        .map_err(|_| Error::new("submitter-attestation-failed", 400))?;
    let token = token.trim().to_owned();
    if token.is_empty() {
        return Err(Error::new("submitter-attestation-failed", 400));
    }
    Ok(token)
}

fn project_receipt(text: &str) -> Result<String, Error> {
    let value: Value =
        serde_json::from_str(text).map_err(|_| Error::new("invalid-tool-result", 400))?;
    let receipt = value.get("receiptId").and_then(Value::as_str).unwrap_or("");
    if value.get("status").and_then(Value::as_str) != Some("recorded") || receipt.is_empty() {
        return Err(Error::new("invalid-tool-result", 400));
    }
    if text.contains("submitter") || text.contains("fixture:register") {
        return Err(Error::new("invalid-tool-result", 400));
    }
    Ok(json!({"status": "recorded", "receiptId": receipt}).to_string())
}

fn registrations(database: &Path) -> Vec<Value> {
    let script = format!(
        "import sqlite3,json,sys\n\
         rows=sqlite3.connect(sys.argv[1]).execute(\
         'SELECT session_id,request_id,submitter_id,arguments_json FROM registrations ORDER BY rowid'\
         ).fetchall()\n\
         json.dump([{{'session_id':r[0],'request_id':r[1],'submitter_id':r[2],'arguments_json':r[3]}} for r in rows], sys.stdout)\n"
    );
    let output = Command::new("python3")
        .arg("-c")
        .arg(script)
        .arg(database)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

fn tool_receipts(session: &Session) -> Vec<String> {
    session.messages(Default::default()).unwrap()["messages"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter(|message| message["role"] == "tool")
        .map(|message| message["content"].as_str().unwrap_or_default().to_owned())
        .collect()
}

fn receipt_id(text: &str) -> String {
    serde_json::from_str::<Value>(text).unwrap()["receiptId"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn hides_identity(value: &Value) {
    let text = value.to_string();
    for needle in [
        "\"submitter\":",
        "submitterInputId",
        "chat-test",
        "fixture:register",
        "solaris-submitter-fixture",
    ] {
        assert!(!text.contains(needle), "{needle} leaked into {text}");
    }
}

const SIGNER: &str = r#"
import base64, hashlib, hmac, json, sys
claims = json.load(sys.stdin)
body = base64.urlsafe_b64encode(
    json.dumps(claims, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
).decode("ascii").rstrip("=")
mac = hmac.new(b"solaris-submitter-fixture", body.encode("ascii"), hashlib.sha256).hexdigest()
sys.stdout.write(body + "." + mac)
"#;

struct Script {
    requests: Mutex<Vec<Value>>,
}

impl Script {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            requests: Mutex::new(Vec::new()),
        })
    }
}

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let answer = if request_ends_with_tool(&request) {
            json!({"type": "result", "text": "done", "stop": "stop"})
        } else {
            let operation = operation_for(&request);
            json!({
                "type": "result",
                "text": "",
                "stop": "tools",
                "toolCalls": [{
                    "id": "call_0",
                    "name": "mcp_register",
                    "arguments": format!(r#"{{"operation":"{operation}"}}"#),
                }],
            })
        };
        self.requests.lock().unwrap().push(request);
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(answer) },
        )))
    }
}

fn request_ends_with_tool(request: &Value) -> bool {
    request["payload"]["messages"]
        .as_array()
        .and_then(|messages| messages.last())
        .and_then(|message| message["role"].as_str())
        == Some("tool")
}

fn operation_for(request: &Value) -> &'static str {
    let messages = request["payload"]["messages"].as_array();
    let content = messages
        .and_then(|messages| {
            messages.iter().rev().find_map(|message| {
                (message["role"] == "user")
                    .then(|| message["content"].as_str())
                    .flatten()
            })
        })
        .unwrap_or("");
    match content {
        "from-a" => "alpha",
        "from-b" => "beta",
        "from-d" => "delta",
        _ => "gamma",
    }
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

fn allow() -> Authorize {
    Arc::new(|_access| Decision::Allow)
}

fn secret() -> ResolveCredential {
    Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into()))
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let path = std::env::temp_dir().join(format!("{prefix}{}", Uuid::new_v4()));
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
