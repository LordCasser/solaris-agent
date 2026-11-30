//! Minimal reference HTTP/SSE delivery layer over Solaris Agent Rust SDK (Layers 1–5).
//!
//! This example is NOT part of the published crate contract (`Cargo.toml` excludes `examples/`).
//! It uses only `std::net::TcpListener`, `tokio`, `serde_json`, and the public `solaris_agent`
//! crate root exports — zero `crate::` internal imports.
//!
//! Routes:
//! - `GET  /sessions`                                list persisted sessions
//! - `POST /sessions`                                create a new session (`{profileId?, sessionId?, metadata?}`)
//! - `GET  /sessions/:id`                            inspect session view
//! - `DELETE /sessions/:id`                          delete idle session (204)
//! - `POST /sessions/:id/directives`                 deliver followUp / steer / interrupt / cancel
//! - `GET  /sessions/:id/interactions`               list pending HITL interactions
//! - `POST /sessions/:id/interactions/:interactionId` resolve pending ask_user / tool_approval
//! - `GET  /sessions/:id/usage`                      aggregate token usage
//! - `GET  /sessions/:id/events`                     SSE stream over `Session::watch`
//!
//! Environment variables:
//! - `SOLARIS_LLM_KEY` (required when calling a live provider)
//! - `SOLARIS_ENDPOINT` (default `https://api.openai.com/v1`)
//! - `SOLARIS_MODEL` (default `gpt-4o-mini`)
//! - `SOLARIS_DATA_DIR` (default `./.solaris-data`)
//! - `HOST` (default `127.0.0.1`), `PORT` (default `8080`)

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, AgentServerOptions, CreateSessionOptions, DirectiveOptions, Error,
    HumanInteractionOptions, ProfileOptions, Session, ToolOptions, ToolSchedulingOptions,
    create_agent_server, define_profile, define_tool,
};
use tokio::runtime::Handle;

const PROVIDER_ID: &str = "gateway";
const CREDENTIAL_REF: &str = "llm-key";
const MAX_BODY: usize = 256 * 1024;
const HEARTBEAT: Duration = Duration::from_secs(15);
const READ_TIMEOUT: Duration = Duration::from_secs(30);

struct Config {
    llm_key: String,
    endpoint: String,
    model: String,
    data_dir: PathBuf,
    host: String,
    port: u16,
}

impl Config {
    fn from_env() -> Result<Self, String> {
        let port = std::env::var("PORT")
            .ok()
            .map(|raw| raw.parse::<u16>().map_err(|_| format!("invalid PORT: {raw}")))
            .transpose()?
            .unwrap_or(8080);
        if port == 0 {
            return Err("PORT must be > 0".to_owned());
        }
        Ok(Self {
            llm_key: std::env::var("SOLARIS_LLM_KEY").unwrap_or_default(),
            endpoint: std::env::var("SOLARIS_ENDPOINT")
                .unwrap_or_else(|_| "https://api.openai.com/v1".to_owned()),
            model: std::env::var("SOLARIS_MODEL").unwrap_or_else(|_| "gpt-4o-mini".to_owned()),
            data_dir: std::env::var("SOLARIS_DATA_DIR")
                .map_or_else(|_| PathBuf::from(".solaris-data"), PathBuf::from),
            host: std::env::var("HOST").unwrap_or_else(|_| "127.0.0.1".to_owned()),
            port,
        })
    }
}

/// Assemble a minimal reference AgentServer with one `echo` tool and one unified `main` profile.
fn assemble_server(config: &Config) -> Result<AgentServer, Error> {
    let mut echo_opts = ToolOptions::new(
        "echo",
        "Echo back the provided text.",
        json!({
            "type": "object",
            "required": ["text"],
            "properties": {"text": {"type": "string"}},
        }),
        Arc::new(|args, _ctx| Box::pin(async move { Ok(json!({"echo": args["text"]})) })),
    );
    echo_opts.usage_prompt = Some("Use `echo` to test tool invocation.".to_owned());
    echo_opts.idempotent = Some(true);
    let echo_tool = define_tool(echo_opts)?;

    let mut main_opts = ProfileOptions::new(
        "main",
        "You are a concise Solaris Agent assistant.",
        format!("{PROVIDER_ID}/{}", config.model),
    );
    main_opts.tools = vec!["echo".to_owned()];
    main_opts.tool_scheduling = Some(ToolSchedulingOptions {
        max_concurrent_tools: Some(4),
        serial_tools: Vec::new(),
    });
    main_opts.human_interaction = Some(HumanInteractionOptions {
        allow_ask_user: true,
        ask_timeout_ms: Some(300_000),
        on_ask_timeout: Some("return_timeout_notice".to_owned()),
        approval_timeout_ms: Some(300_000),
        approval_policy: None,
    });
    let main_profile = define_profile(main_opts)?;

    let provider = json!({
        "id": PROVIDER_ID,
        "type": "chat-completions",
        "baseUrl": config.endpoint,
        "auth": {"scheme": "bearer", "credentialRef": CREDENTIAL_REF},
        "models": [{
            "id": config.model,
            "contextTokens": 128_000,
            "maxOutputTokens": 4_096,
        }],
    });

    let key = config.llm_key.clone();
    let mut opts = AgentServerOptions::new(&config.data_dir, vec![main_profile], vec![provider]);
    opts.registered_tools = vec![echo_tool];
    opts.resolve_credential = Some(Arc::new(move |_reference| {
        let k = key.clone();
        Box::pin(async move { Ok(k) })
    }));
    create_agent_server(opts)
}

struct Context {
    server: Arc<AgentServer>,
    handle: Handle,
}

impl Context {
    fn open(&self, session_id: &str) -> Result<Arc<Session>, Error> {
        self.handle.block_on(self.server.open_session(session_id))
    }
}

struct Request {
    method: String,
    path: String,
    body: Vec<u8>,
}

enum ReadFailure {
    Closed,
    Malformed,
    TooLarge,
}

fn read_request(stream: &TcpStream) -> Result<Request, ReadFailure> {
    let _ = stream.set_read_timeout(Some(READ_TIMEOUT));
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    if reader
        .read_line(&mut line)
        .map_err(|_| ReadFailure::Malformed)?
        == 0
    {
        return Err(ReadFailure::Closed);
    }
    let mut parts = line.trim_end().split(' ');
    let (Some(method), Some(target)) = (parts.next(), parts.next()) else {
        return Err(ReadFailure::Malformed);
    };
    let path = target.split('?').next().unwrap_or(target).to_owned();
    let method = method.to_owned();
    let mut length = 0usize;
    let mut _headers = BTreeMap::new();
    loop {
        let mut hline = String::new();
        if reader
            .read_line(&mut hline)
            .map_err(|_| ReadFailure::Malformed)?
            == 0
        {
            return Err(ReadFailure::Malformed);
        }
        let trimmed = hline.trim_end();
        if trimmed.is_empty() {
            break;
        }
        if let Some((k, v)) = trimmed.split_once(':') {
            if k.eq_ignore_ascii_case("content-length") {
                length = v.trim().parse::<usize>().map_err(|_| ReadFailure::Malformed)?;
            }
            _headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
        }
    }
    if length > MAX_BODY {
        return Err(ReadFailure::TooLarge);
    }
    let mut body = vec![0u8; length];
    reader
        .read_exact(&mut body)
        .map_err(|_| ReadFailure::Malformed)?;
    Ok(Request { method, path, body })
}

fn status_reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        202 => "Accepted",
        204 => "No Content",
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        408 => "Request Timeout",
        409 => "Conflict",
        413 => "Content Too Large",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        _ => "Error",
    }
}

fn write_json(stream: &TcpStream, status: u16, body: &Value) {
    let raw = serde_json::to_vec(body)
        .unwrap_or_else(|_| b"{\"error\":{\"code\":\"internal-error\"}}".to_vec());
    let head = format!(
        "HTTP/1.1 {status} {}\r\nContent-Type: application/json; charset=utf-8\r\nCache-Control: no-store\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
        status_reason(status),
        raw.len()
    );
    let mut s = stream;
    let _ = s.write_all(head.as_bytes());
    let _ = s.write_all(&raw);
    let _ = s.flush();
}

fn write_error(stream: &TcpStream, err: &Error) {
    let mut obj = json!({"code": err.code});
    if let Some(ref d) = err.details {
        obj["details"] = d.clone();
    }
    write_json(stream, err.status, &json!({"error": obj}));
}

fn parse_body(req: &Request) -> Result<Value, Error> {
    if req.body.is_empty() {
        return Ok(json!({}));
    }
    serde_json::from_slice(&req.body).map_err(|_| Error::new("invalid-json", 400))
}

fn stream_events(stream: &TcpStream, ctx: &Context, session_id: &str) -> Result<(), Error> {
    let sess = ctx.open(session_id)?;
    let mut watch = sess.watch(None)?;
    let head = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n";
    let mut s = stream;
    if s.write_all(head.as_bytes()).is_err() || s.flush().is_err() {
        return Ok(());
    }
    loop {
        let step = ctx.handle.block_on(async {
            tokio::select! {
                ev = watch.next() => Some(ev),
                _ = tokio::time::sleep(HEARTBEAT) => None,
            }
        });
        match step {
            None => {
                if s.write_all(b": heartbeat\n\n").is_err() || s.flush().is_err() {
                    break;
                }
            }
            Some(None) => break,
            Some(Some(Ok(ev))) => {
                let line = format!("data: {}\n\n", ev);
                if s.write_all(line.as_bytes()).is_err() || s.flush().is_err() {
                    break;
                }
            }
            Some(Some(Err(err))) => {
                let payload = json!({
                    "type": "error",
                    "code": err.code,
                    "status": err.status,
                    "details": err.details,
                });
                let line = format!("data: {}\n\n", payload);
                let _ = s.write_all(line.as_bytes());
                let _ = s.flush();
                break;
            }
        }
    }
    Ok(())
}

fn handle_connection(stream: TcpStream, ctx: Arc<Context>) {
    let req = match read_request(&stream) {
        Ok(r) => r,
        Err(ReadFailure::Closed) => return,
        Err(ReadFailure::Malformed) => {
            write_error(&stream, &Error::new("invalid-request", 400));
            return;
        }
        Err(ReadFailure::TooLarge) => {
            write_error(&stream, &Error::new("body-too-large", 413));
            return;
        }
    };
    let parts: Vec<&str> = req.path.split('/').filter(|p| !p.is_empty()).collect();
    let res: Result<Option<(u16, Value)>, Error> = match (req.method.as_str(), parts.as_slice()) {
        ("GET", ["sessions"]) => ctx
            .server
            .list_sessions()
            .map(|items| Some((200, json!({"sessions": items})))),
        ("POST", ["sessions"]) => parse_body(&req).and_then(|body| {
            let pid = body["profileId"].as_str().unwrap_or("main");
            let mut opts = CreateSessionOptions::new(pid);
            opts.session_id = body["sessionId"].as_str().map(str::to_owned);
            if !body["metadata"].is_null() {
                opts.metadata = Some(body["metadata"].clone());
            }
            let sess = ctx.handle.block_on(ctx.server.create_session(opts))?;
            Ok(Some((201, sess.view()?)))
        }),
        ("GET", ["sessions", sid]) => ctx.open(sid).and_then(|s| Ok(Some((200, s.view()?)))),
        ("DELETE", ["sessions", sid]) => ctx
            .handle
            .block_on(ctx.server.delete_session(sid))
            .map(|()| Some((204, Value::Null))),
        ("POST", ["sessions", sid, "directives"]) => parse_body(&req).and_then(|body| {
            let sess = ctx.open(sid)?;
            let control = body["control"]
                .as_str()
                .ok_or_else(|| Error::new("invalid-directive", 400))?;
            let behaviors = body["behaviors"].as_array().cloned().unwrap_or_default();
            let mut opts = DirectiveOptions::new();
            opts.conversation_id = body["conversationId"].as_str().map(str::to_owned);
            opts.request_id = body["requestId"].as_str().map(str::to_owned);
            opts.cancel_running_tools = body["cancelRunningTools"].as_bool().unwrap_or(false);
            if let Some(cc) = body["cascadeChildren"].as_bool() {
                opts.cascade_children = cc;
            }
            opts.reclaim_queued_inputs = body["reclaimQueuedInputs"].as_bool();
            let out = ctx
                .handle
                .block_on(sess.directive(control, behaviors, opts))?;
            Ok(Some((202, out)))
        }),
        ("GET", ["sessions", sid, "interactions"]) => ctx.open(sid).and_then(|s| {
            let items = s.interactions().list_pending(None)?;
            Ok(Some((200, json!({"interactions": items}))))
        }),
        ("POST", ["sessions", sid, "interactions", iid]) => parse_body(&req).and_then(|body| {
            let sess = ctx.open(sid)?;
            let out = ctx.handle.block_on(sess.interactions().resolve(iid, body))?;
            Ok(Some((200, out)))
        }),
        ("GET", ["sessions", sid, "usage"]) => ctx
            .open(sid)
            .and_then(|s| Ok(Some((200, s.usage(None, None)?)))),
        ("GET", ["sessions", sid, "events"]) => stream_events(&stream, &ctx, sid).map(|()| None),
        _ => Err(Error::new("not-found", 404)),
    };

    match res {
        Ok(Some((204, _))) => {
            let mut s = &stream;
            let _ = s.write_all(b"HTTP/1.1 204 No Content\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n");
            let _ = s.flush();
        }
        Ok(Some((status, body))) => write_json(&stream, status, &body),
        Ok(None) => {}
        Err(err) => write_error(&stream, &err),
    }
}

fn main() -> ExitCode {
    let config = match Config::from_env() {
        Ok(c) => c,
        Err(msg) => {
            eprintln!("config error: {msg}");
            return ExitCode::FAILURE;
        }
    };
    let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
    let server = match assemble_server(&config) {
        Ok(s) => Arc::new(s),
        Err(err) => {
            eprintln!("failed to assemble server: {}", err.code);
            return ExitCode::FAILURE;
        }
    };

    // Recover any persisted sessions on startup before accepting HTTP traffic.
    rt.block_on(async {
        if let Ok(items) = server.list_sessions() {
            for sid in items {
                if let Ok(sess) = server.open_session(&sid).await
                    && let Err(e) = sess.recover().await
                {
                    eprintln!("recover {sid}: {}", e.code);
                }
            }
        }
    });

    let addr = format!("{}:{}", config.host, config.port);
    let listener = match TcpListener::bind(&addr) {
        Ok(l) => l,
        Err(err) => {
            eprintln!("bind {addr}: {err}");
            return ExitCode::FAILURE;
        }
    };
    eprintln!("solaris-agent reference HTTP server listening on http://{addr}");
    let ctx = Arc::new(Context {
        server,
        handle: rt.handle().clone(),
    });
    for incoming in listener.incoming() {
        if let Ok(stream) = incoming {
            let c = Arc::clone(&ctx);
            std::thread::spawn(move || handle_connection(stream, c));
        }
    }
    ExitCode::SUCCESS
}
