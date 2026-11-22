//! 默认 Chat Completions 的语义正文与传输流各自有界。
//!
//! 经真实 `AgentServer`（不注入协议替身）驱动本地 SSE。大正文的业务 output 只记字节数，
//! 完整正文从已采用的 response 读回，避免 1 MiB 日志行上限把合法输出挡在协议之外。
//! 基准是 `python/tests/test_output_stream_limits.py`。

use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Decision, Error, GenerationChannel, ReadOutput, ServerOptions,
    define_generation_channel,
};

const MIB: usize = 1024 * 1024;

struct Observed {
    outcome: Value,
    attempt: Value,
    response: Option<Value>,
}

fn sse(payload: Value) -> String {
    format!("data: {}\n\n", serde_json::to_string(&payload).unwrap())
}

fn content(text: &str, finish: Option<&str>) -> String {
    let reason = match finish {
        Some(reason) => json!(reason),
        None => Value::Null,
    };
    sse(json!({"choices":[{"index":0,"delta":{"content":text},"finish_reason":reason}]}))
}

fn reasoning(text: &str) -> String {
    sse(json!({"choices":[{"index":0,"delta":{"reasoning_content":text},"finish_reason":null}]}))
}

fn tool_arguments(text: &str, finish: Option<&str>) -> String {
    let reason = match finish {
        Some(reason) => json!(reason),
        None => Value::Null,
    };
    sse(json!({
        "choices": [{
            "index": 0,
            "delta": {"tool_calls": [{
                "index": 0,
                "id": "call-1",
                "function": {"name": "lookup", "arguments": text}
            }]},
            "finish_reason": reason
        }]
    }))
}

fn contents(text: &str, finish_last: bool) -> String {
    let mut parts = Vec::new();
    let mut start = 0;
    while start < text.len() {
        let mut end = (start + 200_000).min(text.len());
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        parts.push(&text[start..end]);
        start = end;
    }
    if parts.is_empty() {
        parts.push("");
    }
    let mut frames = String::new();
    for (index, part) in parts.iter().enumerate() {
        let last = finish_last && index + 1 == parts.len();
        frames.push_str(&content(part, if last { Some("stop") } else { None }));
    }
    frames
}

fn usage_frame() -> String {
    sse(json!({"choices":[],"usage":{"prompt_tokens":9,"completion_tokens":4}}))
}

fn finish(reason: &str) -> String {
    sse(json!({"choices":[{"index":0,"delta":{},"finish_reason":reason}]}))
}

fn done() -> String {
    "data: [DONE]\n\n".to_owned()
}

fn padding(nbytes: usize) -> String {
    let mut frame = String::with_capacity(nbytes + 2);
    frame.push(':');
    frame.extend(std::iter::repeat_n('x', nbytes - 1));
    frame.push_str("\n\n");
    frame
}

fn provider(base: &str, models: Value) -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": base,
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": models,
    })
}

fn one_model(max_output: u64, context: u64, stream_byte_limit: Option<u64>) -> Value {
    let mut model = json!({"id":"text","contextTokens":context,"maxOutputTokens":max_output});
    if let Some(limit) = stream_byte_limit {
        model["streamByteLimit"] = json!(limit);
    }
    json!([model])
}

struct Endpoint {
    base: String,
    worker: Option<thread::JoinHandle<()>>,
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn serve(body: String) -> Endpoint {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    listener.set_nonblocking(true).unwrap();
    let worker = thread::spawn(move || {
        let started = Instant::now();
        let socket = loop {
            match listener.accept() {
                Ok((socket, _)) => break socket,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    if started.elapsed() > Duration::from_secs(60) {
                        return;
                    }
                    thread::sleep(Duration::from_millis(10));
                }
                Err(_) => return,
            }
        };
        let mut socket = socket;
        let _ = socket.set_nonblocking(false);
        let _ = socket.set_read_timeout(Some(Duration::from_secs(30)));
        let _ = socket.set_write_timeout(Some(Duration::from_secs(60)));
        read_request(&mut socket);
        let header = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        let _ = socket.write_all(header.as_bytes());
        let _ = socket.write_all(body.as_bytes());
    });
    Endpoint {
        base,
        worker: Some(worker),
    }
}

fn read_request(socket: &mut std::net::TcpStream) {
    let mut bytes = Vec::new();
    let (header_end, length) = loop {
        let mut buffer = [0u8; 8192];
        let count = match socket.read(&mut buffer) {
            Ok(0) | Err(_) => return,
            Ok(count) => count,
        };
        bytes.extend_from_slice(&buffer[..count]);
        if let Some(end) = bytes.windows(4).position(|window| window == b"\r\n\r\n") {
            let headers = std::str::from_utf8(&bytes[..end]).unwrap_or("");
            let length = headers
                .lines()
                .find_map(|line| {
                    let (key, value) = line.split_once(':')?;
                    key.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().ok())?
                })
                .unwrap_or(0);
            break (end + 4, length);
        }
    };
    while bytes.len() < header_end + length {
        let mut buffer = [0u8; 8192];
        let count = match socket.read(&mut buffer) {
            Ok(0) | Err(_) => return,
            Ok(count) => count,
        };
        bytes.extend_from_slice(&buffer[..count]);
    }
}

fn byte_count() -> ReadOutput {
    Arc::new(|text: &str, _: &Value| Ok(json!({"bytes": text.len()})))
}

async fn drive(body: String, models: Value, channel_model: &str, measure: bool) -> Observed {
    let endpoint = serve(body);
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let server = AgentServer::create(ServerOptions {
        data_dir: directory.path().into(),
        channels: vec![
            define_generation_channel(GenerationChannel {
                name: "gen".into(),
                version: "1".into(),
                model: channel_model.into(),
                instructions: "Answer".into(),
                read_output: measure.then(byte_count),
                ..Default::default()
            })
            .unwrap()
            .into(),
        ],
        providers: vec![provider(&endpoint.base, models)],
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: None,
        registered_tools: vec![],
        mcp_sources: vec![],
    })
    .unwrap();
    let session = server
        .create_session("gen", &id, json!({"namespace":"test","id":"alice"}), None)
        .await
        .unwrap();
    let outcome = session.submit("r1", "hello").unwrap().wait().await;
    let attempt = terminal_attempt(directory.path(), "gen", &id);
    let response = attempt["responseRef"].as_str().map(|reference| {
        session
            .response(reference)
            .unwrap_or_else(|error| panic!("response {reference}: {error}"))
    });
    server.close().await;
    Observed {
        outcome,
        attempt,
        response,
    }
}

fn terminal_attempt(dir: &Path, channel: &str, session_id: &str) -> Value {
    let path = dir.join(channel).join(format!("{session_id}.jsonl"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path:?}: {error}"));
    let mut found = None;
    for line in text.lines() {
        let row: Value = serde_json::from_str(line).unwrap();
        for change in row["changes"].as_array().unwrap() {
            let id = change["id"].as_str().unwrap_or_default();
            if id.starts_with("attempt:") && change["value"]["status"] != "pending" {
                found = Some(change["value"].clone());
            }
        }
    }
    found.expect("terminal attempt")
}

struct Held {
    _dir: tempfile::TempDir,
    server: AgentServer,
}

fn assemble(models: Value) -> Result<Held, Error> {
    let directory = tempfile::tempdir().unwrap();
    let server = AgentServer::create(ServerOptions {
        data_dir: directory.path().into(),
        channels: vec![
            define_generation_channel(GenerationChannel {
                name: "gen".into(),
                version: "1".into(),
                model: "prov/text".into(),
                instructions: "Answer".into(),
                ..Default::default()
            })
            .unwrap()
            .into(),
        ],
        providers: vec![provider("https://api.example.test/v1", models)],
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: None,
        registered_tools: vec![],
        mcp_sources: vec![],
    })?;
    Ok(Held {
        _dir: directory,
        server,
    })
}

fn text_of(observed: &Observed) -> String {
    observed.response.as_ref().expect("adopted response")["text"]
        .as_str()
        .unwrap()
        .to_owned()
}

#[tokio::test]
async fn framed_stream_under_both_ceilings_completes() {
    let text = "a".repeat(20_000);
    let head = format!(
        "{}{}{}{}",
        usage_frame(),
        contents(&text, false),
        finish("stop"),
        done()
    );
    let pad = padding(8192);
    let copies = (2_500_000 - head.len()) / pad.len();
    let body = format!("{head}{}", pad.repeat(copies));
    assert!(body.len() > 512 * 1024);
    assert!(body.len() < 8 * MIB);
    let observed = drive(body, one_model(8192, 1_000_000, None), "prov/text", false).await;
    assert_eq!(observed.outcome["status"], "completed");
    assert_eq!(observed.outcome["output"], text);
    assert_eq!(observed.attempt["usage"], json!({"input": 9, "output": 4}));
}

#[tokio::test]
async fn three_hundred_kilobytes_and_exact_floor_stay_inside_the_semantic_limit() {
    let text = "x".repeat(300_000);
    let observed = drive(
        format!("{}{}", contents(&text, true), done()),
        one_model(8192, 1_000_000, None),
        "prov/text",
        true,
    )
    .await;
    assert_eq!(observed.outcome["output"]["bytes"], 300_000);
    assert_eq!(text_of(&observed), text);

    let exact = "y".repeat(MIB);
    let observed = drive(
        format!("{}{}{}", usage_frame(), contents(&exact, true), done()),
        one_model(8192, 1_000_000, None),
        "prov/text",
        true,
    )
    .await;
    assert_eq!(observed.outcome["output"]["bytes"], MIB);
    assert_eq!(text_of(&observed).len(), MIB);
}

#[tokio::test]
async fn semantic_overflow_is_output_too_large_and_keeps_usage() {
    let observed = drive(
        format!("{}{}", usage_frame(), contents(&"a".repeat(MIB + 1), false)),
        one_model(8192, 1_000_000, None),
        "prov/text",
        false,
    )
    .await;
    assert_eq!(
        observed.outcome,
        json!({"status":"failed","code":"model-output-too-large","retryable":false})
    );
    assert_eq!(observed.attempt["status"], "failed");
    assert_eq!(
        observed.attempt["error"],
        json!({"code":"model-output-too-large"})
    );
    assert_eq!(observed.attempt["usage"], json!({"input": 9, "output": 4}));
}

#[tokio::test]
async fn semantic_budget_counts_utf8_bytes() {
    let under = "汉".repeat(349_525);
    let over = "汉".repeat(349_526);
    assert_eq!(under.len(), MIB - 1);
    assert!(over.len() > MIB);
    let observed = drive(
        format!("{}{}", contents(&under, true), done()),
        one_model(8192, 1_000_000, None),
        "prov/text",
        true,
    )
    .await;
    assert_eq!(text_of(&observed), under);
    let observed = drive(
        contents(&over, false),
        one_model(8192, 1_000_000, None),
        "prov/text",
        false,
    )
    .await;
    assert_eq!(observed.outcome["code"], "model-output-too-large");
}

#[tokio::test]
async fn transport_overflow_is_stream_too_large_and_keeps_usage() {
    let body = format!(
        "{}{}{}",
        usage_frame(),
        content("ok", None),
        padding(MIB).repeat(9)
    );
    assert!(body.len() > 8 * MIB);
    let observed = drive(body, one_model(8192, 1_000_000, None), "prov/text", false).await;
    assert_eq!(
        observed.outcome,
        json!({"status":"failed","code":"model-stream-too-large","retryable":false})
    );
    assert_ne!(observed.outcome["code"], "model-output-too-large");
    assert_eq!(observed.attempt["usage"], json!({"input": 9, "output": 4}));
}

#[tokio::test]
async fn token_scale_and_stream_byte_limit_override() {
    let exact = "a".repeat(1_200_000);
    let observed = drive(
        format!("{}{}", contents(&exact, true), done()),
        one_model(300_000, 1_000_000, None),
        "prov/text",
        true,
    )
    .await;
    assert_eq!(text_of(&observed).len(), 1_200_000);

    let observed = drive(
        contents(&"a".repeat(1_200_001), false),
        one_model(300_000, 1_000_000, None),
        "prov/text",
        false,
    )
    .await;
    assert_eq!(observed.outcome["code"], "model-output-too-large");

    let wide = format!(
        "{}{}{}{}{}",
        usage_frame(),
        content("ok", None),
        padding(MIB).repeat(9),
        finish("stop"),
        done()
    );
    assert!(wide.len() > 8 * MIB);
    assert!(wide.len() < 9_600_000);
    let observed = drive(
        wide,
        one_model(300_000, 1_000_000, None),
        "prov/text",
        false,
    )
    .await;
    assert_eq!(observed.outcome["output"], "ok");

    let tight = format!(
        "{}{}{}",
        usage_frame(),
        content("ok", None),
        padding(MIB).repeat(6)
    );
    let observed = drive(
        tight.clone(),
        one_model(300_000, 1_000_000, Some(5_000_000)),
        "prov/text",
        false,
    )
    .await;
    assert_eq!(observed.outcome["code"], "model-stream-too-large");
    assert_eq!(observed.attempt["usage"], json!({"input": 9, "output": 4}));

    let held = format!("{tight}{}{}", finish("stop"), done());
    assert!(held.len() < 9_600_000);
    let observed = drive(
        held,
        one_model(300_000, 1_000_000, None),
        "prov/text",
        false,
    )
    .await;
    assert_eq!(observed.outcome["output"], "ok");

    let huge = format!(
        "{}{}{}{}{}",
        usage_frame(),
        content("ok", None),
        padding(MIB).repeat(10),
        finish("stop"),
        done()
    );
    assert!(huge.len() > 9_600_000);
    let observed = drive(
        huge.clone(),
        one_model(300_000, 1_000_000, None),
        "prov/text",
        false,
    )
    .await;
    assert_eq!(observed.outcome["code"], "model-stream-too-large");
    let observed = drive(
        huge,
        one_model(300_000, 1_000_000, Some(12 * MIB as u64)),
        "prov/text",
        false,
    )
    .await;
    assert_eq!(observed.outcome["output"], "ok");
}

#[tokio::test]
async fn single_frame_over_one_mibibyte_is_stream_too_large() {
    let observed = drive(
        format!("{}{}{}", padding(MIB), content("ok", Some("stop")), done()),
        one_model(8192, 1_000_000, None),
        "prov/text",
        false,
    )
    .await;
    assert_eq!(observed.outcome["output"], "ok");

    let observed = drive(
        format!(
            "{}{}{}",
            padding(MIB + 1),
            content("ok", Some("stop")),
            done()
        ),
        one_model(8192, 1_000_000, None),
        "prov/text",
        false,
    )
    .await;
    assert_eq!(observed.outcome["code"], "model-stream-too-large");
}

#[tokio::test]
async fn reasoning_and_tool_arguments_share_the_semantic_budget() {
    let observed = drive(
        format!(
            "{}{}{}{}",
            contents(&"a".repeat(400_000), false),
            reasoning(&"b".repeat(400_000)),
            finish("stop"),
            done()
        ),
        one_model(8192, 1_000_000, None),
        "prov/text",
        true,
    )
    .await;
    assert_eq!(text_of(&observed), "a".repeat(400_000));
    let response = observed.response.expect("adopted response");
    let reasoning_text: String = response["blocks"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|block| block["type"] == "reasoning")
        .map(|block| block["text"].as_str().unwrap())
        .collect();
    assert_eq!(reasoning_text, "b".repeat(400_000));

    let observed = drive(
        format!(
            "{}{}",
            contents(&"a".repeat(600_000), false),
            reasoning(&"b".repeat(500_000))
        ),
        one_model(8192, 1_000_000, None),
        "prov/text",
        false,
    )
    .await;
    assert_eq!(observed.outcome["code"], "model-output-too-large");

    let observed = drive(
        format!(
            "{}{}",
            contents(&"a".repeat(600_000), false),
            tool_arguments(&"c".repeat(500_000), None)
        ),
        one_model(8192, 1_000_000, None),
        "prov/text",
        false,
    )
    .await;
    assert_eq!(observed.outcome["code"], "model-output-too-large");
}

#[tokio::test]
async fn ceilings_follow_the_matching_wire_model() {
    let models = json!([
        {
            "id": "text",
            "wireModelId": "other",
            "contextTokens": 1_000_000,
            "maxOutputTokens": 8192,
            "streamByteLimit": 1024
        },
        {"id": "wire-a", "contextTokens": 1_000_000, "maxOutputTokens": 8192}
    ]);
    let body = format!("{}{}{}", padding(2048), content("ok", Some("stop")), done());
    let observed = drive(body.clone(), models.clone(), "prov/wire-a", false).await;
    assert_eq!(observed.outcome["output"], "ok");
    let observed = drive(body, models, "prov/text", false).await;
    assert_eq!(observed.outcome["code"], "model-stream-too-large");
}

#[tokio::test]
async fn stream_byte_limit_declaration_is_a_positive_integer_up_to_64_mib() {
    let cap = 64 * 1024 * 1024u64;
    for value in [1, cap] {
        let held = assemble(one_model(512, 8192, Some(value)))
            .unwrap_or_else(|error| panic!("accepted limit was refused: {error}"));
        held.server.close().await;
    }
    let held = assemble(one_model(512, 8192, None))
        .unwrap_or_else(|error| panic!("omitted limit was refused: {error}"));
    held.server.close().await;

    let models = |value: Value| {
        json!([{
            "id": "text",
            "contextTokens": 8192,
            "maxOutputTokens": 512,
            "streamByteLimit": value
        }])
    };
    for value in [
        json!(0),
        json!(-1),
        json!(true),
        json!(1.5),
        json!("1024"),
        json!(cap + 1),
    ] {
        match assemble(models(value.clone())) {
            Err(error) => {
                assert_eq!(error.code, "invalid-model", "{value}");
                assert_eq!(error.status, 400, "{value}");
            }
            Ok(held) => {
                held.server.close().await;
                panic!("declaration must be refused for {value}");
            }
        }
    }
}

/// 两个目录别名共用 wire 名、流上限不同。顺序对调后各自仍用自己的上限，
/// 发出的 wire `model` 仍是共享名。
#[tokio::test]
async fn shared_wire_aliases_keep_their_own_stream_limits_in_either_order() {
    let tight = json!({
        "id": "tight",
        "wireModelId": "shared",
        "contextTokens": 1_000_000,
        "maxOutputTokens": 8192,
        "streamByteLimit": 1024
    });
    let wide = json!({
        "id": "wide",
        "wireModelId": "shared",
        "contextTokens": 2_000_000,
        "maxOutputTokens": 300_000,
        "streamByteLimit": 1_048_576
    });
    let body = format!(
        "{}{}{}{}",
        usage_frame(),
        padding(2048),
        content("ok", Some("stop")),
        done()
    );
    for models in [json!([tight.clone(), wide.clone()]), json!([wide, tight])] {
        let endpoint = serve_recording(body.clone(), 2);
        let directory = tempfile::tempdir().unwrap();
        let server = AgentServer::create(ServerOptions {
            data_dir: directory.path().into(),
            channels: vec![
                define_generation_channel(GenerationChannel {
                    name: "tight".into(),
                    version: "1".into(),
                    model: "prov/tight".into(),
                    instructions: "Answer".into(),
                    ..Default::default()
                })
                .unwrap()
                .into(),
                define_generation_channel(GenerationChannel {
                    name: "wide".into(),
                    version: "1".into(),
                    model: "prov/wide".into(),
                    instructions: "Answer".into(),
                    ..Default::default()
                })
                .unwrap()
                .into(),
            ],
            providers: vec![provider(&endpoint.base, models)],
            authorize: Arc::new(|_| Decision::Allow),
            resolve_credential: Arc::new(|_, _| Ok("secret".into())),
            protocol: None,
            registered_tools: vec![],
            mcp_sources: vec![],
        })
        .unwrap();
        let principal = json!({"namespace": "test", "id": "alice"});
        let tight_id = uuid::Uuid::new_v4().to_string();
        let wide_id = uuid::Uuid::new_v4().to_string();
        let tight_session = server
            .create_session("tight", &tight_id, principal.clone(), None)
            .await
            .unwrap();
        let tight_outcome = tight_session.submit("r1", "hello").unwrap().wait().await;
        let wide_session = server
            .create_session("wide", &wide_id, principal, None)
            .await
            .unwrap();
        let wide_outcome = wide_session.submit("r1", "hello").unwrap().wait().await;
        server.close().await;
        assert_eq!(
            tight_outcome,
            json!({"status":"failed","code":"model-stream-too-large","retryable":false})
        );
        assert_eq!(wide_outcome["status"], "completed");
        assert_eq!(wide_outcome["output"], "ok");
        assert_eq!(
            endpoint.finish(),
            ["shared".to_owned(), "shared".to_owned()]
        );
    }
}

struct Recording {
    base: String,
    models_slot: Arc<std::sync::Mutex<Option<Vec<String>>>>,
    worker: Option<thread::JoinHandle<()>>,
}

impl Recording {
    fn finish(mut self) -> Vec<String> {
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
        self.models_slot.lock().unwrap().clone().unwrap_or_default()
    }
}

impl Drop for Recording {
    fn drop(&mut self) {
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn serve_recording(body: String, slots: usize) -> Recording {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    listener.set_nonblocking(true).unwrap();
    let models_slot = Arc::new(std::sync::Mutex::new(None));
    let slot = Arc::clone(&models_slot);
    let worker = thread::spawn(move || {
        let mut models = Vec::new();
        let started = Instant::now();
        while models.len() < slots && started.elapsed() < Duration::from_secs(60) {
            match listener.accept() {
                Ok((mut socket, _)) => {
                    let _ = socket.set_nonblocking(false);
                    let _ = socket.set_read_timeout(Some(Duration::from_secs(30)));
                    let _ = socket.set_write_timeout(Some(Duration::from_secs(30)));
                    models.push(request_model(&mut socket));
                    let header = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = socket.write_all(header.as_bytes());
                    let _ = socket.write_all(body.as_bytes());
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(10));
                }
                Err(_) => break,
            }
        }
        *slot.lock().unwrap() = Some(models);
    });
    Recording {
        base,
        models_slot,
        worker: Some(worker),
    }
}

fn request_model(socket: &mut std::net::TcpStream) -> String {
    let mut bytes = Vec::new();
    let (header_end, length) = loop {
        let mut buffer = [0u8; 8192];
        let count = match socket.read(&mut buffer) {
            Ok(0) | Err(_) => return String::new(),
            Ok(count) => count,
        };
        bytes.extend_from_slice(&buffer[..count]);
        if let Some(end) = bytes.windows(4).position(|window| window == b"\r\n\r\n") {
            let headers = std::str::from_utf8(&bytes[..end]).unwrap_or("");
            let length = headers
                .lines()
                .find_map(|line| {
                    let (key, value) = line.split_once(':')?;
                    key.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().ok())?
                })
                .unwrap_or(0);
            break (end + 4, length);
        }
    };
    while bytes.len() < header_end + length {
        let mut buffer = [0u8; 8192];
        let count = match socket.read(&mut buffer) {
            Ok(0) | Err(_) => return String::new(),
            Ok(count) => count,
        };
        bytes.extend_from_slice(&buffer[..count]);
    }
    serde_json::from_slice::<Value>(&bytes[header_end..header_end + length])
        .ok()
        .and_then(|value| value["model"].as_str().map(str::to_owned))
        .unwrap_or_default()
}
