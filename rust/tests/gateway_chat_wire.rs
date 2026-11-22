//! 通过默认 Chat Completions 向本地网关发送已校验的 Provider 配置。

use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::TcpListener;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Decision, GenerationChannel, ServerOptions, define_generation_channel,
};

const TIMEOUT: Duration = Duration::from_secs(10);
const SECRET: &str = "fixture+raw=key";

struct Request {
    line: String,
    headers: Vec<(String, String)>,
    body: Value,
}

impl Request {
    fn header_values(&self, name: &str) -> Vec<&str> {
        self.headers
            .iter()
            .filter(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
            .collect()
    }
}

fn serve(listener: &TcpListener, reply: &str) -> Request {
    let deadline = Instant::now() + TIMEOUT;
    let mut socket = loop {
        match listener.accept() {
            Ok((socket, _)) => break socket,
            Err(error) if error.kind() == ErrorKind::WouldBlock => {
                assert!(
                    Instant::now() < deadline,
                    "gateway did not receive a request"
                );
                thread::sleep(Duration::from_millis(5));
            }
            Err(error) => panic!("gateway accept failed: {error}"),
        }
    };
    socket.set_nonblocking(false).unwrap();
    socket.set_read_timeout(Some(TIMEOUT)).unwrap();
    socket.set_write_timeout(Some(TIMEOUT)).unwrap();

    let mut reader = BufReader::new(&mut socket);
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    let mut request = Request {
        line: line.trim_end().to_owned(),
        headers: Vec::new(),
        body: Value::Null,
    };
    loop {
        line.clear();
        assert_ne!(
            reader.read_line(&mut line).unwrap(),
            0,
            "incomplete HTTP headers"
        );
        if line == "\r\n" {
            break;
        }
        let (name, value) = line.split_once(':').unwrap();
        request
            .headers
            .push((name.to_owned(), value.trim().to_owned()));
    }
    let length = request.header_values("content-length")[0].parse().unwrap();
    let mut body = vec![0; length];
    reader.read_exact(&mut body).unwrap();
    request.body = serde_json::from_slice(&body).unwrap();
    socket.write_all(reply.as_bytes()).unwrap();
    request
}

fn sse_response() -> String {
    let body = concat!(
        "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"gateway answer\"},\"finish_reason\":\"stop\"}]}\n\n",
        "data: [DONE]\n\n",
    );
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len(),
    )
}

fn provider() -> Value {
    json!({
        "id": "gateway",
        "type": "chat-completions",
        "auth": {"scheme": "x-api-key", "credentialRef": "gateway-key"},
        "outputLimitField": "max_tokens",
        "models": [{"id": "text", "wireModelId": "gateway-text", "contextTokens": 8192, "maxOutputTokens": 512}],
    })
}

async fn run_gateway(listener: TcpListener, provider: Value, reply: String) -> (Value, Request) {
    let directory = tempfile::tempdir().unwrap();
    let server = AgentServer::create(ServerOptions {
        data_dir: directory.path().into(),
        channels: vec![
            define_generation_channel(GenerationChannel {
                name: "gen".into(),
                version: "1".into(),
                model: "gateway/text".into(),
                instructions: "Answer briefly.".into(),
                ..Default::default()
            })
            .unwrap()
            .into(),
        ],
        providers: vec![provider],
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(|_, reference| {
            assert_eq!(reference, "gateway-key");
            Ok(SECRET.into())
        }),
        protocol: None,
        registered_tools: vec![],
        mcp_sources: vec![],
    })
    .unwrap();
    let session = server
        .create_session(
            "gen",
            &uuid::Uuid::new_v4().to_string(),
            json!({"namespace":"test","id":"alice"}),
            None,
        )
        .await
        .unwrap();
    listener.set_nonblocking(true).unwrap();
    let worker = thread::spawn(move || {
        let request = serve(&listener, &reply);
        (listener, request)
    });
    let submission = session.submit("r1", "hello").unwrap();
    let outcome = tokio::time::timeout(TIMEOUT, submission.wait()).await;
    server.close().await;
    let (listener, request) = worker.join().unwrap();
    assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
    (outcome.expect("submission did not settle"), request)
}

#[tokio::test]
async fn exact_gateway_posts_encoded_query_tenant_and_custom_raw_key() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let path = "/deployments/east%2Fwest/run";
    let mut provider = provider();
    provider["endpoint"] = json!({
        "url": format!("http://{}{path}", listener.local_addr().unwrap()),
        "query": {"api-version": "2026-01-01", "scope &+ 地区": "A & B+东"},
        "headers": {"X-Tenant": "example-tenant"},
    });
    provider["auth"]["header"] = json!("Api-Key");

    let (outcome, request) = run_gateway(listener, provider, sse_response()).await;
    let mut request_line = request.line.split_whitespace();
    assert_eq!(request_line.next(), Some("POST"));
    let (wire_path, wire_query) = request_line.next().unwrap().split_once('?').unwrap();
    assert_eq!(wire_path, path);
    let mut decoded: Vec<_> = url::form_urlencoded::parse(wire_query.as_bytes())
        .into_owned()
        .collect();
    decoded.sort_unstable();
    assert_eq!(
        decoded,
        [
            ("api-version".to_owned(), "2026-01-01".to_owned()),
            ("scope &+ 地区".to_owned(), "A & B+东".to_owned())
        ]
    );
    assert_eq!(request.header_values("x-tenant"), ["example-tenant"]);
    assert_eq!(request.header_values("api-key"), [SECRET]);
    assert!(request.header_values("x-api-key").is_empty());
    assert!(request.header_values("authorization").is_empty());
    assert_eq!(request.header_values("content-type"), ["application/json"]);
    assert_eq!(request.header_values("accept"), ["text/event-stream"]);
    assert_eq!(request.body["model"], "gateway-text");
    assert_eq!(request.body["max_tokens"], 512);
    assert_eq!(request.body["stream"], true);
    assert_eq!(outcome["status"], "completed");
    assert_eq!(outcome["output"], "gateway answer");
}

#[tokio::test]
async fn base_url_keeps_the_chat_suffix_and_default_raw_key() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut provider = provider();
    provider["baseUrl"] = json!(format!(
        "http://{}/prefix/v1",
        listener.local_addr().unwrap()
    ));
    provider["endpoint"] = json!({"query": {}, "headers": {"X-Tenant": "example-tenant"}});

    let (outcome, request) = run_gateway(listener, provider, sse_response()).await;
    assert_eq!(request.line, "POST /prefix/v1/chat/completions HTTP/1.1");
    assert_eq!(request.header_values("x-tenant"), ["example-tenant"]);
    assert_eq!(request.header_values("x-api-key"), [SECRET]);
    assert!(request.header_values("authorization").is_empty());
    assert_eq!(outcome["status"], "completed");
    assert_eq!(outcome["output"], "gateway answer");
}

#[tokio::test]
async fn configured_gateway_does_not_follow_redirects() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut provider = provider();
    provider["endpoint"] =
        json!({"url": format!("http://{}/gateway", listener.local_addr().unwrap())});
    provider["auth"]["header"] = json!("Api-Key");
    let reply = "HTTP/1.1 307 Temporary Redirect\r\nLocation: /other\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";

    let (outcome, request) = run_gateway(listener, provider, reply.into()).await;
    assert_eq!(request.line, "POST /gateway HTTP/1.1");
    assert_eq!(request.header_values("api-key"), [SECRET]);
    assert_eq!(outcome["status"], "failed");
    assert_eq!(outcome["code"], "invalid-request");
}
