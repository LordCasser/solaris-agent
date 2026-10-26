use async_trait::async_trait;
use futures_util::StreamExt;
use serde_json::json;
use solaris_agent::{Handler, Protocol, define_generation_channel, protocol::ChatCompletions};
use std::sync::Arc;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
};

struct EmptyHandler;

#[async_trait]
impl Handler for EmptyHandler {}

async fn serve(body: Vec<u8>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(stream);
        let mut line = Vec::new();
        reader.read_until(b'\n', &mut line).await.unwrap();
        loop {
            line.clear();
            reader.read_until(b'\n', &mut line).await.unwrap();
            if line == b"\r\n" || line == b"\n" {
                break;
            }
        }
        let mut response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        ).into_bytes();
        response.extend(body);
        reader.get_mut().write_all(&response).await.unwrap();
    });
    format!("http://{address}/v1")
}

fn request(url: &str) -> serde_json::Value {
    json!({
        "endpoint": {"baseUrl": url, "auth": {"scheme": "bearer"}},
        "payload": {"model": "test", "messages": [], "maxOutputTokens": 20},
        "secret": "secret"
    })
}

#[test]
fn generation_rejects_even_an_empty_tool_configuration() {
    let config = json!({
        "name": "generate",
        "version": "1",
        "tools": [],
        "generate": {
            "model": {"endpoint": "model", "modelId": "test"},
            "instructions": "Generate",
            "sampling": {"maxOutputTokens": 20}
        }
    });
    let error = match define_generation_channel(config, Arc::new(EmptyHandler)) {
        Err(error) => error,
        Ok(_) => panic!("generation must reject a tools field even when empty"),
    };
    assert_eq!(error.code, "unsupported-configuration");
}

async fn error_for(body: Vec<u8>) -> solaris_agent::Error {
    let url = serve(body).await;
    let mut stream = ChatCompletions::default()
        .stream(request(&url))
        .await
        .unwrap();
    while let Some(event) = stream.next().await {
        if let Err(error) = event {
            return error;
        }
    }
    panic!("expected malformed UTF-8 to fail")
}

#[tokio::test]
async fn malformed_utf8_in_event_frame_is_retryable_transport_failure() {
    let error = error_for(vec![b'd', b'a', b't', b'a', b':', b' ', 0xff, b'\n', b'\n']).await;
    assert_eq!(error.code, "transport");
    assert!(error.retryable);
}

#[tokio::test]
async fn malformed_utf8_in_trailing_sse_bytes_is_retryable_transport_failure() {
    let mut body = b"data: [DONE]\n\ndata: ".to_vec();
    body.push(0xff);
    let error = error_for(body).await;
    assert_eq!(error.code, "transport");
    assert!(error.retryable);
}
