use futures_util::StreamExt;
use serde_json::json;
use solaris_agent::{ChatCompletions, Error, Protocol};
use std::time::Duration;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    task::JoinHandle,
};

fn request(url: &str) -> serde_json::Value {
    json!({
        "provider": {"baseUrl": url, "auth": {"scheme": "bearer"}},
        "payload": {
            "model": "test-model",
            "messages": [{"role": "user", "content": "hello"}],
            "maxOutputTokens": 20
        },
        "secret": "secret-value"
    })
}

async fn serve(status: u16, body_chunks: Vec<Vec<u8>>) -> (String, JoinHandle<usize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(stream);
        let mut line = Vec::new();
        reader.read_until(b'\n', &mut line).await.unwrap();
        assert_eq!(line, b"POST /v1/chat/completions HTTP/1.1\r\n");
        let mut headers = Vec::new();
        loop {
            line.clear();
            reader.read_until(b'\n', &mut line).await.unwrap();
            if line == b"\r\n" || line == b"\n" {
                break;
            }
            headers.extend_from_slice(&line);
        }
        assert!(headers.split(|byte| *byte == b'\n').any(|line| {
            line.split(|byte| *byte == b':')
                .next()
                .is_some_and(|name| name.eq_ignore_ascii_case(b"authorization"))
        }));
        let content_length = headers
            .split(|byte| *byte == b'\n')
            .find_map(|line| {
                let colon = line.iter().position(|byte| *byte == b':')?;
                let (name, value) = (&line[..colon], &line[colon + 1..]);
                name.eq_ignore_ascii_case(b"content-length")
                    .then(|| {
                        std::str::from_utf8(value)
                            .ok()?
                            .trim()
                            .parse::<usize>()
                            .ok()
                    })
                    .flatten()
            })
            .unwrap_or(0);
        let mut body = vec![0; content_length];
        reader.read_exact(&mut body).await.unwrap();
        let request_body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(request_body["stream"], true);
        assert_eq!(request_body["stream_options"]["include_usage"], true);
        let stream = reader.get_mut();
        let status_text = match status {
            200 => "OK",
            400 => "Bad Request",
            401 => "Unauthorized",
            429 => "Too Many Requests",
            _ => "Error",
        };
        let mut response = format!(
            "HTTP/1.1 {status} {status_text}\r\nContent-Type: {}\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
            if status == 200 {
                "text/event-stream"
            } else {
                "application/json"
            }
        );
        stream.write_all(response.as_bytes()).await.unwrap();
        for chunk in body_chunks {
            response.clear();
            response.push_str(&format!("{:X}\r\n", chunk.len()));
            stream.write_all(response.as_bytes()).await.unwrap();
            stream.write_all(&chunk).await.unwrap();
            stream.write_all(b"\r\n").await.unwrap();
            stream.flush().await.unwrap();
            tokio::task::yield_now().await;
        }
        stream.write_all(b"0\r\n\r\n").await.unwrap();
        stream.flush().await.unwrap();
        drop(reader);
        if tokio::time::timeout(Duration::from_millis(100), listener.accept())
            .await
            .is_ok_and(|accepted| accepted.is_ok())
        {
            2
        } else {
            1
        }
    });
    (format!("http://{address}/v1"), task)
}

async fn collect(url: &str) -> std::result::Result<Vec<serde_json::Value>, Error> {
    let mut stream = ChatCompletions::default().stream(request(url)).await?;
    let mut events = Vec::new();
    while let Some(event) = stream.next().await {
        events.push(event?);
    }
    Ok(events)
}

fn split_at(bytes: &[u8], positions: &[usize]) -> Vec<Vec<u8>> {
    let mut from = 0;
    let mut chunks = Vec::new();
    for to in positions
        .iter()
        .copied()
        .filter(|to| *to > 0 && *to < bytes.len())
    {
        if to > from {
            chunks.push(bytes[from..to].to_vec());
            from = to;
        }
    }
    chunks.push(bytes[from..].to_vec());
    chunks
}

#[tokio::test]
async fn usage_final_fields_follow_empty_choices_and_survive_an_incomplete_stream() {
    let body=b"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":100.0,\"prompt_tokens_details\":{\"cached_tokens\":90,\"cache_write_tokens\":5}}}\n\n";
    let (url, server) = serve(200, vec![body.to_vec()]).await;
    let mut stream = ChatCompletions.stream(request(&url)).await.unwrap();
    let event = stream.next().await.unwrap().unwrap();
    assert_eq!(
        event,
        json!({"type":"usage","usage":{"input":100,"cacheRead":90,"cacheWrite":5},"finalFields":["cacheRead","cacheWrite","input"]})
    );
    assert_eq!(event["usage"]["input"].as_u64(), Some(100));
    assert_eq!(
        stream.next().await.unwrap().unwrap_err().code,
        "incomplete-stream"
    );
    server.await.unwrap();
    let body=b"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":0}}\n\ndata: [DONE]\n\n";
    let (url, server) = serve(200, vec![body.to_vec()]).await;
    let events = collect(&url).await.unwrap();
    server.await.unwrap();
    assert!(events.iter().all(|event| event["finalFields"] == json!([])));
}

#[tokio::test]
async fn parses_chunked_utf8_crlf_tool_deltas_and_final_usage_with_one_post() {
    tokio::time::timeout(Duration::from_secs(3), async {
        let body = concat!(
            "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"你\",\"reasoning_content\":\"思\",\"tool_calls\":[{\"index\":0,\"id\":\"call-\",\"function\":{\"name\":\"lo\",\"arguments\":\"{\\\"x\\\":\"}}]},\"finish_reason\":null}]}\r\n\r\n",
            "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":4,\"completion_tokens\":2,\"prompt_tokens_details\":{\"cached_tokens\":1}}}\r\n\r\n",
            "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"1\",\"function\":{\"name\":\"okup\",\"arguments\":\"1}\"}}]},\"finish_reason\":\"tool_calls\"}]}\r\n\r\n",
            "data: [DONE]\r\n\r\n"
        )
        .as_bytes();
        let chinese = body.windows("你".len()).position(|window| window == "你".as_bytes()).unwrap();
        let crlf = body.windows(4).position(|window| window == b"\r\n\r\n").unwrap();
        let (url, server) = serve(
            200,
            split_at(body, &[chinese + 1, chinese + 2, crlf + 2, crlf + 4]),
        )
        .await;
        let events = collect(&url).await.unwrap();
        assert_eq!(server.await.unwrap(), 1);
        assert_eq!(events, vec![
            json!({"type":"delta","kind":"text","blockIndex":0,"text":"你"}),
            json!({"type":"delta","kind":"reasoning","blockIndex":1,"text":"思"}),
            json!({"type":"usage","usage":{"input":4,"output":2,"cacheRead":1},"finalFields":["cacheRead","input","output"]}),
            json!({"type":"result","text":"你","stop":"tools","blocks":[{"type":"text","text":"你"},{"type":"reasoning","text":"思"}],"toolCalls":[{"id":"call-1","name":"lookup","arguments":"{\"x\":1}"}],"usage":{"input":4,"output":2,"cacheRead":1},"finalFields":["cacheRead","input","output"]})
        ]);
    })
    .await
    .expect("protocol test timed out");
}

#[tokio::test]
async fn rejects_incomplete_done_repeated_finish_duplicate_tool_ids_and_invalid_json() {
    tokio::time::timeout(Duration::from_secs(3), async {
        let cases = [
            ("data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n", "incomplete-stream"),
            ("data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n", "invalid-stream"),
            ("data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"same\",\"function\":{\"name\":\"one\"}},{\"index\":1,\"id\":\"same\",\"function\":{\"name\":\"two\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\ndata: [DONE]\n\n", "invalid-stream"),
            ("data: {bad json}\n\ndata: [DONE]\n\n", "invalid-stream"),
        ];
        for (body, expected) in cases {
            let (url, server) = serve(200, vec![body.as_bytes().to_vec()]).await;
            let error = collect(&url).await.unwrap_err();
            assert_eq!(error.code, expected);
            assert_eq!(server.await.unwrap(), 1);
        }
    })
    .await
    .expect("protocol test timed out");
}

#[tokio::test]
async fn maps_provider_errors_safely_and_only_rate_limit_is_retryable() {
    tokio::time::timeout(Duration::from_secs(3), async {
        for (status, body, code, retryable) in [
            (
                400,
                r#"{"error":{"code":"context_overflow","message":"secret-value"}}"#,
                "context-overflow",
                false,
            ),
            (
                429,
                r#"{"error":{"code":"slow_down","message":"secret-value"}}"#,
                "rate-limit",
                true,
            ),
            (
                401,
                r#"{"error":{"code":"invalid_api_key","message":"secret-value"}}"#,
                "model-auth",
                false,
            ),
        ] {
            let (url, server) = serve(status, vec![body.as_bytes().to_vec()]).await;
            let error = ChatCompletions::default()
                .stream(request(&url))
                .await
                .err()
                .expect("provider status must be returned as an error");
            assert_eq!(error.code, code);
            assert_eq!(error.retryable, retryable);
            assert!(!error.code.contains("secret-value"));
            assert!(!error.to_string().contains("secret-value"));
            assert_eq!(server.await.unwrap(), 1);
        }
    })
    .await
    .expect("protocol test timed out");
}
