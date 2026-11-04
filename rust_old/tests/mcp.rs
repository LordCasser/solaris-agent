#![cfg(feature = "mcp")]

use std::time::{SystemTime, UNIX_EPOCH};

use axum::{Json, Router, http::StatusCode, response::IntoResponse, routing::post};
use serde_json::{Value, json};
use solaris_agent::{Tool, ToolContext, define_mcp_tool};
use tokio::net::TcpListener;

fn spec(url: String) -> Value {
    json!({
        "name":"lookup",
        "description":"look up",
        "parameters":{"type":"object","properties":{"key":{"type":"string"}},"required":["key"],"additionalProperties":false},
        "mcp":{"url":url,"tool":"remote_lookup"}
    })
}

#[tokio::test]
async fn rejects_invalid_urls_and_validates_arguments_against_the_declared_schema() {
    assert_eq!(
        define_mcp_tool(spec("file:///tmp/mcp".into()), None)
            .err()
            .unwrap()
            .code,
        "invalid-tool"
    );
    let tool = define_mcp_tool(spec("http://localhost/mcp".into()), None).unwrap();
    assert!(tool.parse_arguments(json!({"key":"x"})).is_ok());
    assert_eq!(
        tool.parse_arguments(json!({"other":"x"})).unwrap_err().code,
        "invalid-tool-arguments"
    );
}

async fn mock(Json(request): Json<Value>) -> axum::response::Response {
    let method = request
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if method == "notifications/initialized" {
        return StatusCode::ACCEPTED.into_response();
    }
    let id = request.get("id").cloned().unwrap_or(Value::Null);
    let result = match method {
        "initialize" => {
            json!({"protocolVersion":"2025-03-26","capabilities":{"tools":{}},"serverInfo":{"name":"mock","version":"1"}})
        }
        "tools/list" => {
            json!({"tools":[{"name":"remote_lookup","inputSchema":{"type":"object","properties":{"key":{"type":"string"}},"required":["key"],"additionalProperties":false}}]})
        }
        "tools/call" => {
            json!({"content":[{"type":"text","text":"found"}],"structuredContent":{"record":7},"isError":false})
        }
        _ => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({"error":"unknown method"})),
            )
                .into_response();
        }
    };
    (
        StatusCode::OK,
        Json(json!({"jsonrpc":"2.0","id":id,"result":result})),
    )
        .into_response()
}

#[tokio::test]
async fn binds_with_the_rmcp_client_and_returns_only_text_and_structured_content() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let app = Router::new().route("/mcp", post(mock));
        let _ = axum::serve(listener, app).await;
    });
    let tool = define_mcp_tool(spec(format!("http://{address}/mcp")), None).unwrap();
    let (_sender, signal) = tokio::sync::watch::channel(false);
    let context = ToolContext {
        principal: json!({"id":"user","namespace":"test","scope":"default"}),
        channel: "test".into(),
        session_id: "00000000-0000-4000-8000-000000000001".into(),
        conversation_id: "conversation".into(),
        configuration_key: "analyst".into(),
        generation: 1,
        parent_conversation_id: Some("parent".into()),
        turn_id: "00000000-0000-4000-8000-000000000002".into(),
        call_ref: "call".into(),
        deadline_at: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
            + 10_000,
        signal,
    };
    let mut binding = tool.handler.bind(context).await.unwrap().unwrap();
    let result = binding.execute(json!({"key":"abc"})).await.unwrap();
    assert_eq!(
        result,
        json!({"data":{"content":[{"type":"text","text":"found"}],"structuredContent":{"record":7}}})
    );
    binding.close().await.unwrap();
    task.abort();
}

#[tokio::test]
async fn execution_without_a_bound_session_is_rejected() {
    let tool: Tool = define_mcp_tool(spec("http://localhost/mcp".into()), None).unwrap();
    let (_sender, signal) = tokio::sync::watch::channel(false);
    let context = ToolContext {
        principal: json!({"id":"user","namespace":"test","scope":"default"}),
        channel: "test".into(),
        session_id: "session".into(),
        conversation_id: "conversation".into(),
        configuration_key: "main".into(),
        generation: 0,
        parent_conversation_id: None,
        turn_id: "turn".into(),
        call_ref: "call".into(),
        deadline_at: 0,
        signal,
    };
    assert_eq!(
        tool.handler
            .execute(json!({}), context)
            .await
            .unwrap_err()
            .code,
        "mcp-not-bound"
    );
}
