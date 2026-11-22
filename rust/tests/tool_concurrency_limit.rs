//! S6 configuration behavior: validation, flow projection, and original-session freezing.

use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Channel, Decision, Error, GenerationChannel, InteractiveChannel,
    LoopChannel, ModelStream, Protocol, ServerOptions, WorkflowChannel, WorkflowConfiguration,
    define_generation_channel, define_interactive_channel, define_loop_channel,
    define_workflow_channel,
};
use uuid::Uuid;

const SAFE_INTEGER: u64 = 9_007_199_254_740_991;

fn workflow_configuration() -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: "probe".into(),
        model: "prov/text".into(),
        instructions: "Probe.".into(),
        ..Default::default()
    }
}

fn advance() -> Advance {
    Arc::new(|_state, _context| Box::pin(async { Ok(()) }))
}

fn interactive(limit: Option<u64>) -> Channel {
    Channel::Interactive(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat.".into(),
        max_concurrent_tools: limit,
        ..Default::default()
    })
}

fn workflow(limit: Option<u64>) -> Channel {
    Channel::Workflow(WorkflowChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![workflow_configuration()],
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: limit,
        progress: None,
        initial: Arc::new(|content| Ok(json!({"task": content}))),
        advance: advance(),
        read_output: None,
        delegation: None,
        timeout_ms: None,
    })
}

fn loop_channel(limit: Option<u64>) -> Channel {
    Channel::Loop(LoopChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "tick".into(),
        version: "1".into(),
        interval_ms: 60_000,
        configurations: vec![workflow_configuration()],
        timeout_ms: None,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: limit,
        progress: None,
        initial: Arc::new(|content| Ok(json!({"task": content}))),
        advance: advance(),
        read_output: None,
        delegation: None,
    })
}

fn limit_error(channel: Channel) -> String {
    let result = match channel {
        Channel::Interactive(channel) => define_interactive_channel(channel).map(|_| ()),
        Channel::Workflow(channel) => define_workflow_channel(channel).map(|_| ()),
        Channel::Loop(channel) => define_loop_channel(channel).map(|_| ()),
        Channel::Generation(_) => panic!("generation has no ordinary-tool limit field"),
    };
    result.unwrap_err().code
}

#[test]
fn public_declarations_accept_positive_safe_limits_and_reject_zero_or_overflow() {
    for limit in [None, Some(1), Some(SAFE_INTEGER)] {
        assert!(
            define_interactive_channel(match interactive(limit) {
                Channel::Interactive(channel) => channel,
                _ => unreachable!(),
            })
            .is_ok()
        );
        assert!(
            define_workflow_channel(match workflow(limit) {
                Channel::Workflow(channel) => channel,
                _ => unreachable!(),
            })
            .is_ok()
        );
        assert!(
            define_loop_channel(match loop_channel(limit) {
                Channel::Loop(channel) => channel,
                _ => unreachable!(),
            })
            .is_ok()
        );
    }

    for invalid in [Some(0), Some(SAFE_INTEGER + 1)] {
        assert_eq!(limit_error(interactive(invalid)), "invalid-limits");
        assert_eq!(limit_error(workflow(invalid)), "invalid-limits");
        assert_eq!(limit_error(loop_channel(invalid)), "invalid-limits");
    }
}

#[test]
fn channel_accessors_expose_effective_default_and_loop_projection_keeps_declaration() {
    assert_eq!(interactive(None).max_concurrent_tools(), Some(1));
    assert_eq!(workflow(None).max_concurrent_tools(), Some(1));
    assert_eq!(loop_channel(None).max_concurrent_tools(), Some(1));
    assert_eq!(interactive(Some(3)).max_concurrent_tools(), Some(3));
    assert_eq!(workflow(Some(4)).max_concurrent_tools(), Some(4));

    let looped = loop_channel(Some(5));
    assert_eq!(looped.max_concurrent_tools(), Some(5));
    assert_eq!(looped.flow().unwrap().max_concurrent_tools, Some(5));

    let generation = define_generation_channel(GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        ..Default::default()
    })
    .unwrap();
    assert_eq!(Channel::Generation(generation).max_concurrent_tools(), None);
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

struct NoopProtocol;

#[async_trait]
impl Protocol for NoopProtocol {
    async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
        Ok(Box::pin(futures_util::stream::empty()))
    }
}

fn server(data_dir: &Path, limit: Option<u64>) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![interactive(limit)],
        providers: vec![provider()],
        authorize: Arc::new(|_access: &Value| Decision::Allow),
        resolve_credential: Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into())),
        protocol: Some(Arc::new(NoopProtocol)),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    })
    .unwrap()
}

fn persisted_session(data_dir: &Path, session_id: &str) -> Value {
    let path = data_dir.join("chat").join(format!("{session_id}.jsonl"));
    let text = std::fs::read_to_string(path).unwrap();
    text.lines()
        .flat_map(|line| {
            serde_json::from_str::<Value>(line).unwrap()["changes"]
                .as_array()
                .unwrap()
                .clone()
        })
        .find(|change| change["id"] == "session")
        .unwrap()["value"]
        .clone()
}

#[tokio::test]
async fn reopening_uses_the_limit_frozen_by_the_original_session_snapshot() {
    let directory = tempfile::tempdir().unwrap();
    let session_id = Uuid::new_v4().to_string();
    let first = server(directory.path(), Some(5));
    let session = first
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        persisted_session(directory.path(), &session_id)["limits"]["maxConcurrentTools"],
        5
    );
    drop(session);
    first.close().await;

    let second = server(directory.path(), Some(2));
    let reopened = second
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        persisted_session(directory.path(), &session_id)["limits"]["maxConcurrentTools"],
        5
    );
    drop(reopened);
    second.close().await;
}
