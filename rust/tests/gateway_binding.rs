//! Custom Chat gateway compatibility through the public SDK's cold recovery path.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Channel, Decision, Delegation, Error, GenerationChannel, Initial,
    InteractiveChannel, LoopChannel, MessageQuery, ModelStream, Protocol, ServerOptions, Session,
    WorkflowChannel, WorkflowConfiguration, define_generation_channel, define_interactive_channel,
    define_loop_channel, define_workflow_channel,
};
use tokio::sync::Notify;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(5);

#[derive(Default)]
struct Recorder {
    requests: Mutex<Vec<Value>>,
    hold_second: bool,
    held: Notify,
}

#[async_trait]
impl Protocol for Recorder {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let count = {
            let mut requests = self.requests.lock().unwrap();
            requests.push(request);
            requests.len()
        };
        if self.hold_second && count == 2 {
            self.held.notify_one();
            return std::future::pending().await;
        }
        let result = json!({"type": "result", "text": "answer", "stop": "stop"});
        Ok(Box::pin(futures_util::stream::iter([Ok(result)])))
    }
}

fn principal() -> Value {
    json!({"namespace": "test", "id": "alice"})
}

fn provider(id: &str) -> Value {
    json!({
        "id": id,
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "x-api-key", "credentialRef": "gateway-key"},
        "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}],
    })
}

fn chat(declared: InteractiveChannel) -> Channel {
    define_interactive_channel(declared).unwrap().into()
}

fn chat_declaration(name: &str, model: &str) -> InteractiveChannel {
    InteractiveChannel {
        name: name.into(),
        version: "1".into(),
        model: model.into(),
        instructions: "Answer.".into(),
        ..Default::default()
    }
}

fn server(
    data_dir: &Path,
    channels: Vec<Channel>,
    providers: Vec<Value>,
    protocol: Arc<Recorder>,
    secret: &'static str,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels,
        providers,
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(move |owner, reference| {
            assert_eq!(owner, &principal());
            assert!(matches!(reference, "gateway-key" | "other-key"));
            Ok(secret.into())
        }),
        protocol: Some(protocol),
        registered_tools: Vec::new(),
        mcp_sources: Vec::new(),
    })
    .unwrap()
}

fn assert_incompatible(session: &Arc<Session>, bound_hash: &Value) {
    let implementation = &session.view().unwrap()["implementation"];
    assert_eq!(&implementation["boundHash"], bound_hash);
    assert_ne!(&implementation["availableHash"], bound_hash);
    assert_eq!(implementation["compatible"], false);
    let error = session.recover().unwrap_err();
    assert_eq!(
        (error.code.as_str(), error.status),
        ("implementation-incompatible", 409)
    );
}

#[tokio::test]
async fn configured_cross_provider_model_controls_execute_credential_and_dispatch() {
    let dir = tempfile::tempdir().unwrap();
    let default = provider("default");
    let mut selected = provider("selected");
    selected["auth"]["credentialRef"] = json!("selected-key");
    selected["baseUrl"] = json!("https://selected.invalid/v1");
    let protocol = Arc::new(Recorder::default());
    let allowed = Arc::new(AtomicBool::new(true));
    let observed = Arc::new(Mutex::new(Vec::new()));
    let allow_execute = allowed.clone();
    let checked = observed.clone();
    let credentials = observed.clone();
    let channel = chat(InteractiveChannel {
        delegation: Some(Delegation {
            max_generation: 1,
            max_children: 1,
            targets: vec![WorkflowConfiguration {
                name: "secondary".into(),
                model: "selected/text".into(),
                instructions: "Investigate.".into(),
                end: Some(json!({"type": "object"})),
                ..Default::default()
            }],
        }),
        configuration: Some(json!({
            "conversations": {"main": {"model": ["default/text", "selected/text"]}},
        })),
        ..chat_declaration("chat", "default/text")
    });
    let server = AgentServer::create(ServerOptions {
        data_dir: dir.path().to_path_buf(),
        channels: vec![channel],
        providers: vec![default, selected],
        authorize: Arc::new(move |access| {
            if access["action"] != "execute" {
                return Decision::Allow;
            }
            checked.lock().unwrap().push(access.clone());
            if access["model"] == "selected/text" && allow_execute.load(Ordering::SeqCst) {
                Decision::Allow
            } else {
                Decision::Deny
            }
        }),
        resolve_credential: Arc::new(move |owner, reference| {
            assert_eq!(owner, &principal());
            credentials
                .lock()
                .unwrap()
                .push(json!({"credential": reference}));
            Ok("selected-secret".into())
        }),
        protocol: Some(protocol.clone()),
        registered_tools: Vec::new(),
        mcp_sources: Vec::new(),
    })
    .unwrap();
    let id = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &id, principal(), None)
        .await
        .unwrap();
    let view = session.view().unwrap();
    session
        .configure(
            &json!({"conversations": {"main": {"model": "selected/text"}}}),
            view["branch"]["branchId"].as_str(),
        )
        .unwrap();
    let access = json!({
        "action": "execute", "channel": "chat", "sessionId": id,
        "principal": principal(), "model": "selected/text",
    });
    let allowed_input = session.submit("allowed", "first question").unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, allowed_input.wait())
            .await
            .unwrap(),
        json!({"status": "completed", "output": "answer"})
    );
    assert_eq!(
        std::mem::take(&mut *observed.lock().unwrap()),
        [access.clone(), json!({"credential": "selected-key"})]
    );
    let sent = std::mem::take(&mut *protocol.requests.lock().unwrap());
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0]["provider"]["id"], "selected");
    assert_eq!(
        sent[0]["provider"]["baseUrl"],
        "https://selected.invalid/v1"
    );
    assert_eq!(sent[0]["payload"]["model"], "text");
    assert_eq!(sent[0]["secret"], "selected-secret");

    allowed.store(false, Ordering::SeqCst);
    let denied_input = session.submit("denied", "second question").unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, denied_input.wait())
            .await
            .unwrap(),
        json!({"status": "failed", "code": "forbidden"})
    );
    server.close().await;
    assert_eq!(*observed.lock().unwrap(), [access]);
    assert!(protocol.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn cold_recover_rejects_gateway_drift_and_dispatches_after_key_rotation() {
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let channels = || vec![chat(chat_declaration("chat", "gateway/text"))];
    let mut original = provider("gateway");
    original.as_object_mut().unwrap().remove("baseUrl");
    original["endpoint"] = json!({
        "url": "https://example.invalid/tenant/chat",
        "headers": {"X-Tenant": "north"},
    });

    let initial = Arc::new(Recorder {
        hold_second: true,
        ..Default::default()
    });
    let first = server(
        dir.path(),
        channels(),
        vec![original.clone()],
        initial.clone(),
        "old-key",
    );
    let session = first
        .create_session("chat", &id, principal(), None)
        .await
        .unwrap();
    let bound_hash = session.view().unwrap()["implementation"]["boundHash"].clone();
    let completed = session.submit("completed", "pre-restart question").unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, completed.wait()).await.unwrap(),
        json!({"status": "completed", "output": "answer"})
    );
    session
        .submit("interrupted", "interruptible question")
        .unwrap();
    tokio::time::timeout(WAIT, initial.held.notified())
        .await
        .unwrap();
    // An unclaimed steer falls back to the next turn when recovery settles the interrupted turn.
    session.steer("queued", "recoverable question").unwrap();
    assert_eq!(initial.requests.lock().unwrap()[0]["secret"], "old-key");
    first.close().await;

    let mut switched_address = original.clone();
    let url = switched_address["endpoint"]
        .as_object_mut()
        .unwrap()
        .remove("url")
        .unwrap();
    switched_address["baseUrl"] = url;
    let change = |object: &str, field: &str, value: Value| {
        let mut changed = original.clone();
        changed.pointer_mut(object).unwrap()[field] = value;
        changed
    };
    let changes = [
        ("address selection", switched_address),
        (
            "exact URL",
            change(
                "/endpoint",
                "url",
                json!("https://example.invalid/other/chat"),
            ),
        ),
        (
            "query",
            change("/endpoint", "query", json!({"version": "2026-11"})),
        ),
        (
            "static header value",
            change("/endpoint/headers", "X-Tenant", json!("south")),
        ),
        (
            "credential reference",
            change("/auth", "credentialRef", json!("other-key")),
        ),
        ("auth scheme", change("/auth", "scheme", json!("bearer"))),
        (
            "custom auth header",
            change("/auth", "header", json!("api-key")),
        ),
        (
            "output limit field",
            change("", "outputLimitField", json!("max_tokens")),
        ),
    ];
    for (change, provider) in changes {
        let protocol = Arc::new(Recorder::default());
        let restarted = server(
            dir.path(),
            channels(),
            vec![provider],
            protocol.clone(),
            "new-key",
        );
        let cold = restarted
            .open_session("chat", &id, principal())
            .await
            .unwrap();
        let messages = cold.messages(MessageQuery::default()).unwrap();
        assert!(
            messages["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|message| message["role"] == "user"
                    && message["content"] == "pre-restart question"),
            "history after {change}"
        );
        assert!(
            protocol.requests.lock().unwrap().is_empty(),
            "open/read after {change}"
        );
        assert_incompatible(&cold, &bound_hash);
        let queued = cold.find_input("queued").unwrap().unwrap();
        assert_eq!(queued["delivery"], "queued", "queue after {change}");
        restarted.close().await;
        assert!(
            protocol.requests.lock().unwrap().is_empty(),
            "recover after {change}"
        );
    }

    let mut equivalent = original;
    equivalent["type"] = json!("chat-completions");
    equivalent["outputLimitField"] = json!("max_completion_tokens");
    equivalent["endpoint"]["query"] = json!({});
    equivalent["endpoint"]["headers"] = json!({"x-tenant": "north"});
    equivalent["auth"]["header"] = json!("X-API-KEY");
    let protocol = Arc::new(Recorder::default());
    let rotated = server(
        dir.path(),
        channels(),
        vec![equivalent.clone()],
        protocol.clone(),
        "new-key",
    );
    let cold = rotated
        .open_session("chat", &id, principal())
        .await
        .unwrap();
    assert_eq!(
        cold.view().unwrap()["implementation"],
        json!({
            "boundHash": bound_hash, "availableHash": bound_hash, "compatible": true,
        })
    );
    assert!(protocol.requests.lock().unwrap().is_empty());
    assert!(cold.recover().unwrap());
    let queued = cold.submit("queued", "recoverable question").unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, queued.wait()).await.unwrap(),
        json!({"status": "completed", "output": "answer"})
    );
    rotated.close().await;
    let requests = protocol.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0]["secret"], "new-key");
    assert_eq!(requests[0]["provider"], equivalent);
}

fn nested_channels() -> Vec<Channel> {
    let config = |name: &str, model: &str| WorkflowConfiguration {
        name: name.into(),
        model: model.into(),
        instructions: "Investigate.".into(),
        ..Default::default()
    };
    let configurations = vec![
        config("default", "legacy/text"),
        config("secondary", "gateway/text"),
    ];
    let initial: Initial = Arc::new(|content| Ok(json!(content)));
    let advance: Advance = Arc::new(|_, _| Box::pin(async { Ok(()) }));
    let workflow = define_workflow_channel(WorkflowChannel {
        recall: None,
        name: "workflow".into(),
        version: "1".into(),
        configurations: configurations.clone(),
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        timeout_ms: None,
        initial: initial.clone(),
        progress: None,
        advance: advance.clone(),
        read_output: None,
        delegation: None,
        configuration: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
    })
    .unwrap();
    let loop_channel = define_loop_channel(LoopChannel {
        recall: None,
        name: "loop".into(),
        version: "1".into(),
        interval_ms: 60_000,
        configurations,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        timeout_ms: None,
        initial,
        progress: None,
        advance,
        read_output: None,
        delegation: None,
        configuration: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
    })
    .unwrap();
    let delegate = chat(InteractiveChannel {
        delegation: Some(Delegation {
            max_generation: 1,
            max_children: 2,
            targets: [("default", "legacy/text"), ("secondary", "gateway/text")]
                .into_iter()
                .map(|(name, model)| WorkflowConfiguration {
                    end: Some(json!({"type": "object"})),
                    ..config(name, model)
                })
                .collect(),
        }),
        ..chat_declaration("delegate", "legacy/text")
    });
    let generation = define_generation_channel(GenerationChannel {
        name: "generation".into(),
        version: "1".into(),
        model: "gateway/text".into(),
        instructions: "Answer.".into(),
        ..Default::default()
    })
    .unwrap();
    vec![
        generation.into(),
        workflow.into(),
        loop_channel.into(),
        delegate,
        chat(chat_declaration("independent", "legacy/text")),
    ]
}

#[tokio::test]
async fn cold_binding_includes_secondary_named_configurations_and_delegation_targets() {
    let dir = tempfile::tempdir().unwrap();
    let mut gateway = provider("gateway");
    gateway["endpoint"] = json!({"query": {"version": "1"}});
    let protocol = Arc::new(Recorder::default());
    let original = server(
        dir.path(),
        nested_channels(),
        vec![provider("legacy"), gateway.clone()],
        protocol.clone(),
        "key",
    );
    let id = Uuid::new_v4().to_string();
    let mut bound = Vec::new();
    for channel in ["generation", "workflow", "loop", "delegate", "independent"] {
        let session = original
            .create_session(channel, &id, principal(), None)
            .await
            .unwrap();
        bound.push((
            channel,
            session.view().unwrap()["implementation"]["boundHash"].clone(),
        ));
    }
    original.close().await;

    for (path, value) in [
        ("/endpoint/query/version", "2"),
        ("/baseUrl", "https://example.invalid/v2"),
    ] {
        let mut changed = gateway.clone();
        *changed.pointer_mut(path).unwrap() = json!(value);
        let restarted = server(
            dir.path(),
            nested_channels(),
            vec![provider("legacy"), changed],
            protocol.clone(),
            "key",
        );
        for (channel, hash) in &bound {
            let cold = restarted
                .open_session(channel, &id, principal())
                .await
                .unwrap();
            if *channel == "independent" {
                assert_eq!(
                    &cold.view().unwrap()["implementation"]["availableHash"],
                    hash
                );
                assert!(!cold.recover().unwrap());
            } else {
                assert_incompatible(&cold, hash);
            }
        }
        restarted.close().await;
    }
    assert!(protocol.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn traditional_declarations_keep_the_historical_binding() {
    // SHA-256 of the legacy descriptor for this channel, before gateway binding fields.
    const HISTORICAL: &str = "a54da04afb0418a305bdf1e670e735d509c30710667767383c9f9cce4b68c072";
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let channels = || vec![chat(chat_declaration("chat", "gateway/text"))];
    let protocol = Arc::new(Recorder::default());
    let original_provider = provider("gateway");
    let original = server(
        dir.path(),
        channels(),
        vec![original_provider.clone()],
        protocol.clone(),
        "key",
    );
    let session = original
        .create_session("chat", &id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        session.view().unwrap()["implementation"]["boundHash"],
        HISTORICAL
    );
    original.close().await;

    let mut equivalent = original_provider.clone();
    equivalent["type"] = json!("chat-completions");
    equivalent["outputLimitField"] = json!("max_completion_tokens");
    equivalent["auth"]["header"] = json!("X-API-KEY");
    equivalent["endpoint"] = json!({"query": {}, "headers": {}});
    let restarted = server(
        dir.path(),
        channels(),
        vec![equivalent],
        protocol.clone(),
        "key",
    );
    let cold = restarted
        .open_session("chat", &id, principal())
        .await
        .unwrap();
    assert_eq!(
        cold.view().unwrap()["implementation"],
        json!({
            "boundHash": HISTORICAL, "availableHash": HISTORICAL, "compatible": true,
        })
    );
    assert!(!cold.recover().unwrap());
    restarted.close().await;

    // Each extension independently opts the provider into gateway binding.
    for (extension, value) in [
        ("query", json!({"version": "1"})),
        ("headers", json!({"X-Tenant": "north"})),
        ("header", json!("api-key")),
        ("url", original_provider["baseUrl"].clone()),
    ] {
        let mut changed = original_provider.clone();
        match extension {
            "header" => changed["auth"][extension] = value,
            "url" => {
                changed.as_object_mut().unwrap().remove("baseUrl");
                changed["endpoint"] = json!({"url": value});
            }
            _ => changed["endpoint"] = json!({extension: value}),
        }
        let restarted = server(
            dir.path(),
            channels(),
            vec![changed],
            protocol.clone(),
            "key",
        );
        let cold = restarted
            .open_session("chat", &id, principal())
            .await
            .unwrap();
        assert_incompatible(&cold, &json!(HISTORICAL));
        restarted.close().await;
    }
    assert!(protocol.requests.lock().unwrap().is_empty());
}
