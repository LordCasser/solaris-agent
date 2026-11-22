//! Progress is a synchronous declaration; assembly retains its Arc without evaluation.
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Channel, Decision, LoopChannel, ModelStream, Progress, Protocol, ServerOptions,
    WorkflowChannel, WorkflowConfiguration, define_loop_channel, define_workflow_channel,
};

struct NoModel;
#[async_trait::async_trait]
impl Protocol for NoModel {
    async fn stream(&self, _: Value) -> Result<ModelStream, solaris_agent::Error> {
        panic!("assembly must not call the model");
    }
}

fn channels(progress: Option<Progress>) -> Vec<Channel> {
    let workflow = WorkflowChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            ..Default::default()
        }],
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        initial: Arc::new(|_| panic!("assembly must not call initial")),
        progress: progress.clone(),
        advance: Arc::new(|_, _| panic!("assembly must not call advance")),
        read_output: Some(Arc::new(|_, _| {
            panic!("assembly must not call read_output")
        })),
        delegation: None,
        timeout_ms: None,
    };
    let looped = LoopChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "loop".into(),
        version: "1".into(),
        interval_ms: 1000,
        configurations: workflow.configurations.clone(),
        timeout_ms: None,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        initial: workflow.initial.clone(),
        progress,
        advance: workflow.advance.clone(),
        read_output: workflow.read_output.clone(),
        delegation: None,
    };
    vec![
        define_workflow_channel(workflow).unwrap().into(),
        define_loop_channel(looped).unwrap().into(),
    ]
}

#[test]
fn declaration_clone_and_flow_keep_the_original_arc_without_calling_it() {
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let progress: Progress = Arc::new(move |_| {
        observed.fetch_add(1, Ordering::SeqCst);
        Err(solaris_agent::Error::new("host-progress-error", 409))
    });
    for declared in channels(Some(progress.clone())) {
        let cloned = declared.clone();
        for channel in [&declared, &cloned] {
            let flow = channel.flow().unwrap();
            assert!(Arc::ptr_eq(flow.progress.as_ref().unwrap(), &progress));
            assert!(format!("{channel:?}").contains("progress: true"));
        }
    }
    for declared in channels(None) {
        assert!(declared.clone().flow().unwrap().progress.is_none());
        assert!(format!("{declared:?}").contains("progress: false"));
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn real_server_and_session_assembly_preserve_the_arc_and_never_evaluate_progress() {
    for present in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        let progress: Progress = Arc::new(move |_| {
            observed.fetch_add(1, Ordering::SeqCst);
            panic!("assembly must not evaluate progress");
        });
        let server = AgentServer::create(ServerOptions {
            data_dir: dir.path().into(),
            channels: channels(present.then(|| progress.clone())),
            providers: vec![json!({
                "id":"prov", "type":"chat-completions", "baseUrl":"https://example.invalid/v1",
                "auth":{"scheme":"bearer","credentialRef":"key"},
                "models":[{"id":"text","contextTokens":8192,"maxOutputTokens":512}]
            })],
            mcp_sources: Vec::new(),
            registered_tools: vec![],
            authorize: Arc::new(|_| Decision::Allow),
            resolve_credential: Arc::new(|_, _| panic!("assembly must not resolve credentials")),
            protocol: Some(Arc::new(NoModel)),
        })
        .unwrap();
        // Counts on the caller's original Arc prove assembly retained that allocation.
        assert_eq!(Arc::strong_count(&progress), if present { 3 } else { 1 });
        for name in ["flow", "loop"] {
            let before = Arc::strong_count(&progress);
            let id = uuid::Uuid::new_v4().to_string();
            let session = server
                .create_session(name, &id, json!({"namespace":"test","id":"owner"}), None)
                .await
                .unwrap();
            // Session retains both its channel and its frozen Channel::flow projection.
            assert_eq!(
                Arc::strong_count(&progress),
                before + 2 * usize::from(present)
            );
            let hot = server
                .create_session(name, &id, json!({"namespace":"test","id":"owner"}), None)
                .await
                .unwrap();
            assert!(Arc::ptr_eq(&session, &hot));
            assert_eq!(calls.load(Ordering::SeqCst), 0);
        }
        server.close().await;
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}
