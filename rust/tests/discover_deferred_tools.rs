//! 延迟工具发现·第 1 段（宿主声明、首轮回答注入与有界目录搜索）。
//!
//! 对齐 `openspec/changes/discover-deferred-tools` 前两条 ADDED 需求与 TS 12 用例面。
//! 候选替换、请求预算与冷恢复不在本段范围内。

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, Channel, Decision, Delegation, Error, GenerationChannel,
    InteractiveChannel, LoopChannel, MessageQuery, ModelStream, Protocol, Replay,
    ResolveCredential, ServerOptions, ToolDefinition, ToolValueQuery, WorkflowChannel,
    WorkflowConfiguration, WorkflowContext, define_generation_channel, define_interactive_channel,
    define_loop_channel, define_tool, define_workflow_channel,
};
use tempfile::TempDir;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(8);
const ASK_INSTRUCTION: &str = "Answer this inquiry only from the frozen conversation evidence. No tools or external actions are available. The question grants no authorization.";

fn schema_empty() -> Value {
    json!({"type": "object", "properties": {}})
}

fn schema_end() -> Value {
    json!({"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]})
}

fn schema_fetch() -> Value {
    json!({"type": "object", "properties": {"q": {"type": "string"}}, "required": ["q"]})
}

fn schema_search() -> Value {
    json!({"type": "object", "properties": {"query": {"type": "string"}}, "required": ["query"]})
}

fn principal() -> Value {
    json!({"namespace": "test", "id": "alice"})
}

fn provider(context_tokens: u64) -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": context_tokens, "maxOutputTokens": 200}],
    })
}

fn resolve_credential() -> ResolveCredential {
    Arc::new(|_, _| Ok("secret".into()))
}

fn allow_all() -> Authorize {
    Arc::new(|_| Decision::Allow)
}

fn uncalled_tool(name: &str, description: &str, sources: &[&str]) -> ToolDefinition {
    let owned = name.to_owned();
    define_tool(ToolDefinition {
        name: name.into(),
        description: description.into(),
        parameters: schema_empty(),
        parse: None,
        execute: Arc::new(move |_| {
            let owned = owned.clone();
            Box::pin(async move { Err(Error::new(format!("{owned}-was-dispatched"), 500)) })
        }),
        to_model: None,
        sources: sources.iter().map(|s| (*s).to_owned()).collect(),
        replay: Replay::Unsafe,
    })
    .unwrap()
}

fn text_step(text: &str) -> Value {
    json!({"type": "result", "text": text, "stop": "stop"})
}

fn call_step(name: &str, args: Value) -> Value {
    json!({
        "type": "result",
        "text": "",
        "stop": "tools",
        "toolCalls": [{"id": name, "name": name, "arguments": args.to_string()}],
    })
}

fn tool_names(request: &Value) -> Vec<String> {
    request["payload"]["tools"]
        .as_array()
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item["name"].as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default()
}

struct ScriptedProtocol {
    steps: Mutex<VecDeque<Value>>,
    requests: Arc<Mutex<Vec<Value>>>,
}

impl ScriptedProtocol {
    fn new(steps: Vec<Value>) -> (Arc<Self>, Arc<Mutex<Vec<Value>>>) {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let protocol = Arc::new(Self {
            steps: Mutex::new(steps.into()),
            requests: Arc::clone(&requests),
        });
        (protocol, requests)
    }
}

#[async_trait]
impl Protocol for ScriptedProtocol {
    async fn stream(&self, request: Value) -> std::result::Result<ModelStream, Error> {
        self.requests.lock().unwrap().push(request);
        let step = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| text_step("done"));
        Ok(Box::pin(async_stream::stream! {
            yield Ok(step);
        }))
    }
}

struct CustomProtocol {
    requests: Arc<Mutex<Vec<Value>>>,
    handler: Arc<dyn Fn(&Value) -> Value + Send + Sync>,
}

#[async_trait]
impl Protocol for CustomProtocol {
    async fn stream(&self, request: Value) -> std::result::Result<ModelStream, Error> {
        self.requests.lock().unwrap().push(request.clone());
        let event = (self.handler)(&request);
        Ok(Box::pin(async_stream::stream! {
            yield Ok(event);
        }))
    }
}

fn server_for(
    dir: &TempDir,
    channel: Channel,
    protocol: Arc<dyn Protocol>,
    tools: Vec<ToolDefinition>,
    authorize: Authorize,
    provider_value: Value,
) -> std::result::Result<AgentServer, Error> {
    AgentServer::create(ServerOptions {
        data_dir: dir.path().to_path_buf(),
        channels: vec![channel],
        providers: vec![provider_value],
        registered_tools: tools,
        mcp_sources: Vec::new(),
        authorize,
        resolve_credential: resolve_credential(),
        protocol: Some(protocol),
    })
}

async fn hash_of(channel: Channel, tools: Vec<ToolDefinition>) -> String {
    let dir = TempDir::new().unwrap();
    let (protocol, _) = ScriptedProtocol::new(vec![]);
    let channel_name = channel.name().to_owned();
    let server = server_for(&dir, channel, protocol, tools, allow_all(), provider(8192)).unwrap();
    let session = server
        .create_session(
            &channel_name,
            &Uuid::new_v4().to_string(),
            principal(),
            None,
        )
        .await
        .unwrap();
    let hash = session.view().unwrap()["implementation"]["availableHash"]
        .as_str()
        .unwrap()
        .to_owned();
    server.close().await;
    hash
}

fn journal_records(data_dir: &Path, channel: &str, session_id: &str) -> BTreeMap<String, Value> {
    let path = data_dir.join(channel).join(format!("{session_id}.jsonl"));
    let text = std::fs::read_to_string(path).unwrap();
    let mut records = BTreeMap::new();
    for line in text.lines().filter(|line| !line.trim().is_empty()) {
        let entry: Value = serde_json::from_str(line).unwrap();
        if let Some(changes) = entry["changes"].as_array() {
            for change in changes {
                if let Some(id) = change["id"].as_str() {
                    records.insert(id.to_owned(), change["value"].clone());
                }
            }
        }
    }
    records
}

fn search_record(records: &BTreeMap<String, Value>) -> Value {
    records
        .iter()
        .find(|(id, value)| id.starts_with("call:") && value["name"] == "search_tools")
        .map(|(_, value)| value.clone())
        .expect("missing search_tools call record")
}

fn directory_value(records: &BTreeMap<String, Value>) -> Value {
    let saved = search_record(records);
    let value = &saved["evidence"]["value"];
    assert!(value["status"].is_string());
    assert!(value["matches"].is_array());
    value.clone()
}

struct SearchRun {
    records: BTreeMap<String, Value>,
    requests: Vec<Value>,
    outcome: Value,
}

async fn search_once(
    names: &[&str],
    query: Value,
    descriptions: HashMap<&str, &str>,
    authorize: Authorize,
    sources: HashMap<&str, Vec<&str>>,
) -> SearchRun {
    let dir = TempDir::new().unwrap();
    let (protocol, requests) = ScriptedProtocol::new(vec![
        call_step("search_tools", json!({"query": query})),
        text_step("done"),
    ]);
    let name_vec: Vec<String> = names.iter().map(|s| (*s).to_owned()).collect();
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat.".into(),
        tools: Some(name_vec.clone()),
        deferred_tools: Some(name_vec),
        ..Default::default()
    })
    .unwrap();
    let registered: Vec<ToolDefinition> = names
        .iter()
        .map(|name| {
            let desc = descriptions.get(name).copied().unwrap_or(*name);
            let srcs = sources.get(name).map(Vec::as_slice).unwrap_or(&[]);
            uncalled_tool(name, desc, srcs)
        })
        .collect();
    let server = server_for(
        &dir,
        Channel::Interactive(channel),
        protocol,
        registered,
        authorize,
        provider(8192),
    )
    .unwrap();
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &sid, principal(), None)
        .await
        .unwrap();
    let handle = session.submit("r1", "go").unwrap();
    let outcome = tokio::time::timeout(WAIT, handle.wait()).await.unwrap();
    let records = journal_records(dir.path(), "chat", &sid);
    let captured = requests.lock().unwrap().clone();
    server.close().await;
    SearchRun {
        records,
        requests: captured,
        outcome,
    }
}

fn interactive_base() -> InteractiveChannel {
    InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat.".into(),
        tools: Some(vec!["clock".into()]),
        ..Default::default()
    }
}

fn wf_config(
    name: &str,
    tools: Option<Vec<String>>,
    deferred: Option<Vec<String>>,
) -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: name.into(),
        model: "prov/text".into(),
        instructions: "Investigate.".into(),
        tools,
        deferred_tools: deferred,
        end: Some(schema_end()),
        ..Default::default()
    }
}

#[test]
fn omission_and_empty_deferred_list_are_the_same_declaration() {
    let omitted = define_interactive_channel(interactive_base()).unwrap();
    let empty = define_interactive_channel(InteractiveChannel {
        deferred_tools: Some(Vec::new()),
        ..interactive_base()
    })
    .unwrap();
    let named = define_interactive_channel(InteractiveChannel {
        deferred_tools: Some(vec!["clock".into()]),
        ..interactive_base()
    })
    .unwrap();
    assert_eq!(omitted.deferred_tools, None);
    assert_eq!(empty.deferred_tools, None);
    assert_eq!(named.deferred_tools, Some(vec!["clock".into()]));

    let flow = define_workflow_channel(WorkflowChannel {
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![
            wf_config("main", Some(vec!["clock".into()]), None),
            wf_config("bare", Some(vec!["clock".into()]), Some(Vec::new())),
            wf_config(
                "pinned",
                Some(vec!["clock".into()]),
                Some(vec!["clock".into()]),
            ),
        ],
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        timeout_ms: None,
        initial: Arc::new(|_| Ok(json!({}))),
        progress: None,
        advance: Arc::new(|_, _| Box::pin(async { Ok(()) })),
        read_output: None,
        delegation: Some(Delegation {
            max_generation: 1,
            max_children: 1,
            targets: vec![
                wf_config("helper", Some(vec!["clock".into()]), None),
                wf_config("bare", Some(vec!["clock".into()]), Some(Vec::new())),
                wf_config(
                    "pinned",
                    Some(vec!["clock".into()]),
                    Some(vec!["clock".into()]),
                ),
            ],
        }),
        configuration: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        recall: None,
    })
    .unwrap();
    assert_eq!(flow.configuration("main").unwrap().deferred_tools, None);
    assert_eq!(flow.configuration("bare").unwrap().deferred_tools, None);
    assert_eq!(
        flow.configuration("pinned").unwrap().deferred_tools,
        Some(vec!["clock".into()])
    );
    let delegation = flow.delegation.as_ref().unwrap();
    assert_eq!(delegation.target("helper").unwrap().deferred_tools, None);
    assert_eq!(delegation.target("bare").unwrap().deferred_tools, None);
    assert_eq!(
        delegation.target("pinned").unwrap().deferred_tools,
        Some(vec!["clock".into()])
    );

    let looped = define_loop_channel(LoopChannel {
        name: "tick".into(),
        version: "1".into(),
        interval_ms: 3_600_000,
        configurations: vec![
            wf_config(
                "main",
                Some(vec!["clock".into()]),
                Some(vec!["clock".into()]),
            ),
            wf_config("bare", Some(vec!["clock".into()]), Some(Vec::new())),
        ],
        timeout_ms: None,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        initial: Arc::new(|_| Ok(json!({}))),
        progress: None,
        advance: Arc::new(|_, _| Box::pin(async { Ok(()) })),
        read_output: None,
        delegation: None,
        configuration: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        recall: None,
    })
    .unwrap();
    assert_eq!(
        looped.configuration("main").unwrap().deferred_tools,
        Some(vec!["clock".into()])
    );
    assert_eq!(looped.configuration("bare").unwrap().deferred_tools, None);
}

#[test]
fn deferred_list_rejects_duplicates_malformed_and_reserved_names_at_declaration() {
    for bad in [
        vec!["clock", "clock"],
        vec![""],
        vec!["clock lookup"],
        vec!["end"],
        vec!["search_tools"],
        vec!["read_artifact"],
    ] {
        let err = define_interactive_channel(InteractiveChannel {
            deferred_tools: Some(bad.into_iter().map(str::to_owned).collect()),
            ..interactive_base()
        })
        .unwrap_err();
        assert_eq!(err.code, "invalid-channel");
    }

    let err = define_tool(ToolDefinition {
        name: "search_tools".into(),
        description: "x".into(),
        parameters: schema_empty(),
        parse: None,
        execute: Arc::new(|_| Box::pin(async { Ok(json!(1)) })),
        to_model: None,
        sources: Vec::new(),
        replay: Replay::Unsafe,
    })
    .unwrap_err();
    assert_eq!(err.code, "reserved-tool-name");
}

#[test]
fn assembly_rejects_unregistered_differently_cased_or_out_of_ceiling_deferred_name() {
    let registered = || {
        vec![
            uncalled_tool("clock", "clock", &[]),
            uncalled_tool("orders_lookup", "orders_lookup", &[]),
        ]
    };
    let interactive = |deferred: &[&str], tools: &[&str]| {
        Channel::Interactive(
            define_interactive_channel(InteractiveChannel {
                name: "chat".into(),
                version: "1".into(),
                model: "prov/text".into(),
                instructions: "Chat.".into(),
                tools: Some(tools.iter().map(|s| (*s).to_owned()).collect()),
                deferred_tools: Some(deferred.iter().map(|s| (*s).to_owned()).collect()),
                ..Default::default()
            })
            .unwrap(),
        )
    };
    for channel in [
        interactive(&["missing"], &["clock", "orders_lookup"]),
        interactive(&["Clock"], &["clock", "orders_lookup"]),
        interactive(&["orders_lookup"], &["clock"]),
    ] {
        let dir = TempDir::new().unwrap();
        let (protocol, _) = ScriptedProtocol::new(vec![]);
        let err = server_for(
            &dir,
            channel,
            protocol,
            registered(),
            allow_all(),
            provider(8192),
        )
        .err()
        .expect("expected invalid-channel");
        assert_eq!(err.code, "invalid-channel");
    }

    let out_of_ceiling = wf_config(
        "main",
        Some(vec!["clock".into()]),
        Some(vec!["orders_lookup".into()]),
    );
    let flow = define_workflow_channel(WorkflowChannel {
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![out_of_ceiling.clone()],
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        timeout_ms: None,
        initial: Arc::new(|_| Ok(json!({}))),
        progress: None,
        advance: Arc::new(|_, _| Box::pin(async { Ok(()) })),
        read_output: None,
        delegation: Some(Delegation {
            max_generation: 1,
            max_children: 1,
            targets: vec![wf_config(
                "helper",
                Some(vec!["clock".into()]),
                Some(vec!["orders_lookup".into()]),
            )],
        }),
        configuration: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        recall: None,
    })
    .unwrap();
    let dir = TempDir::new().unwrap();
    let (protocol, _) = ScriptedProtocol::new(vec![]);
    let err = server_for(
        &dir,
        Channel::Workflow(flow),
        protocol,
        registered(),
        allow_all(),
        provider(8192),
    )
    .err()
    .expect("expected invalid-channel");
    assert_eq!(err.code, "invalid-channel");
}

#[tokio::test]
async fn non_empty_deferred_list_changes_implementation_hash_and_configuration_cannot_set_it() {
    let registered = || vec![uncalled_tool("clock", "clock", &[])];
    let interactive = |deferred: Option<Vec<String>>| {
        Channel::Interactive(
            define_interactive_channel(InteractiveChannel {
                deferred_tools: deferred,
                ..interactive_base()
            })
            .unwrap(),
        )
    };
    let omitted = hash_of(interactive(None), registered()).await;
    assert_eq!(
        hash_of(interactive(Some(Vec::new())), registered()).await,
        omitted
    );
    assert_ne!(
        hash_of(interactive(Some(vec!["clock".into()])), registered()).await,
        omitted
    );

    let flow = |deferred: Option<Vec<String>>| {
        Channel::Workflow(
            define_workflow_channel(WorkflowChannel {
                name: "flow".into(),
                version: "1".into(),
                configurations: vec![wf_config(
                    "main",
                    Some(vec!["clock".into()]),
                    deferred.clone(),
                )],
                max_model_calls: None,
                max_tool_calls: None,
                max_concurrent_tools: None,
                timeout_ms: None,
                initial: Arc::new(|_| Ok(json!({}))),
                progress: None,
                advance: Arc::new(|_, _| Box::pin(async { Ok(()) })),
                read_output: None,
                delegation: Some(Delegation {
                    max_generation: 1,
                    max_children: 1,
                    targets: vec![wf_config("helper", Some(vec!["clock".into()]), deferred)],
                }),
                configuration: None,
                configuration_declaration: Default::default(),
                knowledge: Default::default(),
                recall: None,
            })
            .unwrap(),
        )
    };
    let flow_omitted = hash_of(flow(None), registered()).await;
    assert_eq!(
        hash_of(flow(Some(Vec::new())), registered()).await,
        flow_omitted
    );
    assert_ne!(
        hash_of(flow(Some(vec!["clock".into()])), registered()).await,
        flow_omitted
    );

    let looped = |deferred: Option<Vec<String>>| {
        Channel::Loop(
            define_loop_channel(LoopChannel {
                name: "tick".into(),
                version: "1".into(),
                interval_ms: 3_600_000,
                configurations: vec![wf_config("main", Some(vec!["clock".into()]), deferred)],
                timeout_ms: None,
                max_model_calls: None,
                max_tool_calls: None,
                max_concurrent_tools: None,
                initial: Arc::new(|_| Ok(json!({}))),
                progress: None,
                advance: Arc::new(|_, _| Box::pin(async { Ok(()) })),
                read_output: None,
                delegation: None,
                configuration: None,
                configuration_declaration: Default::default(),
                knowledge: Default::default(),
                recall: None,
            })
            .unwrap(),
        )
    };
    let loop_omitted = hash_of(looped(None), registered()).await;
    assert_eq!(
        hash_of(looped(Some(Vec::new())), registered()).await,
        loop_omitted
    );
    assert_ne!(
        hash_of(looped(Some(vec!["clock".into()])), registered()).await,
        loop_omitted
    );

    let opened = define_interactive_channel(InteractiveChannel {
        deferred_tools: Some(vec!["clock".into()]),
        configuration: Some(json!({"conversations": {"main": {"tools": ["clock"]}}})),
        ..interactive_base()
    })
    .unwrap();
    let dir = TempDir::new().unwrap();
    let (protocol, _) = ScriptedProtocol::new(vec![]);
    let server = server_for(
        &dir,
        Channel::Interactive(opened),
        protocol,
        registered(),
        allow_all(),
        provider(8192),
    )
    .unwrap();
    let session = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let view = session.configuration().unwrap();
    assert_eq!(
        view["options"]["conversations"]["main"]["tools"],
        json!(["clock"])
    );
    assert!(
        view["options"]["conversations"]["main"]
            .get("deferredTools")
            .is_none()
    );
    assert!(
        view["values"]["conversations"]["main"]
            .get("deferredTools")
            .is_none()
    );
    let branch_id = view["branchId"].as_str().unwrap();
    let err = session
        .configure(
            &json!({"conversations": {"main": {"deferredTools": ["clock"]}}}),
            Some(branch_id),
        )
        .unwrap_err();
    assert_eq!(err.code, "invalid-configuration");
    let after = session.configuration().unwrap();
    assert_eq!(
        after["values"]["conversations"]["main"]["tools"],
        json!(["clock"])
    );
    assert!(
        after["values"]["conversations"]["main"]
            .get("deferredTools")
            .is_none()
    );
    server.close().await;
}

#[tokio::test]
async fn first_interactive_answer_hides_only_deferred_schema_and_child_keeps_its_own_list() {
    let parent_steps = Arc::new(Mutex::new(VecDeque::from(vec![
        call_step(
            "conversation_create",
            json!({"key": "c", "target": "helper", "material": "m"}),
        ),
        text_step("done"),
    ])));
    let child_steps = Arc::new(Mutex::new(VecDeque::from(vec![call_step(
        "end",
        json!({"answer": "child done"}),
    )])));
    let requests = Arc::new(Mutex::new(Vec::new()));
    let protocol = Arc::new(CustomProtocol {
        requests: Arc::clone(&requests),
        handler: Arc::new(move |request| {
            let first = request["payload"]["messages"][0]["content"]
                .as_str()
                .unwrap_or_default();
            if first.contains("Help the child.") {
                child_steps.lock().unwrap().pop_front().unwrap()
            } else {
                parent_steps.lock().unwrap().pop_front().unwrap()
            }
        }),
    });
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat.".into(),
        tools: Some(vec!["clock".into(), "orders_lookup".into()]),
        deferred_tools: Some(vec!["orders_lookup".into()]),
        delegation: Some(Delegation {
            max_generation: 1,
            max_children: 1,
            targets: vec![WorkflowConfiguration {
                name: "helper".into(),
                model: "prov/text".into(),
                instructions: "Help the child.".into(),
                tools: Some(vec!["orders_lookup".into()]),
                deferred_tools: None,
                end: Some(schema_end()),
                ..Default::default()
            }],
        }),
        ..Default::default()
    })
    .unwrap();
    let dir = TempDir::new().unwrap();
    let server = server_for(
        &dir,
        Channel::Interactive(channel),
        protocol,
        vec![
            uncalled_tool("clock", "Read the clock.", &[]),
            uncalled_tool("orders_lookup", "Look up one order.", &[]),
        ],
        allow_all(),
        provider(8192),
    )
    .unwrap();
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &sid, principal(), None)
        .await
        .unwrap();
    let outcome = tokio::time::timeout(WAIT, session.submit("r1", "go").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(outcome, json!({"status": "completed", "output": "done"}));

    let captured = requests.lock().unwrap().clone();
    let main = &captured[0];
    let main_names = tool_names(main);
    let filtered: Vec<&str> = main_names
        .iter()
        .map(String::as_str)
        .filter(|name| matches!(*name, "clock" | "orders_lookup" | "search_tools"))
        .collect();
    assert_eq!(filtered, vec!["clock", "search_tools"]);
    assert!(main_names.iter().any(|name| name == "read_artifact"));
    assert!(main_names.iter().any(|name| name == "conversation_create"));
    assert!(!main_names.iter().any(|name| name == "orders_lookup"));
    let search_spec = main["payload"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|spec| spec["name"] == "search_tools")
        .unwrap();
    assert_eq!(search_spec["parameters"], schema_search());
    assert!(main["payload"].get("discoverableTools").is_none());

    let records = journal_records(dir.path(), "chat", &sid);
    let frozen = records
        .iter()
        .find(|(id, value)| id.starts_with("request:") && value["discoverableTools"].is_array())
        .map(|(_, value)| value)
        .expect("missing discoverableTools on frozen request");
    assert_eq!(frozen["discoverableTools"], json!(["orders_lookup"]));

    let child_request = captured
        .iter()
        .find(|request| {
            request["payload"]["messages"][0]["content"]
                .as_str()
                .unwrap_or_default()
                .contains("Help the child.")
        })
        .expect("missing child request");
    let child_names = tool_names(child_request);
    assert!(child_names.iter().any(|name| name == "orders_lookup"));
    assert!(!child_names.iter().any(|name| name == "search_tools"));
    assert!(child_names.iter().any(|name| name == "end"));
    server.close().await;
}

#[tokio::test]
async fn empty_list_narrowed_selection_and_direct_request_add_no_search_tool() {
    let clock = || uncalled_tool("clock", "Read the clock.", &[]);
    let orders = || uncalled_tool("orders_lookup", "Look up one order.", &[]);

    // 1. Empty deferred_tools shows all tools and no search_tools.
    let dir = TempDir::new().unwrap();
    let (protocol, requests) = ScriptedProtocol::new(vec![text_step("done")]);
    let shown = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat.".into(),
        tools: Some(vec!["clock".into(), "orders_lookup".into()]),
        deferred_tools: Some(Vec::new()),
        ..Default::default()
    })
    .unwrap();
    let server = server_for(
        &dir,
        Channel::Interactive(shown),
        protocol,
        vec![clock(), orders()],
        allow_all(),
        provider(8192),
    )
    .unwrap();
    let session = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let outcome = tokio::time::timeout(WAIT, session.submit("r1", "go").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(outcome["status"], "completed");
    let names: Vec<String> = tool_names(&requests.lock().unwrap()[0])
        .into_iter()
        .filter(|name| !name.starts_with("read_"))
        .collect();
    assert_eq!(names, vec!["clock", "orders_lookup"]);
    server.close().await;

    // 2. Configuration narrows away all deferred tools -> no search_tools.
    let dir = TempDir::new().unwrap();
    let (protocol, requests) = ScriptedProtocol::new(vec![text_step("done")]);
    let narrowed = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat.".into(),
        tools: Some(vec!["clock".into(), "orders_lookup".into()]),
        deferred_tools: Some(vec!["orders_lookup".into()]),
        configuration: Some(
            json!({"conversations": {"main": {"tools": ["clock", "orders_lookup"]}}}),
        ),
        ..Default::default()
    })
    .unwrap();
    let server = server_for(
        &dir,
        Channel::Interactive(narrowed),
        protocol,
        vec![clock(), orders()],
        allow_all(),
        provider(8192),
    )
    .unwrap();
    let session = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let view = session.configuration().unwrap();
    session
        .configure(
            &json!({"conversations": {"main": {"tools": ["clock"]}}}),
            view["branchId"].as_str(),
        )
        .unwrap();
    let outcome = tokio::time::timeout(WAIT, session.submit("r1", "go").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(outcome["status"], "completed");
    let names: Vec<String> = tool_names(&requests.lock().unwrap()[0])
        .into_iter()
        .filter(|name| name != "read_artifact")
        .collect();
    assert_eq!(names, vec!["clock"]);
    server.close().await;

    // 3. Workflow direct request stays tool-less while investigation gets search_tools.
    let dir = TempDir::new().unwrap();
    let (protocol, requests) = ScriptedProtocol::new(vec![
        text_step("direct"),
        call_step("end", json!({"answer": "found"})),
    ]);
    let flow = define_workflow_channel(WorkflowChannel {
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![wf_config(
            "main",
            Some(vec!["clock".into(), "orders_lookup".into()]),
            Some(vec!["orders_lookup".into()]),
        )],
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        timeout_ms: None,
        initial: Arc::new(|_| Ok(json!({}))),
        progress: None,
        advance: Arc::new(|_, context: WorkflowContext| {
            Box::pin(async move {
                context.request("d", "main", Some("material")).await?;
                let candidate = context.investigate("k", "main", Some("go")).await?;
                context.finish(candidate)?;
                Ok(())
            })
        }),
        read_output: None,
        delegation: None,
        configuration: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        recall: None,
    })
    .unwrap();
    let server = server_for(
        &dir,
        Channel::Workflow(flow),
        protocol,
        vec![clock(), orders()],
        allow_all(),
        provider(8192),
    )
    .unwrap();
    let session = server
        .create_session("flow", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let outcome = tokio::time::timeout(WAIT, session.submit("r1", "{}").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(
        outcome,
        json!({"status": "completed", "output": {"answer": "found"}})
    );
    let captured = requests.lock().unwrap().clone();
    assert!(captured[0]["payload"].get("tools").is_none());
    let inv_names = tool_names(&captured[1]);
    assert!(inv_names.iter().any(|name| name == "end"));
    assert!(inv_names.iter().any(|name| name == "search_tools"));
    assert!(inv_names.iter().any(|name| name == "clock"));
    assert!(!inv_names.iter().any(|name| name == "orders_lookup"));
    server.close().await;

    // 4. Generation stays tool-less.
    let dir = TempDir::new().unwrap();
    let (protocol, requests) = ScriptedProtocol::new(vec![text_step("done")]);
    let generation = define_generation_channel(GenerationChannel {
        name: "once".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Answer.".into(),
        ..Default::default()
    })
    .unwrap();
    let server = server_for(
        &dir,
        Channel::Generation(generation),
        protocol,
        vec![],
        allow_all(),
        provider(8192),
    )
    .unwrap();
    let session = server
        .create_session("once", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let outcome = tokio::time::timeout(WAIT, session.submit("r1", "go").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(outcome["status"], "completed");
    assert!(
        requests.lock().unwrap()[0]["payload"]
            .get("tools")
            .is_none()
    );
    server.close().await;
}

#[tokio::test]
async fn ask_sample_and_summary_sample_stay_toolless_while_answer_can_search() {
    // 1. Ask sample stays tool-less while main answer declares search_tools.
    let requests = Arc::new(Mutex::new(Vec::new()));
    let ask_seen = Arc::new(Mutex::new(None::<Value>));
    let child_step = Arc::new(AtomicUsize::new(0));
    let parent_step = Arc::new(AtomicUsize::new(0));
    let ask_seen_cb = Arc::clone(&ask_seen);
    let protocol = Arc::new(CustomProtocol {
        requests: Arc::clone(&requests),
        handler: Arc::new(move |request| {
            let messages = request["payload"]["messages"].as_array().unwrap();
            if messages.len() >= 2
                && messages[messages.len() - 2]["content"].as_str() == Some(ASK_INSTRUCTION)
            {
                *ask_seen_cb.lock().unwrap() = Some(request.clone());
                return text_step("Only the closed prefix.");
            }
            let first = messages[0]["content"].as_str().unwrap_or_default();
            if first.contains("Child probe.") {
                if child_step.fetch_add(1, Ordering::SeqCst) == 0 {
                    let marker = "your parent conversation ID is ";
                    let start = first.find(marker).expect("parent id") + marker.len();
                    let rest = &first[start..];
                    let end = rest
                        .find(|ch: char| ch.is_whitespace() || matches!(ch, '.' | ';'))
                        .unwrap_or(rest.len());
                    let parent_id = &rest[..end];
                    return call_step(
                        "conversation_message",
                        json!({"mode": "ask", "conversationId": parent_id, "content": "status?"}),
                    );
                }
                return call_step("end", json!({"answer": "child done"}));
            }
            if parent_step.fetch_add(1, Ordering::SeqCst) == 0 {
                call_step(
                    "conversation_create",
                    json!({"key": "reader", "target": "reader", "material": "Ask."}),
                )
            } else {
                text_step("done")
            }
        }),
    });
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Parent probe.".into(),
        tools: Some(vec!["clock".into(), "orders_lookup".into()]),
        deferred_tools: Some(vec!["orders_lookup".into()]),
        delegation: Some(Delegation {
            max_generation: 1,
            max_children: 1,
            targets: vec![WorkflowConfiguration {
                name: "reader".into(),
                model: "prov/text".into(),
                instructions: "Child probe.".into(),
                tools: Some(vec!["clock".into()]),
                deferred_tools: None,
                end: Some(schema_end()),
                ..Default::default()
            }],
        }),
        ..Default::default()
    })
    .unwrap();
    let dir = TempDir::new().unwrap();
    let server = server_for(
        &dir,
        Channel::Interactive(channel),
        protocol,
        vec![
            uncalled_tool("clock", "Read the clock.", &[]),
            uncalled_tool("orders_lookup", "Look up one order.", &[]),
        ],
        allow_all(),
        provider(8192),
    )
    .unwrap();
    let session = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let outcome = tokio::time::timeout(WAIT, session.submit("r1", "go").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(outcome["status"], "completed");
    let ask_req = ask_seen
        .lock()
        .unwrap()
        .clone()
        .expect("missing ask request");
    assert!(ask_req["payload"].get("tools").is_none());
    assert!(
        tool_names(&requests.lock().unwrap()[0])
            .iter()
            .any(|name| name == "search_tools")
    );
    server.close().await;

    // 2. Summary sample stays tool-less while investigation answer declares search_tools.
    let summary = [
        "任务与约束",
        "事实与证据",
        "已完成动作",
        "未决问题",
        "当时的工作位置",
    ]
    .map(|heading| format!("{heading}\n无记录"))
    .join("\n");
    let material = "x".repeat(6000);
    let fetch = define_tool(ToolDefinition {
        name: "fetch".into(),
        description: "Fetch material.".into(),
        parameters: schema_fetch(),
        parse: None,
        execute: Arc::new(move |_| {
            let material = material.clone();
            Box::pin(async move { Ok(json!(material)) })
        }),
        to_model: None,
        sources: Vec::new(),
        replay: Replay::Unsafe,
    })
    .unwrap();
    let (protocol, requests) = ScriptedProtocol::new(vec![
        call_step("fetch", json!({"q": "0"})),
        call_step("fetch", json!({"q": "1"})),
        call_step("fetch", json!({"q": "2"})),
        text_step(&summary),
        call_step("end", json!({"answer": "found"})),
    ]);
    let flow = define_workflow_channel(WorkflowChannel {
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![wf_config(
            "main",
            Some(vec!["fetch".into(), "orders_lookup".into()]),
            Some(vec!["orders_lookup".into()]),
        )],
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        timeout_ms: None,
        initial: Arc::new(|_| Ok(json!({}))),
        progress: None,
        advance: Arc::new(|_, context: WorkflowContext| {
            Box::pin(async move {
                let candidate = context.investigate("k", "main", Some("go")).await?;
                context.finish(candidate)?;
                Ok(())
            })
        }),
        read_output: None,
        delegation: None,
        configuration: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        recall: None,
    })
    .unwrap();
    let dir = TempDir::new().unwrap();
    let server = server_for(
        &dir,
        Channel::Workflow(flow),
        protocol,
        vec![
            fetch,
            uncalled_tool("orders_lookup", "Look up one order.", &[]),
        ],
        allow_all(),
        provider(6000),
    )
    .unwrap();
    let session = server
        .create_session("flow", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let outcome = tokio::time::timeout(WAIT, session.submit("r1", "{}").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(
        outcome,
        json!({"status": "completed", "output": {"answer": "found"}})
    );
    let captured = requests.lock().unwrap().clone();
    let inv0_names = tool_names(&captured[0]);
    assert!(inv0_names.iter().any(|name| name == "search_tools"));
    assert!(!inv0_names.iter().any(|name| name == "orders_lookup"));
    let summary_req = captured
        .iter()
        .find(|request| {
            request["payload"]["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|message| {
                    message["content"]
                        .as_str()
                        .unwrap_or_default()
                        .contains("任务与约束")
                })
        })
        .expect("missing summary request");
    assert!(summary_req["payload"].get("tools").is_none());
    server.close().await;
}

#[tokio::test]
async fn search_returns_at_most_five_readable_entries_exact_names_first_without_calling_them() {
    let mut descriptions = HashMap::new();
    for name in ["n0", "n1", "n2", "n3", "n4", "n5"] {
        descriptions.insert(name, "shared catalog");
    }
    let capped = search_once(
        &["n0", "n1", "n2", "n3", "n4", "n5"],
        json!("shared catalog"),
        descriptions,
        allow_all(),
        HashMap::new(),
    )
    .await;
    assert_eq!(capped.outcome["status"], "completed");
    let page = directory_value(&capped.records);
    assert_eq!(page["status"], "matches");
    let names: Vec<&str> = page["matches"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, vec!["n0", "n1", "n2", "n3", "n4"]);
    let mut keys: Vec<&String> = page["matches"][0].as_object().unwrap().keys().collect();
    keys.sort();
    assert_eq!(keys, vec!["description", "name"]);

    let exact = search_once(
        &["other_hit", "exact_hit"],
        json!("exact_hit"),
        HashMap::from([("exact_hit", "other"), ("other_hit", "exact_hit mentioned")]),
        allow_all(),
        HashMap::new(),
    )
    .await;
    let exact_value = directory_value(&exact.records);
    let exact_names: Vec<&str> = exact_value["matches"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["name"].as_str().unwrap())
        .collect();
    assert_eq!(exact_names, vec!["exact_hit", "other_hit"]);

    let ordered = search_once(
        &["b_item", "a_item"],
        json!("same catalog phrase"),
        HashMap::from([
            ("a_item", "same catalog phrase"),
            ("b_item", "same catalog phrase"),
        ]),
        allow_all(),
        HashMap::new(),
    )
    .await;
    let ordered_value = directory_value(&ordered.records);
    let ordered_names: Vec<&str> = ordered_value["matches"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["name"].as_str().unwrap())
        .collect();
    assert_eq!(ordered_names, vec!["a_item", "b_item"]);

    let long = "d".repeat(4000);
    let bounded = search_once(
        &["long_lookup"],
        json!("long_lookup"),
        HashMap::from([("long_lookup", long.as_str())]),
        allow_all(),
        HashMap::new(),
    )
    .await;
    let saved = directory_value(&bounded.records);
    let receipt_bytes = serde_json::to_string(&saved).unwrap().len();
    assert!(receipt_bytes <= 2048);
    assert_eq!(saved["matches"][0]["name"], "long_lookup");
    assert!(saved["matches"][0]["description"].as_str().unwrap().len() < long.len());
}

#[tokio::test]
async fn readable_miss_blank_query_extra_field_and_unknown_directory_read_stay_distinct() {
    let searches = Arc::new(AtomicUsize::new(0));
    let searches_cb = Arc::clone(&searches);
    let missed = search_once(
        &["clock"],
        json!("not-in-the-directory"),
        HashMap::from([("clock", "Read the clock.")]),
        Arc::new(move |access| {
            if access["tool"]["name"] == "search_tools" {
                searches_cb.fetch_add(1, Ordering::SeqCst);
            }
            Decision::Allow
        }),
        HashMap::new(),
    )
    .await;
    assert_eq!(missed.outcome["status"], "completed");
    assert_eq!(
        directory_value(&missed.records),
        json!({"status": "no_match", "matches": []})
    );
    assert!(searches.load(Ordering::SeqCst) > 0);

    let blank = search_once(
        &["clock"],
        json!("   "),
        HashMap::new(),
        allow_all(),
        HashMap::new(),
    )
    .await;
    assert_eq!(blank.outcome["status"], "completed");
    let blank_rec = search_record(&blank.records);
    assert_eq!(blank_rec["status"], "failed");
    assert_eq!(blank_rec["error"]["code"], "invalid-arguments");
    assert_eq!(
        blank_rec["error"]["details"],
        json!({"constraint": "arguments", "field": "$.query", "expected": "string"})
    );
    assert!(blank_rec.get("evidence").is_none());

    // Extra field in query object.
    let dir = TempDir::new().unwrap();
    let (protocol, _) = ScriptedProtocol::new(vec![
        call_step("search_tools", json!({"query": "clock", "limit": 1})),
        text_step("done"),
    ]);
    let extra_channel = define_interactive_channel(InteractiveChannel {
        deferred_tools: Some(vec!["clock".into()]),
        ..interactive_base()
    })
    .unwrap();
    let server = server_for(
        &dir,
        Channel::Interactive(extra_channel),
        protocol,
        vec![uncalled_tool("clock", "clock", &[])],
        allow_all(),
        provider(8192),
    )
    .unwrap();
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &sid, principal(), None)
        .await
        .unwrap();
    let outcome = tokio::time::timeout(WAIT, session.submit("r1", "go").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(outcome["status"], "completed");
    let extra_records = journal_records(dir.path(), "chat", &sid);
    let extra_rec = search_record(&extra_records);
    assert_eq!(extra_rec["status"], "failed");
    assert_eq!(extra_rec["error"]["code"], "invalid-arguments");
    assert!(extra_rec.get("evidence").is_none());
    server.close().await;

    // Overlong UTF-8 query (> 256 bytes).
    let overlong = search_once(
        &["clock"],
        json!("界".repeat(100)),
        HashMap::new(),
        allow_all(),
        HashMap::new(),
    )
    .await;
    let overlong_rec = search_record(&overlong.records);
    assert_eq!(overlong_rec["status"], "failed");
    assert_eq!(overlong_rec["error"]["code"], "invalid-arguments");

    // Unknown directory read blocks the whole search with zero delivery.
    let item_reads = Arc::new(AtomicUsize::new(0));
    let item_reads_cb = Arc::clone(&item_reads);
    let unknown = search_once(
        &["orders_lookup"],
        json!("orders"),
        HashMap::from([("orders_lookup", "orders lookup")]),
        Arc::new(move |access| {
            if access["action"] == "read" && access["tool"]["name"] == "orders_lookup" {
                item_reads_cb.fetch_add(1, Ordering::SeqCst);
                return Decision::Unknown;
            }
            Decision::Allow
        }),
        HashMap::new(),
    )
    .await;
    assert_eq!(
        unknown.outcome,
        json!({"status": "blocked", "code": "authorization-unavailable"})
    );
    let unknown_rec = search_record(&unknown.records);
    assert_ne!(unknown_rec["status"], "succeeded");
    assert_eq!(unknown_rec["error"]["code"], "authorization-unavailable");
    assert!(item_reads.load(Ordering::SeqCst) > 0);
    assert_eq!(unknown.requests.len(), 1);
}

#[tokio::test]
async fn denying_search_operation_returns_refusal_and_does_not_read_or_call_directory() {
    let item_reads = Arc::new(AtomicUsize::new(0));
    let item_reads_cb = Arc::clone(&item_reads);
    let result = search_once(
        &["orders_lookup"],
        json!("orders"),
        HashMap::from([("orders_lookup", "orders lookup")]),
        Arc::new(move |access| {
            if access["action"] == "read" && access["tool"]["name"] == "orders_lookup" {
                item_reads_cb.fetch_add(1, Ordering::SeqCst);
            }
            if access["action"] == "read" && access["tool"]["name"] == "search_tools" {
                return Decision::Deny;
            }
            Decision::Allow
        }),
        HashMap::new(),
    )
    .await;
    assert_eq!(
        result.outcome,
        json!({"status": "failed", "code": "forbidden"})
    );
    let saved = search_record(&result.records);
    assert_eq!(saved["status"], "not-executed");
    assert_eq!(saved["error"]["code"], "forbidden");
    assert_eq!(item_reads.load(Ordering::SeqCst), 0);
    assert!(saved.get("evidence").is_none());
    assert_eq!(result.requests.len(), 1);
}

#[tokio::test]
async fn distinct_catalogs_exclude_denied_and_narrowed_items_and_keep_receipt_immutable() {
    let description = "Look up a remote order.";
    let allow_west = Arc::new(AtomicBool::new(false));
    let allow_west_cb = Arc::clone(&allow_west);
    let (protocol, requests) = ScriptedProtocol::new(vec![
        call_step("search_tools", json!({"query": description})),
        text_step("done"),
    ]);
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat.".into(),
        tools: Some(vec![
            "east_lookup".into(),
            "west_lookup".into(),
            "south_lookup".into(),
        ]),
        deferred_tools: Some(vec![
            "east_lookup".into(),
            "west_lookup".into(),
            "south_lookup".into(),
        ]),
        configuration: Some(json!({
            "conversations": {
                "main": {"tools": ["east_lookup", "west_lookup", "south_lookup"]}
            }
        })),
        ..Default::default()
    })
    .unwrap();
    let dir = TempDir::new().unwrap();
    let server = server_for(
        &dir,
        Channel::Interactive(channel),
        protocol,
        vec![
            uncalled_tool("east_lookup", description, &["mcp:east:lookup"]),
            uncalled_tool("west_lookup", description, &["mcp:west:lookup"]),
            uncalled_tool("south_lookup", description, &["mcp:south:lookup"]),
        ],
        Arc::new(move |access| {
            if !allow_west_cb.load(Ordering::SeqCst)
                && access["action"] == "read"
                && access["sources"].as_array().is_some_and(|sources| {
                    sources.iter().any(|s| {
                        s.as_str()
                            .is_some_and(|s| s.starts_with("tool-definition:west_"))
                    })
                })
            {
                return Decision::Deny;
            }
            Decision::Allow
        }),
        provider(8192),
    )
    .unwrap();
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &sid, principal(), None)
        .await
        .unwrap();
    let view = session.configuration().unwrap();
    session
        .configure(
            &json!({"conversations": {"main": {"tools": ["east_lookup", "west_lookup"]}}}),
            view["branchId"].as_str(),
        )
        .unwrap();
    let outcome = tokio::time::timeout(WAIT, session.submit("r1", "go").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(outcome["status"], "completed");

    let captured = requests.lock().unwrap().clone();
    assert!(
        !tool_names(&captured[0])
            .iter()
            .any(|name| name == "east_lookup")
    );
    assert!(
        tool_names(&captured[0])
            .iter()
            .any(|name| name == "search_tools")
    );

    let records = journal_records(dir.path(), "chat", &sid);
    let frozen = records
        .iter()
        .find(|(id, value)| id.starts_with("request:") && value["discoverableTools"].is_array())
        .map(|(_, value)| value)
        .unwrap();
    assert_eq!(
        frozen["discoverableTools"],
        json!(["east_lookup", "west_lookup"])
    );
    let page = directory_value(&records);
    assert_eq!(
        page["matches"],
        json!([{"name": "east_lookup", "description": description}])
    );
    let saved = format!(
        r#"{{"status":"matches","matches":[{{"name":"east_lookup","description":{}}}]}}"#,
        serde_json::to_string(description).unwrap()
    );
    let receipt = captured[1]["payload"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["role"] == "tool")
        .unwrap()["content"]
        .as_str()
        .unwrap();
    assert_eq!(receipt, saved);

    // Granting west_lookup later does not rewrite the saved receipt.
    allow_west.store(true, Ordering::SeqCst);
    let main_cid = records["conversation:main"]["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    let call_ref = search_record(&records)["callRef"]
        .as_str()
        .unwrap()
        .to_owned();
    let reread = session
        .read_tool_value(ToolValueQuery {
            request_id: "r1",
            conversation_id: Some(&main_cid),
            call_ref: &call_ref,
            field: "evidence",
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(reread["text"].as_str().unwrap()).unwrap(),
        serde_json::from_str::<Value>(&saved).unwrap()
    );
    server.close().await;
}

#[tokio::test]
async fn revoking_delivered_directory_source_refuses_saved_receipt_without_rewriting_it() {
    let reads = Arc::new(AtomicUsize::new(0));
    let reads_cb = Arc::clone(&reads);
    let (protocol, requests) = ScriptedProtocol::new(vec![
        call_step("search_tools", json!({"query": "orders"})),
        text_step("done"),
    ]);
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat.".into(),
        tools: Some(vec!["clock".into(), "orders_lookup".into()]),
        deferred_tools: Some(vec!["orders_lookup".into()]),
        ..Default::default()
    })
    .unwrap();
    let dir = TempDir::new().unwrap();
    let server = server_for(
        &dir,
        Channel::Interactive(channel),
        protocol,
        vec![
            uncalled_tool("clock", "Read the clock.", &[]),
            uncalled_tool("orders_lookup", "orders lookup", &["orders-catalog"]),
        ],
        Arc::new(move |access| {
            if access["action"] == "read"
                && access["sources"].as_array().is_some_and(|sources| {
                    sources
                        .iter()
                        .any(|source| source == "tool-definition:orders_lookup")
                })
            {
                let count = reads_cb.fetch_add(1, Ordering::SeqCst) + 1;
                if count > 2 {
                    return Decision::Deny;
                }
            }
            Decision::Allow
        }),
        provider(8192),
    )
    .unwrap();
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &sid, principal(), None)
        .await
        .unwrap();
    let outcome = tokio::time::timeout(WAIT, session.submit("r1", "go").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(outcome, json!({"status": "failed", "code": "forbidden"}));
    assert_eq!(requests.lock().unwrap().len(), 1);

    let records = journal_records(dir.path(), "chat", &sid);
    let saved = search_record(&records);
    assert_eq!(saved["status"], "succeeded");
    assert_eq!(
        directory_value(&records)["matches"],
        json!([{"name": "orders_lookup", "description": "orders lookup"}])
    );
    assert_eq!(
        saved["sources"],
        json!(["tool-definition:orders_lookup", "orders-catalog"])
    );

    assert_eq!(
        session.messages(MessageQuery::default()).unwrap_err().code,
        "forbidden"
    );
    let main_cid = records["conversation:main"]["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    let call_ref = saved["callRef"].as_str().unwrap().to_owned();
    assert_eq!(
        session
            .read_tool_value(ToolValueQuery {
                request_id: "r1",
                conversation_id: Some(&main_cid),
                call_ref: &call_ref,
                field: "evidence",
                ..Default::default()
            })
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        directory_value(&journal_records(dir.path(), "chat", &sid))["matches"],
        json!([{"name": "orders_lookup", "description": "orders lookup"}])
    );

    let outcome2 = tokio::time::timeout(WAIT, session.submit("r2", "again").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(outcome2, json!({"status": "failed", "code": "forbidden"}));
    assert_eq!(requests.lock().unwrap().len(), 1);
    assert_eq!(
        directory_value(&journal_records(dir.path(), "chat", &sid))["matches"],
        json!([{"name": "orders_lookup", "description": "orders lookup"}])
    );
    server.close().await;
}
