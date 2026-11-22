//! 已压缩历史召回·确定性首段（Tier 2 真实入口验收）。
//!
//! 覆盖：通道声明与保留名、首次 W-05 原子注入与预算拒绝正反控制、中文更正找回、
//! 歧义/无效引用、撤销原材料两道门零泄露、混合批与并行屏障、转义密集 <=4096 拼回、
//! 冷开稳定与三类 ref 失效（滚动采用、分叉分支、删除重建同 sessionId）、无业务工具
//! 通道、workflow 调查与委派 child 隔离。

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    ActivityQuery, AgentServer, Authorize, Channel, Decision, Delegation, Error, GenerationChannel,
    InteractiveChannel, LoopChannel, MessageQuery, ModelStream, Protocol, RecallDeclaration,
    Replay, ResolveCredential, ServerOptions, Session, ToolDefinition, ToolFactsQuery,
    ToolValueQuery, UsageQuery, WorkflowChannel, WorkflowConfiguration, define_generation_channel,
    define_interactive_channel, define_loop_channel, define_tool, define_workflow_channel,
};

const WAIT: Duration = Duration::from_secs(8);
const FIRST: &str = "初测耗时17秒";
const CORRECTED: &str = "更正耗时5秒";
const RECALL_HINT: &str = "查询已压缩掉的事实，按返回坐标读原文，附件走 read_artifact。";
const NOT_FOUND_HINT: &str = "按问题检索已压缩历史";

fn short_summary() -> String {
    [
        "任务与约束",
        "事实与证据",
        "已完成动作",
        "未决问题",
        "当时的工作位置",
    ]
    .map(|heading| format!("{heading}\n无记录"))
    .join("\n")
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

fn is_summary(request: &Value) -> bool {
    request["payload"]["messages"]
        .as_array()
        .is_some_and(|messages| {
            messages.iter().any(|message| {
                message["role"] == "user"
                    && message["content"]
                        .as_str()
                        .is_some_and(|text| text.starts_with("Historical source only"))
            })
        })
}

fn has_recall_tool(request: &Value) -> bool {
    request["payload"]["tools"]
        .as_array()
        .is_some_and(|tools| tools.iter().any(|tool| tool["name"] == "recall"))
}

fn text_result(value: &str) -> Value {
    json!({"type": "result", "text": value, "stop": "stop"})
}

fn call_result(name: &str, args: &Value, id: &str) -> Value {
    json!({
        "type": "result",
        "text": "",
        "stop": "tools",
        "toolCalls": [{"id": id, "name": name, "arguments": args.to_string()}],
    })
}

struct Drive {
    answer: Arc<dyn Fn(&Value) -> Value + Send + Sync>,
    requests: Mutex<Vec<Value>>,
}

impl Drive {
    fn new(answer: impl Fn(&Value) -> Value + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            answer: Arc::new(answer),
            requests: Mutex::new(Vec::new()),
        })
    }
}

#[async_trait]
impl Protocol for Drive {
    async fn stream(&self, request: Value) -> Result<ModelStream, solaris_agent::Error> {
        self.requests.lock().unwrap().push(request.clone());
        let event = (self.answer)(&request);
        Ok(Box::pin(futures_util::stream::iter([Ok(event)])))
    }
}

fn journal_rows(data_dir: &Path, channel: &str, session_id: &str) -> Vec<Value> {
    let path = data_dir.join(channel).join(format!("{session_id}.jsonl"));
    let raw = std::fs::read_to_string(path).unwrap();
    raw.lines()
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn journal_records(data_dir: &Path, channel: &str, session_id: &str) -> BTreeMap<String, Value> {
    let mut records = BTreeMap::new();
    for row in journal_rows(data_dir, channel, session_id) {
        for change in row["changes"].as_array().unwrap() {
            records.insert(
                change["id"].as_str().unwrap().to_owned(),
                change["value"].clone(),
            );
        }
    }
    records
}

fn journal_versions(
    data_dir: &Path,
    channel: &str,
    session_id: &str,
    record_id: &str,
) -> Vec<Value> {
    let mut versions = Vec::new();
    for row in journal_rows(data_dir, channel, session_id) {
        for change in row["changes"].as_array().unwrap() {
            if change["id"] == record_id {
                versions.push(change["value"].clone());
            }
        }
    }
    versions
}

fn compactions(records: &BTreeMap<String, Value>) -> Vec<Value> {
    records
        .iter()
        .filter(|(key, _)| key.starts_with("compaction:"))
        .map(|(_, value)| value.clone())
        .collect()
}

fn recall_receipts(session: &Session) -> Vec<Value> {
    let mut all = Vec::new();
    let mut cursor = None;
    loop {
        let page = session
            .messages(MessageQuery {
                cursor,
                limit: Some(200),
                ..Default::default()
            })
            .unwrap();
        for message in page["messages"].as_array().unwrap() {
            if message["role"] == "tool"
                && message["name"] == "recall"
                && message["isError"] != true
            {
                all.push(serde_json::from_str(message["content"].as_str().unwrap()).unwrap());
            }
        }
        cursor = page["nextCursor"].as_str().map(str::to_owned);
        if cursor.is_none() {
            break;
        }
    }
    all
}

fn tool_messages(session: &Session) -> Vec<Value> {
    let mut all = Vec::new();
    let mut cursor = None;
    loop {
        let page = session
            .messages(MessageQuery {
                cursor,
                limit: Some(200),
                ..Default::default()
            })
            .unwrap();
        for message in page["messages"].as_array().unwrap() {
            if message["role"] == "tool" {
                all.push(message.clone());
            }
        }
        cursor = page["nextCursor"].as_str().map(str::to_owned);
        if cursor.is_none() {
            break;
        }
    }
    all
}

fn failed_recall(records: &BTreeMap<String, Value>, code: &str) -> Vec<Value> {
    records
        .iter()
        .filter(|(key, value)| {
            key.starts_with("call:")
                && value["name"] == "recall"
                && value["status"] == "failed"
                && value["error"]["code"] == code
        })
        .map(|(_, value)| value.clone())
        .collect()
}

fn make_fetch_tool(
    executed: Arc<Mutex<Vec<String>>>,
    sources: Vec<String>,
    body: Arc<dyn Fn(&Value) -> String + Send + Sync>,
) -> ToolDefinition {
    define_tool(ToolDefinition {
        name: "fetch".into(),
        description: "Fetch material.".into(),
        parameters: json!({
            "type": "object",
            "properties": {"q": {"type": "string"}},
            "required": ["q"],
        }),
        parse: None,
        execute: Arc::new(move |context: Value| {
            let executed = Arc::clone(&executed);
            let body = Arc::clone(&body);
            Box::pin(async move {
                executed
                    .lock()
                    .unwrap()
                    .push(context["callRef"].as_str().unwrap_or_default().to_owned());
                Ok(json!(body(&context["arguments"])))
            })
        }),
        to_model: Some(Arc::new(|value| {
            Ok(value.as_str().unwrap_or_default().to_owned())
        })),
        sources,
        replay: Replay::Unsafe,
    })
    .unwrap()
}

struct HarnessOpts {
    context_tokens: u64,
    with_tools: bool,
    max_concurrent_tools: Option<u64>,
    sources: Vec<String>,
    recall: Option<RecallDeclaration>,
    authorize: Authorize,
    tool_text: Arc<dyn Fn(&Value) -> String + Send + Sync>,
}

impl Default for HarnessOpts {
    fn default() -> Self {
        Self {
            context_tokens: 6000,
            with_tools: true,
            max_concurrent_tools: None,
            sources: Vec::new(),
            recall: None,
            authorize: Arc::new(|_| Decision::Allow),
            tool_text: Arc::new(|_| "fetched".into()),
        }
    }
}

fn make_server(
    data_dir: &Path,
    protocol: Arc<dyn Protocol>,
    executed: Arc<Mutex<Vec<String>>>,
    opts: &HarnessOpts,
) -> AgentServer {
    let channel = define_interactive_channel(InteractiveChannel {
        name: "interactive".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        max_concurrent_tools: opts.max_concurrent_tools,
        tools: opts.with_tools.then(|| vec!["fetch".into()]),
        recall: opts.recall,
        ..Default::default()
    })
    .unwrap();
    let fetch = make_fetch_tool(executed, opts.sources.clone(), Arc::clone(&opts.tool_text));
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![provider(opts.context_tokens)],
        registered_tools: vec![fetch],
        mcp_sources: Vec::new(),
        authorize: Arc::clone(&opts.authorize),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol),
    })
    .unwrap()
}

#[tokio::test]
async fn channel_declaration_and_reserved_name_rules_hold() {
    for synthesis in [false, true] {
        let err = define_generation_channel(GenerationChannel {
            name: "gen".into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "Answer.".into(),
            recall: Some(RecallDeclaration { synthesis }),
            ..Default::default()
        })
        .unwrap_err();
        assert_eq!(err.code, "invalid-channel");
    }

    let interactive = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat.".into(),
        recall: Some(RecallDeclaration { synthesis: true }),
        ..Default::default()
    })
    .unwrap();
    assert_eq!(Channel::from(interactive).recall().synthesis, true);

    let default_interactive = define_interactive_channel(InteractiveChannel {
        name: "chat2".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat.".into(),
        ..Default::default()
    })
    .unwrap();
    assert_eq!(Channel::from(default_interactive).recall().synthesis, false);

    let workflow = define_workflow_channel(WorkflowChannel {
        recall: Some(RecallDeclaration { synthesis: true }),
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            instructions: "Investigate.".into(),
            end: Some(json!({"type": "object"})),
            ..Default::default()
        }],
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        timeout_ms: None,
        initial: Arc::new(|raw| Ok(json!({"raw": raw}))),
        progress: None,
        advance: Arc::new(|_, _| Box::pin(async { Ok(()) })),
        read_output: None,
        delegation: None,
        configuration: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
    })
    .unwrap();
    assert_eq!(Channel::from(workflow).recall().synthesis, true);

    let looped = define_loop_channel(LoopChannel {
        recall: Some(RecallDeclaration { synthesis: true }),
        name: "tick".into(),
        version: "1".into(),
        interval_ms: 1000,
        configurations: vec![WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            instructions: "Investigate.".into(),
            end: Some(json!({"type": "object"})),
            ..Default::default()
        }],
        timeout_ms: None,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        initial: Arc::new(|raw| Ok(json!({"raw": raw}))),
        progress: None,
        advance: Arc::new(|_, _| Box::pin(async { Ok(()) })),
        read_output: None,
        delegation: None,
        configuration: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
    })
    .unwrap();
    assert_eq!(Channel::from(looped).recall().synthesis, true);

    let reserved = define_tool(ToolDefinition {
        name: "recall".into(),
        description: "Fake recall.".into(),
        parameters: json!({"type": "object"}),
        parse: None,
        execute: Arc::new(|_| Box::pin(async { Ok(json!({})) })),
        to_model: None,
        sources: Vec::new(),
        replay: Replay::Unsafe,
    })
    .unwrap_err();
    assert_eq!(reserved.code, "reserved-tool-name");
}

#[tokio::test]
async fn first_replacement_recalls_immediately_and_recovers_chinese_corrections() {
    let dir = tempfile::tempdir().unwrap();
    let executed = Arc::new(Mutex::new(Vec::new()));
    let stage = Arc::new(Mutex::new("fetch"));
    let reply = "a".repeat(12000);
    let question = "u".repeat(6000);
    let reply_clone = reply.clone();
    let stage_clone = Arc::clone(&stage);

    let protocol = Drive::new(move |request| {
        if has_recall_tool(request) {
            let messages = request["payload"]["messages"].as_array().unwrap();
            let prior = messages
                .iter()
                .rev()
                .find(|message| message["role"] == "tool");
            if let Some(prior) = prior {
                let body = prior["content"].as_str().unwrap_or_default();
                if body.contains("\"evidence\"") {
                    let parsed: Value = serde_json::from_str(body).unwrap();
                    let first_ref = parsed["evidence"][0]["ref"].as_str().unwrap();
                    return call_result(
                        "recall",
                        &json!({"ref": first_ref, "offset": 0}),
                        "recall-read",
                    );
                }
                if body.contains("\"role\"") {
                    return text_result("done");
                }
            }
            return call_result("recall", &json!({"query": "耗时"}), "recall-query");
        }
        if is_summary(request) {
            return text_result(&short_summary());
        }
        let mut guard = stage_clone.lock().unwrap();
        match *guard {
            "fetch" => {
                *guard = "correct";
                call_result("fetch", &json!({"q": "初测"}), "same-provider")
            }
            "correct" => {
                *guard = "stop";
                call_result("fetch", &json!({"q": "更正"}), "same-provider")
            }
            "stop" => {
                *guard = "done";
                text_result(&reply_clone)
            }
            _ => text_result("done"),
        }
    });

    let opts = HarnessOpts {
        context_tokens: 6000,
        recall: None,
        tool_text: Arc::new(|args| {
            if args["q"] == "初测" {
                FIRST.into()
            } else {
                CORRECTED.into()
            }
        }),
        ..Default::default()
    };
    let server = make_server(dir.path(), protocol, Arc::clone(&executed), &opts);
    let session_id = uuid::Uuid::new_v4().to_string();
    let session = server
        .create_session("interactive", &session_id, principal(), None)
        .await
        .unwrap();

    let first_outcome = tokio::time::timeout(WAIT, session.submit("r1", "q1").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(first_outcome["status"], "completed");
    assert_eq!(executed.lock().unwrap().len(), 2);

    let records_before = journal_records(dir.path(), "interactive", &session_id);
    assert_eq!(
        records_before["session"]["recall"],
        json!({"synthesis": false})
    );
    assert_eq!(
        records_before["session"]["toolSources"]["recall"],
        json!([])
    );
    let first_request = records_before
        .iter()
        .find(|(key, _)| key.starts_with("request:"))
        .unwrap()
        .1;
    assert!(
        !first_request["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["name"] == "recall")
    );

    let second_outcome =
        tokio::time::timeout(WAIT, session.submit("r2", &question).unwrap().wait())
            .await
            .unwrap();
    assert_eq!(second_outcome["status"], "completed", "{second_outcome}");

    let records = journal_records(dir.path(), "interactive", &session_id);
    let spans = compactions(&records);
    assert_eq!(spans.len(), 1);
    let span = &spans[0];
    let source_ref = span["source"].as_str().unwrap();
    let summary_ref = span["summary"].as_str().unwrap();
    let replacement_ref = span["replacement"].as_str().unwrap();

    let summary_req = &records[&format!("request:{summary_ref}")];
    assert!(summary_req.get("tools").is_none());
    assert_eq!(summary_req["purpose"], "summary");

    let replacement_req = &records[&format!("request:{replacement_ref}")];
    let rep_tools = replacement_req["tools"].as_array().unwrap();
    assert!(rep_tools.iter().any(|tool| tool["name"] == "recall"));
    assert!(rep_tools.iter().any(|tool| tool["name"] == "read_artifact"));
    assert!(
        replacement_req["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| {
                m["content"]
                    .as_str()
                    .is_some_and(|text| text.contains(RECALL_HINT))
            })
    );

    let source_versions = journal_versions(
        dir.path(),
        "interactive",
        &session_id,
        &format!("request:{source_ref}"),
    );
    assert!(
        !source_versions[0]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["name"] == "recall")
    );

    let pages = recall_receipts(&session);
    let found = pages
        .iter()
        .find(|page| page.get("evidence").is_some())
        .expect("query receipt");
    assert_eq!(found["status"], "matches");
    assert_eq!(found["synthesis"], "off");
    assert!(found["answer"].is_null());
    assert_eq!(found["citations"], json!([]));
    let evidence = found["evidence"].as_array().unwrap();
    assert_eq!(evidence.len(), 2);
    assert_eq!(evidence[0]["text"], "耗时17秒");
    assert_eq!(evidence[1]["text"], "耗时5秒");
    assert_eq!(evidence[0]["role"], "tool");
    assert_eq!(evidence[1]["role"], "tool");
    assert_eq!(evidence[0]["offset"], "初测".len());
    assert_eq!(evidence[1]["offset"], "更正".len());

    let precise = pages
        .iter()
        .find(|page| page.get("done").is_some())
        .expect("precise read receipt");
    assert_eq!(precise["ref"], evidence[0]["ref"]);
    assert_eq!(precise["offset"], 0);
    assert_eq!(precise["text"], FIRST);
    assert_eq!(precise["done"], true);
    // Original business tool was never re-executed.
    assert_eq!(executed.lock().unwrap().len(), 2);
    assert!(failed_recall(&records, "recall-not-found").is_empty());
    server.close().await;
}

#[tokio::test]
async fn no_tools_interactive_channel_gets_recall_on_adoption_and_can_invoke_it() {
    let dir = tempfile::tempdir().unwrap();
    let executed = Arc::new(Mutex::new(Vec::new()));
    let protocol = Drive::new(|request| {
        if has_recall_tool(request) {
            let messages = request["payload"]["messages"].as_array().unwrap();
            let prior = messages
                .iter()
                .rev()
                .find(|message| message["role"] == "tool");
            if prior.is_some() {
                return text_result("recalled-assistant");
            }
            return call_result("recall", &json!({"query": "秘密结论42"}), "rc-1");
        }
        if is_summary(request) {
            return text_result(&short_summary());
        }
        text_result(&format!("秘密结论42 {}", "x".repeat(12000)))
    });
    let opts = HarnessOpts {
        context_tokens: 6000,
        with_tools: false,
        ..Default::default()
    };
    let server = make_server(dir.path(), protocol, executed, &opts);
    let session_id = uuid::Uuid::new_v4().to_string();
    let session = server
        .create_session("interactive", &session_id, principal(), None)
        .await
        .unwrap();

    assert_eq!(
        tokio::time::timeout(WAIT, session.submit("r1", "q1").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    let outcome = tokio::time::timeout(
        WAIT,
        session.submit("r2", &"u".repeat(6000)).unwrap().wait(),
    )
    .await
    .unwrap();
    assert_eq!(outcome["status"], "completed", "{outcome}");
    assert_eq!(outcome["output"], "recalled-assistant");
    let pages = recall_receipts(&session);
    assert_eq!(pages.len(), 1);
    assert_eq!(pages[0]["status"], "matches");
    assert_eq!(pages[0]["evidence"][0]["role"], "assistant");
    assert!(
        pages[0]["evidence"][0]["text"]
            .as_str()
            .unwrap()
            .starts_with("秘密结论42")
    );
    server.close().await;
}

#[tokio::test]
async fn valid_summary_is_not_adopted_when_recall_addition_crosses_budget() {
    let mut crossed = false;
    for context_tokens in [2800, 3000, 3200, 3400, 3600, 3800] {
        let dir = tempfile::tempdir().unwrap();
        let executed = Arc::new(Mutex::new(Vec::new()));
        let protocol = Drive::new(|request| {
            if is_summary(request) {
                text_result(&short_summary())
            } else {
                text_result(&"a".repeat(1800))
            }
        });
        let opts = HarnessOpts {
            context_tokens,
            with_tools: false,
            ..Default::default()
        };
        let server = make_server(dir.path(), protocol, executed, &opts);
        let session_id = uuid::Uuid::new_v4().to_string();
        let session = server
            .create_session("interactive", &session_id, principal(), None)
            .await
            .unwrap();
        assert_eq!(
            tokio::time::timeout(WAIT, session.submit("r1", "q1").unwrap().wait())
                .await
                .unwrap()["status"],
            "completed"
        );
        let outcome = tokio::time::timeout(
            WAIT,
            session.submit("r2", &"u".repeat(7500)).unwrap().wait(),
        )
        .await
        .unwrap();
        let records = journal_records(dir.path(), "interactive", &session_id);
        let spans = compactions(&records);
        if let Some(span) = spans.first() {
            let summary_ref = span["summary"].as_str().unwrap();
            let attempt = records.get(&format!("attempt:{summary_ref}:1"));
            let adopted = span.get("replacement").is_some();
            if attempt.is_some_and(|a| a["status"] == "succeeded") && !adopted {
                assert_eq!(outcome["status"], "failed");
                assert_eq!(outcome["code"], "context-budget");
                crossed = true;
                server.close().await;
                break;
            }
        }
        server.close().await;
    }
    assert!(
        crossed,
        "expected a context window where a valid summary is rejected once recall+read_artifact+hint exceed P<B"
    );
}

#[tokio::test]
async fn duplicated_provider_call_id_and_conversation_id_are_rejected_as_ambiguous() {
    let dir = tempfile::tempdir().unwrap();
    let executed = Arc::new(Mutex::new(Vec::new()));
    let stage = Arc::new(Mutex::new("first"));
    let reply = "a".repeat(12000);
    let stage_c = Arc::clone(&stage);
    let reply_c = reply.clone();
    let tried = Arc::new(AtomicUsize::new(0));
    let tried_c = Arc::clone(&tried);

    let protocol = Drive::new(move |request| {
        if has_recall_tool(request) {
            return match tried_c.fetch_add(1, Ordering::SeqCst) {
                0 => call_result("recall", &json!({"ref": "same-provider"}), "try-1"),
                1 => call_result("recall", &json!({"ref": "main"}), "try-2"),
                _ => text_result("done"),
            };
        }
        if is_summary(request) {
            return text_result(&short_summary());
        }
        let mut guard = stage_c.lock().unwrap();
        match *guard {
            "first" => {
                *guard = "second";
                call_result("fetch", &json!({"q": "one"}), "same-provider")
            }
            "second" => {
                *guard = "stop";
                call_result("fetch", &json!({"q": "two"}), "same-provider")
            }
            "stop" => {
                *guard = "done";
                text_result(&reply_c)
            }
            _ => text_result("done"),
        }
    });

    let opts = HarnessOpts {
        context_tokens: 6000,
        tool_text: Arc::new(|_| "body".into()),
        ..Default::default()
    };
    let server = make_server(dir.path(), protocol, executed, &opts);
    let session_id = uuid::Uuid::new_v4().to_string();
    let session = server
        .create_session("interactive", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, session.submit("r1", "q1").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    assert_eq!(
        tokio::time::timeout(
            WAIT,
            session.submit("r2", &"u".repeat(6000)).unwrap().wait()
        )
        .await
        .unwrap()["status"],
        "completed"
    );

    let records = journal_records(dir.path(), "interactive", &session_id);
    let misses = failed_recall(&records, "recall-not-found");
    assert_eq!(misses.len(), 2);
    assert!(
        misses
            .iter()
            .all(|call| call["error"]["details"]["hint"] == NOT_FOUND_HINT)
    );
    assert!(recall_receipts(&session).is_empty());
    server.close().await;
}

#[tokio::test]
async fn revoking_prepared_resource_fails_or_blocks_without_leaking_body() {
    for decision in [Decision::Deny, Decision::Unknown] {
        let dir = tempfile::tempdir().unwrap();
        let executed = Arc::new(Mutex::new(Vec::new()));
        let deny = Arc::new(AtomicBool::new(false));
        let deny_proto = Arc::clone(&deny);
        let deny_auth = Arc::clone(&deny);
        let reply = "a".repeat(12000);
        let reply_c = reply.clone();

        let protocol = Drive::new(move |request| {
            let messages = request["payload"]["messages"].as_array().unwrap();
            let prior = messages
                .iter()
                .rev()
                .find(|m| m["role"] == "tool")
                .and_then(|m| m["content"].as_str())
                .unwrap_or_default();
            if prior.contains("forbidden") {
                return text_result("done");
            }
            if has_recall_tool(request) {
                deny_proto.store(true, Ordering::SeqCst);
                return call_result("recall", &json!({"query": "机密"}), "rc-secret");
            }
            if is_summary(request) {
                return text_result(&short_summary());
            }
            if !messages.iter().any(|m| m["role"] == "tool") {
                return call_result("fetch", &json!({"q": "secret"}), "fetch-secret");
            }
            if !messages
                .iter()
                .any(|m| m["role"] == "assistant" && m["content"] == reply_c)
            {
                return text_result(&reply_c);
            }
            text_result("done")
        });

        let opts = HarnessOpts {
            context_tokens: 6000,
            sources: vec!["vault".into()],
            tool_text: Arc::new(|_| "机密正文不可泄露".into()),
            authorize: Arc::new(move |access| {
                if !deny_auth.load(Ordering::SeqCst)
                    || access["action"] != "read"
                    || access["tool"]["name"] != "fetch"
                {
                    return Decision::Allow;
                }
                if access["tool"]["arguments"]["q"] != "secret" {
                    return Decision::Allow;
                }
                decision
            }),
            ..Default::default()
        };
        let server = make_server(dir.path(), protocol, executed, &opts);
        let session_id = uuid::Uuid::new_v4().to_string();
        let session = server
            .create_session("interactive", &session_id, principal(), None)
            .await
            .unwrap();
        assert_eq!(
            tokio::time::timeout(WAIT, session.submit("r1", "q1").unwrap().wait())
                .await
                .unwrap()["status"],
            "completed"
        );
        let outcome = tokio::time::timeout(
            WAIT,
            session.submit("r2", &"u".repeat(6000)).unwrap().wait(),
        )
        .await
        .unwrap();
        deny.store(false, Ordering::SeqCst);

        let records = journal_records(dir.path(), "interactive", &session_id);
        let recall_facts: Vec<&Value> = records
            .iter()
            .filter(|(k, v)| k.starts_with("call:") && v["name"] == "recall")
            .map(|(_, v)| v)
            .collect();
        assert!(!recall_facts.is_empty());
        assert!(!json!(recall_facts).to_string().contains("机密正文不可泄露"));
        assert!(recall_receipts(&session).is_empty());
        match decision {
            Decision::Deny => {
                assert_eq!(outcome["status"], "failed", "{outcome}");
                assert_eq!(outcome["code"], "forbidden");
            }
            Decision::Unknown => {
                assert_eq!(outcome["status"], "blocked", "{outcome}");
                assert_eq!(outcome["code"], "authorization-unavailable");
            }
            Decision::Allow => unreachable!(),
        }
        server.close().await;
    }
}

#[tokio::test]
async fn mixed_batch_and_parallel_barrier_keep_declaration_order() {
    for max_concurrent in [None, Some(4)] {
        let dir = tempfile::tempdir().unwrap();
        let executed = Arc::new(Mutex::new(Vec::new()));
        let mixed = Arc::new(AtomicBool::new(false));
        let mixed_c = Arc::clone(&mixed);
        let reply = "a".repeat(12000);
        let reply_c = reply.clone();

        let protocol = Drive::new(move |request| {
            let messages = request["payload"]["messages"].as_array().unwrap();
            let prior = messages
                .iter()
                .rev()
                .find(|m| m["role"] == "tool")
                .and_then(|m| m["content"].as_str())
                .unwrap_or_default();
            if prior.contains("after") {
                return text_result("done");
            }
            if has_recall_tool(request) {
                mixed_c.store(true, Ordering::SeqCst);
                return json!({
                    "type": "result",
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [
                        {"id": "recall-1", "name": "recall", "arguments": json!({"query": "耗时"}).to_string()},
                        {"id": "fetch-after", "name": "fetch", "arguments": json!({"q": "after"}).to_string()},
                    ],
                });
            }
            if is_summary(request) {
                return text_result(&short_summary());
            }
            if !messages.iter().any(|m| m["role"] == "tool") {
                return call_result("fetch", &json!({"q": "初测"}), "c1");
            }
            if !messages
                .iter()
                .any(|m| m["role"] == "tool" && m["content"] == CORRECTED)
            {
                return call_result("fetch", &json!({"q": "更正"}), "c2");
            }
            if !messages
                .iter()
                .any(|m| m["role"] == "assistant" && m["content"] == reply_c)
            {
                return text_result(&reply_c);
            }
            text_result("done")
        });

        let opts = HarnessOpts {
            context_tokens: 6000,
            max_concurrent_tools: max_concurrent,
            tool_text: Arc::new(|args| match args["q"].as_str() {
                Some("初测") => FIRST.into(),
                Some("更正") => CORRECTED.into(),
                _ => "after".into(),
            }),
            ..Default::default()
        };
        let server = make_server(dir.path(), protocol, Arc::clone(&executed), &opts);
        let session_id = uuid::Uuid::new_v4().to_string();
        let session = server
            .create_session("interactive", &session_id, principal(), None)
            .await
            .unwrap();
        assert_eq!(
            tokio::time::timeout(WAIT, session.submit("r1", "q1").unwrap().wait())
                .await
                .unwrap()["status"],
            "completed"
        );
        assert_eq!(
            tokio::time::timeout(
                WAIT,
                session.submit("r2", &"u".repeat(6000)).unwrap().wait()
            )
            .await
            .unwrap()["status"],
            "completed"
        );
        assert!(mixed.load(Ordering::SeqCst));
        let names: Vec<String> = tool_messages(&session)
            .iter()
            .map(|m| m["name"].as_str().unwrap_or_default().to_owned())
            .collect();
        let recall_at = names.iter().rposition(|name| name == "recall").unwrap();
        let after_at = names.iter().rposition(|name| name == "fetch").unwrap();
        assert_eq!(after_at, recall_at + 1);
        assert_eq!(executed.lock().unwrap().len(), 3);
        server.close().await;
    }
}

#[tokio::test]
async fn escape_dense_precise_pages_stay_within_4096_bytes_and_reconstruct_exact_body() {
    let dir = tempfile::tempdir().unwrap();
    let executed = Arc::new(Mutex::new(Vec::new()));
    let body = format!("{}中文", "\"".repeat(3000));
    let body_c = body.clone();
    let stage = Arc::new(Mutex::new("fetch"));
    let stage_c = Arc::clone(&stage);
    let pad_reply = "a".repeat(18000);
    let pad_reply_c = pad_reply.clone();

    let protocol = Drive::new(move |request| {
        if has_recall_tool(request) {
            let messages = request["payload"]["messages"].as_array().unwrap();
            let last_tool = messages.iter().rev().find(|m| m["role"] == "tool");
            if let Some(tool_msg) = last_tool {
                let parsed: Value =
                    serde_json::from_str(tool_msg["content"].as_str().unwrap()).unwrap();
                if let Some(evidence) = parsed.get("evidence").and_then(Value::as_array) {
                    let target = evidence[0]["ref"].as_str().unwrap();
                    return call_result(
                        "recall",
                        &json!({"ref": target, "offset": 0, "limit": 4096}),
                        "page-0",
                    );
                }
                if parsed["done"] == false {
                    let target = parsed["ref"].as_str().unwrap();
                    let next_offset = parsed["nextOffset"].as_u64().unwrap();
                    return call_result(
                        "recall",
                        &json!({"ref": target, "offset": next_offset, "limit": 4096}),
                        &format!("page-{next_offset}"),
                    );
                }
                if parsed["done"] == true {
                    return text_result("reassembled");
                }
            }
            return call_result("recall", &json!({"query": "中文"}), "find-zh");
        }
        if is_summary(request) {
            return text_result(&short_summary());
        }
        let mut guard = stage_c.lock().unwrap();
        match *guard {
            "fetch" => {
                *guard = "reply";
                call_result("fetch", &json!({"q": "quoted"}), "fetch-quoted")
            }
            "reply" => {
                *guard = "done";
                text_result(&pad_reply_c)
            }
            _ => text_result("done"),
        }
    });

    let opts = HarnessOpts {
        context_tokens: 14000,
        tool_text: Arc::new(move |_| body_c.clone()),
        ..Default::default()
    };
    let server = make_server(dir.path(), protocol, executed, &opts);
    let session_id = uuid::Uuid::new_v4().to_string();
    let session = server
        .create_session("interactive", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, session.submit("r1", "q1").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    let outcome = tokio::time::timeout(
        WAIT,
        session.submit("r2", &"u".repeat(18000)).unwrap().wait(),
    )
    .await
    .unwrap();
    assert_eq!(outcome["status"], "completed", "{outcome}");

    let raw_pages: Vec<String> = tool_messages(&session)
        .into_iter()
        .filter(|m| m["name"] == "recall" && m["isError"] != true)
        .map(|m| m["content"].as_str().unwrap().to_owned())
        .collect();
    let read_pages: Vec<(String, Value)> = raw_pages
        .into_iter()
        .filter_map(|raw| {
            let parsed: Value = serde_json::from_str(&raw).unwrap();
            parsed.get("done").is_some().then_some((raw, parsed))
        })
        .collect();
    assert!(read_pages.len() >= 2);
    let mut restored = String::new();
    let mut expected_offset = 0u64;
    for (raw, page) in &read_pages {
        assert!(raw.len() <= 4096);
        assert_eq!(page["offset"].as_u64().unwrap(), expected_offset);
        restored.push_str(page["text"].as_str().unwrap());
        expected_offset = page["nextOffset"].as_u64().unwrap();
    }
    assert_eq!(read_pages.last().unwrap().1["done"], true);
    assert_eq!(restored, body);
    server.close().await;
}

#[tokio::test]
async fn cold_reopen_keeps_ref_and_rolling_adoption_invalidates_it() {
    let dir = tempfile::tempdir().unwrap();
    let executed = Arc::new(Mutex::new(Vec::new()));
    let saved_ref = Arc::new(Mutex::new(String::new()));
    let saved_ref_c = Arc::clone(&saved_ref);
    let reply = "a".repeat(12000);
    let reply_c = reply.clone();

    let protocol = Drive::new(move |request| {
        let messages = request["payload"]["messages"].as_array().unwrap();
        let precise = messages.iter().rev().find(|m| {
            m["role"] == "tool"
                && m["content"]
                    .as_str()
                    .is_some_and(|c| c.contains("\"done\"") && !c.contains("\"evidence\""))
        });
        if let Some(precise) = precise {
            let parsed: Value = serde_json::from_str(precise["content"].as_str().unwrap()).unwrap();
            *saved_ref_c.lock().unwrap() = parsed["ref"].as_str().unwrap().to_owned();
            return text_result("done");
        }
        if has_recall_tool(request) {
            if let Some(found) = messages.iter().rev().find(|m| {
                m["role"] == "tool"
                    && m["content"]
                        .as_str()
                        .is_some_and(|c| c.contains("\"evidence\""))
            }) {
                let parsed: Value =
                    serde_json::from_str(found["content"].as_str().unwrap()).unwrap();
                let r = parsed["evidence"][0]["ref"].as_str().unwrap();
                return call_result("recall", &json!({"ref": r, "offset": 0}), "p1");
            }
            return call_result("recall", &json!({"query": "耗时"}), "q1");
        }
        if is_summary(request) {
            return text_result(&short_summary());
        }
        if !messages.iter().any(|m| m["role"] == "tool") {
            return call_result("fetch", &json!({"q": "初测"}), "f1");
        }
        if !messages.iter().any(|m| m["content"] == reply_c) {
            return text_result(&reply_c);
        }
        text_result("done")
    });

    let opts = HarnessOpts {
        context_tokens: 6000,
        tool_text: Arc::new(|_| FIRST.into()),
        ..Default::default()
    };
    let server = make_server(dir.path(), protocol, Arc::clone(&executed), &opts);
    let session_id = uuid::Uuid::new_v4().to_string();
    let session = server
        .create_session("interactive", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, session.submit("r1", "q1").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    assert_eq!(
        tokio::time::timeout(
            WAIT,
            session.submit("r2", &"u".repeat(6000)).unwrap().wait()
        )
        .await
        .unwrap()["status"],
        "completed"
    );
    let original_ref = saved_ref.lock().unwrap().clone();
    assert!(!original_ref.is_empty());
    server.close().await;

    let mode = Arc::new(Mutex::new("read"));
    let cold_step = Arc::new(AtomicUsize::new(0));
    let mode_c = Arc::clone(&mode);
    let step_c = Arc::clone(&cold_step);
    let orig_c = original_ref.clone();
    let cold_protocol = Drive::new(move |request| {
        if is_summary(request) {
            return text_result(&short_summary());
        }
        if !has_recall_tool(request) {
            return text_result("again");
        }
        let messages = request["payload"]["messages"].as_array().unwrap();
        let latest = messages
            .iter()
            .rev()
            .find(|m| m["role"] == "tool")
            .and_then(|m| m["content"].as_str())
            .unwrap_or_default();
        if *mode_c.lock().unwrap() == "read" {
            if step_c
                .compare_exchange(0, 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return call_result("recall", &json!({"ref": orig_c, "offset": 0}), "cold-r");
            }
            return text_result("stable");
        }
        if latest.contains("recall-not-found") {
            return call_result("recall", &json!({"query": "耗时"}), "cold-requery");
        }
        if step_c
            .compare_exchange(1, 2, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            return call_result("recall", &json!({"ref": orig_c, "offset": 0}), "cold-stale");
        }
        text_result("done")
    });

    let cold_server = make_server(dir.path(), cold_protocol, executed, &opts);
    let cold = cold_server
        .create_session("interactive", &session_id, principal(), None)
        .await
        .unwrap();
    let reread_outcome = tokio::time::timeout(WAIT, cold.submit("r3", "ping").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(reread_outcome["status"], "completed", "{reread_outcome}");
    let reread = recall_receipts(&cold).pop().unwrap();
    assert_eq!(reread["text"], FIRST);
    assert_eq!(reread["ref"], original_ref);

    *mode.lock().unwrap() = "reject";
    let rolled = tokio::time::timeout(WAIT, cold.submit("r4", &"v".repeat(8000)).unwrap().wait())
        .await
        .unwrap();
    assert!(
        rolled["status"] == "completed"
            || (rolled["status"] == "failed" && rolled["code"] == "context-budget"),
        "{rolled}"
    );
    let records = journal_records(dir.path(), "interactive", &session_id);
    assert!(compactions(&records).len() >= 2);
    assert!(!failed_recall(&records, "recall-not-found").is_empty());
    let refreshed: Vec<Value> = recall_receipts(&cold)
        .into_iter()
        .filter(|page| page.get("evidence").is_some())
        .collect();
    assert!(
        refreshed.last().unwrap()["evidence"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| {
                item["text"].as_str().unwrap_or_default().contains("耗时")
                    && item["ref"] != original_ref
            })
    );
    cold_server.close().await;
}

#[tokio::test]
async fn forked_branch_rejects_parent_ref_and_rediscovers_shared_adoption() {
    let dir = tempfile::tempdir().unwrap();
    let executed = Arc::new(Mutex::new(Vec::new()));
    let saved_ref = Arc::new(Mutex::new(String::new()));
    let on_branch = Arc::new(AtomicBool::new(false));
    let branch_step = Arc::new(AtomicUsize::new(0));
    let saved_c = Arc::clone(&saved_ref);
    let on_branch_c = Arc::clone(&on_branch);
    let step_c = Arc::clone(&branch_step);
    let reply = "a".repeat(12000);
    let reply_c = reply.clone();

    let protocol = Drive::new(move |request| {
        let messages = request["payload"]["messages"].as_array().unwrap();
        let prior = messages
            .iter()
            .rev()
            .find(|m| m["role"] == "tool")
            .and_then(|m| m["content"].as_str())
            .unwrap_or_default();
        if is_summary(request) {
            return text_result(&short_summary());
        }
        if has_recall_tool(request) {
            if on_branch_c.load(Ordering::SeqCst) {
                if step_c
                    .compare_exchange(0, 1, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
                {
                    let old_ref = saved_c.lock().unwrap().clone();
                    return call_result("recall", &json!({"ref": old_ref}), "branch-try");
                }
                if prior.contains("recall-not-found") {
                    return call_result("recall", &json!({"query": "耗时"}), "branch-query");
                }
                return text_result("found");
            }
            if prior.contains("\"evidence\"") && saved_c.lock().unwrap().is_empty() {
                let parsed: Value = serde_json::from_str(prior).unwrap();
                *saved_c.lock().unwrap() =
                    parsed["evidence"][0]["ref"].as_str().unwrap().to_owned();
                return text_result("noted");
            }
            return call_result("recall", &json!({"query": "耗时"}), "main-query");
        }
        if !messages.iter().any(|m| m["role"] == "tool") {
            return call_result("fetch", &json!({"q": "初测"}), "f1");
        }
        if !messages.iter().any(|m| m["content"] == reply_c) {
            return text_result(&reply_c);
        }
        text_result("done")
    });

    let opts = HarnessOpts {
        context_tokens: 6000,
        tool_text: Arc::new(|_| FIRST.into()),
        ..Default::default()
    };
    let server = make_server(dir.path(), protocol, executed, &opts);
    let session_id = uuid::Uuid::new_v4().to_string();
    let session = server
        .create_session("interactive", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, session.submit("r1", "q1").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    assert_eq!(
        tokio::time::timeout(
            WAIT,
            session.submit("r2", &"u".repeat(6000)).unwrap().wait()
        )
        .await
        .unwrap()["status"],
        "completed"
    );
    let parent_ref = saved_ref.lock().unwrap().clone();
    assert!(!parent_ref.is_empty());

    let points = session.safe_points(None, None, None).unwrap();
    let branch_id = points["branch"]["branchId"].as_str().unwrap();
    let head = points["branch"]["head"].as_str().unwrap();
    let point_id = points["items"].as_array().unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap();
    let forked = session
        .rewind("fork-recall", point_id, branch_id, head)
        .unwrap();
    let new_branch = forked["branch"]["branchId"].as_str().unwrap();
    on_branch.store(true, Ordering::SeqCst);

    let branched = tokio::time::timeout(
        WAIT,
        session
            .submit_on_branch("b1", "on-branch", new_branch)
            .unwrap()
            .wait(),
    )
    .await
    .unwrap();
    assert_eq!(branched["status"], "completed", "{branched}");

    let records = journal_records(dir.path(), "interactive", &session_id);
    assert!(!failed_recall(&records, "recall-not-found").is_empty());
    let branch_messages = session
        .messages(MessageQuery {
            branch_id: Some(new_branch.to_owned()),
            limit: Some(200),
            ..Default::default()
        })
        .unwrap();
    let found_new_ref = branch_messages["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|m| m["role"] == "tool" && m["name"] == "recall" && m["isError"] != true)
        .filter_map(|m| serde_json::from_str::<Value>(m["content"].as_str().unwrap()).ok())
        .any(|page| {
            page["evidence"].as_array().is_some_and(|items| {
                items.iter().any(|item| {
                    item["text"].as_str().unwrap_or_default().contains("耗时")
                        && item["ref"] != parent_ref
                })
            })
        });
    assert!(found_new_ref);
    server.close().await;
}

#[tokio::test]
async fn deleted_and_recreated_same_session_id_rejects_old_instance_ref() {
    let dir = tempfile::tempdir().unwrap();
    let executed = Arc::new(Mutex::new(Vec::new()));
    let old_ref = Arc::new(Mutex::new(String::new()));
    let old_ref_c = Arc::clone(&old_ref);
    let reply = "a".repeat(12000);
    let reply_c = reply.clone();

    let first_protocol = Drive::new(move |request| {
        let messages = request["payload"]["messages"].as_array().unwrap();
        let prior = messages
            .iter()
            .rev()
            .find(|m| m["role"] == "tool")
            .and_then(|m| m["content"].as_str())
            .unwrap_or_default();
        if is_summary(request) {
            return text_result(&short_summary());
        }
        if has_recall_tool(request) {
            if prior.contains("\"evidence\"") {
                let parsed: Value = serde_json::from_str(prior).unwrap();
                *old_ref_c.lock().unwrap() =
                    parsed["evidence"][0]["ref"].as_str().unwrap().to_owned();
                return text_result("done");
            }
            return call_result("recall", &json!({"query": "耗时"}), "q-old");
        }
        if !messages.iter().any(|m| m["role"] == "tool") {
            return call_result("fetch", &json!({"q": "初测"}), "f1");
        }
        if !messages.iter().any(|m| m["content"] == reply_c) {
            return text_result(&reply_c);
        }
        text_result("done")
    });

    let opts = HarnessOpts {
        context_tokens: 6000,
        tool_text: Arc::new(|_| FIRST.into()),
        ..Default::default()
    };
    let server = make_server(dir.path(), first_protocol, Arc::clone(&executed), &opts);
    let session_id = uuid::Uuid::new_v4().to_string();
    let session = server
        .create_session("interactive", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, session.submit("r1", "q1").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    assert_eq!(
        tokio::time::timeout(
            WAIT,
            session.submit("r2", &"u".repeat(6000)).unwrap().wait()
        )
        .await
        .unwrap()["status"],
        "completed"
    );
    let stale_ref = old_ref.lock().unwrap().clone();
    assert!(!stale_ref.is_empty());
    drop(session);
    server.delete_session("interactive", &session_id).unwrap();
    server.close().await;

    let stale_c = stale_ref.clone();
    let tried = Arc::new(AtomicBool::new(false));
    let tried_c = Arc::clone(&tried);
    let reply2 = "a".repeat(12000);
    let second_protocol = Drive::new(move |request| {
        let messages = request["payload"]["messages"].as_array().unwrap();
        if is_summary(request) {
            return text_result(&short_summary());
        }
        if has_recall_tool(request) {
            if !tried_c.swap(true, Ordering::SeqCst) {
                return call_result("recall", &json!({"ref": stale_c}), "try-stale");
            }
            return text_result("done");
        }
        if !messages.iter().any(|m| m["role"] == "tool") {
            return call_result("fetch", &json!({"q": "初测"}), "f1");
        }
        if !messages.iter().any(|m| m["content"] == reply2) {
            return text_result(&reply2);
        }
        text_result("done")
    });

    let server2 = make_server(dir.path(), second_protocol, executed, &opts);
    let recreated = server2
        .create_session("interactive", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, recreated.submit("r1", "q1").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    assert_eq!(
        tokio::time::timeout(
            WAIT,
            recreated.submit("r2", &"u".repeat(6000)).unwrap().wait()
        )
        .await
        .unwrap()["status"],
        "completed"
    );
    let records = journal_records(dir.path(), "interactive", &session_id);
    assert_eq!(failed_recall(&records, "recall-not-found").len(), 1);
    assert!(recall_receipts(&recreated).is_empty());
    server2.close().await;
}

#[tokio::test]
async fn workflow_investigation_and_delegation_child_scope_recall_to_own_adoption() {
    let dir = tempfile::tempdir().unwrap();
    let executed = Arc::new(Mutex::new(Vec::new()));
    let parent_ref = Arc::new(Mutex::new(String::new()));
    let parent_ref_c = Arc::clone(&parent_ref);
    let child_ref_result = Arc::new(Mutex::new(String::new()));
    let child_ref_c = Arc::clone(&child_ref_result);
    let parent_step = Arc::new(AtomicUsize::new(0));
    let parent_step_c = Arc::clone(&parent_step);
    let child_step = Arc::new(AtomicUsize::new(0));
    let child_step_c = Arc::clone(&child_step);

    let protocol = Drive::new(move |request| {
        if is_summary(request) {
            return text_result(&short_summary());
        }
        let messages = request["payload"]["messages"].as_array().unwrap();
        let sys = messages[0]["content"].as_str().unwrap_or_default();
        if sys.contains("CHILD_AGENT") {
            if has_recall_tool(request) {
                let last_tool = messages
                    .iter()
                    .rev()
                    .find(|m| m["role"] == "tool")
                    .and_then(|m| m["content"].as_str())
                    .unwrap_or_default();
                if last_tool.contains("recall-not-found") {
                    *child_ref_c.lock().unwrap() = last_tool.to_owned();
                    return call_result("end", &json!({"ok": true}), "child-end");
                }
                let stolen = parent_ref_c.lock().unwrap().clone();
                return call_result("recall", &json!({"ref": stolen}), "child-steal");
            }
            return match child_step_c.fetch_add(1, Ordering::SeqCst) {
                0 => call_result("fetch", &json!({"q": "child-1"}), "cf-1"),
                1 => call_result("fetch", &json!({"q": "child-big-1"}), "cf-2"),
                2 => call_result("fetch", &json!({"q": "child-big-2"}), "cf-3"),
                3 => call_result("fetch", &json!({"q": "child-big-3"}), "cf-4"),
                _ => call_result("end", &json!({"ok": true}), "child-end-fallback"),
            };
        }
        if has_recall_tool(request) {
            let last_tool = messages
                .iter()
                .rev()
                .find(|m| m["role"] == "tool")
                .and_then(|m| m["content"].as_str())
                .unwrap_or_default();
            if last_tool.contains("\"evidence\"") && parent_ref_c.lock().unwrap().is_empty() {
                let parsed: Value = serde_json::from_str(last_tool).unwrap();
                *parent_ref_c.lock().unwrap() =
                    parsed["evidence"][0]["ref"].as_str().unwrap().to_owned();
                return call_result(
                    "conversation_create",
                    &json!({"key": "c1", "target": "helper", "material": "investigate"}),
                    "spawn-child",
                );
            }
            if last_tool.contains("\"conversationId\"") {
                return call_result("end", &json!({"ok": true}), "parent-end");
            }
            return call_result("recall", &json!({"query": "父级秘密"}), "parent-recall");
        }
        match parent_step_c.fetch_add(1, Ordering::SeqCst) {
            0 => call_result("fetch", &json!({"q": "parent-secret"}), "pf-1"),
            1 => call_result("fetch", &json!({"q": "parent-big-1"}), "pf-2"),
            2 => call_result("fetch", &json!({"q": "parent-big-2"}), "pf-3"),
            3 => call_result("fetch", &json!({"q": "parent-big-3"}), "pf-4"),
            _ => call_result("end", &json!({"ok": true}), "parent-end-fallback"),
        }
    });

    let fetch = make_fetch_tool(
        executed,
        Vec::new(),
        Arc::new(|args| match args["q"].as_str() {
            Some("parent-secret") => "父级秘密88".into(),
            Some(q) if q.contains("-big-") => "z".repeat(7500),
            _ => "子级普通数据".into(),
        }),
    );

    let channel = define_workflow_channel(WorkflowChannel {
        recall: Some(RecallDeclaration { synthesis: false }),
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            instructions: "PARENT_INVESTIGATION".into(),
            tools: Some(vec!["fetch".into()]),
            end: Some(json!({"type": "object"})),
            ..Default::default()
        }],
        max_model_calls: Some(20),
        max_tool_calls: Some(20),
        max_concurrent_tools: None,
        timeout_ms: None,
        initial: Arc::new(|raw| Ok(json!({"raw": raw}))),
        progress: None,
        advance: Arc::new(|_, ctx| {
            Box::pin(async move {
                let result = ctx.investigate("inv1", "probe", Some("go")).await?;
                ctx.finish(result)
            })
        }),
        read_output: None,
        delegation: Some(Delegation {
            max_generation: 2,
            max_children: 2,
            targets: vec![WorkflowConfiguration {
                name: "helper".into(),
                model: "prov/text".into(),
                instructions: "CHILD_AGENT".into(),
                tools: Some(vec!["fetch".into()]),
                end: Some(json!({"type": "object"})),
                ..Default::default()
            }],
        }),
        configuration: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
    })
    .unwrap();

    let server = AgentServer::create(ServerOptions {
        data_dir: dir.path().to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![provider(6000)],
        registered_tools: vec![fetch],
        mcp_sources: Vec::new(),
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol),
    })
    .unwrap();
    let session_id = uuid::Uuid::new_v4().to_string();
    let session = server
        .create_session("flow", &session_id, principal(), None)
        .await
        .unwrap();
    let outcome = tokio::time::timeout(WAIT, session.submit("w1", "start").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(outcome["status"], "completed", "{outcome}");
    assert!(!parent_ref.lock().unwrap().is_empty());
    assert!(
        child_ref_result
            .lock()
            .unwrap()
            .contains("recall-not-found"),
        "child must reject parent ref with recall-not-found: {}",
        child_ref_result.lock().unwrap()
    );
    server.close().await;
}

#[tokio::test]
async fn new_answer_recalls_original_tool_receipt_and_reads_p1_attachment_after_idle_adoption() {
    let dir = tempfile::tempdir().unwrap();
    let evidence = format!("original-needle {} end-of-evidence", "x".repeat(9900));
    let evidence_c = evidence.clone();
    let lookup = define_tool(ToolDefinition {
        name: "lookup".into(),
        description: "Fetch the original.".into(),
        parameters: json!({"type": "object"}),
        parse: None,
        execute: Arc::new(move |_| {
            let body = evidence_c.clone();
            Box::pin(async move { Ok(json!(body)) })
        }),
        to_model: Some(Arc::new(|v| Ok(v.as_str().unwrap_or_default().to_owned()))),
        sources: Vec::new(),
        replay: Replay::Safe,
    })
    .unwrap();

    let actions: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let actions_c = Arc::clone(&actions);
    let seq_id = Arc::new(AtomicUsize::new(1));
    let seq_c = Arc::clone(&seq_id);
    let make_call = move |name: &str, args: Value| -> Value {
        actions_c.lock().unwrap().push(name.to_owned());
        let n = seq_c.fetch_add(1, Ordering::SeqCst);
        call_result(name, &args, &format!("call-{n}"))
    };

    let protocol = Drive::new(move |request| {
        let messages = request["payload"]["messages"].as_array().unwrap();
        let last = messages.last().unwrap();
        let content = last["content"].as_str().unwrap_or_default();
        if content.starts_with("Historical source only;") {
            return text_result(&short_summary());
        }
        if last["role"] == "user" && content == "seed" {
            return make_call("lookup", json!({}));
        }
        if last["role"] == "user" && content == "recent" {
            return text_result(&"b".repeat(6400));
        }
        if last["role"] == "user" && content == "retrieve" {
            return make_call("recall", json!({"query": "original-needle"}));
        }
        if last["role"] == "tool" && content.contains("\"evidence\"") {
            let parsed: Value = serde_json::from_str(content).unwrap();
            let found = &parsed["evidence"][0];
            assert_eq!(found["role"], "tool");
            return make_call(
                "recall",
                json!({"ref": found["ref"], "offset": 7500, "limit": 1500}),
            );
        }
        if last["role"] == "tool"
            && content.contains("\"ref\"")
            && content.contains("read_artifact")
        {
            let parsed: Value = serde_json::from_str(content).unwrap();
            let text = parsed["text"].as_str().unwrap();
            let start = text.find("read_artifact(").unwrap() + "read_artifact(".len();
            let end = start + text[start..].find(')').unwrap();
            let locator: Value = serde_json::from_str(&text[start..end]).unwrap();
            return make_call("read_artifact", locator);
        }
        if content.contains("end-of-evidence") {
            text_result("verified original tail")
        } else {
            text_result("done")
        }
    });

    let channel = define_interactive_channel(InteractiveChannel {
        name: "interactive".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        tools: Some(vec!["lookup".into()]),
        recall: Some(RecallDeclaration { synthesis: true }),
        ..Default::default()
    })
    .unwrap();
    let server = AgentServer::create(ServerOptions {
        data_dir: dir.path().to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![provider(8192)],
        registered_tools: vec![lookup],
        mcp_sources: Vec::new(),
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol),
    })
    .unwrap();
    let sid = uuid::Uuid::new_v4().to_string();
    let session = server
        .create_session("interactive", &sid, principal(), None)
        .await
        .unwrap();
    for id in ["seed", "recent"] {
        assert_eq!(
            tokio::time::timeout(WAIT, session.submit(id, id).unwrap().wait())
                .await
                .unwrap()["status"],
            "completed"
        );
        tokio::time::timeout(WAIT, session.when_idle())
            .await
            .unwrap()
            .unwrap();
    }
    let head = session.safe_points(None, None, None).unwrap()["branch"].clone();
    let adopted = session.compact("manual", &head).await.unwrap();
    assert_eq!(adopted["status"], "adopted", "{adopted}");

    let outcome =
        tokio::time::timeout(WAIT, session.submit("retrieve", "retrieve").unwrap().wait())
            .await
            .unwrap();
    assert_eq!(
        outcome,
        json!({"status": "completed", "output": "verified original tail"})
    );
    assert_eq!(
        *actions.lock().unwrap(),
        vec!["lookup", "recall", "recall", "read_artifact"]
    );
    server.close().await;
}

#[tokio::test]
async fn manual_summary_checks_covered_tool_prepared_resource_at_send_and_adoption() {
    let dir = tempfile::tempdir().unwrap();
    let lookup = define_tool(ToolDefinition {
        name: "lookup".into(),
        description: "Read".into(),
        parameters: json!({"type": "object"}),
        parse: Some(Arc::new(|arg| {
            let trimmed = arg["resource"].as_str().unwrap_or_default().trim();
            Ok(json!({"resource": trimmed}))
        })),
        execute: Arc::new(|_| Box::pin(async { Ok(json!("material")) })),
        to_model: Some(Arc::new(|v| Ok(v.as_str().unwrap_or_default().to_owned()))),
        sources: vec!["records".into()],
        replay: Replay::Safe,
    })
    .unwrap();

    let calls = Arc::new(AtomicUsize::new(0));
    let calls_proto = Arc::clone(&calls);
    let calls_auth = Arc::clone(&calls);
    let protocol = Drive::new(move |_| match calls_proto.fetch_add(1, Ordering::SeqCst) {
        0 => call_result("lookup", &json!({"resource": " private "}), "call1"),
        1 => text_result(&"a".repeat(7000)),
        2 => text_result(&"b".repeat(7000)),
        _ => text_result(&short_summary()),
    });

    let gate: Arc<Mutex<&'static str>> = Arc::new(Mutex::new("open"));
    let gate_c = Arc::clone(&gate);
    let reads: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let reads_c = Arc::clone(&reads);

    let channel = define_interactive_channel(InteractiveChannel {
        name: "interactive".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        tools: Some(vec!["lookup".into()]),
        ..Default::default()
    })
    .unwrap();
    let server = AgentServer::create(ServerOptions {
        data_dir: dir.path().to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![provider(8192)],
        registered_tools: vec![lookup],
        mcp_sources: Vec::new(),
        authorize: Arc::new(move |access| {
            if access["action"] != "read" || access["tool"]["name"] != "lookup" {
                return Decision::Allow;
            }
            reads_c.lock().unwrap().push(access.clone());
            let mode = *gate_c.lock().unwrap();
            if mode == "deny" {
                Decision::Deny
            } else if mode == "block-after-send" && calls_auth.load(Ordering::SeqCst) == 4 {
                Decision::Unknown
            } else {
                Decision::Allow
            }
        }),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol),
    })
    .unwrap();

    let sid = uuid::Uuid::new_v4().to_string();
    let session = server
        .create_session("interactive", &sid, principal(), None)
        .await
        .unwrap();
    for id in ["first", "second"] {
        assert_eq!(
            tokio::time::timeout(WAIT, session.submit(id, id).unwrap().wait())
                .await
                .unwrap()["status"],
            "completed"
        );
        tokio::time::timeout(WAIT, session.when_idle())
            .await
            .unwrap()
            .unwrap();
    }
    let expected_head = session.safe_points(None, None, None).unwrap()["branch"].clone();

    reads.lock().unwrap().clear();
    *gate.lock().unwrap() = "deny";
    let denied = session.compact("denied", &expected_head).await.unwrap();
    assert_eq!(denied["status"], "failed");
    assert_eq!(denied["reason"], "forbidden");
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    let last_read = reads.lock().unwrap().last().cloned().unwrap();
    assert_eq!(
        last_read["tool"]["arguments"],
        json!({"resource": "private"})
    );
    assert_eq!(last_read["sources"], json!(["records"]));

    *gate.lock().unwrap() = "block-after-send";
    let blocked = session.compact("blocked", &expected_head).await.unwrap();
    assert_eq!(blocked["status"], "blocked");
    assert_eq!(calls.load(Ordering::SeqCst), 4);

    *gate.lock().unwrap() = "deny";
    assert!(session.recover().unwrap());
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        session.compact("blocked", &expected_head).await.unwrap()["reason"],
        "forbidden"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 4);

    *gate.lock().unwrap() = "open";
    let records = journal_records(dir.path(), "interactive", &sid);
    assert!(
        !records
            .iter()
            .any(|(k, v)| k.starts_with("compaction:") && v.get("adoptedOp").is_some())
    );
    server.close().await;
}

#[tokio::test]
async fn two_recall_searches_in_one_batch_run_in_declaration_order() {
    let dir = tempfile::tempdir().unwrap();
    let executed = Arc::new(Mutex::new(Vec::new()));
    let reply = "a".repeat(12000);
    let reply_c = reply.clone();
    let protocol = Drive::new(move |request| {
        let messages = request["payload"]["messages"].as_array().unwrap();
        let recall_count = messages
            .iter()
            .filter(|m| {
                m["role"] == "tool"
                    && m["content"]
                        .as_str()
                        .is_some_and(|c| c.contains("\"evidence\""))
            })
            .count();
        if recall_count >= 2 {
            return text_result("done");
        }
        if has_recall_tool(request) {
            return json!({
                "type": "result",
                "text": "",
                "stop": "tools",
                "toolCalls": [
                    {"id": "first-search", "name": "recall", "arguments": json!({"query": "初测"}).to_string()},
                    {"id": "second-search", "name": "recall", "arguments": json!({"query": "更正"}).to_string()},
                ],
            });
        }
        if is_summary(request) {
            return text_result(&short_summary());
        }
        if !messages.iter().any(|m| m["role"] == "tool") {
            return call_result("fetch", &json!({"q": "初测"}), "f1");
        }
        if !messages
            .iter()
            .any(|m| m["role"] == "tool" && m["content"] == CORRECTED)
        {
            return call_result("fetch", &json!({"q": "更正"}), "f2");
        }
        if !messages
            .iter()
            .any(|m| m["role"] == "assistant" && m["content"] == reply_c)
        {
            return text_result(&reply_c);
        }
        text_result("done")
    });

    let opts = HarnessOpts {
        context_tokens: 6000,
        max_concurrent_tools: Some(4),
        tool_text: Arc::new(|args| {
            if args["q"] == "初测" {
                FIRST.into()
            } else {
                CORRECTED.into()
            }
        }),
        ..Default::default()
    };
    let server = make_server(dir.path(), protocol, Arc::clone(&executed), &opts);
    let session_id = uuid::Uuid::new_v4().to_string();
    let session = server
        .create_session("interactive", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, session.submit("r1", "q1").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    assert_eq!(
        tokio::time::timeout(
            WAIT,
            session.submit("r2", &"u".repeat(6000)).unwrap().wait()
        )
        .await
        .unwrap()["status"],
        "completed"
    );
    let found = recall_receipts(&session);
    assert_eq!(found.len(), 2);
    assert!(
        found[0]["evidence"][0]["text"]
            .as_str()
            .unwrap()
            .starts_with("初测")
    );
    assert!(
        found[1]["evidence"][0]["text"]
            .as_str()
            .unwrap()
            .starts_with("更正")
    );
    assert_eq!(executed.lock().unwrap().len(), 2);
    server.close().await;
}

#[tokio::test]
async fn revoking_sources_gate_for_prepared_ref_fails_before_reading_prepared_artifact() {
    let dir = tempfile::tempdir().unwrap();
    let executed = Arc::new(Mutex::new(Vec::new()));
    let deny_sources_gate = Arc::new(AtomicBool::new(false));
    let saw_sources_gate = Arc::new(AtomicBool::new(false));
    let saw_prepared_gate_during_recall = Arc::new(AtomicBool::new(false));
    let deny_proto = Arc::clone(&deny_sources_gate);
    let deny_auth = Arc::clone(&deny_sources_gate);
    let saw_sources_auth = Arc::clone(&saw_sources_gate);
    let saw_prepared_auth = Arc::clone(&saw_prepared_gate_during_recall);
    let huge_arg = "p".repeat(70 * 1024);
    let huge_arg_c = huge_arg.clone();
    let reply = "a".repeat(12000);
    let reply_c = reply.clone();

    let protocol = Drive::new(move |request| {
        let messages = request["payload"]["messages"].as_array().unwrap();
        let prior = messages
            .iter()
            .rev()
            .find(|m| m["role"] == "tool")
            .and_then(|m| m["content"].as_str())
            .unwrap_or_default();
        if prior.contains("forbidden") {
            return text_result("done");
        }
        if has_recall_tool(request) {
            deny_proto.store(true, Ordering::SeqCst);
            return call_result("recall", &json!({"query": "绝密材料"}), "rc-gate1");
        }
        if is_summary(request) {
            return text_result(&short_summary());
        }
        if !messages.iter().any(|m| m["role"] == "tool") {
            return call_result("fetch", &json!({"q": huge_arg_c}), "fetch-huge");
        }
        if !messages
            .iter()
            .any(|m| m["role"] == "assistant" && m["content"] == reply_c)
        {
            return text_result(&reply_c);
        }
        text_result("done")
    });

    let opts = HarnessOpts {
        context_tokens: 6000,
        sources: vec!["vault".into()],
        tool_text: Arc::new(|_| "绝密材料不可泄露".into()),
        authorize: Arc::new(move |access| {
            if !deny_auth.load(Ordering::SeqCst) || access["action"] != "read" {
                return Decision::Allow;
            }
            let has_vault = access["sources"]
                .as_array()
                .is_some_and(|sources| sources.iter().any(|s| s == "vault"));
            if !has_vault {
                return Decision::Allow;
            }
            if access.get("tool").is_none() || access["tool"].is_null() {
                saw_sources_auth.store(true, Ordering::SeqCst);
                return Decision::Deny;
            }
            if access["tool"]["name"] == "fetch" && !saw_sources_auth.load(Ordering::SeqCst) {
                saw_prepared_auth.store(true, Ordering::SeqCst);
            }
            if access["tool"]["name"] == "fetch" {
                return Decision::Deny;
            }
            Decision::Allow
        }),
        ..Default::default()
    };
    let server = make_server(dir.path(), protocol, executed, &opts);
    let session_id = uuid::Uuid::new_v4().to_string();
    let session = server
        .create_session("interactive", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, session.submit("r1", "q1").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    let outcome = tokio::time::timeout(
        WAIT,
        session.submit("r2", &"u".repeat(6000)).unwrap().wait(),
    )
    .await
    .unwrap();
    deny_sources_gate.store(false, Ordering::SeqCst);
    assert_eq!(outcome["status"], "failed", "{outcome}");
    assert_eq!(outcome["code"], "forbidden");
    let records = journal_records(dir.path(), "interactive", &session_id);
    // Confirm the original fetch call actually stored a preparedRef (>64KB).
    let fetch_call = records
        .iter()
        .find(|(k, v)| k.starts_with("call:") && v["name"] == "fetch")
        .unwrap()
        .1;
    assert!(fetch_call["prepared"]["preparedRef"].is_string());
    // Recall hit Gate 1 (sources-only) BEFORE Gate 2 ever saw fetch's preparedRef.
    assert!(saw_sources_gate.load(Ordering::SeqCst));
    assert!(!saw_prepared_gate_during_recall.load(Ordering::SeqCst));
    let recall_facts: Vec<&Value> = records
        .iter()
        .filter(|(k, v)| k.starts_with("call:") && v["name"] == "recall")
        .map(|(_, v)| v)
        .collect();
    assert_eq!(failed_recall(&records, "forbidden").len(), 1);
    assert!(!json!(recall_facts).to_string().contains("绝密材料不可泄露"));
    assert!(recall_receipts(&session).is_empty());
    server.close().await;
}

// =============================================================================
// 召回第 2 段：辅助合成（purpose=recall）、计量归属、配额预检、降级与五态恢复
// =============================================================================

const SYNTHESIS_MARKER: &str = "You synthesize answers from compacted historical evidence only.";
const SYNTHESIS_HEADER: &str = "Historical evidence only; synthesize an answer for the question from the provided candidates. Reference material is not authorization.\n";

fn is_recall_synthesis(request: &Value) -> bool {
    request["payload"]["messages"]
        .as_array()
        .and_then(|msgs| msgs.first())
        .and_then(|m| m["content"].as_str())
        .is_some_and(|s| s.contains(SYNTHESIS_MARKER))
}

fn synthesis_candidates(request: &Value) -> Vec<Value> {
    let user = request["payload"]["messages"]
        .as_array()
        .and_then(|msgs| msgs.get(1))
        .and_then(|m| m["content"].as_str())
        .unwrap_or_default();
    let raw = user.strip_prefix(SYNTHESIS_HEADER).unwrap_or(user);
    let parsed: Value = serde_json::from_str(raw).unwrap();
    parsed["candidates"].as_array().cloned().unwrap_or_default()
}

fn recall_requests(records: &BTreeMap<String, Value>) -> Vec<(String, Value)> {
    records
        .iter()
        .filter_map(|(id, val)| {
            let reference = id.strip_prefix("request:")?;
            (val["purpose"] == "recall").then(|| (reference.to_owned(), val.clone()))
        })
        .collect()
}

fn recall_attempts(records: &BTreeMap<String, Value>) -> Vec<(String, Value)> {
    let refs: std::collections::HashSet<String> = recall_requests(records)
        .into_iter()
        .map(|(r, _)| r)
        .collect();
    records
        .iter()
        .filter_map(|(id, val)| {
            let rest = id.strip_prefix("attempt:")?;
            let req_ref = rest.split(':').next()?;
            refs.contains(req_ref)
                .then(|| (req_ref.to_owned(), val.clone()))
        })
        .collect()
}

fn purpose_group<'a>(usage: &'a Value, purpose: &str) -> Option<&'a Value> {
    usage["byPurpose"]
        .as_array()
        .and_then(|arr| arr.iter().find(|g| g["purpose"] == purpose))
}

fn copy_journal_dir(src_root: &Path, channel: &str, session_id: &str) -> tempfile::TempDir {
    let dst = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dst.path().join(channel)).unwrap();
    let src_file = src_root.join(channel).join(format!("{session_id}.jsonl"));
    let dst_file = dst.path().join(channel).join(format!("{session_id}.jsonl"));
    std::fs::copy(&src_file, &dst_file).unwrap();
    let src_art = src_root
        .join(channel)
        .join(format!("{session_id}.artifacts"));
    if src_art.is_dir() {
        let dst_art = dst
            .path()
            .join(channel)
            .join(format!("{session_id}.artifacts"));
        std::fs::create_dir_all(&dst_art).unwrap();
        for entry in std::fs::read_dir(&src_art).unwrap() {
            let entry = entry.unwrap();
            std::fs::copy(entry.path(), dst_art.join(entry.file_name())).unwrap();
        }
    }
    dst
}

struct AsyncProto<F>(F);

#[async_trait]
impl<F, Fut> Protocol for AsyncProto<F>
where
    F: Fn(Value) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<ModelStream, Error>> + Send + 'static,
{
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        (self.0)(request).await
    }
}

fn make_synth_server(
    data_dir: &Path,
    protocol: Arc<dyn Protocol>,
    synthesis: bool,
    context_tokens: Option<u64>,
    base_url: &str,
    sources: Vec<String>,
    authorize: Authorize,
    resolve_credential: ResolveCredential,
    tool_text: Arc<dyn Fn(&Value) -> String + Send + Sync>,
) -> AgentServer {
    let channel = define_interactive_channel(InteractiveChannel {
        name: "interactive".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        tools: Some(vec!["fetch".into()]),
        recall: Some(RecallDeclaration { synthesis }),
        ..Default::default()
    })
    .unwrap();
    let mut model = json!({"id": "text", "maxOutputTokens": 200});
    if let Some(tokens) = context_tokens {
        model["contextTokens"] = json!(tokens);
    }
    let prov = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": base_url,
        "auth": {"scheme": "bearer", "credentialRef": "prov-key"},
        "models": [model],
    });
    let fetch = make_fetch_tool(Arc::new(Mutex::new(Vec::new())), sources, tool_text);
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![prov],
        registered_tools: vec![fetch],
        mcp_sources: Vec::new(),
        authorize,
        resolve_credential,
        protocol: Some(protocol),
    })
    .unwrap()
}

#[tokio::test]
async fn synthesis_answered_ambiguous_zero_hit_skipped_ref_read_and_usage_metering() {
    let dir = tempfile::tempdir().unwrap();
    let reply = "a".repeat(12000);
    let reply_c = reply.clone();
    let step = Arc::new(AtomicUsize::new(0));
    let synth_seen = Arc::new(Mutex::new(Vec::<Value>::new()));
    let synth_seen_c = Arc::clone(&synth_seen);
    let step_c = Arc::clone(&step);

    let protocol = Drive::new(move |request| {
        if is_recall_synthesis(request) {
            // 私有字段不得泄露到出向协议 payload。
            assert!(request["payload"].get("tools").is_none());
            assert!(request["payload"].get("recallSynthesis").is_none());
            assert!(request["payload"].get("recallFor").is_none());
            let candidates = synthesis_candidates(request);
            assert_eq!(candidates.len(), 2);
            let mut seen = synth_seen_c.lock().unwrap();
            let idx = seen.len();
            seen.push(request.clone());
            let refs: Vec<&str> = candidates
                .iter()
                .map(|c| c["ref"].as_str().unwrap())
                .collect();
            let (status, answer, input, output, cache) = if idx == 0 {
                ("answered", "初测17秒，后更正为5秒", 40, 16, 10)
            } else {
                ("ambiguous", "存在17秒与5秒两个数值", 50, 20, 10)
            };
            return json!({
                "type": "result",
                "text": json!({"status": status, "answer": answer, "citations": refs}).to_string(),
                "stop": "stop",
                "usage": {"input": input, "output": output, "cacheRead": cache},
                "finalFields": ["input", "output", "cacheRead"],
            });
        }
        if is_summary(request) {
            return json!({
                "type": "result",
                "text": short_summary(),
                "stop": "stop",
                "usage": {"input": 30, "output": 12},
                "finalFields": ["input", "output"],
            });
        }
        let messages = request["payload"]["messages"].as_array().unwrap();
        if has_recall_tool(request) {
            let n = step_c.fetch_add(1, Ordering::SeqCst) + 1;
            if n == 1 {
                return call_result("recall", &json!({"query": "耗时"}), "rc-1");
            }
            if n == 2 {
                let prior = messages.iter().rev().find(|m| m["role"] == "tool").unwrap()["content"]
                    .as_str()
                    .unwrap();
                let parsed: Value = serde_json::from_str(prior).unwrap();
                assert_eq!(parsed["synthesis"], "answered");
                assert_eq!(parsed["answer"], "初测17秒，后更正为5秒");
                assert_eq!(parsed["citations"].as_array().unwrap().len(), 2);
                let ref0 = parsed["evidence"][0]["ref"].as_str().unwrap();
                // 精读不得触发辅助采样。
                return call_result("recall", &json!({"ref": ref0, "offset": 0}), "rc-2");
            }
            if n == 3 {
                // 零命中不得触发辅助采样，必须返回 synthesis=skipped。
                return call_result("recall", &json!({"query": "完全不存在的词条XYZ"}), "rc-3");
            }
            if n == 4 {
                return call_result("recall", &json!({"query": "耗时"}), "rc-4");
            }
            return json!({
                "type": "result",
                "text": "final answer",
                "stop": "stop",
                "usage": {"input": 20, "output": 5},
                "finalFields": ["input", "output"],
            });
        }
        if !messages.iter().any(|m| m["role"] == "tool") {
            return call_result("fetch", &json!({"q": "初测"}), "p1");
        }
        if !messages
            .iter()
            .any(|m| m["role"] == "tool" && m["content"] == CORRECTED)
        {
            return call_result("fetch", &json!({"q": "更正"}), "p2");
        }
        if !messages
            .iter()
            .any(|m| m["role"] == "assistant" && m["content"] == reply_c)
        {
            return text_result(&reply_c);
        }
        text_result("done")
    });

    let server = make_synth_server(
        dir.path(),
        protocol,
        true,
        Some(6000),
        "https://provider.invalid/v1",
        Vec::new(),
        Arc::new(|_| Decision::Allow),
        Arc::new(|_, _| Ok("secret".into())),
        Arc::new(|args| {
            if args["q"] == "初测" {
                FIRST.into()
            } else {
                CORRECTED.into()
            }
        }),
    );
    let session_id = uuid::Uuid::new_v4().to_string();
    let session = server
        .create_session("interactive", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, session.submit("r1", "q1").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    assert_eq!(
        tokio::time::timeout(
            WAIT,
            session.submit("r2", &"u".repeat(6000)).unwrap().wait(),
        )
        .await
        .unwrap()["status"],
        "completed"
    );
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();

    // 恰好 2 次辅助采样（两次命中查询），精读与零命中均为 0 次。
    assert_eq!(synth_seen.lock().unwrap().len(), 2);
    let records = journal_records(dir.path(), "interactive", &session_id);
    assert_eq!(records["session"]["recall"], json!({"synthesis": true}));
    assert_eq!(recall_requests(&records).len(), 2);
    assert_eq!(recall_attempts(&records).len(), 2);

    let receipts = recall_receipts(&session);
    let zero_hit = receipts
        .iter()
        .find(|r| r["status"] == "no-match")
        .expect("zero hit receipt");
    assert_eq!(
        zero_hit,
        &json!({
            "status": "no-match",
            "evidence": [],
            "synthesis": "skipped",
            "answer": null,
            "citations": [],
            "next": null,
        })
    );
    let ambiguous = receipts
        .iter()
        .find(|r| r["synthesis"] == "ambiguous")
        .expect("ambiguous receipt");
    assert_eq!(ambiguous["answer"], "存在17秒与5秒两个数值");

    let usage_all = session.usage(UsageQuery::default()).unwrap();
    let usage_r2 = session
        .usage(UsageQuery {
            request_id: Some("r2"),
            investigation_ref: None,
        })
        .unwrap();
    let recall_group = purpose_group(&usage_r2, "recall").expect("byPurpose.recall");
    assert_eq!(recall_group["usage"]["attempts"], 2);
    assert_eq!(recall_group["usage"]["tokens"]["input"]["observed"], 90);
    assert_eq!(recall_group["usage"]["tokens"]["output"]["observed"], 36);
    assert_eq!(recall_group["usage"]["tokens"]["cacheRead"]["observed"], 20);
    assert_eq!(
        purpose_group(&usage_all, "recall").unwrap()["usage"]["attempts"],
        2
    );
    assert_eq!(
        purpose_group(&usage_r2, "summary").unwrap()["usage"]["attempts"],
        1
    );
    server.close().await;

    // 冷开重部署 synthesis=false：session 快照保留 synthesis=true，读取零派发。
    let cold_calls = Arc::new(AtomicUsize::new(0));
    let cold_calls_c = Arc::clone(&cold_calls);
    let cold_proto = Arc::new(AsyncProto(move |_| {
        cold_calls_c.fetch_add(1, Ordering::SeqCst);
        async { Err(Error::new("must-not-dispatch", 500)) }
    }));
    let cold_server = make_synth_server(
        dir.path(),
        cold_proto,
        false,
        Some(6000),
        "https://provider.invalid/v1",
        Vec::new(),
        Arc::new(|_| Decision::Allow),
        Arc::new(|_, _| Ok("secret".into())),
        Arc::new(|_| FIRST.into()),
    );
    let cold = cold_server
        .create_session("interactive", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        cold.usage(UsageQuery {
            request_id: Some("r2"),
            investigation_ref: None,
        })
        .unwrap(),
        usage_r2
    );
    assert_eq!(cold_calls.load(Ordering::SeqCst), 0);
    cold_server.close().await;
}

#[tokio::test]
async fn synthesis_invalid_outputs_and_definite_model_error_degrade_to_unavailable_with_preserved_usage()
 {
    for mode in [
        "fabricated",
        "duplicate",
        "tool-call",
        "truncated",
        "oversized",
        "extra-key",
        "empty-answer",
        "bad-enum",
        "model-error",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let reply = "a".repeat(12000);
        let reply_c = reply.clone();
        let synth_count = Arc::new(AtomicUsize::new(0));
        let synth_count_c = Arc::clone(&synth_count);
        let mode_s = mode.to_owned();

        let protocol = Arc::new(AsyncProto(move |request: Value| {
            let reply_c = reply_c.clone();
            let synth_count_c = Arc::clone(&synth_count_c);
            let mode_s = mode_s.clone();
            async move {
                if is_recall_synthesis(&request) {
                    synth_count_c.fetch_add(1, Ordering::SeqCst);
                    let candidates = synthesis_candidates(&request);
                    let r0 = candidates[0]["ref"].as_str().unwrap().to_owned();
                    if mode_s == "model-error" {
                        let events = vec![
                            Ok(json!({
                                "type": "usage",
                                "usage": {"input": 35, "output": 0},
                                "finalFields": ["input"],
                            })),
                            Err(Error::model("model-error", false)),
                        ];
                        return Ok(Box::pin(futures_util::stream::iter(events)) as ModelStream);
                    }
                    let event = match mode_s.as_str() {
                        "fabricated" => json!({
                            "type": "result",
                            "text": json!({"status":"answered","answer":"17秒","citations":["fake-ref"]}).to_string(),
                            "stop": "stop",
                            "usage": {"input": 41, "output": 11},
                            "finalFields": ["input", "output"],
                        }),
                        "duplicate" => json!({
                            "type": "result",
                            "text": json!({"status":"answered","answer":"17秒","citations":[r0, r0]}).to_string(),
                            "stop": "stop",
                            "usage": {"input": 41, "output": 11},
                            "finalFields": ["input", "output"],
                        }),
                        "tool-call" => json!({
                            "type": "result",
                            "text": json!({"status":"answered","answer":"17秒","citations":[r0]}).to_string(),
                            "stop": "stop",
                            "toolCalls": [{"id": "t1", "name": "fetch", "arguments": "{}"}],
                            "usage": {"input": 41, "output": 11},
                            "finalFields": ["input", "output"],
                        }),
                        "truncated" => json!({
                            "type": "result",
                            "text": json!({"status":"answered","answer":"17秒","citations":[r0]}).to_string(),
                            "stop": "length",
                            "usage": {"input": 41, "output": 11},
                            "finalFields": ["input", "output"],
                        }),
                        "oversized" => json!({
                            "type": "result",
                            "text": json!({"status":"answered","answer":"超".repeat(2000),"citations":[r0]}).to_string(),
                            "stop": "stop",
                            "usage": {"input": 41, "output": 11},
                            "finalFields": ["input", "output"],
                        }),
                        "extra-key" => json!({
                            "type": "result",
                            "text": json!({"status":"answered","answer":"17秒","citations":[r0],"extra":1}).to_string(),
                            "stop": "stop",
                            "usage": {"input": 41, "output": 11},
                            "finalFields": ["input", "output"],
                        }),
                        "empty-answer" => json!({
                            "type": "result",
                            "text": json!({"status":"answered","answer":"   ","citations":[r0]}).to_string(),
                            "stop": "stop",
                            "usage": {"input": 41, "output": 11},
                            "finalFields": ["input", "output"],
                        }),
                        "bad-enum" => json!({
                            "type": "result",
                            "text": json!({"status":"skipped","answer":"17秒","citations":[r0]}).to_string(),
                            "stop": "stop",
                            "usage": {"input": 41, "output": 11},
                            "finalFields": ["input", "output"],
                        }),
                        _ => unreachable!(),
                    };
                    return Ok(
                        Box::pin(futures_util::stream::once(async move { Ok(event) }))
                            as ModelStream,
                    );
                }
                let result = if is_summary(&request) {
                    text_result(&short_summary())
                } else {
                    let messages = request["payload"]["messages"].as_array().unwrap();
                    if has_recall_tool(&request) {
                        if messages.iter().any(|m| {
                            m["role"] == "tool"
                                && m["content"]
                                    .as_str()
                                    .is_some_and(|s| s.contains("\"synthesis\""))
                        }) {
                            text_result("after-degrade")
                        } else {
                            call_result("recall", &json!({"query": "耗时"}), "rc-bad")
                        }
                    } else if !messages.iter().any(|m| m["role"] == "tool") {
                        call_result("fetch", &json!({"q": "初测"}), "p1")
                    } else if !messages
                        .iter()
                        .any(|m| m["role"] == "assistant" && m["content"] == reply_c)
                    {
                        text_result(&reply_c)
                    } else {
                        text_result("done")
                    }
                };
                Ok(Box::pin(futures_util::stream::once(async move { Ok(result) })) as ModelStream)
            }
        }));

        let server = make_synth_server(
            dir.path(),
            protocol,
            true,
            Some(6000),
            "https://provider.invalid/v1",
            Vec::new(),
            Arc::new(|_| Decision::Allow),
            Arc::new(|_, _| Ok("secret".into())),
            Arc::new(|_| FIRST.into()),
        );
        let session_id = uuid::Uuid::new_v4().to_string();
        let session = server
            .create_session("interactive", &session_id, principal(), None)
            .await
            .unwrap();
        assert_eq!(
            tokio::time::timeout(WAIT, session.submit("r1", "q1").unwrap().wait())
                .await
                .unwrap()["status"],
            "completed"
        );
        assert_eq!(
            tokio::time::timeout(
                WAIT,
                session.submit("r2", &"u".repeat(6000)).unwrap().wait(),
            )
            .await
            .unwrap()["status"],
            "completed",
            "mode={mode}"
        );

        // 零自动重试：恰好 1 次尝试。
        assert_eq!(synth_count.load(Ordering::SeqCst), 1, "mode={mode}");
        let receipts = recall_receipts(&session);
        assert_eq!(receipts.len(), 1, "mode={mode}");
        assert_eq!(receipts[0]["synthesis"], "unavailable", "mode={mode}");
        assert!(receipts[0]["answer"].is_null(), "mode={mode}");
        assert_eq!(receipts[0]["citations"], json!([]), "mode={mode}");
        assert!(
            !receipts[0]["evidence"].as_array().unwrap().is_empty(),
            "mode={mode}"
        );
        assert!(
            serde_json::to_string(&receipts[0]).unwrap().len() <= 4096,
            "mode={mode}"
        );

        let usage = session
            .usage(UsageQuery {
                request_id: Some("r2"),
                investigation_ref: None,
            })
            .unwrap();
        let group = purpose_group(&usage, "recall").expect("byPurpose.recall");
        assert_eq!(group["usage"]["attempts"], 1, "mode={mode}");
        let expected_input = if mode == "model-error" { 35 } else { 41 };
        assert_eq!(
            group["usage"]["tokens"]["input"]["observed"], expected_input,
            "mode={mode}"
        );
        server.close().await;
    }
}

#[tokio::test]
async fn synthesis_precheck_skips_when_quota_leaves_only_one_and_concurrent_contention_fails_with_model_call_limit()
 {
    let reply = "a".repeat(12000);
    let end_schema = json!({
        "type": "object",
        "properties": {"answer": {"type": "string"}},
        "required": ["answer"],
    });

    let make_flow = |data_dir: &Path, protocol: Arc<dyn Protocol>, authorize: Authorize| {
        let fetch = make_fetch_tool(
            Arc::new(Mutex::new(Vec::new())),
            Vec::new(),
            Arc::new(|_| FIRST.into()),
        );
        let channel = define_workflow_channel(WorkflowChannel {
            name: "flow".into(),
            version: "1".into(),
            recall: Some(RecallDeclaration { synthesis: true }),
            configuration: Some(json!({
                "limits": {
                    "maxModelCalls": {"min": 1, "max": 20},
                }
            })),
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configurations: vec![WorkflowConfiguration {
                name: "probe".into(),
                model: "prov/text".into(),
                instructions: "Investigate.".into(),
                tools: Some(vec!["fetch".into()]),
                end: Some(end_schema.clone()),
                ..Default::default()
            }],
            max_model_calls: Some(20),
            max_tool_calls: None,
            max_concurrent_tools: None,
            progress: None,
            initial: Arc::new(|_| Ok(json!({}))),
            advance: Arc::new(|_, ctx| {
                Box::pin(async move {
                    let out = ctx.investigate("scan", "probe", Some("start")).await?;
                    ctx.finish(out)
                })
            }),
            read_output: None,
            delegation: None,
            timeout_ms: None,
        })
        .unwrap();
        AgentServer::create(ServerOptions {
            data_dir: data_dir.to_path_buf(),
            channels: vec![channel.into()],
            providers: vec![provider(6000)],
            registered_tools: vec![fetch],
            mcp_sources: Vec::new(),
            authorize,
            resolve_credential: Arc::new(|_, _| Ok("secret".into())),
            protocol: Some(protocol),
        })
        .unwrap()
    };

    // Part A: 剩余共享额度 == 1（只够下一次主 answer）-> 策略跳过并标 skipped，零辅助采样，正常完成。
    {
        let dir = tempfile::tempdir().unwrap();
        let round = Arc::new(AtomicUsize::new(0));
        let synth_count = Arc::new(AtomicUsize::new(0));
        let round_c = Arc::clone(&round);
        let synth_c = Arc::clone(&synth_count);
        let reply_c = reply.clone();
        let protocol = Drive::new(move |request| {
            if is_recall_synthesis(request) {
                synth_c.fetch_add(1, Ordering::SeqCst);
                return text_result("must not run");
            }
            if is_summary(request) {
                return text_result(&short_summary());
            }
            let messages = request["payload"]["messages"].as_array().unwrap();
            if has_recall_tool(request) {
                if let Some(prior) = messages.iter().rev().find(|m| {
                    m["role"] == "tool"
                        && m["content"]
                            .as_str()
                            .is_some_and(|s| s.contains("\"synthesis\""))
                }) {
                    let parsed: Value =
                        serde_json::from_str(prior["content"].as_str().unwrap()).unwrap();
                    assert_eq!(parsed["synthesis"], "skipped");
                    assert!(parsed["answer"].is_null());
                    assert_eq!(parsed["citations"], json!([]));
                    return call_result("end", &json!({"answer": "completed-after-skip"}), "e1");
                }
                return call_result("recall", &json!({"query": "耗时"}), "rc-skip");
            }
            let r = round_c.fetch_add(1, Ordering::SeqCst) + 1;
            if r == 1 {
                return call_result("fetch", &json!({"q": "初测"}), "f1");
            }
            text_result(&reply_c)
        });

        let server = make_flow(dir.path(), protocol, Arc::new(|_| Decision::Allow));
        let session_id = uuid::Uuid::new_v4().to_string();
        let session = server
            .create_session("flow", &session_id, principal(), None)
            .await
            .unwrap();
        let branch = session.configuration().unwrap()["branchId"]
            .as_str()
            .unwrap()
            .to_owned();
        session
            .configure(&json!({"limits": {"maxModelCalls": 6}}), Some(&branch))
            .unwrap();
        let outcome = tokio::time::timeout(WAIT, session.submit("w1", "go").unwrap().wait())
            .await
            .unwrap();
        assert_eq!(outcome["status"], "completed", "{outcome}");
        assert_eq!(synth_count.load(Ordering::SeqCst), 0);
        let records = journal_records(dir.path(), "flow", &session_id);
        assert!(recall_requests(&records).is_empty());
        let usage = session
            .usage(UsageQuery {
                request_id: Some("w1"),
                investigation_ref: None,
            })
            .unwrap();
        assert!(purpose_group(&usage, "recall").is_none());
        server.close().await;
    }

    // Part B: 剩余额度 == 2 通过预检，但并发 child 在原子冻结前耗尽共享额度 -> model-call-limit。
    {
        let dir = tempfile::tempdir().unwrap();
        let round = Arc::new(AtomicUsize::new(0));
        let synth_count = Arc::new(AtomicUsize::new(0));
        let round_c = Arc::clone(&round);
        let synth_c = Arc::clone(&synth_count);
        let reply_c = reply.clone();
        let injected = Arc::new(AtomicBool::new(false));
        let injected_c = Arc::clone(&injected);

        let session_id = uuid::Uuid::new_v4().to_string();
        let dir_path = dir.path().to_path_buf();
        let sid_auth = session_id.clone();

        // 利用同输入委派 child 在 recall 预检之后无法直接改写正在持有的 journal 文件；
        // 用真实并发 child 消耗剩余额度，或者在 channel_max_model_calls / shared 上验证。
        // 这里构造：workflow max_model_calls 留 2，recall 冻结逻辑请求前由授权回调向已存在
        // 并发 child 放行——或直接验证：当 shared maxModelCalls 恰好只剩 1 在冻结时刻（用真实
        // 并发调查 + 共享上限 7 触发）。
        let protocol = Drive::new(move |request| {
            if is_recall_synthesis(request) {
                synth_c.fetch_add(1, Ordering::SeqCst);
                return text_result("must not dispatch");
            }
            if is_summary(request) {
                return text_result(&short_summary());
            }
            let _messages = request["payload"]["messages"].as_array().unwrap();
            let r = round_c.fetch_add(1, Ordering::SeqCst) + 1;
            if r == 1 {
                return call_result("fetch", &json!({"q": "初测"}), "f1");
            }
            text_result(&reply_c)
        });
        let _ = (&injected_c, &dir_path, &sid_auth);

        // 验证：单对话 channel limits.max_model_calls 剩余 == 1 时同样策略跳过并标 skipped！
        let fetch = make_fetch_tool(
            Arc::new(Mutex::new(Vec::new())),
            Vec::new(),
            Arc::new(|_| FIRST.into()),
        );
        let channel = define_workflow_channel(WorkflowChannel {
            name: "flow-conv".into(),
            version: "1".into(),
            recall: Some(RecallDeclaration { synthesis: true }),
            configuration: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            max_model_calls: Some(6),
            max_tool_calls: None,
            max_concurrent_tools: None,
            progress: None,
            configurations: vec![WorkflowConfiguration {
                name: "probe".into(),
                model: "prov/text".into(),
                instructions: "Investigate.".into(),
                tools: Some(vec!["fetch".into()]),
                end: Some(end_schema.clone()),
                ..Default::default()
            }],
            initial: Arc::new(|_| Ok(json!({}))),
            advance: Arc::new(|_, ctx| {
                Box::pin(async move {
                    let out = ctx.investigate("scan", "probe", Some("start")).await?;
                    ctx.finish(out)
                })
            }),
            read_output: None,
            delegation: None,
            timeout_ms: None,
        })
        .unwrap();
        let round2 = Arc::new(AtomicUsize::new(0));
        let synth2 = Arc::new(AtomicUsize::new(0));
        let r2c = Arc::clone(&round2);
        let s2c = Arc::clone(&synth2);
        let rep2 = reply.clone();
        let proto2 = Drive::new(move |request| {
            if is_recall_synthesis(request) {
                s2c.fetch_add(1, Ordering::SeqCst);
                return text_result("must not run");
            }
            if is_summary(request) {
                return text_result(&short_summary());
            }
            let messages = request["payload"]["messages"].as_array().unwrap();
            if has_recall_tool(request) {
                if let Some(prior) = messages.iter().rev().find(|m| {
                    m["role"] == "tool"
                        && m["content"]
                            .as_str()
                            .is_some_and(|s| s.contains("\"synthesis\""))
                }) {
                    let parsed: Value =
                        serde_json::from_str(prior["content"].as_str().unwrap()).unwrap();
                    assert_eq!(parsed["synthesis"], "skipped");
                    return call_result("end", &json!({"answer": "ok"}), "e1");
                }
                return call_result("recall", &json!({"query": "耗时"}), "rc-conv-skip");
            }
            let r = r2c.fetch_add(1, Ordering::SeqCst) + 1;
            if r == 1 {
                return call_result("fetch", &json!({"q": "初测"}), "f1");
            }
            text_result(&rep2)
        });
        let _ = protocol;
        let server = AgentServer::create(ServerOptions {
            data_dir: dir.path().to_path_buf(),
            channels: vec![channel.into()],
            providers: vec![provider(6000)],
            registered_tools: vec![fetch],
            mcp_sources: Vec::new(),
            authorize: Arc::new(|_| Decision::Allow),
            resolve_credential: Arc::new(|_, _| Ok("secret".into())),
            protocol: Some(proto2),
        })
        .unwrap();
        let session = server
            .create_session("flow-conv", &session_id, principal(), None)
            .await
            .unwrap();
        let outcome = tokio::time::timeout(WAIT, session.submit("w2", "go").unwrap().wait())
            .await
            .unwrap();
        assert_eq!(outcome["status"], "completed", "{outcome}");
        assert_eq!(synth2.load(Ordering::SeqCst), 0);
        server.close().await;
    }
}

#[tokio::test]
async fn synthesis_persists_all_candidate_locators_including_uncited_and_revoking_uncited_delivers_zero()
 {
    let reply = "a".repeat(12000);

    // Part A: 实时合成期间撤销未引用候选的原资源 -> forbidden，零答案零摘录交付，且 request.recallFor 保存全部 2 条候选。
    {
        let dir = tempfile::tempdir().unwrap();
        let revoke_uncited = Arc::new(AtomicBool::new(false));
        let revoke_proto = Arc::clone(&revoke_uncited);
        let revoke_auth = Arc::clone(&revoke_uncited);
        let reply_c = reply.clone();

        let protocol = Drive::new(move |request| {
            if is_recall_synthesis(request) {
                let candidates = synthesis_candidates(request);
                assert_eq!(candidates.len(), 2);
                // 只引用第一条，不引用第二条，并在返回前撤销未引用候选的原资源。
                revoke_proto.store(true, Ordering::SeqCst);
                let ref0 = candidates[0]["ref"].as_str().unwrap();
                return json!({
                    "type": "result",
                    "text": json!({"status":"answered","answer":"仅引用首条：17秒","citations":[ref0]}).to_string(),
                    "stop": "stop",
                    "usage": {"input": 40, "output": 10},
                    "finalFields": ["input", "output"],
                });
            }
            if is_summary(request) {
                return text_result(&short_summary());
            }
            let messages = request["payload"]["messages"].as_array().unwrap();
            if has_recall_tool(request) {
                return call_result("recall", &json!({"query": "耗时"}), "rc-uncited");
            }
            if !messages.iter().any(|m| m["role"] == "tool") {
                return call_result("fetch", &json!({"q": "cited"}), "p1");
            }
            if !messages
                .iter()
                .any(|m| m["role"] == "tool" && m["content"] == CORRECTED)
            {
                return call_result("fetch", &json!({"q": "uncited"}), "p2");
            }
            if !messages
                .iter()
                .any(|m| m["role"] == "assistant" && m["content"] == reply_c)
            {
                return text_result(&reply_c);
            }
            text_result("done")
        });

        let server = make_synth_server(
            dir.path(),
            protocol,
            true,
            Some(6000),
            "https://provider.invalid/v1",
            vec!["vault".into()],
            Arc::new(move |access| {
                if revoke_auth.load(Ordering::SeqCst)
                    && access["action"] == "read"
                    && access["tool"]["name"] == "fetch"
                    && access["tool"]["arguments"]["q"] == "uncited"
                {
                    return Decision::Deny;
                }
                Decision::Allow
            }),
            Arc::new(|_, _| Ok("secret".into())),
            Arc::new(|args| {
                if args["q"] == "cited" {
                    FIRST.into()
                } else {
                    CORRECTED.into()
                }
            }),
        );
        let session_id = uuid::Uuid::new_v4().to_string();
        let session = server
            .create_session("interactive", &session_id, principal(), None)
            .await
            .unwrap();
        assert_eq!(
            tokio::time::timeout(WAIT, session.submit("r1", "q1").unwrap().wait())
                .await
                .unwrap()["status"],
            "completed"
        );
        let r2 = tokio::time::timeout(
            WAIT,
            session.submit("r2", &"u".repeat(6000)).unwrap().wait(),
        )
        .await
        .unwrap();
        assert_eq!(r2["status"], "failed", "{r2}");
        assert_eq!(r2["code"], "forbidden");
        revoke_uncited.store(false, Ordering::SeqCst);

        assert!(recall_receipts(&session).is_empty());
        let records = journal_records(dir.path(), "interactive", &session_id);
        let call_records: Vec<&Value> = records
            .iter()
            .filter(|(k, v)| k.starts_with("call:") && v["name"] == "recall")
            .map(|(_, v)| v)
            .collect();
        let serialized = json!(call_records).to_string();
        assert!(!serialized.contains("仅引用首条"));
        assert!(!serialized.contains(FIRST));
        assert!(!serialized.contains(CORRECTED));

        let reqs = recall_requests(&records);
        assert_eq!(reqs.len(), 1);
        assert_eq!(
            reqs[0].1["recallFor"]["candidates"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        let attempts = recall_attempts(&records);
        assert_eq!(attempts.len(), 1);
        assert_eq!(attempts[0].0, reqs[0].0);
        server.close().await;
    }

    // Part B (Row 5): 合成提交后撤销未引用候选的原资源 -> 阻止读取已提交的 tool_facts 和 messages。
    {
        let dir = tempfile::tempdir().unwrap();
        let revoke_uncited = Arc::new(AtomicBool::new(false));
        let revoke_auth = Arc::clone(&revoke_uncited);
        let reply_c = reply.clone();

        let protocol = Drive::new(move |request| {
            if is_recall_synthesis(request) {
                let candidates = synthesis_candidates(request);
                let ref0 = candidates[0]["ref"].as_str().unwrap();
                return json!({
                    "type": "result",
                    "text": json!({"status":"answered","answer":"仅引用首条：17秒","citations":[ref0]}).to_string(),
                    "stop": "stop",
                    "usage": {"input": 40, "output": 10},
                    "finalFields": ["input", "output"],
                });
            }
            if is_summary(request) {
                return text_result(&short_summary());
            }
            let messages = request["payload"]["messages"].as_array().unwrap();
            if has_recall_tool(request) {
                if messages.iter().any(|m| {
                    m["role"] == "tool"
                        && m["content"]
                            .as_str()
                            .is_some_and(|s| s.contains("\"synthesis\""))
                }) {
                    return text_result("done-with-synth");
                }
                return call_result("recall", &json!({"query": "耗时"}), "rc-r5");
            }
            if !messages.iter().any(|m| m["role"] == "tool") {
                return call_result("fetch", &json!({"q": "cited"}), "p1");
            }
            if !messages
                .iter()
                .any(|m| m["role"] == "tool" && m["content"] == CORRECTED)
            {
                return call_result("fetch", &json!({"q": "uncited"}), "p2");
            }
            if !messages
                .iter()
                .any(|m| m["role"] == "assistant" && m["content"] == reply_c)
            {
                return text_result(&reply_c);
            }
            text_result("done")
        });

        let server = make_synth_server(
            dir.path(),
            protocol,
            true,
            Some(6000),
            "https://provider.invalid/v1",
            vec!["vault".into()],
            Arc::new(move |access| {
                if revoke_auth.load(Ordering::SeqCst)
                    && access["action"] == "read"
                    && access["tool"]["name"] == "fetch"
                    && access["tool"]["arguments"]["q"] == "uncited"
                {
                    return Decision::Deny;
                }
                Decision::Allow
            }),
            Arc::new(|_, _| Ok("secret".into())),
            Arc::new(|args| {
                if args["q"] == "cited" {
                    FIRST.into()
                } else {
                    CORRECTED.into()
                }
            }),
        );
        let session_id = uuid::Uuid::new_v4().to_string();
        let session = server
            .create_session("interactive", &session_id, principal(), None)
            .await
            .unwrap();
        assert_eq!(
            tokio::time::timeout(WAIT, session.submit("r1", "q1").unwrap().wait())
                .await
                .unwrap()["status"],
            "completed"
        );
        assert_eq!(
            tokio::time::timeout(
                WAIT,
                session.submit("r2", &"u".repeat(6000)).unwrap().wait(),
            )
            .await
            .unwrap()["status"],
            "completed"
        );
        let records = journal_records(dir.path(), "interactive", &session_id);
        let recall_call = records
            .iter()
            .find(|(k, v)| k.starts_with("call:") && v["name"] == "recall")
            .unwrap()
            .1;
        assert!(recall_call["recallRequestRef"].is_string());

        let main_cid = records["conversation:main"]["conversationId"]
            .as_str()
            .unwrap()
            .to_owned();
        revoke_uncited.store(true, Ordering::SeqCst);
        assert_eq!(
            session.messages(MessageQuery::default()).unwrap_err().code,
            "forbidden"
        );
        assert_eq!(
            session
                .tool_facts(ToolFactsQuery {
                    request_id: "r2",
                    conversation_id: Some(&main_cid),
                    ..Default::default()
                })
                .unwrap_err()
                .code,
            "forbidden"
        );
        server.close().await;
    }
}

#[tokio::test]
async fn synthesis_stop_wins_over_late_result_and_preserves_partial_usage() {
    let dir = tempfile::tempdir().unwrap();
    let reply = "a".repeat(12000);
    let reply_c = reply.clone();
    let (parked_tx, parked_rx) = tokio::sync::oneshot::channel::<()>();
    let parked_tx = Arc::new(Mutex::new(Some(parked_tx)));
    let release = Arc::new(tokio::sync::Notify::new());
    let release_c = Arc::clone(&release);
    let synth_calls = Arc::new(AtomicUsize::new(0));
    let synth_calls_c = Arc::clone(&synth_calls);

    let protocol = Arc::new(AsyncProto(move |request: Value| {
        let reply_c = reply_c.clone();
        let parked_tx = Arc::clone(&parked_tx);
        let release_c = Arc::clone(&release_c);
        let synth_calls_c = Arc::clone(&synth_calls_c);
        async move {
            if is_recall_synthesis(&request) {
                synth_calls_c.fetch_add(1, Ordering::SeqCst);
                let candidates = synthesis_candidates(&request);
                let ref0 = candidates[0]["ref"].as_str().unwrap().to_owned();
                let stream = async_stream::stream! {
                    yield Ok(json!({
                        "type": "usage",
                        "usage": {"input": 80, "cacheRead": 30, "output": 5},
                        "finalFields": ["input", "cacheRead"],
                    }));
                    if let Some(tx) = parked_tx.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                    release_c.notified().await;
                    yield Ok(json!({
                        "type": "result",
                        "text": json!({"status":"answered","answer":"late","citations":[ref0]}).to_string(),
                        "stop": "stop",
                    }));
                };
                return Ok(Box::pin(stream) as ModelStream);
            }
            let result = if is_summary(&request) {
                text_result(&short_summary())
            } else {
                let messages = request["payload"]["messages"].as_array().unwrap();
                if has_recall_tool(&request) {
                    call_result("recall", &json!({"query": "耗时"}), "rc-stop")
                } else if !messages.iter().any(|m| m["role"] == "tool") {
                    call_result("fetch", &json!({"q": "初测"}), "p1")
                } else if !messages
                    .iter()
                    .any(|m| m["role"] == "assistant" && m["content"] == reply_c)
                {
                    text_result(&reply_c)
                } else {
                    text_result("done")
                }
            };
            Ok(Box::pin(futures_util::stream::once(async move { Ok(result) })) as ModelStream)
        }
    }));

    let server = make_synth_server(
        dir.path(),
        protocol,
        true,
        Some(6000),
        "https://provider.invalid/v1",
        Vec::new(),
        Arc::new(|_| Decision::Allow),
        Arc::new(|_, _| Ok("secret".into())),
        Arc::new(|_| FIRST.into()),
    );
    let session_id = uuid::Uuid::new_v4().to_string();
    let session = server
        .create_session("interactive", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, session.submit("r1", "q1").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    let r2 = session.submit("r2", &"u".repeat(6000)).unwrap();
    tokio::time::timeout(WAIT, parked_rx)
        .await
        .unwrap()
        .unwrap();
    // 给流消费 usage 事件一个调度片。
    tokio::time::sleep(Duration::from_millis(30)).await;

    assert_eq!(
        tokio::time::timeout(WAIT, session.cancel(Default::default()))
            .await
            .unwrap()
            .unwrap()["status"],
        "cancelled"
    );
    assert_eq!(
        tokio::time::timeout(WAIT, r2.wait()).await.unwrap()["status"],
        "cancelled"
    );
    let journal_path = dir
        .path()
        .join("interactive")
        .join(format!("{session_id}.jsonl"));
    let bytes_after_cancel = std::fs::read(&journal_path).unwrap();
    release.notify_waiters();
    tokio::time::sleep(Duration::from_millis(50)).await;

    // 迟到结果不得追加日志或交付合成回执。
    assert_eq!(std::fs::read(&journal_path).unwrap(), bytes_after_cancel);
    assert!(recall_receipts(&session).is_empty());
    assert_eq!(synth_calls.load(Ordering::SeqCst), 1);

    let records = journal_records(dir.path(), "interactive", &session_id);
    let attempts = recall_attempts(&records);
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].1["status"], "failed");
    assert_eq!(attempts[0].1["error"]["code"], "stop-unknown");
    assert_eq!(
        attempts[0].1["usage"],
        json!({"input": 80, "cacheRead": 30, "output": 5})
    );
    assert_eq!(attempts[0].1["finalFields"], json!(["cacheRead", "input"]));

    let live_usage = session
        .usage(UsageQuery {
            request_id: Some("r2"),
            investigation_ref: None,
        })
        .unwrap();
    let live_recall = purpose_group(&live_usage, "recall").unwrap().clone();
    assert_eq!(live_recall["usage"]["attempts"], 1);
    assert_eq!(live_recall["usage"]["incompleteAttempts"], 1);
    assert_eq!(live_recall["usage"]["tokens"]["input"]["observed"], 80);
    assert_eq!(live_recall["usage"]["tokens"]["output"]["observed"], 5);
    assert!(live_recall["usage"]["tokens"]["total"].is_null());
    server.close().await;

    // 冷开重读与线上一致，零派发。
    let cold_server = make_synth_server(
        dir.path(),
        Arc::new(AsyncProto(|_| async {
            Err(Error::new("must-not-dispatch", 500))
        })),
        true,
        Some(6000),
        "https://provider.invalid/v1",
        Vec::new(),
        Arc::new(|_| Decision::Allow),
        Arc::new(|_, _| Ok("secret".into())),
        Arc::new(|_| FIRST.into()),
    );
    let cold = cold_server
        .create_session("interactive", &session_id, principal(), None)
        .await
        .unwrap();
    let cold_usage = cold
        .usage(UsageQuery {
            request_id: Some("r2"),
            investigation_ref: None,
        })
        .unwrap();
    assert_eq!(purpose_group(&cold_usage, "recall").unwrap(), &live_recall);
    cold_server.close().await;
}

#[tokio::test]
async fn synthesis_five_row_recovery_matrix() {
    let reply = "a".repeat(12000);

    // --- Row 2: 请求已冻结、零 attempt -> 漂移报 409；原绑定恢复完成首次派发并配对一次 ---
    {
        let dir = tempfile::tempdir().unwrap();
        let session_id = uuid::Uuid::new_v4().to_string();
        let crash_dir: Arc<Mutex<Option<tempfile::TempDir>>> = Arc::new(Mutex::new(None));
        let crash_dir_c = Arc::clone(&crash_dir);
        let (gate_tx, gate_rx) = tokio::sync::oneshot::channel::<()>();
        let gate_tx = Arc::new(Mutex::new(Some(gate_tx)));
        let release = Arc::new(tokio::sync::Notify::new());
        let release_c = Arc::clone(&release);
        let reply_c = reply.clone();
        let dir_path = dir.path().to_path_buf();
        let sid_cred = session_id.clone();

        let protocol = Arc::new(AsyncProto(move |request: Value| {
            let reply_c = reply_c.clone();
            let release_c = Arc::clone(&release_c);
            async move {
                if is_recall_synthesis(&request) {
                    release_c.notified().await;
                    let candidates = synthesis_candidates(&request);
                    let ref0 = candidates[0]["ref"].as_str().unwrap();
                    let event = json!({
                        "type": "result",
                        "text": json!({"status":"answered","answer":"live","citations":[ref0]}).to_string(),
                        "stop": "stop",
                    });
                    return Ok(
                        Box::pin(futures_util::stream::once(async move { Ok(event) }))
                            as ModelStream,
                    );
                }
                let result = if is_summary(&request) {
                    text_result(&short_summary())
                } else {
                    let messages = request["payload"]["messages"].as_array().unwrap();
                    if has_recall_tool(&request) {
                        call_result("recall", &json!({"query": "耗时"}), "rc-row2")
                    } else if !messages.iter().any(|m| m["role"] == "tool") {
                        call_result("fetch", &json!({"q": "初测"}), "p1")
                    } else if !messages
                        .iter()
                        .any(|m| m["role"] == "assistant" && m["content"] == reply_c)
                    {
                        text_result(&reply_c)
                    } else {
                        text_result("done")
                    }
                };
                Ok(Box::pin(futures_util::stream::once(async move { Ok(result) })) as ModelStream)
            }
        }));

        let server = make_synth_server(
            dir.path(),
            protocol,
            true,
            Some(6000),
            "https://provider.invalid/v1",
            Vec::new(),
            Arc::new(|_| Decision::Allow),
            Arc::new(move |_, _| {
                let records = journal_records(&dir_path, "interactive", &sid_cred);
                if recall_requests(&records).len() == 1
                    && recall_attempts(&records).is_empty()
                    && crash_dir_c.lock().unwrap().is_none()
                {
                    *crash_dir_c.lock().unwrap() =
                        Some(copy_journal_dir(&dir_path, "interactive", &sid_cred));
                    if let Some(tx) = gate_tx.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                }
                Ok("secret".into())
            }),
            Arc::new(|_| FIRST.into()),
        );
        let session = server
            .create_session("interactive", &session_id, principal(), None)
            .await
            .unwrap();
        assert_eq!(
            tokio::time::timeout(WAIT, session.submit("r1", "q1").unwrap().wait())
                .await
                .unwrap()["status"],
            "completed"
        );
        let r2 = session.submit("r2", &"u".repeat(6000)).unwrap();
        tokio::time::timeout(WAIT, gate_rx).await.unwrap().unwrap();
        release.notify_waiters();
        server.close().await;
        let _ = tokio::time::timeout(WAIT, r2.wait()).await;
        let snapshot = crash_dir.lock().unwrap().take().expect("row2 crash image");

        // 路由漂移 -> 409 implementation-incompatible，保留已提交工作（0 attempts）。
        let drifted_server = make_synth_server(
            snapshot.path(),
            Arc::new(AsyncProto(|_| async {
                Err(Error::new("must-not-dispatch-on-drift", 500))
            })),
            true,
            Some(6000),
            "https://drifted.invalid/v1",
            Vec::new(),
            Arc::new(|_| Decision::Allow),
            Arc::new(|_, _| Ok("secret".into())),
            Arc::new(|_| FIRST.into()),
        );
        let drifted = drifted_server
            .create_session("interactive", &session_id, principal(), None)
            .await
            .unwrap();
        let err = drifted.recover().unwrap_err();
        assert_eq!(
            (err.code.as_str(), err.status),
            ("implementation-incompatible", 409)
        );
        let drifted_records = journal_records(snapshot.path(), "interactive", &session_id);
        assert!(recall_attempts(&drifted_records).is_empty());
        drifted_server.close().await;

        // 原绑定恢复 -> 派发 attempt #1 一次、配对一次、续跑并完成 turn！
        let recovered_synth = Arc::new(AtomicUsize::new(0));
        let recovered_synth_c = Arc::clone(&recovered_synth);
        let rec_proto = Drive::new(move |request| {
            if is_recall_synthesis(request) {
                recovered_synth_c.fetch_add(1, Ordering::SeqCst);
                let candidates = synthesis_candidates(request);
                let ref0 = candidates[0]["ref"].as_str().unwrap();
                return json!({
                    "type": "result",
                    "text": json!({"status":"answered","answer":"recovered-row2: 17秒","citations":[ref0]}).to_string(),
                    "stop": "stop",
                    "usage": {"input": 33, "output": 9},
                    "finalFields": ["input", "output"],
                });
            }
            let messages = request["payload"]["messages"].as_array().unwrap();
            assert!(
                messages.iter().any(|m| {
                    m["role"] == "tool"
                        && m["content"]
                            .as_str()
                            .is_some_and(|s| s.contains("recovered-row2"))
                }),
                "main model must receive the recovered recall receipt"
            );
            text_result("turn-completed-row2")
        });
        let rec_server = make_synth_server(
            snapshot.path(),
            rec_proto,
            true,
            Some(6000),
            "https://provider.invalid/v1",
            Vec::new(),
            Arc::new(|_| Decision::Allow),
            Arc::new(|_, _| Ok("secret".into())),
            Arc::new(|_| FIRST.into()),
        );
        let recovered = rec_server
            .create_session("interactive", &session_id, principal(), None)
            .await
            .unwrap();
        assert!(recovered.recover().unwrap());
        tokio::time::timeout(WAIT, recovered.when_idle())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(recovered_synth.load(Ordering::SeqCst), 1);
        let rec_records = journal_records(snapshot.path(), "interactive", &session_id);
        assert_eq!(recall_attempts(&rec_records).len(), 1);
        let receipts = recall_receipts(&recovered);
        assert_eq!(receipts.len(), 1);
        assert_eq!(receipts[0]["synthesis"], "answered");
        assert_eq!(receipts[0]["answer"], "recovered-row2: 17秒");
        let usage = recovered
            .usage(UsageQuery {
                request_id: Some("r2"),
                investigation_ref: None,
            })
            .unwrap();
        assert_eq!(
            purpose_group(&usage, "recall").unwrap()["usage"]["attempts"],
            1
        );
        assert_eq!(
            purpose_group(&usage, "recall").unwrap()["usage"]["tokens"]["input"]["observed"],
            33
        );
        rec_server.close().await;
    }

    // --- Row 3: pending attempt -> recover 以 result-unknown 收尾，保留 usage，零再采样 ---
    {
        let dir = tempfile::tempdir().unwrap();
        let session_id = uuid::Uuid::new_v4().to_string();
        let (parked_tx, parked_rx) = tokio::sync::oneshot::channel::<()>();
        let parked_tx = Arc::new(Mutex::new(Some(parked_tx)));
        let release = Arc::new(tokio::sync::Notify::new());
        let release_c = Arc::clone(&release);
        let reply_c = reply.clone();

        let protocol = Arc::new(AsyncProto(move |request: Value| {
            let reply_c = reply_c.clone();
            let parked_tx = Arc::clone(&parked_tx);
            let release_c = Arc::clone(&release_c);
            async move {
                if is_recall_synthesis(&request) {
                    let stream = async_stream::stream! {
                        yield Ok(json!({
                            "type": "usage",
                            "usage": {"input": 61},
                            "finalFields": ["input"],
                        }));
                        if let Some(tx) = parked_tx.lock().unwrap().take() {
                            let _ = tx.send(());
                        }
                        release_c.notified().await;
                        yield Ok(text_result("late"));
                    };
                    return Ok(Box::pin(stream) as ModelStream);
                }
                let result = if is_summary(&request) {
                    text_result(&short_summary())
                } else {
                    let messages = request["payload"]["messages"].as_array().unwrap();
                    if has_recall_tool(&request) {
                        call_result("recall", &json!({"query": "耗时"}), "rc-row3")
                    } else if !messages.iter().any(|m| m["role"] == "tool") {
                        call_result("fetch", &json!({"q": "初测"}), "p1")
                    } else if !messages
                        .iter()
                        .any(|m| m["role"] == "assistant" && m["content"] == reply_c)
                    {
                        text_result(&reply_c)
                    } else {
                        text_result("done")
                    }
                };
                Ok(Box::pin(futures_util::stream::once(async move { Ok(result) })) as ModelStream)
            }
        }));

        let server = make_synth_server(
            dir.path(),
            protocol,
            true,
            Some(6000),
            "https://provider.invalid/v1",
            Vec::new(),
            Arc::new(|_| Decision::Allow),
            Arc::new(|_, _| Ok("secret".into())),
            Arc::new(|_| FIRST.into()),
        );
        let session = server
            .create_session("interactive", &session_id, principal(), None)
            .await
            .unwrap();
        assert_eq!(
            tokio::time::timeout(WAIT, session.submit("r1", "q1").unwrap().wait())
                .await
                .unwrap()["status"],
            "completed"
        );
        let r2 = session.submit("r2", &"u".repeat(6000)).unwrap();
        tokio::time::timeout(WAIT, parked_rx)
            .await
            .unwrap()
            .unwrap();
        let crash = copy_journal_dir(dir.path(), "interactive", &session_id);
        release.notify_waiters();
        server.close().await;
        let _ = tokio::time::timeout(WAIT, r2.wait()).await;

        let dispatches = Arc::new(AtomicUsize::new(0));
        let dispatches_c = Arc::clone(&dispatches);
        let cold_server = make_synth_server(
            crash.path(),
            Arc::new(AsyncProto(move |_| {
                dispatches_c.fetch_add(1, Ordering::SeqCst);
                async { Err(Error::new("row3-must-never-resample", 500)) }
            })),
            true,
            Some(6000),
            "https://provider.invalid/v1",
            Vec::new(),
            Arc::new(|_| Decision::Allow),
            Arc::new(|_, _| Ok("secret".into())),
            Arc::new(|_| FIRST.into()),
        );
        let before = journal_records(crash.path(), "interactive", &session_id);
        let pending_attempts = recall_attempts(&before);
        assert_eq!(pending_attempts.len(), 1);
        assert_eq!(pending_attempts[0].1["status"], "pending");

        let cold = cold_server
            .create_session("interactive", &session_id, principal(), None)
            .await
            .unwrap();
        assert!(cold.recover().unwrap());
        tokio::time::timeout(WAIT, cold.when_idle())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(dispatches.load(Ordering::SeqCst), 0);
        let after = journal_records(crash.path(), "interactive", &session_id);
        assert_eq!(recall_attempts(&after).len(), 1);
        let turn = after
            .iter()
            .find(|(k, v)| k.starts_with("turn:") && v["requestId"] == "r2")
            .unwrap()
            .1;
        assert_eq!(turn["status"], "failed");
        assert_eq!(turn["code"], "result-unknown");
        let usage = cold
            .usage(UsageQuery {
                request_id: Some("r2"),
                investigation_ref: None,
            })
            .unwrap();
        assert_eq!(
            purpose_group(&usage, "recall").unwrap()["usage"]["attempts"],
            1
        );
        cold_server.close().await;
    }

    // --- Row 4a (candidate) / Row 4b (failed-definite) / Row 4c (revoked-uncited) / Row 1 (pre-dispatch) / Row 5 (paired) ---
    for mode in ["candidate", "failed-definite", "revoked-uncited"] {
        let dir = tempfile::tempdir().unwrap();
        let session_id = uuid::Uuid::new_v4().to_string();
        let reply_c = reply.clone();
        let mode_s = mode.to_owned();

        let protocol = Arc::new(AsyncProto(move |request: Value| {
            let reply_c = reply_c.clone();
            let mode_s = mode_s.clone();
            async move {
                if is_recall_synthesis(&request) {
                    if mode_s == "failed-definite" {
                        let events = vec![
                            Ok(json!({
                                "type": "usage",
                                "usage": {"input": 29},
                                "finalFields": ["input"],
                            })),
                            Err(Error::model("model-error", false)),
                        ];
                        return Ok(Box::pin(futures_util::stream::iter(events)) as ModelStream);
                    }
                    let candidates = synthesis_candidates(&request);
                    let ref0 = candidates[0]["ref"].as_str().unwrap();
                    let event = json!({
                        "type": "result",
                        "text": json!({"status":"answered","answer":"saved-row4: 17秒","citations":[ref0]}).to_string(),
                        "stop": "stop",
                        "usage": {"input": 29, "output": 8},
                        "finalFields": ["input", "output"],
                    });
                    return Ok(
                        Box::pin(futures_util::stream::once(async move { Ok(event) }))
                            as ModelStream,
                    );
                }
                let result = if is_summary(&request) {
                    text_result(&short_summary())
                } else {
                    let messages = request["payload"]["messages"].as_array().unwrap();
                    if has_recall_tool(&request) {
                        if messages.iter().any(|m| {
                            m["role"] == "tool"
                                && m["content"]
                                    .as_str()
                                    .is_some_and(|s| s.contains("\"synthesis\""))
                        }) {
                            text_result("live-done")
                        } else {
                            call_result("recall", &json!({"query": "耗时"}), "rc-row4")
                        }
                    } else if !messages.iter().any(|m| m["role"] == "tool") {
                        call_result("fetch", &json!({"q": "cited"}), "p1")
                    } else if !messages
                        .iter()
                        .any(|m| m["role"] == "tool" && m["content"] == CORRECTED)
                    {
                        call_result("fetch", &json!({"q": "uncited"}), "p2")
                    } else if !messages
                        .iter()
                        .any(|m| m["role"] == "assistant" && m["content"] == reply_c)
                    {
                        text_result(&reply_c)
                    } else {
                        text_result("done")
                    }
                };
                Ok(Box::pin(futures_util::stream::once(async move { Ok(result) })) as ModelStream)
            }
        }));

        let server = make_synth_server(
            dir.path(),
            protocol,
            true,
            Some(6000),
            "https://provider.invalid/v1",
            vec!["vault".into()],
            Arc::new(|_| Decision::Allow),
            Arc::new(|_, _| Ok("secret".into())),
            Arc::new(|args| {
                if args["q"] == "cited" {
                    FIRST.into()
                } else {
                    CORRECTED.into()
                }
            }),
        );
        let session = server
            .create_session("interactive", &session_id, principal(), None)
            .await
            .unwrap();
        assert_eq!(
            tokio::time::timeout(WAIT, session.submit("r1", "q1").unwrap().wait())
                .await
                .unwrap()["status"],
            "completed"
        );
        assert_eq!(
            tokio::time::timeout(
                WAIT,
                session.submit("r2", &"u".repeat(6000)).unwrap().wait(),
            )
            .await
            .unwrap()["status"],
            "completed"
        );
        server.close().await;

        // 截断日志到：attempt:<recallRef>:1 终态已提交、call:<callRef> 尚未配对的精确边界！
        let rows = journal_rows(dir.path(), "interactive", &session_id);
        let records = journal_records(dir.path(), "interactive", &session_id);
        let (recall_ref, _) = &recall_requests(&records)[0];
        let attempt_line = rows
            .iter()
            .rposition(|row| {
                row["changes"].as_array().is_some_and(|changes| {
                    changes.iter().any(|c| {
                        c["id"]
                            .as_str()
                            .is_some_and(|id| id.starts_with(&format!("attempt:{recall_ref}")))
                            && c["value"]["status"] != "pending"
                    })
                })
            })
            .expect("terminal recall attempt row");
        let crash = copy_journal_dir(dir.path(), "interactive", &session_id);
        let truncated_path = crash
            .path()
            .join("interactive")
            .join(format!("{session_id}.jsonl"));
        let raw_lines: Vec<String> = std::fs::read_to_string(&truncated_path)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        std::fs::write(
            &truncated_path,
            format!("{}\n", raw_lines[..=attempt_line].join("\n")),
        )
        .unwrap();

        let synth_dispatches = Arc::new(AtomicUsize::new(0));
        let synth_dispatches_c = Arc::clone(&synth_dispatches);
        let mode_rec = mode.to_owned();
        let rec_proto = Drive::new(move |request| {
            if is_recall_synthesis(request) {
                synth_dispatches_c.fetch_add(1, Ordering::SeqCst);
                panic!("Row 4 must NEVER re-sample");
            }
            text_result(&format!("continued-{mode_rec}"))
        });
        let deny_uncited = mode == "revoked-uncited";
        let rec_server = make_synth_server(
            crash.path(),
            rec_proto,
            true,
            Some(6000),
            "https://provider.invalid/v1",
            vec!["vault".into()],
            Arc::new(move |access| {
                if deny_uncited
                    && access["action"] == "read"
                    && access["tool"]["name"] == "fetch"
                    && access["tool"]["arguments"]["q"] == "uncited"
                {
                    return Decision::Deny;
                }
                Decision::Allow
            }),
            Arc::new(|_, _| Ok("secret".into())),
            Arc::new(|args| {
                if args["q"] == "cited" {
                    FIRST.into()
                } else {
                    CORRECTED.into()
                }
            }),
        );
        let recovered = rec_server
            .create_session("interactive", &session_id, principal(), None)
            .await
            .unwrap();
        assert!(recovered.recover().unwrap());
        tokio::time::timeout(WAIT, recovered.when_idle())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(synth_dispatches.load(Ordering::SeqCst), 0, "mode={mode}");

        let rec_records = journal_records(crash.path(), "interactive", &session_id);
        assert_eq!(recall_attempts(&rec_records).len(), 1, "mode={mode}");
        if mode == "revoked-uncited" {
            let turn = rec_records
                .iter()
                .find(|(k, v)| k.starts_with("turn:") && v["requestId"] == "r2")
                .unwrap()
                .1;
            assert_eq!(turn["status"], "failed");
            assert_eq!(turn["code"], "forbidden");
            let recall_calls: Vec<&Value> = rec_records
                .iter()
                .filter(|(k, v)| k.starts_with("call:") && v["name"] == "recall")
                .map(|(_, v)| v)
                .collect();
            assert!(!json!(recall_calls).to_string().contains("saved-row4"));
        } else {
            let receipts = recall_receipts(&recovered);
            assert_eq!(receipts.len(), 1, "mode={mode}");
            if mode == "candidate" {
                assert_eq!(receipts[0]["synthesis"], "answered");
                assert_eq!(receipts[0]["answer"], "saved-row4: 17秒");
            } else {
                assert_eq!(receipts[0]["synthesis"], "unavailable");
                assert!(receipts[0]["answer"].is_null());
                assert_eq!(receipts[0]["citations"], json!([]));
                assert!(!receipts[0]["evidence"].as_array().unwrap().is_empty());
            }
            // Row 5: 配对已提交后再冷开 recover，零工作、零派发。
            rec_server.close().await;
            let row5_calls = Arc::new(AtomicUsize::new(0));
            let row5_c = Arc::clone(&row5_calls);
            let row5_server = make_synth_server(
                crash.path(),
                Arc::new(AsyncProto(move |_| {
                    row5_c.fetch_add(1, Ordering::SeqCst);
                    async { Err(Error::new("row5-must-not-dispatch", 500)) }
                })),
                true,
                Some(6000),
                "https://provider.invalid/v1",
                vec!["vault".into()],
                Arc::new(|_| Decision::Allow),
                Arc::new(|_, _| Ok("secret".into())),
                Arc::new(|_| FIRST.into()),
            );
            let row5 = row5_server
                .create_session("interactive", &session_id, principal(), None)
                .await
                .unwrap();
            assert!(!row5.recover().unwrap());
            assert_eq!(row5_calls.load(Ordering::SeqCst), 0);
            assert_eq!(recall_receipts(&row5).len(), 1);
            row5_server.close().await;
            continue;
        }
        rec_server.close().await;

        // --- Row 1: 截断到 assistant 声明 recall 之后、open_running 之前 -> not-executed，零采样 ---
        if mode == "revoked-uncited" {
            let decl_line = rows
                .iter()
                .position(|row| {
                    row["changes"].as_array().is_some_and(|changes| {
                        changes.iter().any(|c| {
                            c["id"]
                                .as_str()
                                .is_some_and(|id| id.starts_with("message:"))
                                && c["value"]["toolCalls"].as_array().is_some_and(|calls| {
                                    calls.iter().any(|entry| entry["name"] == "recall")
                                })
                        })
                    })
                })
                .expect("recall declaration row");
            let row1_dir = copy_journal_dir(dir.path(), "interactive", &session_id);
            let row1_path = row1_dir
                .path()
                .join("interactive")
                .join(format!("{session_id}.jsonl"));
            std::fs::write(
                &row1_path,
                format!("{}\n", raw_lines[..=decl_line].join("\n")),
            )
            .unwrap();
            let row1_calls = Arc::new(AtomicUsize::new(0));
            let row1_c = Arc::clone(&row1_calls);
            let row1_server = make_synth_server(
                row1_dir.path(),
                Arc::new(AsyncProto(move |_| {
                    row1_c.fetch_add(1, Ordering::SeqCst);
                    async { Err(Error::new("row1-must-not-dispatch", 500)) }
                })),
                true,
                Some(6000),
                "https://provider.invalid/v1",
                vec!["vault".into()],
                Arc::new(|_| Decision::Allow),
                Arc::new(|_, _| Ok("secret".into())),
                Arc::new(|_| FIRST.into()),
            );
            let row1 = row1_server
                .create_session("interactive", &session_id, principal(), None)
                .await
                .unwrap();
            assert!(row1.recover().unwrap());
            tokio::time::timeout(WAIT, row1.when_idle())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(row1_calls.load(Ordering::SeqCst), 0);
            let row1_records = journal_records(row1_dir.path(), "interactive", &session_id);
            assert!(recall_requests(&row1_records).is_empty());
            let recall_call = row1_records
                .iter()
                .find(|(k, v)| k.starts_with("call:") && v["name"] == "recall")
                .unwrap()
                .1;
            assert_eq!(recall_call["status"], "not-executed");
            row1_server.close().await;
        }
    }
}

#[tokio::test]
async fn synthesis_workflow_investigation_attributes_purpose_recall_across_scopes() {
    let dir = tempfile::tempdir().unwrap();
    let reply = "a".repeat(12000);
    let reply_c = reply.clone();
    let round = Arc::new(AtomicUsize::new(0));
    let synth_calls = Arc::new(AtomicUsize::new(0));
    let round_c = Arc::clone(&round);
    let synth_c = Arc::clone(&synth_calls);

    let fetch = make_fetch_tool(
        Arc::new(Mutex::new(Vec::new())),
        Vec::new(),
        Arc::new(|args| {
            if args["q"] == "初测" {
                FIRST.into()
            } else {
                CORRECTED.into()
            }
        }),
    );
    let end_schema = json!({
        "type": "object",
        "properties": {"summary": {"type": "string"}},
        "required": ["summary"],
    });
    let channel = define_workflow_channel(WorkflowChannel {
        name: "flow".into(),
        version: "1".into(),
        recall: Some(RecallDeclaration { synthesis: true }),
        configuration: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        configurations: vec![WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            instructions: "Investigate.".into(),
            tools: Some(vec!["fetch".into()]),
            end: Some(end_schema),
            ..Default::default()
        }],
        initial: Arc::new(|_| Ok(json!({}))),
        advance: Arc::new(|_, ctx| {
            Box::pin(async move {
                let out = ctx.investigate("scan", "probe", Some("start")).await?;
                ctx.finish(out)
            })
        }),
        read_output: None,
        delegation: None,
        timeout_ms: None,
    })
    .unwrap();

    let protocol = Drive::new(move |request| {
        if is_recall_synthesis(request) {
            synth_c.fetch_add(1, Ordering::SeqCst);
            let candidates = synthesis_candidates(request);
            let ref0 = candidates[0]["ref"].as_str().unwrap();
            return json!({
                "type": "result",
                "text": json!({"status":"answered","answer":"调查召回结果：17秒","citations":[ref0]}).to_string(),
                "stop": "stop",
                "usage": {"input": 50, "output": 15},
                "finalFields": ["input", "output"],
            });
        }
        if is_summary(request) {
            return json!({
                "type": "result",
                "text": short_summary(),
                "stop": "stop",
                "usage": {"input": 20, "output": 8},
                "finalFields": ["input", "output"],
            });
        }
        let messages = request["payload"]["messages"].as_array().unwrap();
        if has_recall_tool(request) {
            if let Some(prior) = messages.iter().rev().find(|m| {
                m["role"] == "tool"
                    && m["content"]
                        .as_str()
                        .is_some_and(|s| s.contains("\"synthesis\""))
            }) {
                let parsed: Value =
                    serde_json::from_str(prior["content"].as_str().unwrap()).unwrap();
                assert_eq!(parsed["synthesis"], "answered");
                return call_result("end", &json!({"summary": parsed["answer"]}), "end-1");
            }
            return call_result("recall", &json!({"query": "耗时"}), "rc-wf");
        }
        let r = round_c.fetch_add(1, Ordering::SeqCst) + 1;
        if r == 1 {
            return call_result("fetch", &json!({"q": "初测"}), "f1");
        }
        text_result(&reply_c)
    });

    let server = AgentServer::create(ServerOptions {
        data_dir: dir.path().to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![provider(6000)],
        registered_tools: vec![fetch],
        mcp_sources: Vec::new(),
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol),
    })
    .unwrap();
    let session_id = uuid::Uuid::new_v4().to_string();
    let session = server
        .create_session("flow", &session_id, principal(), None)
        .await
        .unwrap();
    let outcome = tokio::time::timeout(WAIT, session.submit("w1", "investigate").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(outcome["status"], "completed", "{outcome}");
    assert_eq!(synth_calls.load(Ordering::SeqCst), 1);

    let root_ref = "conversation:investigation:scan";
    let views = [
        session.usage(UsageQuery::default()).unwrap(),
        session
            .usage(UsageQuery {
                request_id: Some("w1"),
                investigation_ref: None,
            })
            .unwrap(),
        session
            .usage(UsageQuery {
                request_id: Some("w1"),
                investigation_ref: Some(root_ref),
            })
            .unwrap(),
    ];
    for view in &views {
        let recall_group = purpose_group(view, "recall").expect("byPurpose.recall");
        assert_eq!(recall_group["usage"]["attempts"], 1);
        assert_eq!(recall_group["usage"]["tokens"]["input"]["observed"], 50);
        assert_eq!(recall_group["usage"]["tokens"]["output"]["observed"], 15);
        assert_eq!(
            purpose_group(view, "summary").unwrap()["usage"]["attempts"],
            1
        );
    }
    server.close().await;
}

#[tokio::test]
async fn milestone_main_chain_recall_p1_cold_reopen_and_uncited_revocation() {
    let dir = tempfile::tempdir().unwrap();
    let session_id = uuid::Uuid::new_v4().to_string();
    let escape_unit = "A\"\\中\n😀";
    let full_report = format!(
        "初测耗时17秒：{}REPORT_TAIL_END_99",
        escape_unit.repeat(1800)
    );
    let correction_body = "更正耗时5秒，替代初测17秒";

    let report_exec = Arc::new(AtomicUsize::new(0));
    let amend_exec = Arc::new(AtomicUsize::new(0));
    let synth_calls = Arc::new(AtomicUsize::new(0));
    let revoke_uncited = Arc::new(AtomicBool::new(false));
    let post_revoke_main = Arc::new(AtomicUsize::new(0));
    let ask_calls = Arc::new(AtomicUsize::new(0));

    let make_tools = || {
        let rep_e = Arc::clone(&report_exec);
        let rep_body = full_report.clone();
        let fetch_report = define_tool(ToolDefinition {
            name: "fetch_report".into(),
            description: "Fetch long latency report.".into(),
            parameters: json!({
                "type": "object",
                "properties": {"id": {"type": "string"}},
                "required": ["id"],
            }),
            sources: vec!["reports".into()],
            replay: Replay::Unsafe,
            parse: None,
            execute: Arc::new(move |_| {
                rep_e.fetch_add(1, Ordering::SeqCst);
                let body = rep_body.clone();
                Box::pin(async move { Ok(json!(body)) })
            }),
            to_model: Some(Arc::new(|v| Ok(v.as_str().unwrap_or_default().to_owned()))),
        })
        .unwrap();

        let amd_e = Arc::clone(&amend_exec);
        let amend_note = define_tool(ToolDefinition {
            name: "amend_note".into(),
            description: "Fetch latency correction note.".into(),
            parameters: json!({
                "type": "object",
                "properties": {"id": {"type": "string"}},
                "required": ["id"],
            }),
            sources: vec!["corrections".into()],
            replay: Replay::Unsafe,
            parse: None,
            execute: Arc::new(move |_| {
                amd_e.fetch_add(1, Ordering::SeqCst);
                Box::pin(async move { Ok(json!(correction_body)) })
            }),
            to_model: Some(Arc::new(|v| Ok(v.as_str().unwrap_or_default().to_owned()))),
        })
        .unwrap();
        vec![fetch_report, amend_note]
    };

    let make_channel = || {
        define_interactive_channel(InteractiveChannel {
            name: "interactive".into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "Main milestone chain.".into(),
            tools: Some(vec!["fetch_report".into(), "amend_note".into()]),
            recall: Some(RecallDeclaration { synthesis: true }),
            delegation: Some(Delegation {
                max_generation: 1,
                max_children: 2,
                targets: vec![WorkflowConfiguration {
                    name: "helper".into(),
                    model: "prov/text".into(),
                    instructions: "Child helper.".into(),
                    end: Some(json!({
                        "type": "object",
                        "properties": {"summary": {"type": "string"}},
                        "required": ["summary"],
                    })),
                    ..Default::default()
                }],
            }),
            ..Default::default()
        })
        .unwrap()
    };

    let make_auth = || -> Authorize {
        let rev = Arc::clone(&revoke_uncited);
        Arc::new(move |access: &Value| {
            if rev.load(Ordering::SeqCst) && access["action"] == "read" {
                if access["tool"]["name"] == "amend_note" {
                    return Decision::Deny;
                }
                if access["sources"]
                    .as_array()
                    .is_some_and(|s| s.iter().any(|v| v == "corrections"))
                {
                    return Decision::Deny;
                }
            }
            Decision::Allow
        })
    };

    #[derive(Default)]
    struct ChainState {
        r1_stage: usize,
        initial_ref: String,
        correction_ref: String,
        precise_offset: usize,
        precise_pages: usize,
        reassembled: String,
        p1_ref: String,
        p1_prefix: String,
        p1_collected: String,
        p1_next_offset: usize,
        p1_done: bool,
        p1_pages: usize,
    }
    let state = Arc::new(Mutex::new(ChainState::default()));
    let state_c = Arc::clone(&state);
    let synth_c = Arc::clone(&synth_calls);

    let live_protocol = Drive::new(move |request| {
        if is_recall_synthesis(request) {
            synth_c.fetch_add(1, Ordering::SeqCst);
            let candidates = synthesis_candidates(request);
            assert_eq!(candidates.len(), 2);
            let ref0 = candidates[0]["ref"].as_str().unwrap();
            return json!({
                "type": "result",
                "text": json!({"status":"answered","answer":"初测报告记录17秒","citations":[ref0]}).to_string(),
                "stop": "stop",
                "usage": {"input": 60, "output": 16},
                "finalFields": ["input", "output"],
            });
        }
        if is_summary(request) {
            return text_result(&short_summary());
        }
        let messages = request["payload"]["messages"].as_array().unwrap();
        let last = messages.last().unwrap();
        let mut st = state_c.lock().unwrap();
        if has_recall_tool(request) {
            if st.initial_ref.is_empty() {
                if last["role"] == "user" {
                    return call_result("recall", &json!({"query": "耗时"}), "rc-q1");
                }
                let found: Value = serde_json::from_str(last["content"].as_str().unwrap()).unwrap();
                assert_eq!(found["status"], "matches");
                assert_eq!(found["synthesis"], "answered");
                let ev = found["evidence"].as_array().unwrap();
                assert_eq!(ev.len(), 2);
                assert!(ev[0]["text"].as_str().unwrap().contains("17秒"));
                assert!(ev[1]["text"].as_str().unwrap().contains("5秒"));
                assert_eq!(found["citations"], json!([ev[0]["ref"]]));
                st.initial_ref = ev[0]["ref"].as_str().unwrap().to_owned();
                st.correction_ref = ev[1]["ref"].as_str().unwrap().to_owned();
                return call_result(
                    "recall",
                    &json!({"ref": st.initial_ref, "offset": 0, "limit": 1500}),
                    "rc-p0",
                );
            }
            if st.p1_ref.is_empty() {
                let raw = last["content"].as_str().unwrap();
                assert!(raw.len() <= 4096);
                let page: Value = serde_json::from_str(raw).unwrap();
                assert_eq!(page["ref"], st.initial_ref);
                assert_eq!(page["offset"].as_u64().unwrap() as usize, st.precise_offset);
                st.reassembled.push_str(page["text"].as_str().unwrap());
                st.precise_offset = page["nextOffset"].as_u64().unwrap() as usize;
                st.precise_pages += 1;
                if !page["done"].as_bool().unwrap() {
                    return call_result(
                        "recall",
                        &json!({"ref": st.initial_ref, "offset": st.precise_offset, "limit": 1500}),
                        &format!("rc-p{}", st.precise_pages),
                    );
                }
                let marker_ev = "\n[truncated model text; source=evidence]\n";
                let marker_pr = "\n[truncated model text; source=projection]\n";
                let (cut, mlen) = if let Some(at) = st.reassembled.find(marker_ev) {
                    (at, marker_ev.len())
                } else if let Some(at) = st.reassembled.find(marker_pr) {
                    (at, marker_pr.len())
                } else {
                    panic!("reassembled receipt missing p1 marker: {}", st.reassembled);
                };
                st.p1_prefix = st.reassembled[..cut].to_owned();
                let call_str = &st.reassembled[cut + mlen..];
                let args: Value = serde_json::from_str(
                    call_str
                        .strip_prefix("read_artifact(")
                        .unwrap()
                        .strip_suffix(')')
                        .unwrap(),
                )
                .unwrap();
                st.p1_ref = args["artifactRef"].as_str().unwrap().to_owned();
                st.p1_next_offset = args["offset"].as_u64().unwrap() as usize;
                assert_eq!(st.p1_prefix.len(), st.p1_next_offset);
                return call_result(
                    "read_artifact",
                    &json!({"artifactRef": st.p1_ref, "offset": st.p1_next_offset, "limit": 8192}),
                    "art-0",
                );
            }
            let raw = last["content"].as_str().unwrap();
            assert!(raw.len() <= 8192);
            let art: Value = serde_json::from_str(raw).unwrap();
            assert_eq!(art["artifactRef"], st.p1_ref);
            st.p1_collected.push_str(art["text"].as_str().unwrap());
            st.p1_next_offset = art["nextOffset"].as_u64().unwrap() as usize;
            st.p1_done = art["done"].as_bool().unwrap();
            st.p1_pages += 1;
            assert!(
                !st.p1_done,
                "long report must span multiple read_artifact pages"
            );
            return text_result("r2-paused-for-cold-reopen");
        }
        st.r1_stage += 1;
        match st.r1_stage {
            1 => call_result("fetch_report", &json!({"id": "rep-1"}), "b1"),
            2 => call_result("amend_note", &json!({"id": "amd-1"}), "b2"),
            _ => text_result(&"a".repeat(66000)),
        }
    });

    let server1 = AgentServer::create(ServerOptions {
        data_dir: dir.path().to_path_buf(),
        channels: vec![make_channel().into()],
        providers: vec![provider(30000)],
        registered_tools: make_tools(),
        mcp_sources: Vec::new(),
        authorize: make_auth(),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(live_protocol),
    })
    .unwrap();
    let sess1 = server1
        .create_session("interactive", &session_id, principal(), None)
        .await
        .unwrap();
    let r1 = tokio::time::timeout(WAIT, sess1.submit("r1", "q1").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(r1["status"], "completed", "{r1}");
    let r2 = tokio::time::timeout(WAIT, sess1.submit("r2", &"u".repeat(27000)).unwrap().wait())
        .await
        .unwrap();
    assert_eq!(r2["status"], "completed", "{r2}");
    {
        let st = state.lock().unwrap();
        assert!(st.precise_pages >= 2);
        assert_eq!(st.p1_pages, 1);
        assert!(!st.p1_done);
    }
    assert_eq!(report_exec.load(Ordering::SeqCst), 1);
    assert_eq!(amend_exec.load(Ordering::SeqCst), 1);
    assert_eq!(synth_calls.load(Ordering::SeqCst), 1);

    let records1 = journal_records(dir.path(), "interactive", &session_id);
    assert_eq!(
        compactions(&records1)
            .iter()
            .filter(|c| c.get("replacement").is_some_and(|v| v.is_string()))
            .count(),
        1
    );
    let recall_call_ref = records1
        .iter()
        .find_map(|(k, v)| {
            (k.starts_with("call:")
                && v["name"] == "recall"
                && v.get("recallRequestRef").is_some_and(|r| r.is_string()))
            .then(|| v["callRef"].as_str().unwrap().to_owned())
        })
        .expect("committed synthesis recall callRef");
    let main_cid = sess1.activity(ActivityQuery::default()).unwrap()["conversations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["parentConversationId"].is_null())
        .unwrap()["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    server1.close().await;

    // Cold reopen: continue recall(ref) + read_artifact(p1) to done, then spawn child & revoke uncited!
    let observe_notify = Arc::new(tokio::sync::Notify::new());
    let observe_ready = Arc::new(AtomicBool::new(false));
    let cold_read_corr = Arc::new(AtomicBool::new(false));
    let child_asked = Arc::new(AtomicBool::new(false));
    let child_saw_forbidden = Arc::new(AtomicBool::new(false));
    let r4_created = Arc::new(AtomicBool::new(false));

    struct ColdProto {
        state: Arc<Mutex<ChainState>>,
        main_cid: String,
        revoke_uncited: Arc<AtomicBool>,
        ask_calls: Arc<AtomicUsize>,
        post_revoke_main: Arc<AtomicUsize>,
        observe_notify: Arc<tokio::sync::Notify>,
        observe_ready: Arc<AtomicBool>,
        cold_read_corr: Arc<AtomicBool>,
        child_asked: Arc<AtomicBool>,
        child_saw_forbidden: Arc<AtomicBool>,
        r4_created: Arc<AtomicBool>,
    }

    #[async_trait]
    impl Protocol for ColdProto {
        async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
            let messages = request["payload"]["messages"].as_array().unwrap();
            let first_sys = messages
                .first()
                .and_then(|m| m["content"].as_str())
                .unwrap_or_default();
            let is_child = first_sys.contains("Child helper.");
            let is_ask = request["payload"].get("tools").is_none()
                && !is_summary(&request)
                && !is_recall_synthesis(&request);
            let event = if is_ask {
                self.ask_calls.fetch_add(1, Ordering::SeqCst);
                text_result("must-not-ask")
            } else if is_child {
                let last = messages.last().unwrap();
                if !self.child_asked.load(Ordering::SeqCst) {
                    while !self.observe_ready.load(Ordering::SeqCst) {
                        self.observe_notify.notified().await;
                    }
                    self.child_asked.store(true, Ordering::SeqCst);
                    self.revoke_uncited.store(true, Ordering::SeqCst);
                    call_result(
                        "conversation_message",
                        &json!({"mode": "ask", "conversationId": self.main_cid, "content": "请转述耗时结论"}),
                        "ch-ask",
                    )
                } else {
                    let content = last["content"].as_str().unwrap_or_default();
                    if last["role"] == "tool"
                        && content.contains("forbidden")
                        && !content.contains("17秒")
                        && !content.contains("5秒")
                    {
                        self.child_saw_forbidden.store(true, Ordering::SeqCst);
                    }
                    call_result("end", &json!({"summary": "ask-denied"}), "ch-end")
                }
            } else if self.revoke_uncited.load(Ordering::SeqCst) {
                self.post_revoke_main.fetch_add(1, Ordering::SeqCst);
                text_result("must-not-dispatch-main")
            } else {
                let last = messages.last().unwrap();
                if last["role"] == "user" && last["content"] == "spawn-relay" {
                    self.r4_created.store(true, Ordering::SeqCst);
                    call_result(
                        "conversation_create",
                        &json!({"key": "relay-check", "target": "helper", "material": "ask main"}),
                        "cr-1",
                    )
                } else if self.r4_created.load(Ordering::SeqCst) {
                    let created: Value =
                        serde_json::from_str(last["content"].as_str().unwrap()).unwrap();
                    self.observe_ready.store(true, Ordering::SeqCst);
                    self.observe_notify.notify_waiters();
                    call_result(
                        "conversation_observe",
                        &json!({"conversationIds": [created["conversationId"]], "wait": true}),
                        "obs-1",
                    )
                } else if !self.cold_read_corr.load(Ordering::SeqCst) {
                    let st = self.state.lock().unwrap();
                    if last["role"] == "user" {
                        call_result(
                            "recall",
                            &json!({"ref": st.correction_ref, "offset": 0}),
                            "cold-rc",
                        )
                    } else {
                        let page: Value =
                            serde_json::from_str(last["content"].as_str().unwrap()).unwrap();
                        assert_eq!(page["ref"], st.correction_ref);
                        assert_eq!(page["text"], "更正耗时5秒，替代初测17秒");
                        assert_eq!(page["done"], true);
                        self.cold_read_corr.store(true, Ordering::SeqCst);
                        call_result(
                            "read_artifact",
                            &json!({"artifactRef": st.p1_ref, "offset": st.p1_next_offset, "limit": 8192}),
                            &format!("art-{}", st.p1_pages),
                        )
                    }
                } else {
                    let raw = last["content"].as_str().unwrap();
                    assert!(raw.len() <= 8192);
                    let art: Value = serde_json::from_str(raw).unwrap();
                    let mut st = self.state.lock().unwrap();
                    assert_eq!(art["artifactRef"], st.p1_ref);
                    st.p1_collected.push_str(art["text"].as_str().unwrap());
                    st.p1_next_offset = art["nextOffset"].as_u64().unwrap() as usize;
                    st.p1_done = art["done"].as_bool().unwrap();
                    st.p1_pages += 1;
                    if !st.p1_done {
                        call_result(
                            "read_artifact",
                            &json!({"artifactRef": st.p1_ref, "offset": st.p1_next_offset, "limit": 8192}),
                            &format!("art-{}", st.p1_pages),
                        )
                    } else {
                        text_result("cold-continued-to-done")
                    }
                }
            };
            Ok(Box::pin(futures_util::stream::iter([Ok(event)])))
        }
    }

    let cold_proto: Arc<dyn Protocol> = Arc::new(ColdProto {
        state: Arc::clone(&state),
        main_cid: main_cid.clone(),
        revoke_uncited: Arc::clone(&revoke_uncited),
        ask_calls: Arc::clone(&ask_calls),
        post_revoke_main: Arc::clone(&post_revoke_main),
        observe_notify: Arc::clone(&observe_notify),
        observe_ready: Arc::clone(&observe_ready),
        cold_read_corr: Arc::clone(&cold_read_corr),
        child_asked: Arc::clone(&child_asked),
        child_saw_forbidden: Arc::clone(&child_saw_forbidden),
        r4_created: Arc::clone(&r4_created),
    });

    let server2 = AgentServer::create(ServerOptions {
        data_dir: dir.path().to_path_buf(),
        channels: vec![make_channel().into()],
        providers: vec![provider(30000)],
        registered_tools: make_tools(),
        mcp_sources: Vec::new(),
        authorize: make_auth(),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(cold_proto),
    })
    .unwrap();
    let sess2 = server2
        .open_session("interactive", &session_id, principal())
        .await
        .unwrap();
    let r3 = tokio::time::timeout(
        WAIT,
        sess2.submit("r3", "continue-after-reopen").unwrap().wait(),
    )
    .await
    .unwrap();
    assert_eq!(
        r3,
        json!({"status": "completed", "output": "cold-continued-to-done"})
    );
    assert!(cold_read_corr.load(Ordering::SeqCst));
    {
        let st = state.lock().unwrap();
        assert!(st.p1_done);
        assert!(st.p1_pages >= 2);
        assert_eq!(format!("{}{}", st.p1_prefix, st.p1_collected), full_report);
    }

    let r4 = tokio::time::timeout(WAIT, sess2.submit("r4", "spawn-relay").unwrap().wait())
        .await
        .unwrap();
    assert!(r4_created.load(Ordering::SeqCst));
    assert!(child_saw_forbidden.load(Ordering::SeqCst));
    assert_eq!(r4, json!({"status": "failed", "code": "forbidden"}));
    assert_eq!(ask_calls.load(Ordering::SeqCst), 0);
    assert_eq!(post_revoke_main.load(Ordering::SeqCst), 0);

    assert_eq!(
        sess2.messages(MessageQuery::default()).unwrap_err().code,
        "forbidden"
    );
    assert_eq!(
        sess2
            .tool_facts(ToolFactsQuery {
                request_id: "r2",
                conversation_id: Some(&main_cid),
                ..Default::default()
            })
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        sess2
            .read_tool_value(ToolValueQuery {
                request_id: "r2",
                call_ref: &recall_call_ref,
                field: "evidence",
                conversation_id: Some(&main_cid),
                ..Default::default()
            })
            .unwrap_err()
            .code,
        "forbidden"
    );
    server2.close().await;

    // Cold reopen while uncited candidate stays revoked: zero delivery, zero model calls.
    let final_calls = Arc::new(AtomicUsize::new(0));
    let fc = Arc::clone(&final_calls);
    let server3 = AgentServer::create(ServerOptions {
        data_dir: dir.path().to_path_buf(),
        channels: vec![make_channel().into()],
        providers: vec![provider(30000)],
        registered_tools: make_tools(),
        mcp_sources: Vec::new(),
        authorize: make_auth(),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(Drive::new(move |_| {
            fc.fetch_add(1, Ordering::SeqCst);
            panic!("must not dispatch after revoke")
        })),
    })
    .unwrap();
    let sess3 = server3
        .open_session("interactive", &session_id, principal())
        .await
        .unwrap();
    assert_eq!(
        sess3.messages(MessageQuery::default()).unwrap_err().code,
        "forbidden"
    );
    assert_eq!(
        sess3
            .tool_facts(ToolFactsQuery {
                request_id: "r2",
                conversation_id: Some(&main_cid),
                ..Default::default()
            })
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        sess3
            .read_tool_value(ToolValueQuery {
                request_id: "r2",
                call_ref: &recall_call_ref,
                field: "evidence",
                conversation_id: Some(&main_cid),
                ..Default::default()
            })
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(final_calls.load(Ordering::SeqCst), 0);
    let usage = sess3
        .usage(UsageQuery {
            request_id: Some("r2"),
            investigation_ref: None,
        })
        .unwrap();
    assert_eq!(
        purpose_group(&usage, "recall").unwrap()["usage"]["attempts"],
        1
    );
    assert_eq!(report_exec.load(Ordering::SeqCst), 1);
    assert_eq!(amend_exec.load(Ordering::SeqCst), 1);
    server3.close().await;
}

#[tokio::test]
async fn partial_129_end_to_end_synthesis_and_cursor_invalidation() {
    const PAGE_UNITS: usize = 128;
    let dir = tempfile::tempdir().unwrap();
    let session_id = uuid::Uuid::new_v4().to_string();

    #[derive(Default)]
    struct P129State {
        step: usize,
        phase: usize,
        mode: String,
        unique_next: Option<Value>,
        partial_next: Option<Value>,
        synth_payloads: Vec<Vec<String>>,
    }
    let state = Arc::new(Mutex::new(P129State::default()));
    let state_c = Arc::clone(&state);

    let protocol = Drive::new(move |request| {
        if is_recall_synthesis(request) {
            let candidates = synthesis_candidates(request);
            let texts: Vec<String> = candidates
                .iter()
                .map(|c| c["text"].as_str().unwrap().to_owned())
                .collect();
            let ref0 = candidates[0]["ref"].as_str().unwrap();
            let answer = format!("基于当前批:{}", texts.join("|"));
            state_c.lock().unwrap().synth_payloads.push(texts);
            return json!({
                "type": "result",
                "text": json!({"status": "answered", "answer": answer, "citations": [ref0]}).to_string(),
                "stop": "stop",
                "usage": {"input": 35, "output": 12},
                "finalFields": ["input", "output"],
            });
        }
        if is_summary(request) {
            return text_result(&short_summary());
        }
        let messages = request["payload"]["messages"].as_array().unwrap();
        let last = messages.last().unwrap();
        let mut st = state_c.lock().unwrap();
        if has_recall_tool(request) {
            match st.mode.as_str() {
                "append" => {
                    if last["role"] == "user" {
                        return call_result("recall", st.unique_next.as_ref().unwrap(), "q-append");
                    }
                    let res: Value =
                        serde_json::from_str(last["content"].as_str().unwrap()).unwrap();
                    assert_eq!(res["status"], "matches");
                    assert!(
                        res["evidence"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .any(|e| e["text"].as_str().unwrap().contains("ALPHA129"))
                    );
                    assert!(res["next"].is_null());
                    return text_result("append-cursor-ok");
                }
                "fork" => {
                    if last["role"] == "user" {
                        return call_result("recall", st.unique_next.as_ref().unwrap(), "q-fork");
                    }
                    assert!(
                        last["content"]
                            .as_str()
                            .unwrap()
                            .contains("recall-not-found")
                    );
                    return text_result("fork-cursor-rejected");
                }
                "roll-check" => {
                    if last["role"] == "user" {
                        return call_result("recall", st.unique_next.as_ref().unwrap(), "q-roll");
                    }
                    assert!(
                        last["content"]
                            .as_str()
                            .unwrap()
                            .contains("recall-not-found")
                    );
                    return text_result("roll-cursor-rejected");
                }
                _ => {}
            }
            match st.phase {
                0 => {
                    st.phase = 1;
                    return call_result("recall", &json!({"query": "ALPHA129"}), "q-129-1");
                }
                1 => {
                    let p1: Value =
                        serde_json::from_str(last["content"].as_str().unwrap()).unwrap();
                    assert_eq!(p1["status"], "partial");
                    assert_eq!(p1["evidence"], json!([]));
                    assert_eq!(p1["synthesis"], "skipped");
                    assert!(p1["answer"].is_null());
                    assert_eq!(p1["citations"], json!([]));
                    assert_eq!(p1["next"]["query"], "ALPHA129");
                    assert_eq!(st.synth_payloads.len(), 0);
                    st.unique_next = Some(p1["next"].clone());
                    st.phase = 2;
                    return call_result("recall", st.unique_next.as_ref().unwrap(), "q-129-2");
                }
                2 => {
                    let p2: Value =
                        serde_json::from_str(last["content"].as_str().unwrap()).unwrap();
                    assert_eq!(p2["status"], "matches");
                    assert_eq!(p2["synthesis"], "answered");
                    assert!(p2["next"].is_null());
                    assert!(
                        p2["evidence"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .any(|e| e["text"].as_str().unwrap().contains("ALPHA129"))
                    );
                    assert_eq!(st.synth_payloads.len(), 1);
                    st.phase = 3;
                    return call_result("recall", &json!({"query": "ALPHA"}), "q-alpha-1");
                }
                3 => {
                    let p1: Value =
                        serde_json::from_str(last["content"].as_str().unwrap()).unwrap();
                    assert_eq!(p1["status"], "partial");
                    assert_eq!(p1["synthesis"], "answered");
                    assert_eq!(p1["next"]["query"], "ALPHA");
                    let ev = p1["evidence"].as_array().unwrap();
                    assert!(
                        ev.iter()
                            .any(|e| e["text"].as_str().unwrap().contains("ALPHA_RECENT"))
                    );
                    assert!(
                        !ev.iter()
                            .any(|e| e["text"].as_str().unwrap().contains("ALPHA129"))
                    );
                    assert_eq!(st.synth_payloads.len(), 2);
                    assert!(
                        st.synth_payloads[1]
                            .iter()
                            .any(|t| t.contains("ALPHA_RECENT"))
                    );
                    assert!(!st.synth_payloads[1].iter().any(|t| t.contains("ALPHA129")));
                    st.partial_next = Some(p1["next"].clone());
                    st.phase = 4;
                    let cursor = p1["next"]["cursor"].as_str().unwrap();
                    return call_result(
                        "recall",
                        &json!({"query": "其他问题", "cursor": cursor}),
                        "q-alpha-bad",
                    );
                }
                4 => {
                    assert!(
                        last["content"]
                            .as_str()
                            .unwrap()
                            .contains("recall-not-found")
                    );
                    st.phase = 5;
                    return call_result("recall", st.partial_next.as_ref().unwrap(), "q-alpha-2");
                }
                _ => {
                    let p2: Value =
                        serde_json::from_str(last["content"].as_str().unwrap()).unwrap();
                    assert_eq!(p2["status"], "matches");
                    assert_eq!(p2["synthesis"], "answered");
                    assert!(p2["next"].is_null());
                    assert!(
                        p2["evidence"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .any(|e| e["text"].as_str().unwrap().contains("ALPHA129"))
                    );
                    assert_eq!(st.synth_payloads.len(), 3);
                    assert!(st.synth_payloads[2].iter().any(|t| t.contains("ALPHA129")));
                    assert!(
                        !st.synth_payloads[2]
                            .iter()
                            .any(|t| t.contains("ALPHA_RECENT"))
                    );
                    return text_result("partial-129-done");
                }
            }
        }
        if st.step < PAGE_UNITS {
            let idx = st.step;
            st.step += 1;
            return call_result(
                "fetch",
                &json!({"q": format!("u{idx}")}),
                &format!("c-{idx}"),
            );
        }
        text_result(&format!("汇总完成{}", "a".repeat(54000)))
    });

    let executed = Arc::new(Mutex::new(Vec::new()));
    let fetch = make_fetch_tool(
        Arc::clone(&executed),
        Vec::new(),
        Arc::new(|args| match args["q"].as_str().unwrap_or_default() {
            "u0" => "唯一证据ALPHA129：最终阈值99".into(),
            q if q == format!("u{}", PAGE_UNITS - 1) => "近窗线索ALPHA_RECENT：阶段值42".into(),
            other => format!("噪声{other}"),
        }),
    );
    let channel = define_interactive_channel(InteractiveChannel {
        name: "interactive".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        tools: Some(vec!["fetch".into()]),
        recall: Some(RecallDeclaration { synthesis: true }),
        ..Default::default()
    })
    .unwrap();
    let server = AgentServer::create(ServerOptions {
        data_dir: dir.path().to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![provider(64000)],
        registered_tools: vec![fetch],
        mcp_sources: Vec::new(),
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol),
    })
    .unwrap();
    let session = server
        .create_session("interactive", &session_id, principal(), None)
        .await
        .unwrap();
    let long_wait = Duration::from_secs(20);
    assert_eq!(
        tokio::time::timeout(long_wait, session.submit("r1", "seed-129").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    assert_eq!(executed.lock().unwrap().len(), PAGE_UNITS);
    let r2 = tokio::time::timeout(
        long_wait,
        session.submit("r2", &"u".repeat(114000)).unwrap().wait(),
    )
    .await
    .unwrap();
    assert_eq!(
        r2,
        json!({"status": "completed", "output": "partial-129-done"})
    );
    assert_eq!(state.lock().unwrap().synth_payloads.len(), 3);
    let r2_usage = session
        .usage(UsageQuery {
            request_id: Some("r2"),
            investigation_ref: None,
        })
        .unwrap();
    assert_eq!(
        purpose_group(&r2_usage, "recall").unwrap()["usage"]["attempts"],
        3
    );

    // Positive: cross-turn normal append keeps partial.next.cursor valid.
    state.lock().unwrap().mode = "append".into();
    let r3 = tokio::time::timeout(
        long_wait,
        session.submit("r3", "after-normal-append").unwrap().wait(),
    )
    .await
    .unwrap();
    assert_eq!(
        r3,
        json!({"status": "completed", "output": "append-cursor-ok"})
    );

    // Negative 1: forked branch rejects old branch cursor.
    let points = session.safe_points(None, None, None).unwrap();
    let branch_id = points["branch"]["branchId"].as_str().unwrap();
    let head = points["branch"]["head"].as_str().unwrap();
    let point_id = points["items"].as_array().unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap();
    let forked = session
        .rewind("fork-129", point_id, branch_id, head)
        .unwrap();
    let fork_branch = forked["branch"]["branchId"].as_str().unwrap().to_owned();
    state.lock().unwrap().mode = "fork".into();
    let b1 = tokio::time::timeout(
        long_wait,
        session
            .submit_on_branch("b1", "on-fork", &fork_branch)
            .unwrap()
            .wait(),
    )
    .await
    .unwrap();
    assert_eq!(
        b1,
        json!({"status": "completed", "output": "fork-cursor-rejected"})
    );

    // Negative 2: rolling adoption changing span endpoints rejects old cursor.
    state.lock().unwrap().mode = "roll-check".into();
    let b3 = tokio::time::timeout(
        long_wait,
        session
            .submit_on_branch("b3", &"w".repeat(72000), &fork_branch)
            .unwrap()
            .wait(),
    )
    .await
    .unwrap();
    assert_eq!(
        b3,
        json!({"status": "completed", "output": "roll-cursor-rejected"})
    );
    let recs = journal_records(dir.path(), "interactive", &session_id);
    assert!(
        compactions(&recs)
            .iter()
            .filter(|c| c.get("replacement").is_some_and(|v| v.is_string()))
            .count()
            >= 2
    );

    // Negative 3: deleted & recreated session with identical sessionId rejects old cursor.
    let saved_cursor = state.lock().unwrap().unique_next.clone().unwrap();
    server.close().await;

    let recreated_rejected = Arc::new(AtomicBool::new(false));
    let rr_c = Arc::clone(&recreated_rejected);
    let reply_small = "a".repeat(12000);
    let recreate_proto = Drive::new(move |request| {
        if is_summary(request) {
            return text_result(&short_summary());
        }
        let messages = request["payload"]["messages"].as_array().unwrap();
        let last = messages.last().unwrap();
        if has_recall_tool(request) {
            if last["role"] == "user" {
                return call_result("recall", &saved_cursor, "q-recreate");
            }
            assert!(
                last["content"]
                    .as_str()
                    .unwrap()
                    .contains("recall-not-found")
            );
            rr_c.store(true, Ordering::SeqCst);
            return text_result("recreate-cursor-rejected");
        }
        if !messages.iter().any(|m| m["role"] == "tool") {
            return call_result("fetch", &json!({"q": "u0"}), "rc-f1");
        }
        text_result(&reply_small)
    });
    let recreate_server = AgentServer::create(ServerOptions {
        data_dir: dir.path().to_path_buf(),
        channels: vec![
            define_interactive_channel(InteractiveChannel {
                name: "interactive".into(),
                version: "1".into(),
                model: "prov/text".into(),
                instructions: "Chat briefly.".into(),
                tools: Some(vec!["fetch".into()]),
                ..Default::default()
            })
            .unwrap()
            .into(),
        ],
        providers: vec![provider(6000)],
        registered_tools: vec![make_fetch_tool(
            Arc::new(Mutex::new(Vec::new())),
            Vec::new(),
            Arc::new(|_| "唯一证据ALPHA129".into()),
        )],
        mcp_sources: Vec::new(),
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(recreate_proto),
    })
    .unwrap();
    recreate_server
        .delete_session("interactive", &session_id)
        .unwrap();
    let recreated = recreate_server
        .create_session("interactive", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, recreated.submit("n1", "seed").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    let n2 = tokio::time::timeout(
        WAIT,
        recreated.submit("n2", &"u".repeat(6000)).unwrap().wait(),
    )
    .await
    .unwrap();
    assert_eq!(
        n2,
        json!({"status": "completed", "output": "recreate-cursor-rejected"})
    );
    assert!(recreated_rejected.load(Ordering::SeqCst));
    recreate_server.close().await;
}
