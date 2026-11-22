//! 按需技能发现（第 1 段 + 第 2 段：宿主声明、会话快照、目录披露、精确加载、来源传播、系统调用归属、停止恢复、串行屏障与旧同名工具）。
//!
//! 对齐 `openspec/changes/discover-and-load-skills` 全部需求与 TS `discover-load-skills.test.ts` 用例面。

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::FutureExt;
use serde_json::{Value, json};
use solaris_agent::{
    ActivityQuery, Advance, AgentServer, Authorize, CancelOptions, Channel, Decision, Delegation,
    Error, GenerationChannel, Initial, InteractiveChannel, MessageQuery, ModelStream, Protocol,
    Replay, ResolveCredential, ServerOptions, Session, ToolDefinition, ToolFactsQuery,
    ToolValueQuery, WorkflowChannel, WorkflowConfiguration, WorkflowContext,
    define_generation_channel, define_interactive_channel, define_tool, define_workflow_channel,
};
use tempfile::TempDir;
use tokio::sync::Notify;
use uuid::Uuid;

const BODY: &str = "SKILLBODY_PLAIN_7f3a";
const HOST_DESCRIPTION: &str = "宿主写的说明";
const HOST_WHEN: &str = "宿主写的时机";
const WAIT: Duration = Duration::from_secs(8);
const HEADINGS: [&str; 5] = [
    "## 任务与约束",
    "## 事实与证据",
    "## 已完成动作",
    "## 未决问题",
    "## 当时的工作位置",
];

fn principal() -> Value {
    json!({"namespace": "test", "id": "alice"})
}

fn provider(context_tokens: u64, max_output_tokens: u64) -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{
            "id": "text",
            "contextTokens": context_tokens,
            "maxOutputTokens": max_output_tokens,
        }],
    })
}

fn resolve_credential() -> ResolveCredential {
    Arc::new(|_, _| Ok("secret".into()))
}

fn write_skill(root: &Path, relative: &str, text: &str) {
    let dir = relative
        .split('/')
        .fold(root.to_path_buf(), |acc, part| acc.join(part));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("SKILL.md"), text).unwrap();
}

fn entry(id: &str, description: &str, when_to_use: &str) -> Value {
    json!({
        "id": id,
        "description": description,
        "whenToUse": when_to_use,
    })
}

fn default_entry(id: &str) -> Value {
    entry(id, HOST_DESCRIPTION, HOST_WHEN)
}

fn declaration(root: &Path, discoverable: Value, knowledge_ids: Option<&[&str]>) -> Value {
    let mut map = serde_json::Map::new();
    map.insert("discoverableSkills".into(), discoverable);
    if let Some(ids) = knowledge_ids {
        map.insert(
            "knowledge".into(),
            json!({
                "directory": root.to_str().unwrap(),
                "ids": ids,
            }),
        );
    }
    Value::Object(map)
}

fn interactive_channel_result(
    root: &Path,
    discoverable: Value,
    knowledge_ids: Option<&[&str]>,
) -> Result<Channel, Error> {
    Ok(define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        max_output_tokens: Some(32),
        configuration: Some(declaration(root, discoverable, knowledge_ids)),
        ..Default::default()
    })?
    .into())
}

fn interactive_channel(
    root: &Path,
    discoverable: Value,
    knowledge_ids: Option<&[&str]>,
) -> Channel {
    interactive_channel_result(root, discoverable, knowledge_ids).unwrap()
}

fn text_step(text: &str) -> Value {
    json!({"type": "result", "text": text, "stop": "stop"})
}

fn tool_call(id: &str, name: &str, args: Value) -> Value {
    json!({"id": id, "name": name, "arguments": args.to_string()})
}

fn calls_step(calls: Vec<Value>) -> Value {
    json!({
        "type": "result",
        "text": "",
        "stop": "tools",
        "toolCalls": calls,
    })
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
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.requests.lock().unwrap().push(request);
        let step = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| text_step("ok"));
        Ok(Box::pin(futures_util::stream::iter(vec![Ok(step)])))
    }
}

type Decisions = Arc<Mutex<HashMap<String, Decision>>>;

fn decisions_authorize(decisions: Decisions) -> Authorize {
    Arc::new(move |access: &Value| {
        if access["action"] == "read"
            && let Some(sources) = access.get("sources").and_then(Value::as_array)
            && !sources.is_empty()
        {
            let key = serde_json::to_string(sources).unwrap();
            if let Some(decision) = decisions.lock().unwrap().get(&key).copied() {
                return decision;
            }
        }
        Decision::Allow
    })
}

fn open_server(
    data_dir: &Path,
    channel: Channel,
    protocol: Arc<dyn Protocol>,
    decisions: Decisions,
    context_tokens: u64,
    max_output_tokens: u64,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![channel],
        providers: vec![provider(context_tokens, max_output_tokens)],
        registered_tools: vec![],
        mcp_sources: vec![],
        authorize: decisions_authorize(decisions),
        resolve_credential: resolve_credential(),
        protocol: Some(protocol),
    })
    .unwrap()
}

async fn create_chat(server: &AgentServer) -> Arc<Session> {
    server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap()
}

fn names_of(request: &Value) -> Vec<String> {
    request["payload"]["tools"]
        .as_array()
        .map(|tools| {
            tools
                .iter()
                .filter_map(|tool| tool["name"].as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default()
}

fn text_of(request: &Value) -> String {
    serde_json::to_string(&request["payload"]["messages"]).unwrap()
}

fn read_journal_records(
    data_dir: &Path,
    channel: &str,
    session_id: &str,
) -> BTreeMap<String, Value> {
    let raw = std::fs::read_to_string(data_dir.join(channel).join(format!("{session_id}.jsonl")))
        .unwrap();
    let mut map = BTreeMap::new();
    for line in raw.lines().filter(|line| !line.trim().is_empty()) {
        let entry: Value = serde_json::from_str(line).unwrap();
        if let Some(changes) = entry.get("changes").and_then(Value::as_array) {
            for change in changes {
                if let Some(id) = change.get("id").and_then(Value::as_str) {
                    map.insert(id.to_owned(), change["value"].clone());
                }
            }
        }
    }
    map
}

fn records_with_prefix(records: &BTreeMap<String, Value>, prefix: &str) -> Vec<Value> {
    records
        .iter()
        .filter(|(key, _)| key.starts_with(prefix))
        .map(|(_, value)| value.clone())
        .collect()
}

fn input_selection(records: &BTreeMap<String, Value>, request_id: &str) -> Value {
    records
        .get(&format!("input:{request_id}"))
        .and_then(|input| input.get("selection"))
        .cloned()
        .unwrap_or_else(|| json!({}))
}

#[test]
fn declaration_rejects_a_bad_discoverable_catalog_before_any_session_exists() {
    let temp = TempDir::new().unwrap();
    let root = temp.path();
    write_skill(root, "doc", BODY);
    let root_str = root.to_str().unwrap();

    // Duplicate IDs.
    let err = interactive_channel_result(
        root,
        json!({"directory": root_str, "entries": [default_entry("doc"), default_entry("doc")]}),
        None,
    )
    .unwrap_err();
    assert_eq!(err.code, "invalid-configuration");

    // Whitespace-only description.
    let err = interactive_channel_result(
        root,
        json!({"directory": root_str, "entries": [entry("doc", "   ", HOST_WHEN)]}),
        None,
    )
    .unwrap_err();
    assert_eq!(err.code, "invalid-configuration");

    // Extra field on entry.
    let err = interactive_channel_result(
        root,
        json!({"directory": root_str, "entries": [{"id": "doc", "description": HOST_DESCRIPTION, "whenToUse": HOST_WHEN, "extra": true}]}),
        None,
    )
    .unwrap_err();
    assert_eq!(err.code, "invalid-configuration");

    // Non-positive catalogBudgetTokens.
    let err = interactive_channel_result(
        root,
        json!({"directory": root_str, "entries": [default_entry("doc")], "catalogBudgetTokens": 0}),
        None,
    )
    .unwrap_err();
    assert_eq!(err.code, "invalid-configuration");

    // Second directory alongside knowledge.
    let err = interactive_channel_result(
        root,
        json!({"directory": root_str, "entries": [default_entry("doc")]}),
        Some(&["doc"]),
    )
    .unwrap_err();
    assert_eq!(err.code, "invalid-configuration");
}

#[tokio::test]
async fn scan_rejects_a_mismatched_id_a_symlink_and_leaves_no_session() {
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let root = temp.path().join("skills");
    write_skill(&root, "doc", BODY);
    #[cfg(unix)]
    std::os::unix::fs::symlink(root.join("doc"), root.join("alias")).unwrap();

    let (protocol, _) = ScriptedProtocol::new(vec![]);
    let server = open_server(
        &data_dir,
        interactive_channel(
            &root,
            json!({"directory": root.to_str().unwrap(), "entries": [default_entry("Doc")]}),
            None,
        ),
        protocol,
        Arc::new(Mutex::new(HashMap::new())),
        8192,
        128,
    );
    let err = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .err()
        .unwrap();
    assert_eq!(err.code, "invalid-configuration");
    server.close().await;

    #[cfg(unix)]
    {
        let (protocol, _) = ScriptedProtocol::new(vec![]);
        let server = open_server(
            &data_dir,
            interactive_channel(
                &root,
                json!({"directory": root.to_str().unwrap(), "entries": [default_entry("alias")]}),
                None,
            ),
            protocol,
            Arc::new(Mutex::new(HashMap::new())),
            8192,
            128,
        );
        let err = server
            .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
            .await
            .err()
            .unwrap();
        assert_eq!(err.code, "invalid-configuration");
        server.close().await;
    }
}

#[tokio::test]
async fn discover_only_and_overlapping_knowledge_share_one_snapshot_and_hide_it_from_public_view() {
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let root = temp.path().join("skills");
    write_skill(&root, "guide", &format!("# 标题\n{BODY}"));
    write_skill(&root, "other", "OTHER_BODY");

    let (protocol, requests) = ScriptedProtocol::new(vec![text_step("ok")]);
    let server = open_server(
        &data_dir,
        interactive_channel(
            &root,
            json!({"entries": [default_entry("guide"), default_entry("other")]}),
            Some(&["guide"]),
        ),
        protocol,
        Arc::new(Mutex::new(HashMap::new())),
        8192,
        128,
    );
    let session = create_chat(&server).await;
    let view = session.configuration().unwrap();
    assert_eq!(view["options"]["knowledge"], json!(["guide"]));
    assert_eq!(
        view["options"]["discoverableSkills"],
        json!(["guide", "other"])
    );
    let view_text = serde_json::to_string(&view).unwrap();
    assert!(!view_text.contains(BODY));
    assert!(!view_text.contains(root.to_str().unwrap()));

    let snapshot_raw = std::fs::read_to_string(
        data_dir
            .join("chat")
            .join(format!("{}.skills", session.session_id())),
    )
    .unwrap();
    let snapshot: Value = serde_json::from_str(&snapshot_raw).unwrap();
    assert_eq!(snapshot["bodies"]["guide"], format!("# 标题\n{BODY}"));
    assert_eq!(snapshot["bodies"]["other"], "OTHER_BODY");
    assert_eq!(snapshot["bodies"].as_object().unwrap().len(), 2);

    let branch_id = view["branchId"].as_str().unwrap();
    let err = session
        .configure(&json!({"knowledge": ["other"]}), Some(branch_id))
        .unwrap_err();
    assert_eq!(err.code, "invalid-configuration");

    // Preselecting `guide` expands `guide` body once and removes `guide` from catalog listing.
    session
        .configure(&json!({"knowledge": ["guide"]}), Some(branch_id))
        .unwrap();
    let outcome = tokio::time::timeout(WAIT, session.submit("both", "question").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(outcome["status"], "completed");
    let reqs = requests.lock().unwrap();
    let prompt = text_of(&reqs[0]);
    assert_eq!(prompt.matches(BODY).count(), 1);
    assert!(!prompt.contains("OTHER_BODY"));
    assert!(prompt.contains("- id: other"));
    assert!(!prompt.contains("- id: guide"));
    drop(reqs);

    server.close().await;
}

#[tokio::test]
async fn explicit_empty_disables_discovery_and_omitting_restores_host_default() {
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let root = temp.path().join("skills");
    write_skill(&root, "doc", BODY);

    let (protocol, requests) =
        ScriptedProtocol::new(vec![text_step("one"), text_step("two"), text_step("three")]);
    let server = open_server(
        &data_dir,
        interactive_channel(
            &root,
            json!({"directory": root.to_str().unwrap(), "entries": [default_entry("doc")]}),
            None,
        ),
        protocol,
        Arc::new(Mutex::new(HashMap::new())),
        8192,
        128,
    );
    let session = create_chat(&server).await;
    let branch_id = session.configuration().unwrap()["branchId"]
        .as_str()
        .unwrap()
        .to_owned();

    let first = tokio::time::timeout(WAIT, session.submit("first", "question").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(first, json!({"status": "completed", "output": "one"}));
    let recs = read_journal_records(&data_dir, "chat", session.session_id());
    assert_eq!(
        input_selection(&recs, "first")["discoverableSkills"],
        json!(["doc"])
    );
    {
        let reqs = requests.lock().unwrap();
        assert!(names_of(&reqs[0]).contains(&"load_skill".to_owned()));
        assert!(text_of(&reqs[0]).contains(HOST_DESCRIPTION));
        assert!(!text_of(&reqs[0]).contains(BODY));
    }

    session
        .configure(&json!({"discoverableSkills": []}), Some(&branch_id))
        .unwrap();
    let recs = read_journal_records(&data_dir, "chat", session.session_id());
    assert_eq!(
        input_selection(&recs, "first")["discoverableSkills"],
        json!(["doc"])
    );

    let second = tokio::time::timeout(WAIT, session.submit("second", "question").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(second, json!({"status": "completed", "output": "two"}));
    let recs = read_journal_records(&data_dir, "chat", session.session_id());
    assert_eq!(
        input_selection(&recs, "second")["discoverableSkills"],
        json!([])
    );
    {
        let reqs = requests.lock().unwrap();
        assert!(!names_of(&reqs[1]).contains(&"load_skill".to_owned()));
        assert!(!names_of(&reqs[1]).contains(&"search_skills".to_owned()));
    }

    session.configure(&json!({}), Some(&branch_id)).unwrap();
    let third = tokio::time::timeout(WAIT, session.submit("third", "question").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(third, json!({"status": "completed", "output": "three"}));
    let recs = read_journal_records(&data_dir, "chat", session.session_id());
    assert_eq!(
        input_selection(&recs, "third")["discoverableSkills"],
        json!(["doc"])
    );
    {
        let reqs = requests.lock().unwrap();
        assert!(names_of(&reqs[2]).contains(&"load_skill".to_owned()));
    }

    server.close().await;
}

#[tokio::test]
async fn a_small_catalog_lists_metadata_once_and_loads_only_an_exact_frozen_id() {
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let root = temp.path().join("skills");
    let plain = format!("---\ndescription: 从文件猜的\n---\n{BODY}");
    write_skill(&root, "doc", &plain);

    let (protocol, requests) = ScriptedProtocol::new(vec![
        calls_step(vec![tool_call(
            "load",
            "load_skill",
            json!({"id": "doc", "extra": true}),
        )]),
        calls_step(vec![tool_call("glob", "load_skill", json!({"id": "doc*"}))]),
        calls_step(vec![tool_call("exact", "load_skill", json!({"id": "doc"}))]),
        text_step("done"),
    ]);
    let server = open_server(
        &data_dir,
        interactive_channel(
            &root,
            json!({"directory": root.to_str().unwrap(), "entries": [default_entry("doc")]}),
            None,
        ),
        protocol,
        Arc::new(Mutex::new(HashMap::new())),
        8192,
        128,
    );
    let session = create_chat(&server).await;

    let outcome = tokio::time::timeout(WAIT, session.submit("use", "question").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(outcome, json!({"status": "completed", "output": "done"}));

    let reqs = requests.lock().unwrap();
    assert_eq!(names_of(&reqs[0]), vec!["load_skill"]);
    assert!(!names_of(&reqs[0]).contains(&"search_skills".to_owned()));
    assert!(text_of(&reqs[0]).contains(HOST_DESCRIPTION));
    assert!(!text_of(&reqs[0]).contains("从文件猜的"));
    assert!(!text_of(&reqs[0]).contains(BODY));
    drop(reqs);

    let recs = read_journal_records(&data_dir, "chat", session.session_id());
    let mut loads: Vec<Value> = records_with_prefix(&recs, "call:")
        .into_iter()
        .filter(|record| record["name"] == "load_skill")
        .collect();
    // Order by journal insertion: extra -> glob -> exact.
    loads.sort_by_key(|record| {
        let raw = record["rawArguments"].as_str().unwrap_or_default();
        if raw.contains("extra") {
            0
        } else if raw.contains("doc*") {
            1
        } else {
            2
        }
    });
    assert_eq!(
        loads
            .iter()
            .map(|r| r["status"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["failed", "failed", "succeeded"]
    );
    assert!(!serde_json::to_string(&loads[0]).unwrap().contains(BODY));
    assert!(
        !serde_json::to_string(&loads[0])
            .unwrap()
            .contains("从文件猜的")
    );
    assert!(!serde_json::to_string(&loads[1]).unwrap().contains(BODY));
    assert!(
        serde_json::to_string(&loads[2])
            .unwrap()
            .contains("从文件猜的")
    );
    assert!(serde_json::to_string(&loads[2]).unwrap().contains(BODY));

    server.close().await;
}

#[tokio::test]
async fn a_large_catalog_searches_metadata_before_next_answer_may_load_and_empty_search_clears_hits()
 {
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let root = temp.path().join("skills");
    write_skill(&root, "guide", BODY);
    write_skill(&root, "guide-extra", "EXTRA_BODY");
    for name in ["alpha", "beta", "gamma", "delta"] {
        write_skill(&root, name, &format!("{name}-body"));
    }

    let (protocol, requests) = ScriptedProtocol::new(vec![
        calls_step(vec![
            tool_call("both", "search_skills", json!({"query": "guide"})),
            tool_call("guess", "load_skill", json!({"id": "guide"})),
        ]),
        calls_step(vec![tool_call(
            "again",
            "search_skills",
            json!({"query": "missing-term"}),
        )]),
        text_step("done"),
    ]);
    let defined = interactive_channel(
        &root,
        json!({
            "directory": root.to_str().unwrap(),
            "entries": [
                default_entry("guide"),
                default_entry("guide-extra"),
                default_entry("alpha"),
                default_entry("beta"),
                default_entry("gamma"),
                default_entry("delta"),
            ],
            "catalogBudgetTokens": 250,
        }),
        None,
    );
    let server = open_server(
        &data_dir,
        defined,
        protocol,
        Arc::new(Mutex::new(HashMap::new())),
        8192,
        128,
    );
    let session = create_chat(&server).await;

    let outcome = tokio::time::timeout(WAIT, session.submit("search", "question").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(outcome["status"], "completed", "{outcome}");

    let reqs = requests.lock().unwrap();
    assert!(names_of(&reqs[0]).contains(&"search_skills".to_owned()));
    assert!(!names_of(&reqs[0]).contains(&"load_skill".to_owned()));
    assert!(!text_of(&reqs[0]).contains(HOST_DESCRIPTION));
    assert!(!text_of(&reqs[0]).contains(BODY));

    let recs = read_journal_records(&data_dir, "chat", session.session_id());
    let first_search = records_with_prefix(&recs, "call:")
        .into_iter()
        .find(|record| {
            record["name"] == "search_skills"
                && record["status"] == "succeeded"
                && record["rawArguments"]
                    .as_str()
                    .is_some_and(|raw| raw.contains("guide"))
        })
        .unwrap();
    let hit_ids: Vec<&str> = first_search["skillHits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|hit| hit["id"].as_str().unwrap())
        .collect();
    assert_eq!(hit_ids, vec!["guide", "guide-extra"]);

    let guessed: Vec<Value> = records_with_prefix(&recs, "call:")
        .into_iter()
        .filter(|record| record["name"] == "load_skill")
        .collect();
    assert_eq!(guessed.len(), 1);
    assert_eq!(guessed[0]["status"], "not-executed");
    assert_eq!(guessed[0]["error"]["code"], "tool-not-allowed");
    assert!(!serde_json::to_string(&guessed).unwrap().contains(BODY));

    // Next answer gets load_skill because of the delivered hit, still no body expanded.
    assert!(names_of(&reqs[1]).contains(&"search_skills".to_owned()));
    assert!(names_of(&reqs[1]).contains(&"load_skill".to_owned()));
    assert!(!text_of(&reqs[1]).contains(BODY));

    // Empty search cleared hits: third answer drops load_skill.
    assert!(names_of(&reqs[2]).contains(&"search_skills".to_owned()));
    assert!(!names_of(&reqs[2]).contains(&"load_skill".to_owned()));
    assert!(!text_of(&reqs[2]).contains(BODY));
    drop(reqs);

    server.close().await;
}

#[tokio::test]
async fn load_receipt_at_8192_bytes_succeeds_and_one_byte_over_fails_without_body() {
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let root = temp.path().join("skills");
    let sized = |id: &str, total: usize| {
        let overhead = serde_json::to_string(&json!({"id": id, "body": ""}))
            .unwrap()
            .len();
        "x".repeat(total - overhead)
    };
    let fit = sized("fit", 8192);
    let over = sized("over", 8193);
    write_skill(&root, "fit", &fit);
    write_skill(&root, "over", &over);

    let (protocol, _) = ScriptedProtocol::new(vec![
        calls_step(vec![
            tool_call("ok", "load_skill", json!({"id": "fit"})),
            tool_call("big", "load_skill", json!({"id": "over"})),
        ]),
        text_step("done"),
    ]);
    let server = open_server(
        &data_dir,
        interactive_channel(
            &root,
            json!({"directory": root.to_str().unwrap(), "entries": [default_entry("fit"), default_entry("over")]}),
            None,
        ),
        protocol,
        Arc::new(Mutex::new(HashMap::new())),
        16384,
        128,
    );
    let session = create_chat(&server).await;

    let outcome = tokio::time::timeout(WAIT, session.submit("size", "question").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(outcome["status"], "completed", "{outcome}");

    let recs = read_journal_records(&data_dir, "chat", session.session_id());
    let loads: Vec<Value> = records_with_prefix(&recs, "call:")
        .into_iter()
        .filter(|record| record["name"] == "load_skill")
        .collect();
    let fitted = loads
        .iter()
        .find(|record| {
            record["rawArguments"]
                .as_str()
                .is_some_and(|raw| raw.contains("fit"))
        })
        .unwrap();
    let overflow = loads
        .iter()
        .find(|record| {
            record["rawArguments"]
                .as_str()
                .is_some_and(|raw| raw.contains("over"))
        })
        .unwrap();
    assert_eq!(fitted["status"], "succeeded");
    assert!(serde_json::to_string(fitted).unwrap().contains(&fit));
    assert_eq!(overflow["status"], "failed");
    assert_eq!(overflow["error"]["code"], "skill-too-large");
    assert!(!serde_json::to_string(overflow).unwrap().contains(&over));
    assert_eq!(overflow["sources"], json!(["skill:over"]));

    server.close().await;
}

#[tokio::test]
async fn unread_and_unknown_discoverable_ids_stay_indistinguishable_and_denied_id_is_not_disclosed()
{
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let root = temp.path().join("skills");
    write_skill(&root, "public", BODY);
    write_skill(&root, "secret", "SECRET_BODY");

    let decisions = Arc::new(Mutex::new(HashMap::from([
        (r#"["skill:secret"]"#.to_owned(), Decision::Deny),
        (r#"["skill:missing"]"#.to_owned(), Decision::Deny),
    ])));
    let (protocol, requests) = ScriptedProtocol::new(vec![text_step("ok")]);
    let server = open_server(
        &data_dir,
        interactive_channel(
            &root,
            json!({
                "directory": root.to_str().unwrap(),
                "entries": [
                    default_entry("public"),
                    entry("secret", "机密说明", HOST_WHEN),
                ],
            }),
            None,
        ),
        protocol,
        Arc::clone(&decisions),
        8192,
        128,
    );
    let session = create_chat(&server).await;
    let view = session.configuration().unwrap();
    let branch_id = view["branchId"].as_str().unwrap().to_owned();
    assert_eq!(view["options"]["discoverableSkills"], json!(["public"]));
    assert!(!serde_json::to_string(&view).unwrap().contains("secret"));

    let journal_path = data_dir
        .join("chat")
        .join(format!("{}.jsonl", session.session_id()));
    let before = std::fs::read(&journal_path).unwrap();

    let err = session
        .configure(&json!({"discoverableSkills": ["secret"]}), Some(&branch_id))
        .unwrap_err();
    assert_eq!((err.code.as_str(), err.status), ("forbidden", 403));
    let err = session
        .configure(
            &json!({"discoverableSkills": ["missing"]}),
            Some(&branch_id),
        )
        .unwrap_err();
    assert_eq!((err.code.as_str(), err.status), ("forbidden", 403));
    assert_eq!(std::fs::read(&journal_path).unwrap(), before);

    decisions
        .lock()
        .unwrap()
        .insert(r#"["skill:secret"]"#.to_owned(), Decision::Unknown);
    let err = session.configuration().unwrap_err();
    assert_eq!(
        (err.code.as_str(), err.status),
        ("authorization-unavailable", 503)
    );
    let err = session
        .configure(&json!({"discoverableSkills": ["secret"]}), Some(&branch_id))
        .unwrap_err();
    assert_eq!(
        (err.code.as_str(), err.status),
        ("authorization-unavailable", 503)
    );
    assert_eq!(std::fs::read(&journal_path).unwrap(), before);

    decisions
        .lock()
        .unwrap()
        .insert(r#"["skill:secret"]"#.to_owned(), Decision::Deny);
    let shown = tokio::time::timeout(WAIT, session.submit("shown", "question").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(shown, json!({"status": "completed", "output": "ok"}));
    {
        let reqs = requests.lock().unwrap();
        assert!(!text_of(&reqs[0]).contains("机密说明"));
        assert!(!text_of(&reqs[0]).contains("secret"));
        assert!(text_of(&reqs[0]).contains(HOST_DESCRIPTION));
    }

    decisions
        .lock()
        .unwrap()
        .insert(r#"["skill:public"]"#.to_owned(), Decision::Unknown);
    let blocked = tokio::time::timeout(WAIT, session.submit("blocked", "question").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(
        blocked,
        json!({"status": "blocked", "code": "authorization-unavailable"})
    );
    let recs = read_journal_records(&data_dir, "chat", session.session_id());
    assert!(
        !records_with_prefix(&recs, "request:")
            .iter()
            .any(|record| record["owner"]["submissionId"] == "blocked")
    );

    server.close().await;
}

#[tokio::test]
async fn a_cold_open_keeps_the_snapshot_and_a_damaged_catalog_is_not_repaired_from_disk() {
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let root = temp.path().join("skills");
    write_skill(&root, "doc", BODY);

    let make_channel = || {
        interactive_channel(
            &root,
            json!({"directory": root.to_str().unwrap(), "entries": [default_entry("doc")]}),
            None,
        )
    };
    let (protocol, _) = ScriptedProtocol::new(vec![text_step("ok")]);
    let server = open_server(
        &data_dir,
        make_channel(),
        protocol,
        Arc::new(Mutex::new(HashMap::new())),
        8192,
        128,
    );
    let session = create_chat(&server).await;
    let session_id = session.session_id().to_owned();
    write_skill(&root, "doc", "CHANGED_BODY");
    server.close().await;

    let (protocol, _) = ScriptedProtocol::new(vec![
        calls_step(vec![tool_call("exact", "load_skill", json!({"id": "doc"}))]),
        text_step("done"),
    ]);
    let server = open_server(
        &data_dir,
        make_channel(),
        protocol,
        Arc::new(Mutex::new(HashMap::new())),
        8192,
        128,
    );
    let restored = server
        .open_session("chat", &session_id, principal())
        .await
        .unwrap();
    let outcome = tokio::time::timeout(WAIT, restored.submit("kept", "question").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(outcome["status"], "completed");
    let recs = read_journal_records(&data_dir, "chat", &session_id);
    let loaded = records_with_prefix(&recs, "call:")
        .into_iter()
        .find(|record| record["name"] == "load_skill")
        .unwrap();
    let loaded_text = serde_json::to_string(&loaded).unwrap();
    assert!(loaded_text.contains(BODY));
    assert!(!loaded_text.contains("CHANGED_BODY"));

    // Fresh session picks up the updated disk body.
    let fresh = create_chat(&server).await;
    let fresh_id = fresh.session_id().to_owned();
    server.close().await;

    let (protocol, _) = ScriptedProtocol::new(vec![
        calls_step(vec![tool_call("exact", "load_skill", json!({"id": "doc"}))]),
        text_step("done"),
    ]);
    let server = open_server(
        &data_dir,
        make_channel(),
        protocol,
        Arc::new(Mutex::new(HashMap::new())),
        8192,
        128,
    );
    let created = server
        .open_session("chat", &fresh_id, principal())
        .await
        .unwrap();
    let outcome = tokio::time::timeout(WAIT, created.submit("new", "question").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(outcome["status"], "completed");
    let recs = read_journal_records(&data_dir, "chat", &fresh_id);
    assert!(
        serde_json::to_string(&records_with_prefix(&recs, "call:"))
            .unwrap()
            .contains("CHANGED_BODY")
    );
    server.close().await;

    // Damaged snapshot missing declared body fails cold open with corrupt-session (503).
    std::fs::write(
        data_dir.join("chat").join(format!("{fresh_id}.skills")),
        serde_json::to_string(&json!({
            "version": 1,
            "catalogBudgetTokens": 512,
            "bodies": {},
            "discoverable": [default_entry("doc")],
        }))
        .unwrap(),
    )
    .unwrap();
    let (protocol, _) = ScriptedProtocol::new(vec![]);
    let server = open_server(
        &data_dir,
        make_channel(),
        protocol,
        Arc::new(Mutex::new(HashMap::new())),
        8192,
        128,
    );
    let err = server
        .open_session("chat", &fresh_id, principal())
        .await
        .err()
        .unwrap();
    assert_eq!((err.code.as_str(), err.status), ("corrupt-session", 503));
    server.close().await;
}

#[tokio::test]
async fn replacement_keeps_large_catalog_search_instead_of_listing_into_freed_window() {
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let root = temp.path().join("skills");
    let long = "手册".repeat(400);
    write_skill(&root, "doc", BODY);
    let summary = HEADINGS
        .iter()
        .map(|heading| format!("{heading}\n无记录"))
        .collect::<Vec<_>>()
        .join("\n");

    let (protocol, _) = ScriptedProtocol::new(vec![
        text_step(&"a".repeat(12000)),
        text_step(&summary),
        text_step("after"),
        text_step("third-turn"),
    ]);
    let defined: Channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        max_output_tokens: Some(64),
        configuration: Some(json!({
            "discoverableSkills": {
                "directory": root.to_str().unwrap(),
                "entries": [entry("doc", &long, HOST_WHEN)],
                "catalogBudgetTokens": 512,
            }
        })),
        ..Default::default()
    })
    .unwrap()
    .into();
    let server = open_server(
        &data_dir,
        defined,
        protocol,
        Arc::new(Mutex::new(HashMap::new())),
        6000,
        64,
    );
    let session = create_chat(&server).await;

    let first = tokio::time::timeout(WAIT, session.submit("first", "short").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(first["status"], "completed", "{first}");
    let second = tokio::time::timeout(
        WAIT,
        session.submit("second", &"u".repeat(6000)).unwrap().wait(),
    )
    .await
    .unwrap();
    assert_eq!(second["status"], "completed", "{second}");

    let recs = read_journal_records(&data_dir, "chat", session.session_id());
    let fact = records_with_prefix(&recs, "compaction:")
        .into_iter()
        .next()
        .unwrap();
    let source_ref = fact["source"].as_str().unwrap();
    let replacement_ref = fact["replacement"].as_str().unwrap();
    let summary_ref = fact["summary"].as_str().unwrap();

    let source = &recs[&format!("request:{source_ref}")];
    let replacement = &recs[&format!("request:{replacement_ref}")];
    let summary_req = &recs[&format!("request:{summary_ref}")];

    assert_eq!(source["skillDisclosure"]["mode"], "search");
    assert_eq!(replacement["skillDisclosure"]["mode"], "search");
    assert!(
        replacement["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["name"] == "search_skills")
    );
    assert!(
        !replacement["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["name"] == "load_skill")
    );
    assert!(
        !replacement["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["content"].as_str().is_some_and(|c| c.contains(&long)))
    );
    assert!(
        !summary_req
            .get("tools")
            .and_then(Value::as_array)
            .is_some_and(|tools| tools
                .iter()
                .any(|t| t["name"] == "search_skills" || t["name"] == "load_skill"))
    );

    // Public response read and a subsequent turn after compaction both succeed cleanly.
    let resp = session.response(replacement_ref).unwrap();
    assert_eq!(resp["text"], "after");
    let third = tokio::time::timeout(WAIT, session.submit("third", "follow-up").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(third["status"], "completed", "{third}");

    server.close().await;
}

#[tokio::test]
async fn a_later_denial_does_not_rewrite_delivered_load_and_does_not_send_skill_again() {
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let root = temp.path().join("skills");
    write_skill(&root, "doc", BODY);

    let decisions = Arc::new(Mutex::new(HashMap::new()));
    let (protocol, requests) = ScriptedProtocol::new(vec![
        calls_step(vec![tool_call("exact", "load_skill", json!({"id": "doc"}))]),
        text_step("done"),
        text_step("should-not-send"),
    ]);
    let server = open_server(
        &data_dir,
        interactive_channel(
            &root,
            json!({"directory": root.to_str().unwrap(), "entries": [default_entry("doc")]}),
            None,
        ),
        protocol,
        Arc::clone(&decisions),
        8192,
        128,
    );
    let session = create_chat(&server).await;

    let first = tokio::time::timeout(WAIT, session.submit("loaded", "question").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(first["status"], "completed");
    let recs = read_journal_records(&data_dir, "chat", session.session_id());
    let delivered = records_with_prefix(&recs, "call:")
        .into_iter()
        .find(|record| record["name"] == "load_skill")
        .unwrap();
    let saved = serde_json::to_string(&delivered).unwrap();
    assert!(saved.contains(BODY));

    decisions
        .lock()
        .unwrap()
        .insert(r#"["skill:doc"]"#.to_owned(), Decision::Deny);
    let revoked = tokio::time::timeout(WAIT, session.submit("again", "question").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(revoked["status"], "failed");
    assert_eq!(requests.lock().unwrap().len(), 2);

    let recs_after = read_journal_records(&data_dir, "chat", session.session_id());
    let still = records_with_prefix(&recs_after, "call:")
        .into_iter()
        .find(|record| record["name"] == "load_skill")
        .unwrap();
    assert_eq!(serde_json::to_string(&still).unwrap(), saved);

    server.close().await;
}

#[tokio::test]
async fn disclosed_catalog_source_closure_holds_for_response_reads_even_after_disabling_discovery()
{
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let root = temp.path().join("skills");
    write_skill(&root, "alpha", "ALPHA_BODY");
    write_skill(&root, "beta", "BETA_BODY");

    let decisions = Arc::new(Mutex::new(HashMap::new()));
    let (protocol, _) = ScriptedProtocol::new(vec![
        text_step("I recommend beta."),
        text_step("Follow-up without discovery."),
    ]);
    let server = open_server(
        &data_dir,
        interactive_channel(
            &root,
            json!({
                "directory": root.to_str().unwrap(),
                "entries": [default_entry("alpha"), default_entry("beta")],
            }),
            None,
        ),
        protocol,
        Arc::clone(&decisions),
        8192,
        128,
    );
    let session = create_chat(&server).await;
    let branch_id = session.configuration().unwrap()["branchId"]
        .as_str()
        .unwrap()
        .to_owned();

    assert_eq!(
        tokio::time::timeout(WAIT, session.submit("first", "which?").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    session
        .configure(&json!({"discoverableSkills": []}), Some(&branch_id))
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, session.submit("second", "why?").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );

    let recs = read_journal_records(&data_dir, "chat", session.session_id());
    let req_for = |submission_id: &str| {
        recs.iter()
            .find_map(|(k, v)| {
                k.strip_prefix("request:")
                    .filter(|_| v["owner"]["submissionId"] == submission_id)
                    .map(str::to_owned)
            })
            .unwrap()
    };
    let first_ref = req_for("first");
    let second_ref = req_for("second");

    // Readable while both alpha & beta are allowed.
    assert_eq!(
        session.response(&first_ref).unwrap()["text"],
        "I recommend beta."
    );
    assert_eq!(
        session.response(&second_ref).unwrap()["text"],
        "Follow-up without discovery."
    );

    // Revoking beta blocks both responses (derived source closure).
    decisions
        .lock()
        .unwrap()
        .insert(r#"["skill:alpha","skill:beta"]"#.to_owned(), Decision::Deny);
    assert_eq!(session.response(&first_ref).unwrap_err().code, "forbidden");
    assert_eq!(session.response(&second_ref).unwrap_err().code, "forbidden");

    server.close().await;
}

#[tokio::test]
async fn generation_and_workflow_direct_get_no_skill_tools_and_reserved_names_rejected() {
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let root = temp.path().join("skills");
    write_skill(&root, "doc", BODY);

    // Reserved names rejected globally even without discovery.
    for reserved in ["load_skill", "search_skills"] {
        let err = define_tool(ToolDefinition {
            name: reserved.into(),
            description: "x".into(),
            parameters: json!({"type": "object"}),
            parse: None,
            execute: Arc::new(|_| Box::pin(async { Ok(json!(1)) })),
            to_model: None,
            sources: vec![],
            replay: Replay::Unsafe,
        })
        .unwrap_err();
        assert_eq!(err.code, "reserved-tool-name");
    }

    // Generation channel gets no skill tools.
    let (protocol, requests) = ScriptedProtocol::new(vec![text_step("ok")]);
    let gen_channel: Channel = define_generation_channel(GenerationChannel {
        name: "once".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Answer.".into(),
        configuration: Some(json!({
            "discoverableSkills": {
                "directory": root.to_str().unwrap(),
                "entries": [default_entry("doc")],
            }
        })),
        ..Default::default()
    })
    .unwrap()
    .into();
    let server = open_server(
        &data_dir,
        gen_channel,
        protocol,
        Arc::new(Mutex::new(HashMap::new())),
        8192,
        128,
    );
    let session = server
        .create_session("once", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let outcome = tokio::time::timeout(WAIT, session.submit("once", "question").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(outcome["status"], "completed");
    {
        let reqs = requests.lock().unwrap();
        assert!(!names_of(&reqs[0]).contains(&"load_skill".to_owned()));
        assert!(!names_of(&reqs[0]).contains(&"search_skills".to_owned()));
        assert!(!text_of(&reqs[0]).contains(HOST_DESCRIPTION));
    }
    server.close().await;

    // Workflow: direct request gets no skill tools, investigation gets skill tools.
    let data_dir_wf = temp.path().join("data-wf");
    let (protocol, requests) = ScriptedProtocol::new(vec![
        text_step("direct-answer"),
        calls_step(vec![tool_call("s1", "load_skill", json!({"id": "doc"}))]),
        calls_step(vec![tool_call("e1", "end", json!({"answer": "inv-ok"}))]),
    ]);
    let advance: Advance = Arc::new(|_checkpoint: Value, ctx: WorkflowContext| {
        Box::pin(async move {
            let direct = ctx.request("dir", "worker", Some("m")).await?;
            let inv = ctx.investigate("inv", "worker", Some("m")).await?;
            ctx.finish(json!({"direct": direct, "inv": inv}))
        })
    });
    let wf: Channel = define_workflow_channel(WorkflowChannel {
        recall: None,
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![WorkflowConfiguration {
            name: "worker".into(),
            model: "prov/text".into(),
            instructions: "Work.".into(),
            max_output_tokens: Some(64),
            tools: Some(vec![]),
            deferred_tools: None,
            end: Some(json!({
                "type": "object",
                "properties": {"answer": {"type": "string"}},
                "required": ["answer"],
            })),
        }],
        initial: Arc::new(|content: &str| Ok(json!(content))) as Initial,
        progress: None,
        advance,
        read_output: None,
        delegation: Some(Delegation {
            max_generation: 1,
            max_children: 1,
            targets: vec![WorkflowConfiguration {
                name: "child".into(),
                model: "prov/text".into(),
                instructions: "Child.".into(),
                max_output_tokens: Some(64),
                tools: Some(vec![]),
                deferred_tools: None,
                end: Some(json!({
                    "type": "object",
                    "properties": {"answer": {"type": "string"}},
                    "required": ["answer"],
                })),
            }],
        }),
        configuration: Some(json!({
            "discoverableSkills": {
                "directory": root.to_str().unwrap(),
                "entries": [default_entry("doc")],
            }
        })),
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        timeout_ms: None,
    })
    .unwrap()
    .into();
    let server = open_server(
        &data_dir_wf,
        wf,
        protocol,
        Arc::new(Mutex::new(HashMap::new())),
        8192,
        128,
    );
    let session = server
        .create_session("flow", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let outcome = tokio::time::timeout(WAIT, session.submit("w1", "go").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(outcome["status"], "completed", "{outcome}");
    {
        let reqs = requests.lock().unwrap();
        // Request 0 is direct request: zero skill tools / prompt.
        assert!(!names_of(&reqs[0]).contains(&"load_skill".to_owned()));
        assert!(!names_of(&reqs[0]).contains(&"search_skills".to_owned()));
        assert!(!text_of(&reqs[0]).contains(HOST_DESCRIPTION));
        // Request 1 is investigation answer: receives load_skill and catalog prompt.
        assert!(names_of(&reqs[1]).contains(&"load_skill".to_owned()));
        assert!(text_of(&reqs[1]).contains(HOST_DESCRIPTION));
    }
    server.close().await;
}

#[tokio::test]
async fn catalog_budget_too_small_for_minimal_search_fails_with_skill_catalog_budget() {
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let root = temp.path().join("skills");
    write_skill(&root, "doc", BODY);

    let (protocol, requests) = ScriptedProtocol::new(vec![text_step("should-not-send")]);
    let server = open_server(
        &data_dir,
        interactive_channel(
            &root,
            json!({
                "directory": root.to_str().unwrap(),
                "entries": [default_entry("doc")],
                "catalogBudgetTokens": 1,
            }),
            None,
        ),
        protocol,
        Arc::new(Mutex::new(HashMap::new())),
        8192,
        128,
    );
    let session = create_chat(&server).await;
    let outcome = tokio::time::timeout(WAIT, session.submit("tiny", "question").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(outcome["status"], "failed", "{outcome}");
    assert_eq!(outcome["code"], "skill-catalog-budget");
    assert_eq!(requests.lock().unwrap().len(), 0);
    server.close().await;
}

#[tokio::test]
async fn parallel_batch_treats_skill_load_as_serial_barrier_and_preserves_order() {
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let root = temp.path().join("skills");
    write_skill(&root, "doc", BODY);

    let trace = Arc::new(Mutex::new(Vec::<String>::new()));
    let trace_tool = Arc::clone(&trace);
    let echo = define_tool(ToolDefinition {
        name: "echo".into(),
        description: "Echo a tag.".into(),
        parameters: json!({"type": "object", "properties": {"tag": {"type": "string"}}, "required": ["tag"]}),
        parse: None,
        execute: Arc::new(move |ctx: Value| {
            let trace = Arc::clone(&trace_tool);
            Box::pin(async move {
                let tag = ctx["arguments"]["tag"].as_str().unwrap().to_owned();
                trace.lock().unwrap().push(tag.clone());
                Ok(json!({"tag": tag}))
            })
        }),
        to_model: None,
        sources: vec![],
        replay: Replay::Safe,
    })
    .unwrap();

    let (protocol, _) = ScriptedProtocol::new(vec![
        calls_step(vec![
            tool_call("c1", "echo", json!({"tag": "before"})),
            tool_call("c2", "load_skill", json!({"id": "doc"})),
            tool_call("c3", "echo", json!({"tag": "after"})),
        ]),
        text_step("done"),
    ]);
    let defined: Channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        max_output_tokens: Some(64),
        max_concurrent_tools: Some(4),
        tools: Some(vec!["echo".into()]),
        configuration: Some(json!({
            "discoverableSkills": {
                "directory": root.to_str().unwrap(),
                "entries": [default_entry("doc")],
            }
        })),
        ..Default::default()
    })
    .unwrap()
    .into();
    let server = AgentServer::create(ServerOptions {
        data_dir: data_dir.clone(),
        channels: vec![defined],
        providers: vec![provider(8192, 128)],
        registered_tools: vec![echo],
        mcp_sources: vec![],
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: resolve_credential(),
        protocol: Some(protocol),
    })
    .unwrap();
    let session = create_chat(&server).await;

    let outcome = tokio::time::timeout(WAIT, session.submit("par", "go").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(outcome["status"], "completed", "{outcome}");
    assert_eq!(*trace.lock().unwrap(), vec!["before", "after"]);

    // Verify tool receipt messages are committed in exact call order: c1, c2, c3.
    let recs = read_journal_records(&data_dir, "chat", session.session_id());
    let mut tool_msgs: Vec<Value> = records_with_prefix(&recs, "message:")
        .into_iter()
        .filter(|m| m["role"] == "tool")
        .collect();
    tool_msgs.sort_by_key(|m| m["index"].as_u64().unwrap());
    let call_ids: Vec<&str> = tool_msgs
        .iter()
        .map(|m| m["callId"].as_str().unwrap())
        .collect();
    assert_eq!(call_ids, vec!["c1", "c2", "c3"]);

    // Downstream echo tool after disclosed catalog inherits catalogSkills onto its call sources.
    let echo_calls: Vec<Value> = records_with_prefix(&recs, "call:")
        .into_iter()
        .filter(|c| c["name"] == "echo")
        .collect();
    assert_eq!(echo_calls.len(), 2);
    for call in echo_calls {
        assert_eq!(call["sources"], json!(["skill:doc"]));
    }

    server.close().await;
}

#[tokio::test]
async fn rewind_inherits_safe_point_discoverable_selection_and_rejects_stale_branch() {
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let root = temp.path().join("skills");
    write_skill(&root, "a", "A_BODY");
    write_skill(&root, "b", "B_BODY");

    let (protocol, _) = ScriptedProtocol::new(vec![text_step("one"), text_step("two")]);
    let server = open_server(
        &data_dir,
        interactive_channel(
            &root,
            json!({
                "directory": root.to_str().unwrap(),
                "entries": [default_entry("a"), default_entry("b")],
            }),
            None,
        ),
        protocol,
        Arc::new(Mutex::new(HashMap::new())),
        8192,
        128,
    );
    let session = create_chat(&server).await;
    let old_branch = session.configuration().unwrap()["branchId"]
        .as_str()
        .unwrap()
        .to_owned();

    // Narrow to ["a"] before safe point.
    session
        .configure(&json!({"discoverableSkills": ["a"]}), Some(&old_branch))
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, session.submit("first", "q1").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );

    let points = session.safe_points(Some(&old_branch), None, None).unwrap();
    let point_id = points["items"].as_array().unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    // Widen to ["a", "b"] AFTER safe point on old branch.
    session
        .configure(
            &json!({"discoverableSkills": ["a", "b"]}),
            Some(&old_branch),
        )
        .unwrap();
    assert_eq!(
        session.configuration().unwrap()["values"]["discoverableSkills"],
        json!(["a", "b"])
    );

    let recs = read_journal_records(&data_dir, "chat", session.session_id());
    let old_head = recs["current"]["head"].as_str().unwrap().to_owned();
    let _rewound = session
        .rewind("op-rewind-1", &point_id, &old_branch, &old_head)
        .unwrap();
    let new_branch = session.configuration().unwrap()["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(new_branch, old_branch);

    // New branch inherits ["a"] from the safe point; stale old branch PUT is rejected.
    assert_eq!(
        session.configuration().unwrap()["values"]["discoverableSkills"],
        json!(["a"])
    );
    let stale_err = session
        .configure(&json!({"discoverableSkills": []}), Some(&old_branch))
        .unwrap_err();
    assert_eq!(
        (stale_err.code.as_str(), stale_err.status),
        ("stale-branch", 409)
    );

    assert_eq!(
        tokio::time::timeout(WAIT, session.submit("second", "q2").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    let recs = read_journal_records(&data_dir, "chat", session.session_id());
    assert_eq!(
        input_selection(&recs, "second")["discoverableSkills"],
        json!(["a"])
    );

    server.close().await;
}

#[tokio::test]
async fn search_caps_at_five_whole_items_and_fails_with_skill_catalog_budget_when_first_item_overflows()
 {
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let root = temp.path().join("skills");
    let ids = ["s1", "s2", "s3", "s4", "s5", "s6", "match"];
    for id in ids {
        write_skill(&root, id, &format!("body-{id}"));
    }
    let entries: Vec<Value> = ids
        .iter()
        .map(|id| entry(id, "match keyword", "when match"))
        .collect();

    let (protocol, _) = ScriptedProtocol::new(vec![
        calls_step(vec![tool_call(
            "cap",
            "search_skills",
            json!({"query": "match"}),
        )]),
        text_step("done"),
    ]);
    let server = open_server(
        &data_dir,
        interactive_channel(
            &root,
            json!({
                "directory": root.to_str().unwrap(),
                "entries": entries,
                "catalogBudgetTokens": 260,
            }),
            None,
        ),
        protocol,
        Arc::new(Mutex::new(HashMap::new())),
        8192,
        128,
    );
    let session = create_chat(&server).await;
    assert_eq!(
        tokio::time::timeout(WAIT, session.submit("cap5", "go").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    let recs = read_journal_records(&data_dir, "chat", session.session_id());
    let search_call = records_with_prefix(&recs, "call:")
        .into_iter()
        .find(|r| r["name"] == "search_skills")
        .unwrap();
    assert_eq!(search_call["status"], "succeeded");
    let hits: Vec<&str> = search_call["skillHits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["id"].as_str().unwrap())
        .collect();
    // Exact id "match" ranked first, capped at 5 whole items.
    assert_eq!(hits, vec!["match", "s1", "s2", "s3", "s4"]);
    server.close().await;

    // Now test a search where minimal search schema fits (budget=200),
    // but the single matching entry's JSON receipt exceeds catalogBudgetTokens (200 tokens ~= 600 bytes).
    let data_dir2 = temp.path().join("data2");
    let long_desc = "说明".repeat(200); // 1200 UTF-8 bytes -> 400 tokens > 200
    let (protocol, _) = ScriptedProtocol::new(vec![
        calls_step(vec![tool_call(
            "over",
            "search_skills",
            json!({"query": "match"}),
        )]),
        text_step("done"),
    ]);
    let server = open_server(
        &data_dir2,
        interactive_channel(
            &root,
            json!({
                "directory": root.to_str().unwrap(),
                "entries": [entry("match", &long_desc, HOST_WHEN)],
                "catalogBudgetTokens": 200,
            }),
            None,
        ),
        protocol,
        Arc::new(Mutex::new(HashMap::new())),
        8192,
        128,
    );
    let session = create_chat(&server).await;
    assert_eq!(
        tokio::time::timeout(WAIT, session.submit("over1", "go").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    let recs = read_journal_records(&data_dir2, "chat", session.session_id());
    let search_call = records_with_prefix(&recs, "call:")
        .into_iter()
        .find(|r| r["name"] == "search_skills")
        .unwrap();
    assert_eq!(search_call["status"], "failed");
    assert_eq!(search_call["error"]["code"], "skill-catalog-budget");
    server.close().await;
}

#[tokio::test]
async fn delegated_child_loads_skills_while_ask_receives_no_skill_tools() {
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let root = temp.path().join("skills");
    write_skill(&root, "doc", BODY);

    // Scripted protocol routes by request messages/tools since parent and child run concurrently.
    struct DelegatedProtocol {
        requests: Arc<Mutex<Vec<Value>>>,
        child_loaded: Arc<std::sync::atomic::AtomicBool>,
        asked: Arc<std::sync::atomic::AtomicBool>,
    }

    #[async_trait]
    impl Protocol for DelegatedProtocol {
        async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
            self.requests.lock().unwrap().push(request.clone());
            let tools = names_of(&request);
            let msgs = text_of(&request);
            let step = if tools.is_empty() {
                // Ask request has no tools!
                text_step("ask-reply")
            } else if tools.contains(&"end".to_owned()) {
                // Child answer: first load_skill, then end.
                if !self
                    .child_loaded
                    .swap(true, std::sync::atomic::Ordering::SeqCst)
                {
                    calls_step(vec![tool_call("cl1", "load_skill", json!({"id": "doc"}))])
                } else {
                    calls_step(vec![tool_call(
                        "ce1",
                        "end",
                        json!({"answer": "child-done"}),
                    )])
                }
            } else if !msgs.contains("conversationId") {
                // Main round 1: create child.
                calls_step(vec![tool_call(
                    "c_create",
                    "conversation_create",
                    json!({"key": "k1", "target": "helper", "material": "check doc"}),
                )])
            } else if !self.asked.swap(true, std::sync::atomic::Ordering::SeqCst) {
                // Main round 2: observe child to completion, then ask it.
                let conv_id = request["payload"]["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .rev()
                    .find_map(|m| {
                        let content = m["content"].as_str()?;
                        let parsed: Value = serde_json::from_str(content).ok()?;
                        parsed["conversationId"].as_str().map(str::to_owned)
                    })
                    .unwrap();
                calls_step(vec![
                    tool_call(
                        "c_obs",
                        "conversation_observe",
                        json!({"conversationIds": [conv_id], "wait": true}),
                    ),
                    tool_call(
                        "c_ask",
                        "conversation_message",
                        json!({"conversationId": conv_id, "mode": "ask", "content": "summarize"}),
                    ),
                ])
            } else {
                text_step("main-done")
            };
            Ok(Box::pin(futures_util::stream::iter(vec![Ok(step)])))
        }
    }

    let requests = Arc::new(Mutex::new(Vec::new()));
    let protocol = Arc::new(DelegatedProtocol {
        requests: Arc::clone(&requests),
        child_loaded: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        asked: Arc::new(std::sync::atomic::AtomicBool::new(false)),
    });
    let defined: Channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Coordinate.".into(),
        max_output_tokens: Some(64),
        delegation: Some(Delegation {
            max_generation: 1,
            max_children: 1,
            targets: vec![WorkflowConfiguration {
                name: "helper".into(),
                model: "prov/text".into(),
                instructions: "Help.".into(),
                max_output_tokens: Some(64),
                tools: Some(vec![]),
                deferred_tools: None,
                end: Some(json!({
                    "type": "object",
                    "properties": {"answer": {"type": "string"}},
                    "required": ["answer"],
                })),
            }],
        }),
        configuration: Some(json!({
            "discoverableSkills": {
                "directory": root.to_str().unwrap(),
                "entries": [default_entry("doc")],
            }
        })),
        ..Default::default()
    })
    .unwrap()
    .into();
    let server = open_server(
        &data_dir,
        defined,
        protocol,
        Arc::new(Mutex::new(HashMap::new())),
        8192,
        128,
    );
    let session = create_chat(&server).await;

    let outcome = tokio::time::timeout(WAIT, session.submit("del1", "go").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(
        outcome,
        json!({"status": "completed", "output": "main-done"})
    );

    let recs = read_journal_records(&data_dir, "chat", session.session_id());
    // Child successfully loaded skill body.
    let child_load = records_with_prefix(&recs, "call:")
        .into_iter()
        .find(|r| r["name"] == "load_skill" && r["status"] == "succeeded")
        .unwrap();
    assert!(serde_json::to_string(&child_load).unwrap().contains(BODY));

    // Ask request got zero skill tools and zero catalog prompt.
    let ask_req = records_with_prefix(&recs, "request:")
        .into_iter()
        .find(|r| r["purpose"] == "ask")
        .unwrap();
    assert!(ask_req.get("tools").is_none());
    assert!(ask_req.get("skillDisclosure").is_none());
    assert!(
        !serde_json::to_string(&ask_req["messages"])
            .unwrap()
            .contains(HOST_DESCRIPTION)
    );

    server.close().await;
}

// =========================================================================
// 第 2 段：系统技能调用归属、显式恢复配对、停止/到期优先级、串行屏障与旧同名工具
// =========================================================================

const COMMITTED_BODY: &str = "COMMITTED_BODY_NOT_SNAPSHOT";

fn planted_search() -> Value {
    json!({
        "items": [{
            "id": "planted-hit",
            "description": "不是目录",
            "whenToUse": "恢复专用",
        }]
    })
}

fn large_catalog_channel(root: &Path) -> Channel {
    write_skill(root, "guide", BODY);
    write_skill(root, "guide-extra", "EXTRA_BODY");
    for name in ["alpha", "beta", "gamma", "delta"] {
        write_skill(root, name, &format!("{name}-body"));
    }
    interactive_channel(
        root,
        json!({
            "directory": root.to_str().unwrap(),
            "entries": [
                default_entry("guide"),
                default_entry("guide-extra"),
                default_entry("alpha"),
                default_entry("beta"),
                default_entry("gamma"),
                default_entry("delta"),
            ],
            "catalogBudgetTokens": 250,
        }),
        None,
    )
}

/// Copy journal and `.skills` snapshot for a session into a fresh TempDir.
fn copy_skill_volume(source_dir: &Path, channel: &str, session_id: &str) -> TempDir {
    let dir = TempDir::new().unwrap();
    let target_dir = dir.path().join(channel);
    std::fs::create_dir_all(&target_dir).unwrap();
    let src_dir = source_dir.join(channel);
    for ext in ["jsonl", "skills"] {
        let src = src_dir.join(format!("{session_id}.{ext}"));
        if src.exists() {
            std::fs::copy(&src, target_dir.join(format!("{session_id}.{ext}"))).unwrap();
        }
    }
    dir
}

/// Rewrite committed values in place to construct the crash shape before pairing.
fn patch_journal(
    data_dir: &Path,
    channel: &str,
    session_id: &str,
    mut visit: impl FnMut(&mut Value),
) {
    let path = data_dir.join(channel).join(format!("{session_id}.jsonl"));
    let raw = std::fs::read_to_string(&path).unwrap();
    let mut lines = Vec::new();
    for line in raw.lines().filter(|l| !l.trim().is_empty()) {
        let mut row: Value = serde_json::from_str(line).unwrap();
        if let Some(changes) = row.get_mut("changes").and_then(Value::as_array_mut) {
            for change in changes {
                if let Some(val) = change.get_mut("value")
                    && val.is_object()
                {
                    visit(val);
                }
            }
        }
        lines.push(serde_json::to_string(&row).unwrap());
    }
    std::fs::write(&path, format!("{}\n", lines.join("\n"))).unwrap();
}

fn mutate_snapshot(data_dir: &Path, channel: &str, session_id: &str) {
    let path = data_dir.join(channel).join(format!("{session_id}.skills"));
    let mut catalog: Value =
        serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    if let Some(bodies) = catalog.get_mut("bodies").and_then(Value::as_object_mut) {
        for value in bodies.values_mut() {
            *value = json!("MUTATED_SNAPSHOT");
        }
    }
    std::fs::write(&path, serde_json::to_string(&catalog).unwrap()).unwrap();
}

fn reopen_server(
    data_dir: &Path,
    channel: Channel,
    protocol: Arc<dyn Protocol>,
    decisions: Decisions,
    tools: Vec<ToolDefinition>,
) -> (AgentServer, Arc<Mutex<Vec<String>>>) {
    let reads = Arc::new(Mutex::new(Vec::<String>::new()));
    let reads_cb = Arc::clone(&reads);
    let server = AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![channel],
        providers: vec![provider(8192, 128)],
        registered_tools: tools,
        mcp_sources: vec![],
        authorize: Arc::new(move |access: &Value| {
            if access["action"] == "read"
                && let Some(sources) = access.get("sources").and_then(Value::as_array)
            {
                let key = serde_json::to_string(sources).unwrap();
                reads_cb.lock().unwrap().push(key.clone());
                if let Some(decision) = decisions.lock().unwrap().get(&key).copied() {
                    return decision;
                }
            }
            Decision::Allow
        }),
        resolve_credential: resolve_credential(),
        protocol: Some(protocol),
    })
    .unwrap();
    (server, reads)
}

async fn wait_until(mut predicate: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + WAIT;
    while !predicate() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected committed state was not reached"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/// Polling the real public cancel once commits the stop decision and blocks on the driver join.
fn cancel_from_callback(slot: &Arc<Mutex<Option<Arc<Session>>>>) {
    let session = slot
        .lock()
        .unwrap()
        .clone()
        .expect("session bound before cancel");
    let outcome = session.cancel(CancelOptions::default()).now_or_never();
    assert!(
        outcome.is_none(),
        "cancel has committed and is waiting for this driver"
    );
}

#[tokio::test]
async fn committed_search_evidence_pairs_once_and_does_not_reread_directory_or_borrow_other_hit() {
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let root = temp.path().join("skills");
    let defined = large_catalog_channel(&root);
    let session_id = Uuid::new_v4().to_string();

    let (protocol, _) = ScriptedProtocol::new(vec![
        calls_step(vec![tool_call(
            "first",
            "search_skills",
            json!({"query": "guide"}),
        )]),
        calls_step(vec![tool_call(
            "second",
            "search_skills",
            json!({"query": "zzzz-planted"}),
        )]),
        text_step("done"),
    ]);
    let copied: Arc<Mutex<Option<TempDir>>> = Arc::new(Mutex::new(None));
    let copied_cb = Arc::clone(&copied);
    let data_dir_cb = data_dir.clone();
    let sid_cb = session_id.clone();
    let watched = AgentServer::create(ServerOptions {
        data_dir: data_dir.clone(),
        channels: vec![defined.clone()],
        providers: vec![provider(8192, 128)],
        registered_tools: vec![],
        mcp_sources: vec![],
        authorize: Arc::new(move |access: &Value| {
            if copied_cb.lock().unwrap().is_none()
                && access["action"] == "read"
                && access
                    .get("sources")
                    .and_then(Value::as_array)
                    .is_some_and(|sources| {
                        sources
                            .iter()
                            .any(|s| s.as_str().is_some_and(|text| text.starts_with("skill:")))
                    })
                && data_dir_cb
                    .join("chat")
                    .join(format!("{sid_cb}.jsonl"))
                    .exists()
            {
                let recs = read_journal_records(&data_dir_cb, "chat", &sid_cb);
                let calls: Vec<Value> = records_with_prefix(&recs, "call:")
                    .into_iter()
                    .filter(|r| r["name"] == "search_skills")
                    .collect();
                if calls.iter().any(|r| r["status"] == "succeeded")
                    && calls.iter().any(|r| r["status"] == "running")
                {
                    *copied_cb.lock().unwrap() =
                        Some(copy_skill_volume(&data_dir_cb, "chat", &sid_cb));
                }
            }
            Decision::Allow
        }),
        resolve_credential: resolve_credential(),
        protocol: Some(protocol),
    })
    .unwrap();
    let session = watched
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, session.submit("search", "question").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    watched.close().await;

    let snapshot = copied
        .lock()
        .unwrap()
        .take()
        .expect("captured running second search_skills snapshot");
    let deadline_copy = copy_skill_volume(snapshot.path(), "chat", &session_id);
    let bare_copy = copy_skill_volume(snapshot.path(), "chat", &session_id);

    patch_journal(snapshot.path(), "chat", &session_id, |value| {
        if value["name"] == "search_skills" && value["status"] == "running" {
            value["evidence"] = json!({"value": planted_search()});
        }
    });
    patch_journal(deadline_copy.path(), "chat", &session_id, |value| {
        if value["name"] == "search_skills" && value["status"] == "running" {
            value["evidence"] = json!({"value": planted_search()});
        }
        if value.get("name").is_none()
            && value["status"] == "running"
            && value["requestId"] == "search"
        {
            value["deadlineAt"] = json!("2000-01-01T00:00:00.000Z");
        }
    });
    mutate_snapshot(snapshot.path(), "chat", &session_id);
    std::fs::remove_dir_all(&root).unwrap();

    // Another sibling session searches `guide` successfully; recovery must not borrow its hit.
    let sibling_root = temp.path().join("sibling-skills");
    write_skill(&sibling_root, "guide", "SIBLING_BODY");
    let sibling_defined = large_catalog_channel(&sibling_root);
    let (sibling_protocol, _) = ScriptedProtocol::new(vec![
        calls_step(vec![tool_call(
            "other",
            "search_skills",
            json!({"query": "guide"}),
        )]),
        text_step("done"),
    ]);
    let sibling_dir = temp.path().join("sibling-data");
    let sibling_server = open_server(
        &sibling_dir,
        sibling_defined,
        sibling_protocol,
        Arc::new(Mutex::new(HashMap::new())),
        8192,
        128,
    );
    let sibling_session = create_chat(&sibling_server).await;
    assert_eq!(
        tokio::time::timeout(
            WAIT,
            sibling_session.submit("sib", "question").unwrap().wait()
        )
        .await
        .unwrap()["status"],
        "completed"
    );
    let sibling_recs = read_journal_records(&sibling_dir, "chat", sibling_session.session_id());
    let sibling_hit = records_with_prefix(&sibling_recs, "call:")
        .into_iter()
        .find(|r| r["name"] == "search_skills")
        .unwrap();
    assert!(
        serde_json::to_string(&sibling_hit)
            .unwrap()
            .contains("guide")
    );
    sibling_server.close().await;

    // 1) Committed search evidence pairs once with skillHits, zero sampling, zero extra read auth.
    let (cold_protocol, cold_requests) =
        ScriptedProtocol::new(vec![text_step("should-not-sample")]);
    let decisions = Arc::new(Mutex::new(HashMap::from([(
        r#"["skill:planted-hit"]"#.to_owned(),
        Decision::Deny,
    )])));
    let (cold_server, cold_reads) = reopen_server(
        snapshot.path(),
        defined.clone(),
        cold_protocol,
        Arc::clone(&decisions),
        vec![],
    );
    let cold_session = cold_server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(cold_requests.lock().unwrap().len(), 0);
    let _ = cold_session.messages(MessageQuery::default()).unwrap();
    let _ = cold_session.activity(ActivityQuery::default()).unwrap();
    let visible = cold_session.configuration().unwrap();
    let visible_text = serde_json::to_string(&visible).unwrap();
    assert!(!visible_text.contains("MUTATED_SNAPSHOT"));
    assert!(!visible_text.contains(root.to_str().unwrap()));
    let baseline = cold_reads.lock().unwrap().len();
    assert_eq!(cold_requests.lock().unwrap().len(), 0);
    cold_session.recover().unwrap();
    assert_eq!(cold_requests.lock().unwrap().len(), 0);
    assert_eq!(cold_reads.lock().unwrap().len(), baseline);

    let recs = read_journal_records(snapshot.path(), "chat", &session_id);
    let paired = records_with_prefix(&recs, "call:")
        .into_iter()
        .find(|r| {
            serde_json::to_string(&r["rawArguments"])
                .unwrap()
                .contains("zzzz-planted")
        })
        .unwrap();
    assert_eq!(paired["status"], "succeeded");
    assert_eq!(paired["sources"], json!(["skill:planted-hit"]));
    assert_eq!(paired["skillHits"], planted_search()["items"]);
    let paired_ref = paired["callRef"].as_str().unwrap();
    let main_cid = recs["conversation:main"]["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        cold_session
            .messages(MessageQuery::default())
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        cold_session
            .read_tool_value(ToolValueQuery {
                request_id: "search",
                call_ref: paired_ref,
                field: "evidence",
                conversation_id: Some(&main_cid),
                ..Default::default()
            })
            .unwrap_err()
            .code,
        "forbidden"
    );
    decisions.lock().unwrap().clear();
    let msgs = cold_session.messages(MessageQuery::default()).unwrap();
    let receipt = msgs["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["role"] == "tool" && m["callRef"] == paired["callRef"])
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(receipt["content"].as_str().unwrap()).unwrap(),
        planted_search()
    );
    let read_val = cold_session
        .read_tool_value(ToolValueQuery {
            request_id: "search",
            call_ref: paired_ref,
            field: "evidence",
            conversation_id: Some(&main_cid),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(read_val["text"].as_str().unwrap()).unwrap(),
        planted_search()
    );
    assert!(
        !serde_json::to_string(&paired)
            .unwrap()
            .contains("MUTATED_SNAPSHOT")
    );
    assert!(
        !serde_json::to_string(receipt)
            .unwrap()
            .contains("SIBLING_BODY")
    );
    let earlier = records_with_prefix(&recs, "call:")
        .into_iter()
        .find(|r| r["name"] == "search_skills" && r["callRef"] != paired["callRef"])
        .unwrap();
    let earlier_ids: Vec<&str> = earlier["skillHits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["id"].as_str().unwrap())
        .collect();
    assert_eq!(earlier_ids, vec!["guide", "guide-extra"]);
    cold_server.close().await;

    // 2) Running search without committed evidence closes as result-unknown, no re-search.
    let (unknown_protocol, unknown_requests) = ScriptedProtocol::new(vec![text_step("no")]);
    let (unknown_server, _) = reopen_server(
        bare_copy.path(),
        defined.clone(),
        unknown_protocol,
        Arc::new(Mutex::new(HashMap::new())),
        vec![],
    );
    let unknown_session = unknown_server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    unknown_session.recover().unwrap();
    assert_eq!(unknown_requests.lock().unwrap().len(), 0);
    let unknown_recs = read_journal_records(bare_copy.path(), "chat", &session_id);
    let lost = records_with_prefix(&unknown_recs, "call:")
        .into_iter()
        .find(|r| {
            serde_json::to_string(&r["rawArguments"])
                .unwrap()
                .contains("zzzz-planted")
        })
        .unwrap();
    assert_eq!(lost["status"], "failed");
    assert_eq!(lost["error"]["code"], "result-unknown");
    assert!(lost.get("skillHits").is_none());
    assert!(
        !serde_json::to_string(&unknown_session.messages(MessageQuery::default()).unwrap())
            .unwrap()
            .contains("planted-hit")
    );
    unknown_server.close().await;

    // 3) Expired deadline takes priority over committed search evidence.
    let (expired_protocol, expired_requests) = ScriptedProtocol::new(vec![text_step("no")]);
    let (expired_server, _) = reopen_server(
        deadline_copy.path(),
        defined,
        expired_protocol,
        Arc::new(Mutex::new(HashMap::new())),
        vec![],
    );
    let expired_session = expired_server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    expired_session.recover().unwrap();
    assert_eq!(expired_requests.lock().unwrap().len(), 0);
    let expired_recs = read_journal_records(deadline_copy.path(), "chat", &session_id);
    let closed = records_with_prefix(&expired_recs, "call:")
        .into_iter()
        .find(|r| {
            serde_json::to_string(&r["rawArguments"])
                .unwrap()
                .contains("zzzz-planted")
        })
        .unwrap();
    assert_eq!(closed["status"], "failed");
    assert_eq!(closed["error"]["code"], "deadline");
    assert!(closed.get("skillHits").is_none());
    assert!(
        !serde_json::to_string(&expired_session.messages(MessageQuery::default()).unwrap())
            .unwrap()
            .contains("planted-hit")
    );
    expired_server.close().await;
}

#[tokio::test]
async fn committed_load_evidence_pairs_without_reading_snapshot_again() {
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let root = temp.path().join("skills");
    write_skill(&root, "doc", BODY);
    let defined = interactive_channel(
        &root,
        json!({"directory": root.to_str().unwrap(), "entries": [default_entry("doc")]}),
        None,
    );
    let session_id = Uuid::new_v4().to_string();

    let (protocol, _) = ScriptedProtocol::new(vec![
        calls_step(vec![tool_call("exact", "load_skill", json!({"id": "doc"}))]),
        text_step("done"),
    ]);
    let copied: Arc<Mutex<Option<TempDir>>> = Arc::new(Mutex::new(None));
    let copied_cb = Arc::clone(&copied);
    let data_dir_cb = data_dir.clone();
    let sid_cb = session_id.clone();
    let server = AgentServer::create(ServerOptions {
        data_dir: data_dir.clone(),
        channels: vec![defined.clone()],
        providers: vec![provider(8192, 128)],
        registered_tools: vec![],
        mcp_sources: vec![],
        authorize: Arc::new(move |access: &Value| {
            if copied_cb.lock().unwrap().is_none()
                && access["action"] == "read"
                && access
                    .get("sources")
                    .and_then(Value::as_array)
                    .is_some_and(|sources| sources.iter().any(|s| s == "skill:doc"))
                && data_dir_cb
                    .join("chat")
                    .join(format!("{sid_cb}.jsonl"))
                    .exists()
            {
                let recs = read_journal_records(&data_dir_cb, "chat", &sid_cb);
                if records_with_prefix(&recs, "call:")
                    .into_iter()
                    .any(|r| r["name"] == "load_skill" && r["status"] == "running")
                {
                    *copied_cb.lock().unwrap() =
                        Some(copy_skill_volume(&data_dir_cb, "chat", &sid_cb));
                }
            }
            Decision::Allow
        }),
        resolve_credential: resolve_credential(),
        protocol: Some(protocol),
    })
    .unwrap();
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, session.submit("loaded", "question").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    server.close().await;

    let copied = copied
        .lock()
        .unwrap()
        .take()
        .expect("captured running load_skill snapshot");
    patch_journal(copied.path(), "chat", &session_id, |value| {
        if value["name"] == "load_skill" && value["status"] == "running" {
            value["evidence"] = json!({"value": {"id": "doc", "body": COMMITTED_BODY}});
        }
    });
    mutate_snapshot(copied.path(), "chat", &session_id);
    std::fs::remove_dir_all(&root).unwrap();

    let skills_file = copied
        .path()
        .join("chat")
        .join(format!("{session_id}.skills"));
    let snapshot_bytes = std::fs::read(&skills_file).unwrap();
    let (cold_protocol, cold_requests) =
        ScriptedProtocol::new(vec![text_step("should-not-sample")]);
    let decisions = Arc::new(Mutex::new(HashMap::from([(
        r#"["skill:doc"]"#.to_owned(),
        Decision::Deny,
    )])));
    let (cold_server, cold_reads) = reopen_server(
        copied.path(),
        defined,
        cold_protocol,
        Arc::clone(&decisions),
        vec![],
    );
    let cold_session = cold_server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    // With `skill:doc` denied, reading history that disclosed `doc` is refused (403).
    assert_eq!(
        cold_session
            .messages(MessageQuery::default())
            .unwrap_err()
            .code,
        "forbidden"
    );
    let _ = cold_session.activity(ActivityQuery::default()).unwrap();
    let skill_reads = || {
        cold_reads
            .lock()
            .unwrap()
            .iter()
            .filter(|entry| entry.contains("skill:"))
            .count()
    };
    let before_recover = skill_reads();
    assert_eq!(cold_requests.lock().unwrap().len(), 0);
    cold_session.recover().unwrap();
    assert_eq!(cold_requests.lock().unwrap().len(), 0);
    assert_eq!(skill_reads(), before_recover);
    assert_eq!(std::fs::read(&skills_file).unwrap(), snapshot_bytes);

    let recs = read_journal_records(copied.path(), "chat", &session_id);
    let paired = records_with_prefix(&recs, "call:")
        .into_iter()
        .find(|r| r["name"] == "load_skill")
        .unwrap();
    assert_eq!(paired["status"], "succeeded");
    assert_eq!(paired["sources"], json!(["skill:doc"]));
    assert!(paired.get("skillHits").is_none());
    assert_eq!(
        paired["evidence"],
        json!({"value": {"id": "doc", "body": COMMITTED_BODY}})
    );
    let paired_ref = paired["callRef"].as_str().unwrap();
    let main_cid = recs["conversation:main"]["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    // Reading history and facts remains forbidden until `skill:doc` read is allowed again.
    assert_eq!(
        cold_session
            .messages(MessageQuery::default())
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        cold_session
            .tool_facts(ToolFactsQuery {
                request_id: "loaded",
                conversation_id: Some(&main_cid),
                ..Default::default()
            })
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        cold_session
            .read_tool_value(ToolValueQuery {
                request_id: "loaded",
                call_ref: paired_ref,
                field: "evidence",
                conversation_id: Some(&main_cid),
                ..Default::default()
            })
            .unwrap_err()
            .code,
        "forbidden"
    );
    decisions.lock().unwrap().clear();
    let msgs = cold_session.messages(MessageQuery::default()).unwrap();
    let receipt = msgs["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["role"] == "tool")
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(receipt["content"].as_str().unwrap()).unwrap(),
        json!({"id": "doc", "body": COMMITTED_BODY})
    );
    let read_val = cold_session
        .read_tool_value(ToolValueQuery {
            request_id: "loaded",
            call_ref: paired_ref,
            field: "evidence",
            conversation_id: Some(&main_cid),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(read_val["text"].as_str().unwrap()).unwrap(),
        json!({"id": "doc", "body": COMMITTED_BODY})
    );
    let msgs_text = serde_json::to_string(&msgs).unwrap();
    assert!(!msgs_text.contains("MUTATED_SNAPSHOT"));
    assert!(!msgs_text.contains(BODY));
    cold_server.close().await;
}

#[tokio::test]
async fn historical_ordinary_load_skill_is_not_rebound_to_system_loader() {
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let defined: Channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        tools: Some(vec!["work".into()]),
        ..Default::default()
    })
    .unwrap()
    .into();
    let session_id = Uuid::new_v4().to_string();

    let (protocol, _) = ScriptedProtocol::new(vec![
        calls_step(vec![tool_call("biz", "work", json!({"note": "keep"}))]),
        text_step("done"),
    ]);
    let copied: Arc<Mutex<Option<TempDir>>> = Arc::new(Mutex::new(None));
    let copied_tool = Arc::clone(&copied);
    let data_dir_tool = data_dir.clone();
    let sid_tool = session_id.clone();
    let ran = Arc::new(AtomicUsize::new(0));
    let ran_tool = Arc::clone(&ran);
    let work = define_tool(ToolDefinition {
        name: "work".into(),
        description: "Business work.".into(),
        parameters: json!({
            "type": "object",
            "properties": {"note": {"type": "string"}},
            "required": ["note"],
            "additionalProperties": false,
        }),
        parse: None,
        execute: Arc::new(move |_| {
            let copied_tool = Arc::clone(&copied_tool);
            let data_dir_tool = data_dir_tool.clone();
            let sid_tool = sid_tool.clone();
            let ran_tool = Arc::clone(&ran_tool);
            Box::pin(async move {
                ran_tool.fetch_add(1, Ordering::SeqCst);
                if copied_tool.lock().unwrap().is_none() {
                    *copied_tool.lock().unwrap() =
                        Some(copy_skill_volume(&data_dir_tool, "chat", &sid_tool));
                }
                Ok(json!({"note": "ran"}))
            })
        }),
        to_model: None,
        sources: vec![],
        replay: Replay::Unsafe,
    })
    .unwrap();
    let server = AgentServer::create(ServerOptions {
        data_dir: data_dir.clone(),
        channels: vec![defined.clone()],
        providers: vec![provider(8192, 128)],
        registered_tools: vec![work],
        mcp_sources: vec![],
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: resolve_credential(),
        protocol: Some(protocol),
    })
    .unwrap();
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, session.submit("old", "question").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    server.close().await;

    let copied = copied
        .lock()
        .unwrap()
        .take()
        .expect("captured running work snapshot");
    assert_eq!(ran.load(Ordering::SeqCst), 1);

    // Rewrite the historical ordinary tool into a namesake `load_skill` without `skillDisclosure`.
    patch_journal(copied.path(), "chat", &session_id, |value| {
        if value["name"] == "work" && value["status"] == "running" {
            value["name"] = json!("load_skill");
            value["evidence"] = json!({"value": {"id": "doc", "body": "LEAK_BODY"}});
        }
        if value["role"] == "assistant"
            && let Some(calls) = value.get_mut("toolCalls").and_then(Value::as_array_mut)
        {
            for call in calls {
                if call["name"] == "work" {
                    call["name"] = json!("load_skill");
                }
            }
        }
        if let Some(tools) = value.get_mut("tools").and_then(Value::as_array_mut) {
            for tool in tools {
                if tool["name"] == "work" {
                    tool["name"] = json!("load_skill");
                    tool["description"] = json!("business loader");
                }
            }
        }
    });

    let again = Arc::new(AtomicUsize::new(0));
    let again_tool = Arc::clone(&again);
    let cold_tool = define_tool(ToolDefinition {
        name: "work".into(),
        description: "Business work.".into(),
        parameters: json!({
            "type": "object",
            "properties": {"note": {"type": "string"}},
            "required": ["note"],
            "additionalProperties": false,
        }),
        parse: None,
        execute: Arc::new(move |_| {
            let again_tool = Arc::clone(&again_tool);
            Box::pin(async move {
                again_tool.fetch_add(1, Ordering::SeqCst);
                Ok(json!({"note": "again"}))
            })
        }),
        to_model: None,
        sources: vec![],
        replay: Replay::Unsafe,
    })
    .unwrap();
    let (cold_protocol, cold_requests) =
        ScriptedProtocol::new(vec![text_step("should-not-sample")]);
    let (cold_server, _) = reopen_server(
        copied.path(),
        defined,
        cold_protocol,
        Arc::new(Mutex::new(HashMap::new())),
        vec![cold_tool],
    );
    let cold_session = cold_server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(cold_requests.lock().unwrap().len(), 0);
    let _ = cold_session.messages(MessageQuery::default()).unwrap();
    let _ = cold_session.activity(ActivityQuery::default()).unwrap();
    cold_session.recover().unwrap();
    assert_eq!(cold_requests.lock().unwrap().len(), 0);
    assert_eq!(again.load(Ordering::SeqCst), 0);
    assert_eq!(ran.load(Ordering::SeqCst), 1);

    let recs = read_journal_records(copied.path(), "chat", &session_id);
    let call = records_with_prefix(&recs, "call:")
        .into_iter()
        .find(|r| r["name"] == "load_skill")
        .unwrap();
    assert_eq!(call["status"], "failed");
    assert_eq!(call["error"]["code"], "result-unknown");
    assert!(call.get("skillHits").is_none());
    assert!(
        !serde_json::to_string(&cold_session.messages(MessageQuery::default()).unwrap())
            .unwrap()
            .contains("LEAK_BODY")
    );
    cold_server.close().await;
}

#[tokio::test]
async fn skill_barrier_waits_for_its_own_pairing_and_stop_discards_late_skill_result() {
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let root = temp.path().join("skills");
    write_skill(&root, "guide", BODY);
    write_skill(&root, "guide-extra", "EXTRA_BODY");
    for name in ["alpha", "beta", "gamma", "delta"] {
        write_skill(&root, name, &format!("{name}-body"));
    }
    let defined: Channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        max_output_tokens: Some(32),
        tools: Some(vec!["work".into()]),
        max_concurrent_tools: Some(2),
        configuration: Some(json!({
            "discoverableSkills": {
                "directory": root.to_str().unwrap(),
                "entries": [
                    default_entry("guide"),
                    default_entry("guide-extra"),
                    default_entry("alpha"),
                    default_entry("beta"),
                    default_entry("gamma"),
                    default_entry("delta"),
                ],
                "catalogBudgetTokens": 250,
            }
        })),
        ..Default::default()
    })
    .unwrap()
    .into();

    let gate = Arc::new(Notify::new());
    let gate_tool = Arc::clone(&gate);
    let started = Arc::new(Mutex::new(Vec::<i64>::new()));
    let started_tool = Arc::clone(&started);
    let work = define_tool(ToolDefinition {
        name: "work".into(),
        description: "Do one unit of work.".into(),
        parameters: json!({
            "type": "object",
            "properties": {"n": {"type": "number"}},
            "required": ["n"],
            "additionalProperties": false,
        }),
        parse: None,
        execute: Arc::new(move |ctx: Value| {
            let gate_tool = Arc::clone(&gate_tool);
            let started_tool = Arc::clone(&started_tool);
            Box::pin(async move {
                let n = ctx["arguments"]["n"].as_i64().unwrap();
                started_tool.lock().unwrap().push(n);
                gate_tool.notified().await;
                Ok(json!({"n": n}))
            })
        }),
        to_model: None,
        sources: vec![],
        replay: Replay::Unsafe,
    })
    .unwrap();

    let session_slot: Arc<Mutex<Option<Arc<Session>>>> = Arc::new(Mutex::new(None));
    let session_cb = Arc::clone(&session_slot);
    let cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let cancelled_cb = Arc::clone(&cancelled);
    let data_dir_cb = data_dir.clone();
    let session_id = Uuid::new_v4().to_string();
    let sid_cb = session_id.clone();

    let (protocol, requests) = ScriptedProtocol::new(vec![calls_step(vec![
        tool_call("w0", "work", json!({"n": 0})),
        tool_call("find", "search_skills", json!({"query": "guide"})),
        tool_call("w1", "work", json!({"n": 1})),
    ])]);
    let server = AgentServer::create(ServerOptions {
        data_dir: data_dir.clone(),
        channels: vec![defined],
        providers: vec![provider(8192, 128)],
        registered_tools: vec![work],
        mcp_sources: vec![],
        authorize: Arc::new(move |access: &Value| {
            if !cancelled_cb.load(Ordering::SeqCst)
                && access["action"] == "read"
                && access
                    .get("sources")
                    .and_then(Value::as_array)
                    .is_some_and(|sources| sources.iter().any(|s| s == "skill:guide"))
                && data_dir_cb
                    .join("chat")
                    .join(format!("{sid_cb}.jsonl"))
                    .exists()
            {
                let recs = read_journal_records(&data_dir_cb, "chat", &sid_cb);
                if records_with_prefix(&recs, "call:")
                    .into_iter()
                    .any(|r| r["name"] == "search_skills" && r["status"] == "running")
                {
                    cancelled_cb.store(true, Ordering::SeqCst);
                    cancel_from_callback(&session_cb);
                }
            }
            Decision::Allow
        }),
        resolve_credential: resolve_credential(),
        protocol: Some(protocol),
    })
    .unwrap();

    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    *session_slot.lock().unwrap() = Some(Arc::clone(&session));
    let submission = session.submit("barrier", "question").unwrap();
    wait_until(|| started.lock().unwrap().contains(&0)).await;
    assert_eq!(*started.lock().unwrap(), vec![0]);
    let mid_recs = read_journal_records(&data_dir, "chat", &session_id);
    assert!(
        !records_with_prefix(&mid_recs, "call:")
            .into_iter()
            .any(|r| r["name"] == "search_skills" && r["status"] == "succeeded")
    );
    gate.notify_waiters();

    let outcome = tokio::time::timeout(WAIT, submission.wait()).await.unwrap();
    assert_eq!(outcome["status"], "cancelled", "{outcome}");
    assert_eq!(*started.lock().unwrap(), vec![0]);

    let recs = read_journal_records(&data_dir, "chat", &session_id);
    let calls = records_with_prefix(&recs, "call:");
    let search = calls.iter().find(|r| r["name"] == "search_skills").unwrap();
    assert_eq!(search["status"], "failed");
    assert_eq!(search["error"]["code"], "cancelled");
    assert!(search.get("skillHits").is_none());
    assert!(
        !serde_json::to_string(search)
            .unwrap()
            .contains(HOST_DESCRIPTION)
    );

    let works: Vec<&Value> = calls.iter().filter(|r| r["name"] == "work").collect();
    let finished = works
        .iter()
        .find(|r| {
            r["rawArguments"]
                .as_str()
                .is_some_and(|s| s.contains("\"n\":0"))
        })
        .unwrap();
    let waiting = works
        .iter()
        .find(|r| {
            r["rawArguments"]
                .as_str()
                .is_some_and(|s| s.contains("\"n\":1"))
        })
        .unwrap();
    assert_eq!(finished["status"], "succeeded");
    assert_eq!(waiting["status"], "not-executed");
    assert_eq!(waiting["error"]["code"], "cancelled");

    let journal_path = data_dir.join("chat").join(format!("{session_id}.jsonl"));
    let saved = std::fs::read_to_string(&journal_path).unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(std::fs::read_to_string(&journal_path).unwrap(), saved);
    assert_eq!(requests.lock().unwrap().len(), 1);

    *session_slot.lock().unwrap() = None;
    server.close().await;
}

#[tokio::test]
async fn cancelling_unsafe_group_leaves_following_skill_barrier_unexecuted() {
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let root = temp.path().join("skills");
    write_skill(&root, "guide", BODY);
    for name in ["alpha", "beta", "gamma", "delta", "guide-extra"] {
        write_skill(&root, name, &format!("{name}-body"));
    }
    let defined: Channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        max_output_tokens: Some(32),
        tools: Some(vec!["work".into()]),
        max_concurrent_tools: Some(2),
        configuration: Some(json!({
            "discoverableSkills": {
                "directory": root.to_str().unwrap(),
                "entries": [
                    default_entry("guide"),
                    default_entry("guide-extra"),
                    default_entry("alpha"),
                    default_entry("beta"),
                    default_entry("gamma"),
                    default_entry("delta"),
                ],
                "catalogBudgetTokens": 250,
            }
        })),
        ..Default::default()
    })
    .unwrap()
    .into();

    let gate = Arc::new(Notify::new());
    let gate_tool = Arc::clone(&gate);
    let started = Arc::new(Mutex::new(Vec::<i64>::new()));
    let started_tool = Arc::clone(&started);
    let work = define_tool(ToolDefinition {
        name: "work".into(),
        description: "Do one unit of work.".into(),
        parameters: json!({
            "type": "object",
            "properties": {"n": {"type": "number"}},
            "required": ["n"],
            "additionalProperties": false,
        }),
        parse: None,
        execute: Arc::new(move |ctx: Value| {
            let gate_tool = Arc::clone(&gate_tool);
            let started_tool = Arc::clone(&started_tool);
            Box::pin(async move {
                let n = ctx["arguments"]["n"].as_i64().unwrap();
                started_tool.lock().unwrap().push(n);
                gate_tool.notified().await;
                Ok(json!({"n": n, "late": true}))
            })
        }),
        to_model: None,
        sources: vec![],
        replay: Replay::Unsafe,
    })
    .unwrap();

    let (protocol, requests) = ScriptedProtocol::new(vec![calls_step(vec![
        tool_call("w0", "work", json!({"n": 0})),
        tool_call("w1", "work", json!({"n": 1})),
        tool_call("find", "search_skills", json!({"query": "guide"})),
        tool_call("w2", "work", json!({"n": 2})),
    ])]);
    let server = AgentServer::create(ServerOptions {
        data_dir: data_dir.clone(),
        channels: vec![defined],
        providers: vec![provider(8192, 128)],
        registered_tools: vec![work],
        mcp_sources: vec![],
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: resolve_credential(),
        protocol: Some(protocol),
    })
    .unwrap();

    let session = create_chat(&server).await;
    let submission = session.submit("shape", "question").unwrap();
    wait_until(|| started.lock().unwrap().len() == 2).await;
    let mut seen = started.lock().unwrap().clone();
    seen.sort();
    assert_eq!(seen, vec![0, 1]);

    let cancelled = tokio::time::timeout(WAIT, session.cancel(CancelOptions::default()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cancelled["status"], "cancelled");
    gate.notify_waiters();
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
        "cancelled"
    );
    tokio::time::sleep(Duration::from_millis(20)).await;

    let recs = read_journal_records(&data_dir, "chat", session.session_id());
    let calls = records_with_prefix(&recs, "call:");
    let mut works: Vec<Value> = calls
        .iter()
        .filter(|r| r["name"] == "work")
        .cloned()
        .collect();
    works.sort_by_key(|r| r["rawArguments"].as_str().unwrap().to_owned());
    let work_shapes: Vec<(&str, Option<&str>)> = works
        .iter()
        .map(|r| (r["status"].as_str().unwrap(), r["error"]["code"].as_str()))
        .collect();
    assert_eq!(
        work_shapes,
        vec![
            ("failed", Some("cancelled")),
            ("failed", Some("cancelled")),
            ("not-executed", Some("cancelled")),
        ]
    );
    assert!(works.iter().all(|r| r.get("evidence").is_none()));

    let searches: Vec<&Value> = calls
        .iter()
        .filter(|r| r["name"] == "search_skills")
        .collect();
    assert_eq!(searches.len(), 1);
    assert_eq!(searches[0]["status"], "not-executed");
    assert_eq!(searches[0]["error"]["code"], "cancelled");
    assert!(searches[0].get("skillHits").is_none());
    assert!(!serde_json::to_string(&calls).unwrap().contains("late"));

    let mut final_seen = started.lock().unwrap().clone();
    final_seen.sort();
    assert_eq!(final_seen, vec![0, 1]);
    assert_eq!(requests.lock().unwrap().len(), 1);

    server.close().await;
}

#[tokio::test]
async fn rebind_and_read_only_queries_do_not_rescan_skill_directory_or_sample() {
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let root = temp.path().join("skills");
    write_skill(&root, "doc", BODY);
    let defined = interactive_channel(
        &root,
        json!({"directory": root.to_str().unwrap(), "entries": [default_entry("doc")]}),
        None,
    );

    let (protocol, requests) =
        ScriptedProtocol::new(vec![text_step("ok"), text_step("should-not-sample")]);
    let server = open_server(
        &data_dir,
        defined.clone(),
        protocol,
        Arc::new(Mutex::new(HashMap::new())),
        8192,
        128,
    );
    let session = create_chat(&server).await;
    let session_id = session.session_id().to_owned();
    assert_eq!(
        tokio::time::timeout(WAIT, session.submit("idle", "question").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    session.when_idle().await.unwrap();

    let skills_path = data_dir.join("chat").join(format!("{session_id}.skills"));
    let before = std::fs::read(&skills_path).unwrap();
    let calls_before = requests.lock().unwrap().len();
    std::fs::remove_dir_all(&root).unwrap();

    let _ = session.messages(MessageQuery::default()).unwrap();
    let _ = session.activity(ActivityQuery::default()).unwrap();
    let view = session.configuration().unwrap();
    assert_eq!(view["options"]["discoverableSkills"], json!(["doc"]));
    assert!(!serde_json::to_string(&view).unwrap().contains(BODY));

    let branch = session.safe_points(None, None, None).unwrap()["branch"].clone();
    let hash = session.view().unwrap()["implementation"]["availableHash"]
        .as_str()
        .unwrap()
        .to_owned();
    server
        .rebind_session("chat", &session_id, &branch, &hash)
        .unwrap();
    assert_eq!(requests.lock().unwrap().len(), calls_before);
    assert_eq!(std::fs::read(&skills_path).unwrap(), before);
    server.close().await;

    let (cold_protocol, cold_requests) =
        ScriptedProtocol::new(vec![text_step("should-not-sample")]);
    let restored = open_server(
        &data_dir,
        defined,
        cold_protocol,
        Arc::new(Mutex::new(HashMap::new())),
        8192,
        128,
    );
    let cold = restored
        .open_session("chat", &session_id, principal())
        .await
        .unwrap();
    assert_eq!(cold_requests.lock().unwrap().len(), 0);
    let _ = cold.messages(MessageQuery::default()).unwrap();
    let _ = cold.activity(ActivityQuery::default()).unwrap();
    cold.recover().unwrap();
    assert_eq!(cold_requests.lock().unwrap().len(), 0);
    assert_eq!(std::fs::read(&skills_path).unwrap(), before);
    restored.close().await;
}

#[test]
fn assembly_rejects_reserved_skill_names_even_when_discovery_is_off() {
    let temp = TempDir::new().unwrap();
    for reserved in ["search_skills", "load_skill"] {
        let data_dir = temp.path().join(format!("data-{reserved}"));
        let channel: Channel = define_interactive_channel(InteractiveChannel {
            name: "chat".into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "Chat briefly.".into(),
            tools: Some(vec![reserved.into()]),
            ..Default::default()
        })
        .unwrap()
        .into();
        let raw_tool = ToolDefinition {
            name: reserved.into(),
            description: "Pretends to be system.".into(),
            parameters: json!({"type": "object"}),
            parse: None,
            execute: Arc::new(|_| Box::pin(async { Ok(json!(1)) })),
            to_model: None,
            sources: vec![],
            replay: Replay::Unsafe,
        };
        let err = AgentServer::create(ServerOptions {
            data_dir: data_dir.clone(),
            channels: vec![channel],
            providers: vec![provider(8192, 128)],
            registered_tools: vec![raw_tool],
            mcp_sources: vec![],
            authorize: Arc::new(|_| Decision::Allow),
            resolve_credential: resolve_credential(),
            protocol: None,
        })
        .err()
        .expect("reserved skill name must refuse assembly even when discovery is off");
        assert_eq!(err.code, "reserved-tool-name");
        assert!(!data_dir.join("chat").exists());
    }
}

#[tokio::test]
async fn milestone_main_chain_end_to_end() {
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let root = temp.path().join("skills");
    let plain_body = "PLAIN_NO_FRONTMATTER_7a1b\nNo YAML header here.";
    let refund_body = "REFUND_BODY_2c3d";
    let huge_seed = "中\"\\";
    let overhead = serde_json::to_string(&json!({"id": "ops/huge", "body": huge_seed}))
        .unwrap()
        .len();
    let huge_body = format!("{huge_seed}{}", "H".repeat(8193 - overhead));
    assert_eq!(
        serde_json::to_string(&json!({"id": "ops/huge", "body": huge_body}))
            .unwrap()
            .len(),
        8193
    );
    write_skill(&root, "plain/guide", plain_body);
    write_skill(&root, "sales/refund", refund_body);
    write_skill(&root, "ops/huge", &huge_body);
    for name in ["alpha", "beta", "gamma", "delta"] {
        write_skill(&root, name, &format!("FILLER_{name}_BODY"));
    }
    let defined = interactive_channel(
        &root,
        json!({
            "directory": root.to_str().unwrap(),
            "entries": [
                entry("plain/guide", "Plain guide without frontmatter", "When reading plain guide"),
                entry("sales/refund", "Refund review steps", "When handling refund requests"),
                entry("ops/huge", "Oversized operations manual", "When checking huge manual"),
                entry("alpha", "Alpha filler entry", "Alpha scenario"),
                entry("beta", "Beta filler entry", "Beta scenario"),
                entry("gamma", "Gamma filler entry", "Gamma scenario"),
                entry("delta", "Delta filler entry", "Delta scenario"),
            ],
            "catalogBudgetTokens": 260,
        }),
        None,
    );
    let decisions: Decisions = Arc::new(Mutex::new(HashMap::new()));
    let (protocol, requests) = ScriptedProtocol::new(vec![
        // Phase 1: 小目录一次列全 -> 精确加载无 frontmatter 技能
        calls_step(vec![tool_call(
            "sm1",
            "load_skill",
            json!({"id": "plain/guide"}),
        )]),
        text_step("small-ok"),
        // Phase 2: 大目录先 search_skills + 同批猜名拒 -> 下一轮加载 sales/refund 并搜索 ops/huge -> skill-too-large
        calls_step(vec![
            tool_call("lg-search", "search_skills", json!({"query": "refund"})),
            tool_call("lg-guess", "load_skill", json!({"id": "sales/refund"})),
        ]),
        calls_step(vec![
            tool_call("lg-load", "load_skill", json!({"id": "sales/refund"})),
            tool_call("lg-search-huge", "search_skills", json!({"query": "huge"})),
        ]),
        calls_step(vec![tool_call(
            "lg-huge",
            "load_skill",
            json!({"id": "ops/huge"}),
        )]),
        text_step("large-ok"),
        // Phase 3: 撤权后发新轮不应派发
        text_step("must-not-dispatch-revoked"),
    ]);
    let server = open_server(
        &data_dir,
        defined.clone(),
        protocol,
        Arc::clone(&decisions),
        8192,
        128,
    );
    let session = create_chat(&server).await;
    let session_id = session.session_id().to_owned();
    let branch_id = session.configuration().unwrap()["branchId"]
        .as_str()
        .unwrap()
        .to_owned();

    // 1) 小目录：一次列全并精确加载无 frontmatter 技能
    session
        .configure(
            &json!({"discoverableSkills": ["plain/guide", "sales/refund"]}),
            Some(&branch_id),
        )
        .unwrap();
    let out_small =
        tokio::time::timeout(WAIT, session.submit("m-small", "q-small").unwrap().wait())
            .await
            .unwrap();
    assert_eq!(
        out_small,
        json!({"status": "completed", "output": "small-ok"})
    );
    {
        let reqs = requests.lock().unwrap();
        assert_eq!(reqs.len(), 2);
        assert!(names_of(&reqs[0]).contains(&"load_skill".to_owned()));
        assert!(!names_of(&reqs[0]).contains(&"search_skills".to_owned()));
        let r0 = text_of(&reqs[0]);
        assert!(r0.contains("plain/guide") && r0.contains("sales/refund"));
        assert!(!r0.contains(plain_body) && !r0.contains(refund_body));
        let r1 = text_of(&reqs[1]);
        assert_eq!(r1.matches("PLAIN_NO_FRONTMATTER_7a1b").count(), 1);
        assert!(!r1.contains(refund_body));
    }

    // 2) 大目录：预算触发 search 模式、同批猜名拒、下轮加载、超大正文 skill-too-large 零正文
    session.configure(&json!({}), Some(&branch_id)).unwrap();
    let out_large =
        tokio::time::timeout(WAIT, session.submit("m-large", "q-large").unwrap().wait())
            .await
            .unwrap();
    assert_eq!(
        out_large,
        json!({"status": "completed", "output": "large-ok"})
    );
    {
        let reqs = requests.lock().unwrap();
        assert_eq!(reqs.len(), 6);
        assert!(names_of(&reqs[2]).contains(&"search_skills".to_owned()));
        assert!(!names_of(&reqs[2]).contains(&"load_skill".to_owned()));
        assert!(!text_of(&reqs[2]).contains(refund_body));
        assert!(names_of(&reqs[3]).contains(&"search_skills".to_owned()));
        assert!(names_of(&reqs[3]).contains(&"load_skill".to_owned()));
        assert_eq!(text_of(&reqs[4]).matches(refund_body).count(), 1);
    }

    let recs = read_journal_records(&data_dir, "chat", &session_id);
    let main_cid = recs["conversation:main"]["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    let all_calls = records_with_prefix(&recs, "call:");
    let guess = all_calls
        .iter()
        .find(|c| c["name"] == "load_skill" && c["status"] == "not-executed")
        .unwrap();
    assert_eq!(guess["error"]["code"], "tool-not-allowed");
    let huge = all_calls
        .iter()
        .find(|c| c["name"] == "load_skill" && c["status"] == "failed")
        .unwrap();
    assert_eq!(huge["error"]["code"], "skill-too-large");
    let huge_text = serde_json::to_string(huge).unwrap();
    assert!(!huge_text.contains("HHHHHH"));
    assert!(!huge_text.contains("artifact"));
    assert!(
        huge["sources"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s == "skill:ops/huge")
    );
    let refund_call = all_calls
        .iter()
        .find(|c| {
            c["name"] == "load_skill"
                && c["status"] == "succeeded"
                && serde_json::to_string(c).unwrap().contains(refund_body)
        })
        .unwrap();
    let refund_search = all_calls
        .iter()
        .find(|c| {
            c["name"] == "search_skills"
                && c["status"] == "succeeded"
                && serde_json::to_string(c).unwrap().contains("sales/refund")
        })
        .unwrap();
    let refund_ref = refund_call["callRef"].as_str().unwrap();
    let search_ref = refund_search["callRef"].as_str().unwrap();
    let saved_refund = serde_json::to_string(refund_call).unwrap();

    // 放行时公开读取 search_skills/load_skill 均正常交付
    let ok_facts = session
        .tool_facts(ToolFactsQuery {
            request_id: "m-large",
            conversation_id: Some(&main_cid),
            ..Default::default()
        })
        .unwrap();
    assert!(
        ok_facts["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|i| i["callRef"] == refund_ref)
    );
    let ok_load_val = session
        .read_tool_value(ToolValueQuery {
            request_id: "m-large",
            call_ref: refund_ref,
            field: "evidence",
            conversation_id: Some(&main_cid),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(ok_load_val["text"].as_str().unwrap()).unwrap(),
        json!({"id": "sales/refund", "body": refund_body})
    );
    let ok_search_val = session
        .read_tool_value(ToolValueQuery {
            request_id: "m-large",
            call_ref: search_ref,
            field: "evidence",
            conversation_id: Some(&main_cid),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(ok_search_val["text"].as_str().unwrap()).unwrap()["items"][0]
            ["id"],
        "sales/refund"
    );

    // 3) 撤权 sales/refund：配置隐藏、衍生交付拒（403）零泄露、旧回执不改写
    decisions
        .lock()
        .unwrap()
        .insert(r#"["skill:sales/refund"]"#.into(), Decision::Deny);
    let revoked_cfg = session.configuration().unwrap();
    assert!(
        !serde_json::to_string(&revoked_cfg)
            .unwrap()
            .contains("sales/refund")
    );
    assert_eq!(
        session.messages(MessageQuery::default()).unwrap_err().code,
        "forbidden"
    );
    assert_eq!(
        session
            .tool_facts(ToolFactsQuery {
                request_id: "m-large",
                conversation_id: Some(&main_cid),
                ..Default::default()
            })
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        session
            .read_tool_value(ToolValueQuery {
                request_id: "m-large",
                call_ref: refund_ref,
                field: "evidence",
                conversation_id: Some(&main_cid),
                ..Default::default()
            })
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        session
            .read_tool_value(ToolValueQuery {
                request_id: "m-large",
                call_ref: search_ref,
                field: "evidence",
                conversation_id: Some(&main_cid),
                ..Default::default()
            })
            .unwrap_err()
            .code,
        "forbidden"
    );
    let revoked_out = tokio::time::timeout(
        WAIT,
        session.submit("m-revoked", "after-revoke").unwrap().wait(),
    )
    .await
    .unwrap();
    assert_eq!(revoked_out["status"], "failed");
    assert_eq!(requests.lock().unwrap().len(), 6);
    let recs_after = read_journal_records(&data_dir, "chat", &session_id);
    let still_refund = records_with_prefix(&recs_after, "call:")
        .into_iter()
        .find(|c| c["callRef"] == refund_ref)
        .unwrap();
    assert_eq!(serde_json::to_string(&still_refund).unwrap(), saved_refund);

    // 独立会话撤权后目录披露/搜索/加载零泄露
    let (iso_protocol, _) = ScriptedProtocol::new(vec![
        calls_step(vec![tool_call(
            "iso-s",
            "search_skills",
            json!({"query": "refund"}),
        )]),
        text_step("iso-done"),
    ]);
    let iso_decisions: Decisions = Arc::new(Mutex::new(HashMap::from([(
        r#"["skill:sales/refund"]"#.into(),
        Decision::Deny,
    )])));
    let iso_server = open_server(
        &temp.path().join("iso-data"),
        defined.clone(),
        iso_protocol,
        iso_decisions,
        8192,
        128,
    );
    let iso = create_chat(&iso_server).await;
    assert_eq!(
        tokio::time::timeout(WAIT, iso.submit("iso-1", "find refund").unwrap().wait())
            .await
            .unwrap(),
        json!({"status": "completed", "output": "iso-done"})
    );
    let iso_msgs = serde_json::to_string(&iso.messages(MessageQuery::default()).unwrap()).unwrap();
    assert!(!iso_msgs.contains("sales/refund"));
    assert!(!iso_msgs.contains(refund_body));
    iso_server.close().await;

    // 4) 冷开重开快照稳定、重绑与只读轮询零重扫
    decisions.lock().unwrap().clear();
    session.when_idle().await.unwrap();
    let skills_file = data_dir.join("chat").join(format!("{session_id}.skills"));
    let before_snapshot = std::fs::read(&skills_file).unwrap();
    write_skill(&root, "plain/guide", "DISK_MUTATED_SHOULD_NOT_APPEAR");
    std::fs::remove_dir_all(&root).unwrap();
    server.close().await;

    let (cold_protocol, cold_requests) = ScriptedProtocol::new(vec![
        calls_step(vec![tool_call(
            "cold-ld",
            "load_skill",
            json!({"id": "plain/guide"}),
        )]),
        text_step("cold-ok"),
    ]);
    let cold_server = open_server(
        &data_dir,
        defined.clone(),
        cold_protocol,
        Arc::new(Mutex::new(HashMap::new())),
        8192,
        128,
    );
    let cold = cold_server
        .open_session("chat", &session_id, principal())
        .await
        .unwrap();
    assert_eq!(cold_requests.lock().unwrap().len(), 0);
    let _ = cold.activity(ActivityQuery::default()).unwrap();
    let _ = cold.messages(MessageQuery::default()).unwrap();
    let cold_cfg = cold.configuration().unwrap();
    assert!(
        cold_cfg["options"]["discoverableSkills"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v == "plain/guide")
    );
    let cold_branch = cold.safe_points(None, None, None).unwrap()["branch"].clone();
    let cold_branch_id = cold_cfg["branchId"].as_str().unwrap().to_owned();
    let avail_hash = cold.view().unwrap()["implementation"]["availableHash"]
        .as_str()
        .unwrap()
        .to_owned();
    cold_server
        .rebind_session("chat", &session_id, &cold_branch, &avail_hash)
        .unwrap();
    assert_eq!(cold_requests.lock().unwrap().len(), 0);
    assert_eq!(std::fs::read(&skills_file).unwrap(), before_snapshot);
    cold.configure(
        &json!({"discoverableSkills": ["plain/guide"]}),
        Some(&cold_branch_id),
    )
    .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, cold.submit("m-cold", "reload").unwrap().wait())
            .await
            .unwrap(),
        json!({"status": "completed", "output": "cold-ok"})
    );
    let cold_msgs =
        serde_json::to_string(&cold.messages(MessageQuery::default()).unwrap()).unwrap();
    assert!(cold_msgs.contains("PLAIN_NO_FRONTMATTER_7a1b"));
    assert!(!cold_msgs.contains("DISK_MUTATED_SHOULD_NOT_APPEAR"));
    cold_server.close().await;

    // 5) W-05 采用后 replacement 保持原披露模式（大目录不回退为一次列全）
    let w05_root = temp.path().join("w05-skills");
    write_skill(&w05_root, "doc", plain_body);
    let long_desc = "手册".repeat(400);
    let summary = HEADINGS
        .iter()
        .map(|h| format!("{h}\n无记录"))
        .collect::<Vec<_>>()
        .join("\n");
    let (w05_protocol, _) = ScriptedProtocol::new(vec![
        text_step(&"a".repeat(12000)),
        text_step(&summary),
        text_step("w05-after"),
    ]);
    let w05_channel: Channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        max_output_tokens: Some(64),
        configuration: Some(json!({
            "discoverableSkills": {
                "directory": w05_root.to_str().unwrap(),
                "entries": [entry("doc", &long_desc, HOST_WHEN)],
                "catalogBudgetTokens": 512,
            }
        })),
        ..Default::default()
    })
    .unwrap()
    .into();
    let w05_data = temp.path().join("w05-data");
    let w05_server = AgentServer::create(ServerOptions {
        data_dir: w05_data.clone(),
        channels: vec![w05_channel],
        providers: vec![provider(6000, 64)],
        registered_tools: vec![],
        mcp_sources: vec![],
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: resolve_credential(),
        protocol: Some(w05_protocol),
    })
    .unwrap();
    let w05 = create_chat(&w05_server).await;
    let w05_sid = w05.session_id().to_owned();
    assert_eq!(
        tokio::time::timeout(WAIT, w05.submit("w1", "short").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    assert_eq!(
        tokio::time::timeout(WAIT, w05.submit("w2", &"u".repeat(6000)).unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    let w05_recs = read_journal_records(&w05_data, "chat", &w05_sid);
    let comp = records_with_prefix(&w05_recs, "compaction:")
        .into_iter()
        .next()
        .unwrap();
    let src_req = &w05_recs[&format!("request:{}", comp["source"].as_str().unwrap())];
    let rep_req = &w05_recs[&format!("request:{}", comp["replacement"].as_str().unwrap())];
    assert_eq!(src_req["skillDisclosure"]["mode"], "search");
    assert_eq!(rep_req["skillDisclosure"]["mode"], "search");
    let rep_tools: Vec<&str> = rep_req["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert!(rep_tools.contains(&"search_skills"));
    assert!(!rep_tools.contains(&"load_skill"));
    w05_server.close().await;

    // 6) workflow ctx.tool_facts / ctx.read_tool_value 放行可读、撤权 forbidden 零泄露
    let wf_root = temp.path().join("wf-skills");
    write_skill(&wf_root, "alpha", "ALPHA_WF_BODY");
    write_skill(&wf_root, "beta", "BETA_WF_BODY");
    for name in ["g1", "g2", "g3", "g4"] {
        write_skill(&wf_root, name, &format!("{name}-body"));
    }
    let wf_decisions: Decisions = Arc::new(Mutex::new(HashMap::new()));
    let wf_decisions_adv = Arc::clone(&wf_decisions);
    let wf_data = temp.path().join("wf-data");
    let wf_data_adv = wf_data.clone();
    let wf_sid_slot: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let wf_sid_adv = Arc::clone(&wf_sid_slot);
    let wf_observed: Arc<Mutex<HashMap<String, Value>>> = Arc::new(Mutex::new(HashMap::new()));
    let wf_observed_adv = Arc::clone(&wf_observed);
    let advance: Advance = Arc::new(move |_cp: Value, ctx: WorkflowContext| {
        let decisions = Arc::clone(&wf_decisions_adv);
        let data_dir = wf_data_adv.clone();
        let sid_slot = Arc::clone(&wf_sid_adv);
        let observed = Arc::clone(&wf_observed_adv);
        async move {
            let done = ctx
                .investigate("probe", "research", Some("find alpha"))
                .await?;
            let sid = sid_slot.lock().unwrap().clone().unwrap();
            let recs = read_journal_records(&data_dir, "wf", &sid);
            let calls = records_with_prefix(&recs, "call:");
            let search_ref = calls
                .iter()
                .find(|c| c["name"] == "search_skills" && c["status"] == "succeeded")
                .unwrap()["callRef"]
                .as_str()
                .unwrap()
                .to_owned();
            let load_ref = calls
                .iter()
                .find(|c| c["name"] == "load_skill" && c["status"] == "succeeded")
                .unwrap()["callRef"]
                .as_str()
                .unwrap()
                .to_owned();
            {
                let mut obs = observed.lock().unwrap();
                obs.insert("search_ok".into(), ctx.read_tool_value(&search_ref)?);
                obs.insert("load_ok".into(), ctx.read_tool_value(&load_ref)?);
                obs.insert(
                    "facts_ok".into(),
                    ctx.tool_facts(&load_ref)?["status"].clone(),
                );
            }
            decisions
                .lock()
                .unwrap()
                .insert(r#"["skill:alpha"]"#.into(), Decision::Deny);
            {
                let mut obs = observed.lock().unwrap();
                obs.insert(
                    "load_facts_denied".into(),
                    json!(ctx.tool_facts(&load_ref).unwrap_err().code),
                );
                obs.insert(
                    "load_val_denied".into(),
                    json!(ctx.read_tool_value(&load_ref).unwrap_err().code),
                );
                obs.insert(
                    "search_facts_denied".into(),
                    json!(ctx.tool_facts(&search_ref).unwrap_err().code),
                );
                obs.insert(
                    "search_val_denied".into(),
                    json!(ctx.read_tool_value(&search_ref).unwrap_err().code),
                );
            }
            ctx.finish(json!({"done": done["summary"]}))?;
            Ok(())
        }
        .boxed()
    });
    let initial: Initial = Arc::new(|raw: &str| Ok(json!({"input": raw})));
    let wf_channel: Channel = define_workflow_channel(WorkflowChannel {
        recall: None,
        name: "wf".into(),
        version: "1".into(),
        configuration: Some(json!({
            "discoverableSkills": {
                "directory": wf_root.to_str().unwrap(),
                "entries": [
                    default_entry("alpha"),
                    default_entry("beta"),
                    default_entry("g1"),
                    default_entry("g2"),
                    default_entry("g3"),
                    default_entry("g4"),
                ],
                "catalogBudgetTokens": 250,
            }
        })),
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configurations: vec![WorkflowConfiguration {
            name: "research".into(),
            model: "prov/text".into(),
            instructions: "Research and end.".into(),
            max_output_tokens: Some(32),
            tools: Some(vec![]),
            deferred_tools: None,
            end: Some(json!({
                "type": "object",
                "properties": {"summary": {"type": "string"}},
                "required": ["summary"],
                "additionalProperties": false,
            })),
        }],
        initial,
        progress: None,
        advance,
        read_output: None,
        delegation: None,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        timeout_ms: None,
    })
    .unwrap()
    .into();
    let (wf_protocol, _) = ScriptedProtocol::new(vec![
        calls_step(vec![tool_call(
            "wfs",
            "search_skills",
            json!({"query": "alpha"}),
        )]),
        calls_step(vec![tool_call("wfl", "load_skill", json!({"id": "alpha"}))]),
        calls_step(vec![tool_call("wfe", "end", json!({"summary": "ok"}))]),
    ]);
    let wf_server = open_server(&wf_data, wf_channel, wf_protocol, wf_decisions, 8192, 128);
    let wf_sid = Uuid::new_v4().to_string();
    *wf_sid_slot.lock().unwrap() = Some(wf_sid.clone());
    let wf_sess = wf_server
        .create_session("wf", &wf_sid, principal(), None)
        .await
        .unwrap();
    let wf_out = tokio::time::timeout(WAIT, wf_sess.submit("wf-1", "start").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(
        wf_out,
        json!({"status": "completed", "output": {"done": "ok"}})
    );
    {
        let obs = wf_observed.lock().unwrap();
        assert_eq!(obs["search_ok"]["items"][0]["id"], "alpha");
        assert_eq!(
            obs["load_ok"],
            json!({"id": "alpha", "body": "ALPHA_WF_BODY"})
        );
        assert_eq!(obs["facts_ok"], "succeeded");
        assert_eq!(obs["load_facts_denied"], "forbidden");
        assert_eq!(obs["load_val_denied"], "forbidden");
        assert_eq!(obs["search_facts_denied"], "forbidden");
        assert_eq!(obs["search_val_denied"], "forbidden");
    }
    wf_server.close().await;
}
