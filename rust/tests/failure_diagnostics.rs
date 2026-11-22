//! 模型失败的持久诊断与公开投影（Tier 2/3 定向验收）。
//!
//! 一次模型失败一直保留稳定 `code`;上游自己对失败的受控说法过去在派发边界被
//! 丢弃。失败 attempt 与随后的终态现在经 `core::model::attempt::public_diagnostics`
//! 带上唯一允许的诊断 `{"upstream":{"type":"…"}}`,其它形状一律不落盘——上游散文
//! 无法可靠脱敏、也不参与分类,因此不进入持久事实。
//!
//! 另一半是公开面:失败终态在 `code` 旁发布记录里的 `details` 与按 `code` 派生的
//! `retryable`(表在 `core::surface` 里,不落盘)。`wait()`、`find_input` 与冷重开
//! 必须读到同一份;非模型失败两者都不写。
//!
//! 第三半是授权:token-only 的 `upstream` 是受控 ASCII 形状,结构上不携带会话
//! 材料,读取这条记录不触发材料 `read`;出现任何其它键或形状仍按原规则触发。
//!
//! 这些用例都走真实公开入口(`AgentServer`/`submit`/`wait`/`find_input`),形状从
//! 已提交的日志行读回,而不是从中间对象;协议层自身对 `(code, retryable)` 的映射由
//! `core/surface/views.rs` 的枚举测试比对。

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, Channel, Decision, Error, GenerationChannel,
    InteractiveChannel, ModelStream, Protocol, Replay, ServerOptions, Session, ToolDefinition,
    WorkflowChannel, WorkflowConfiguration, define_generation_channel, define_interactive_channel,
    define_tool, define_workflow_channel,
};

const WAIT: Duration = Duration::from_secs(10);
const UPSTREAM: &str = "api_error";
fn principal() -> Value {
    json!({"namespace":"test","id":"alice"})
}

/// 一次派发的结果:一个协议事件,或发送前就失败。
enum Step {
    Event(Value),
    Fail(Error),
}

/// 按脚本逐个派发的注入协议。
#[derive(Default)]
struct Script {
    steps: Mutex<VecDeque<Step>>,
    calls: AtomicUsize,
}

impl Script {
    fn new(steps: Vec<Step>) -> Arc<Self> {
        Arc::new(Self {
            steps: Mutex::new(steps.into()),
            calls: AtomicUsize::new(0),
        })
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, _: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        match self.steps.lock().unwrap().pop_front() {
            Some(Step::Event(event)) => {
                Ok(Box::pin(futures_util::stream::once(
                    async move { Ok(event) },
                )))
            }
            Some(Step::Fail(error)) => Err(error),
            // 没有脚本就永不结算:期限用例靠它证明等待是被期限结束的。
            None => Ok(Box::pin(futures_util::stream::pending())),
        }
    }
}

/// `read` 裁决:只在开关打开后拒绝材料类读取(带非空 `sources` 或工具身份)。
#[derive(Default)]
struct Policy {
    deny_material: AtomicBool,
    reads: Mutex<Vec<Value>>,
}

impl Policy {
    fn authorize(self: &Arc<Self>) -> Authorize {
        let policy = self.clone();
        Arc::new(move |access| {
            policy.reads.lock().unwrap().push(access.clone());
            let material = access
                .get("sources")
                .and_then(Value::as_array)
                .is_some_and(|sources| !sources.is_empty())
                || access.get("tool").is_some();
            if policy.deny_material.load(Ordering::SeqCst) && material {
                return Decision::Deny;
            }
            Decision::Allow
        })
    }
}

fn text(content: &str) -> Value {
    json!({"type":"result","text":content,"stop":"stop"})
}

fn tool_call(name: &str, arguments: Value) -> Value {
    json!({"type":"result","text":"","stop":"tools","toolCalls":[
        {"id":"p0","name":name,"arguments":arguments.to_string()}
    ]})
}

fn fetch() -> ToolDefinition {
    define_tool(ToolDefinition {
        name: "fetch".into(),
        description: "Read original source".into(),
        parameters: json!({"type":"object"}),
        parse: Some(Arc::new(|arguments| {
            let mut value = arguments.clone();
            value["normalized"] = json!(true);
            Ok(value)
        })),
        execute: Arc::new(|_| Box::pin(async { Ok(json!({"blob": "evidence"})) })),
        to_model: None,
        sources: vec!["original-documents".into()],
        replay: Replay::Safe,
    })
    .unwrap()
}

fn generation(deadline: bool) -> Channel {
    define_generation_channel(GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Answer".into(),
        timeout_ms: deadline.then_some(20),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn chat() -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Main lane".into(),
        tools: Some(vec!["fetch".into()]),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn flow() -> Channel {
    let advance: Advance = Arc::new(|_, ctx| {
        Box::pin(async move {
            let answer = ctx.request("one", "probe", Some("host material")).await?;
            ctx.finish(json!(answer))
        })
    });
    define_workflow_channel(WorkflowChannel {
        recall: None,
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            tools: Some(vec![]),
            end: Some(json!({"type": "object"})),
            ..Default::default()
        }],
        progress: None,
        initial: Arc::new(|content| Ok(json!(content))),
        advance,
        read_output: None,
        delegation: None,
        configuration: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        timeout_ms: None,
    })
    .unwrap()
    .into()
}

fn start_server(
    directory: &Path,
    channel: Channel,
    script: &Arc<Script>,
    policy: &Arc<Policy>,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: directory.into(),
        channels: vec![channel],
        providers: vec![json!({
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id":"text","contextTokens":1000000,"maxOutputTokens":512}],
        })],
        authorize: policy.authorize(),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(script.clone()),
        registered_tools: vec![fetch()],
        mcp_sources: vec![],
    })
    .unwrap()
}

/// 开一条 session 并返回公开 id(日志文件按它命名)。
async fn open(server: &AgentServer, channel: &str) -> (String, Arc<Session>) {
    let id = uuid::Uuid::new_v4().to_string();
    let session = reopen(server, channel, &id).await;
    (id, session)
}

/// 打开同一个公开 id:冷重开必须落在原 session 上,否则读到的是另一条空会话。
async fn reopen(server: &AgentServer, channel: &str, id: &str) -> Arc<Session> {
    server
        .create_session(channel, id, principal(), None)
        .await
        .unwrap()
}

fn journal(directory: &Path, channel: &str, id: &str) -> PathBuf {
    directory.join(channel).join(format!("{id}.jsonl"))
}

fn rows(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap_or_else(|error| panic!("{path:?}: {error}"))
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// 每个记录 id 的最新提交值,按已提交日志行读回。
fn records(directory: &Path, channel: &str, id: &str) -> BTreeMap<String, Value> {
    let mut latest = BTreeMap::new();
    for row in rows(&journal(directory, channel, id)) {
        for change in row["changes"].as_array().unwrap() {
            latest.insert(
                change["id"].as_str().unwrap().to_owned(),
                change["value"].clone(),
            );
        }
    }
    latest
}

/// 重写一条已提交记录的值:冷重开后的重放用它注入历史形状。
fn mutate(directory: &Path, channel: &str, id: &str, key: &str, edit: impl Fn(&mut Value)) {
    let path = journal(directory, channel, id);
    let mut journal = rows(&path);
    for row in &mut journal {
        for change in row["changes"].as_array_mut().unwrap() {
            if change["id"] == key {
                edit(&mut change["value"]);
            }
        }
    }
    std::fs::write(
        &path,
        journal
            .into_iter()
            .map(|row| format!("{row}\n"))
            .collect::<String>(),
    )
    .unwrap();
}

/// 已提交 attempt 记录(带 `number` 的终态),与输入终态分开读。
fn attempt(records: &BTreeMap<String, Value>) -> Value {
    records
        .values()
        .find(|value| value.get("number").is_some() && value["status"] != "pending")
        .cloned()
        .expect("terminal attempt")
}

fn turn(records: &BTreeMap<String, Value>) -> Value {
    records
        .iter()
        .find(|(key, _)| key.starts_with("turn:"))
        .map(|(_, value)| value.clone())
        .expect("turn")
}

fn reason(code: &str, details: Option<Value>) -> Error {
    let error = Error::model(code, matches!(code, "transport" | "rate-limit"));
    match details {
        Some(details) => error.with_details(details),
        None => error,
    }
}

fn upstream(tag: &str) -> Value {
    json!({"upstream": {"type": tag}})
}

async fn settled(session: &Arc<Session>, content: &str) -> Value {
    tokio::time::timeout(WAIT, session.submit("r1", content).unwrap().wait())
        .await
        .expect("the failure settles before the timeout")
}

/// ① 带诊断的模型失败:attempt 与终态深相等,`wait()` 与 InputView 同一份。
#[tokio::test]
async fn a_diagnosed_model_failure_persists_and_projects_one_copy() {
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![Step::Fail(reason(
        "model-error",
        Some(upstream(UPSTREAM)),
    ))]);
    let policy = Arc::new(Policy::default());
    let server = start_server(directory.path(), generation(false), &script, &policy);
    let (id, session) = open(&server, "gen").await;

    let outcome = settled(&session, "hello").await;

    assert_eq!(
        outcome,
        json!({"status": "failed", "code": "model-error",
               "details": {"upstream": {"type": UPSTREAM}},
               "retryable": false})
    );
    let committed = records(directory.path(), "gen", &id);
    assert_eq!(
        committed["input:r1"]["details"],
        json!({"upstream": {"type": UPSTREAM}})
    );
    assert_eq!(
        committed["input:r1"]["code"],
        json!("model-error"),
        "终态在既有 code 旁写同一份诊断"
    );
    // attempt 与终态持有同一份数据,不是两个不同来源。
    assert_eq!(
        attempt(&committed)["error"],
        json!({"code": "model-error", "details": {"upstream": {"type": UPSTREAM}}})
    );
    assert_eq!(
        committed["input:r1"]["details"],
        attempt(&committed)["error"]["details"]
    );
    // InputView 读到同一份;公开 retryable 只按 code 派生,不进任何记录。
    assert_eq!(
        session.find_input("r1").unwrap().unwrap()["error"],
        json!({"code": "model-error", "message": "model-error",
               "details": {"upstream": {"type": UPSTREAM}}})
    );
    for value in committed.values() {
        assert!(
            value.get("retryable").is_none(),
            "retryable 不落盘: {value}"
        );
    }
    assert_eq!(script.calls(), 1);

    server.close().await;
}

/// ① 同一形状也覆盖可重试的模型码:分类随 code 走,诊断仍是记录里的那份。
#[tokio::test]
async fn a_transient_failure_is_retryable_with_its_diagnostic() {
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![Step::Fail(reason(
        "transport",
        Some(upstream(UPSTREAM)),
    ))]);
    let policy = Arc::new(Policy::default());
    let server = start_server(directory.path(), generation(false), &script, &policy);
    let (_id, session) = open(&server, "gen").await;

    let outcome = settled(&session, "hello").await;

    assert_eq!(
        outcome,
        json!({"status": "failed", "code": "transport",
               "details": {"upstream": {"type": UPSTREAM}}, "retryable": true})
    );
    server.close().await;
}

/// ② 没有可公开诊断的失败仍然有重试分类,但不写 `details`。
#[tokio::test]
async fn a_failure_without_a_diagnostic_still_names_its_class() {
    for (code, expected) in [
        ("model-output-too-large", false),
        ("invalid-stream", false),
        ("incomplete-stream", true),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let script = Script::new(vec![Step::Fail(reason(code, None))]);
        let policy = Arc::new(Policy::default());
        let server = start_server(directory.path(), generation(false), &script, &policy);
        let (id, session) = open(&server, "gen").await;

        let outcome = settled(&session, "hello").await;

        assert_eq!(
            outcome,
            json!({"status": "failed", "code": code, "retryable": expected}),
            "{code}"
        );
        assert!(outcome.get("details").is_none(), "{code}");
        let committed = records(directory.path(), "gen", &id);
        assert!(committed["input:r1"].get("details").is_none(), "{code}");
        assert_eq!(
            attempt(&committed)["error"],
            json!({"code": code}),
            "{code}"
        );
        server.close().await;
    }
}

/// ② 私有协议诊断({status, code?})不落盘,也不改变公开分类。
#[tokio::test]
async fn a_private_transport_diagnostic_is_not_persisted() {
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![Step::Fail(reason(
        "invalid-stream",
        Some(json!({"status": 200, "code": "x"})),
    ))]);
    let policy = Arc::new(Policy::default());
    let server = start_server(directory.path(), generation(false), &script, &policy);
    let (id, session) = open(&server, "gen").await;

    let outcome = settled(&session, "hello").await;

    assert_eq!(
        outcome,
        json!({"status": "failed", "code": "invalid-stream", "retryable": false})
    );
    let committed = records(directory.path(), "gen", &id);
    assert!(committed["input:r1"].get("details").is_none());
    assert_eq!(
        attempt(&committed)["error"],
        json!({"code": "invalid-stream"})
    );
    server.close().await;
}

/// ③ 期限与授权拒绝属非模型失败:公开面两个字段都不写。
#[tokio::test]
async fn deadline_and_forbidden_write_neither_field() {
    // 期限:协议永不结算,等待被声明的期限结束。
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![]);
    let policy = Arc::new(Policy::default());
    let server = start_server(directory.path(), generation(true), &script, &policy);
    let (id, session) = open(&server, "gen").await;
    let outcome = settled(&session, "hello").await;
    assert_eq!(outcome, json!({"status": "failed", "code": "deadline"}));
    assert!(
        records(directory.path(), "gen", &id)["input:r1"]
            .get("details")
            .is_none()
    );
    server.close().await;

    // 授权:execute 被拒,provider 零调用,终态是 forbidden 而不是模型判定。
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![]);
    let policy = Arc::new(Policy::default());
    let authorize = policy.authorize();
    let refusing: Authorize = Arc::new(move |access| {
        if access["action"] == "execute" {
            return Decision::Deny;
        }
        authorize(access)
    });
    let server = AgentServer::create(ServerOptions {
        data_dir: directory.path().into(),
        channels: vec![generation(false)],
        providers: vec![json!({
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id":"text","contextTokens":1000000,"maxOutputTokens":512}],
        })],
        authorize: refusing,
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(script.clone()),
        registered_tools: vec![],
        mcp_sources: vec![],
    })
    .unwrap();
    let (id, session) = open(&server, "gen").await;
    let outcome = settled(&session, "hello").await;
    assert_eq!(outcome, json!({"status": "failed", "code": "forbidden"}));
    assert!(
        records(directory.path(), "gen", &id)["input:r1"]
            .get("details")
            .is_none()
    );
    assert_eq!(script.calls(), 0, "被拒的执行不调用 provider");
    server.close().await;
}

/// ③ 重放的存储故障终态保持旧形状:两个字段都不写。
#[tokio::test]
async fn a_replayed_non_model_terminal_keeps_its_old_shape() {
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![Step::Event(text("answer"))]);
    let policy = Arc::new(Policy::default());
    let server = start_server(directory.path(), generation(false), &script, &policy);
    let (id, session) = open(&server, "gen").await;
    let outcome = settled(&session, "hello").await;
    assert_eq!(outcome["status"], "completed");
    server.close().await;

    // 冷用例:把已收尾的输入改写成存储故障终态,再冷重开重放它。
    mutate(directory.path(), "gen", &id, "input:r1", |value| {
        value["status"] = json!("failed");
        value["code"] = json!("storage-failed");
        value.as_object_mut().unwrap().remove("output");
    });
    let restored_script = Script::new(vec![]);
    let restored_policy = Arc::new(Policy::default());
    let restored = start_server(
        directory.path(),
        generation(false),
        &restored_script,
        &restored_policy,
    );
    let restored_session = reopen(&restored, "gen", &id).await;
    let replayed = settled(&restored_session, "hello").await;

    assert_eq!(
        replayed,
        json!({"status": "failed", "code": "storage-failed"})
    );
    assert_eq!(
        restored_session.find_input("r1").unwrap().unwrap()["error"],
        json!({"code": "storage-failed", "message": "storage-failed"})
    );
    assert_eq!(restored_script.calls(), 0, "重放不重发模型");
    restored.close().await;
}

/// ④ 私有 details 形状只被那一道门过滤:记录与公开面都不写它。
#[tokio::test]
async fn a_private_details_shape_never_reaches_a_record() {
    let directory = tempfile::tempdir().unwrap();
    for details in [
        json!({"status": 200}),
        json!({"upstream": {"type": UPSTREAM, "message": "secret"}}),
        json!({"upstream": {"type": "weird error"}}),
        json!({"upstream": {}}),
    ] {
        let script = Script::new(vec![Step::Fail(reason(
            "model-error",
            Some(details.clone()),
        ))]);
        let policy = Arc::new(Policy::default());
        let server = start_server(directory.path(), generation(false), &script, &policy);
        let (id, session) = open(&server, "gen").await;

        let outcome = settled(&session, "hello").await;

        assert_eq!(
            outcome,
            json!({"status": "failed", "code": "model-error", "retryable": false}),
            "{details}"
        );
        let committed = records(directory.path(), "gen", &id);
        assert!(committed["input:r1"].get("details").is_none(), "{details}");
        assert_eq!(
            attempt(&committed)["error"],
            json!({"code": "model-error"}),
            "{details}"
        );
        assert!(
            !committed
                .values()
                .any(|value| value.to_string().contains("secret")),
            "{details}"
        );
        server.close().await;
    }
}

/// ⑤ 冷重开从记录重放同一份诊断,不重发模型。
#[tokio::test]
async fn a_cold_open_replays_the_failure_without_resending() {
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![Step::Fail(reason(
        "model-error",
        Some(upstream(UPSTREAM)),
    ))]);
    let policy = Arc::new(Policy::default());
    let server = start_server(directory.path(), generation(false), &script, &policy);
    let (id, session) = open(&server, "gen").await;
    let hot = settled(&session, "hello").await;
    let hot_input = session.find_input("r1").unwrap().unwrap();
    assert_eq!(script.calls(), 1);
    server.close().await;

    let restored_script = Script::new(vec![Step::Fail(reason(
        "model-error",
        Some(upstream(UPSTREAM)),
    ))]);
    let restored_policy = Arc::new(Policy::default());
    let restored = start_server(
        directory.path(),
        generation(false),
        &restored_script,
        &restored_policy,
    );
    let restored_session = reopen(&restored, "gen", &id).await;
    let cold = settled(&restored_session, "hello").await;

    assert_eq!(cold, hot);
    assert_eq!(
        restored_session.find_input("r1").unwrap().unwrap(),
        hot_input
    );
    assert_eq!(restored_script.calls(), 0, "重放不重发模型");
    restored.close().await;
}

/// ⑥ workflow 直接采样失败与 generation 同形:attempt 与输入终态各写一份。
#[tokio::test]
async fn a_workflow_sample_keeps_its_diagnostic() {
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![Step::Fail(reason(
        "model-error",
        Some(upstream(UPSTREAM)),
    ))]);
    let policy = Arc::new(Policy::default());
    let server = start_server(directory.path(), flow(), &script, &policy);
    let (id, session) = open(&server, "flow").await;

    let outcome = settled(&session, "hello").await;

    assert_eq!(
        outcome,
        json!({"status": "failed", "code": "model-error",
               "details": {"upstream": {"type": UPSTREAM}}, "retryable": false})
    );
    let committed = records(directory.path(), "flow", &id);
    assert_eq!(
        committed["input:r1"]["details"],
        json!({"upstream": {"type": UPSTREAM}})
    );
    assert_eq!(
        attempt(&committed)["error"],
        json!({"code": "model-error", "details": {"upstream": {"type": UPSTREAM}}})
    );
    server.close().await;
}

/// ⑦ interactive turn 失败落在 turn 上,公开面读到同一份。
#[tokio::test]
async fn an_interactive_turn_keeps_its_diagnostic() {
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![Step::Fail(reason(
        "model-error",
        Some(upstream(UPSTREAM)),
    ))]);
    let policy = Arc::new(Policy::default());
    let server = start_server(directory.path(), chat(), &script, &policy);
    let (id, session) = open(&server, "chat").await;

    let outcome = settled(&session, "hello").await;

    assert_eq!(
        outcome,
        json!({"status": "failed", "code": "model-error",
               "details": {"upstream": {"type": UPSTREAM}}, "retryable": false})
    );
    let committed = records(directory.path(), "chat", &id);
    let turn = turn(&committed);
    assert_eq!(
        turn["details"],
        json!({"upstream": {"type": UPSTREAM}}),
        "终态唯一在 turn"
    );
    assert_eq!(committed["input:r1"]["turnId"], turn["turnId"]);
    server.close().await;
}

/// ⑧ token-only 的 `upstream` 不触发材料 read;同一记录换成带 `message` 的
/// 形状(冷用例注入)仍触发,并被当前裁决拒绝。
#[tokio::test]
async fn only_the_token_shape_stays_out_of_the_material_question() {
    let directory = tempfile::tempdir().unwrap();
    // 一轮真实工具调用留下材料 producer,第二轮模型失败。
    let script = Script::new(vec![
        Step::Event(tool_call("fetch", json!({"resource": "doc"}))),
        Step::Fail(reason("model-error", Some(upstream(UPSTREAM)))),
    ]);
    let policy = Arc::new(Policy::default());
    let server = start_server(directory.path(), chat(), &script, &policy);
    let (id, session) = open(&server, "chat").await;

    let outcome = settled(&session, "go").await;
    assert_eq!(
        outcome,
        json!({"status": "failed", "code": "model-error",
               "details": {"upstream": {"type": UPSTREAM}}, "retryable": false})
    );

    // 现在拒绝任何材料读取:token-only 的记录不该问,所以读取仍然成功。
    policy.deny_material.store(true, Ordering::SeqCst);
    policy.reads.lock().unwrap().clear();
    let view = session
        .find_input("r1")
        .expect("token-only 的 upstream 不需要材料读取权")
        .expect("input");
    assert_eq!(
        view["error"],
        json!({"code": "model-error", "message": "model-error",
               "details": {"upstream": {"type": UPSTREAM}}})
    );
    assert!(
        policy
            .reads
            .lock()
            .unwrap()
            .iter()
            .all(|access| access.get("tool").is_none()),
        "读取失败诊断本身不询问材料"
    );
    server.close().await;

    // 反例:同一位置换成带 message 的 upstream(本版本不会再写出来的形状),
    // 冷重开后仍按受限材料处理,于是被当前裁决拒绝。
    let failed_turn = turn(&records(directory.path(), "chat", &id));
    let key = format!("turn:{}", failed_turn["turnId"].as_str().unwrap());
    mutate(directory.path(), "chat", &id, &key, |value| {
        value["details"] = json!({"upstream": {"type": UPSTREAM, "message": "secret"}});
    });

    let restored_script = Script::new(vec![]);
    let restored_policy = Arc::new(Policy::default());
    restored_policy.deny_material.store(true, Ordering::SeqCst);
    let restored = start_server(directory.path(), chat(), &restored_script, &restored_policy);
    let restored_session = reopen(&restored, "chat", &id).await;
    let refused = restored_session
        .find_input("r1")
        .expect_err("含上游散文的形状仍按受限材料处理");
    assert_eq!((refused.code.as_str(), refused.status), ("forbidden", 403));
    assert!(
        restored_policy
            .reads
            .lock()
            .unwrap()
            .iter()
            .any(|access| access.get("tool").is_some()),
        "材料读取确实被询问过"
    );
    assert_eq!(restored_script.calls(), 0, "读取不派发模型");
    restored.close().await;
}
