//! Public SDK configuration contract runner. Prints one JSON object to stdout.
use async_trait::async_trait;
use futures_util::stream;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorization, Authorizer, CredentialResolver, Handler, InputOptions, ModelStream,
    Protocol, Result, ServerOptions, Tool, ToolContext, ToolHandler, define_interactive_channel,
};
use std::{
    fs,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};
use tokio::sync::Notify;

struct Runtime {
    payloads: Mutex<Vec<Value>>,
    entered: Notify,
    release: Notify,
    blocked: AtomicBool,
}
#[async_trait]
impl Authorizer for Runtime {
    async fn authorize(&self, _: Value) -> Authorization {
        Authorization::Allowed
    }
}
#[async_trait]
impl CredentialResolver for Runtime {
    async fn resolve(&self, _: Value, _: &str) -> Result<String> {
        Ok("credential".into())
    }
}
#[async_trait]
impl Protocol for Runtime {
    async fn stream(&self, request: Value) -> Result<ModelStream> {
        self.payloads
            .lock()
            .unwrap()
            .push(request["payload"].clone());
        if !self.blocked.swap(true, Ordering::SeqCst) {
            self.entered.notify_one();
            self.release.notified().await;
        }
        Ok(Box::pin(stream::iter(vec![Ok(
            json!({"type":"result","text":"ok","stop":"stop"}),
        )])))
    }
}
struct Input;
#[async_trait]
impl Handler for Input {}
fn owner() -> Value {
    json!({"namespace":"test","id":"configuration-runner","scope":"team"})
}
fn id() -> String {
    uuid::Uuid::new_v4().to_string()
}
async fn create(path: PathBuf, runtime: Arc<Runtime>, directory: &str) -> AgentServer {
    let channel = define_interactive_channel(json!({
        "name":"chat","version":"1","conversation":{"model":"p/old","instructions":"OLD","sampling":{"maxOutputTokens":1000}},
        "limits":{"timeoutMs":120000},
        "configuration":{"conversations":{"main":{"instructions":{"review":{"label":"Review","value":"PRIVATE_REVIEW"}},"model":["p/old","p/new"],"maxOutputTokens":{"min":1,"max":4000}}},"limits":{"timeoutMs":{"min":1000,"max":120000}},"knowledge":{"directory":directory}}
    }), Arc::new(Input)).unwrap();
    let mut options = ServerOptions::new(
        path,
        vec![channel.clone()],
        vec![
            json!({"id":"p","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"test"},"models":[{"id":"old","wireModelId":"old","contextTokens":32000,"maxOutputTokens":8000},{"id":"new","wireModelId":"new","contextTokens":32000,"maxOutputTokens":8000}]}),
        ],
        std::collections::HashMap::from([(
            channel.config["name"].as_str().unwrap().to_owned(),
            "c".repeat(64),
        )]),
        runtime.clone(),
        runtime.clone(),
    );
    options.protocol = runtime;
    AgentServer::create(options).await.unwrap()
}

struct BudgetRuntime {
    mode: &'static str,
    calls: AtomicUsize,
    external_calls: AtomicUsize,
}
#[async_trait]
impl Authorizer for BudgetRuntime {
    async fn authorize(&self, _: Value) -> Authorization {
        Authorization::Allowed
    }
}
#[async_trait]
impl CredentialResolver for BudgetRuntime {
    async fn resolve(&self, _: Value, _: &str) -> Result<String> {
        Ok("credential".into())
    }
}
#[async_trait]
impl Protocol for BudgetRuntime {
    async fn stream(&self, request: Value) -> Result<ModelStream> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let messages = request["payload"]["messages"].as_array().unwrap();
        let child = messages
            .iter()
            .any(|message| message["content"].as_str().unwrap_or("").contains("CHILD"));
        let event = if child && self.mode == "tool" {
            json!({"type":"result","text":"","stop":"tools","toolCalls":[{"id":"query-1","name":"query","arguments":json!({"query":"q"}).to_string()}]})
        } else if child {
            json!({"type":"result","text":"","stop":"tools","toolCalls":[{"id":"end-1","name":"end","arguments":json!({"answer":"done"}).to_string()}]})
        } else if self.calls.load(Ordering::SeqCst) == 1 {
            let children = if self.mode == "model" { 2 } else { 1 };
            json!({"type":"result","text":"","stop":"tools","toolCalls":(0..children).map(|index| json!({"id":format!("create-{index}"),"name":"conversation_create","arguments":json!({"key":format!("child-{index}"),"target":"worker","material":"task"}).to_string()})).collect::<Vec<_>>()})
        } else {
            json!({"type":"result","text":"","stop":"tools","toolCalls":[{"id":"observe-1","name":"conversation_observe","arguments":json!({"wait":true}).to_string()}]})
        };
        Ok(Box::pin(stream::iter(vec![Ok(event)])))
    }
}
struct BudgetQuery(Arc<BudgetRuntime>);
#[async_trait]
impl ToolHandler for BudgetQuery {
    async fn execute(&self, _: Value, _: ToolContext) -> Result<Value> {
        self.0.external_calls.fetch_add(1, Ordering::SeqCst);
        Ok(json!({"data":"unexpected"}))
    }
}
fn usage_attempts(usage: &Value) -> u64 {
    usage["totals"]["attempts"].as_u64().unwrap_or(0)
}
fn stable_input(input: &Value) -> Value {
    let mut input = input.clone();
    input.as_object_mut().unwrap().remove("commitSeq");
    input
}
fn budget_channel(mode: &'static str) -> solaris_agent::Channel {
    let end = json!({"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"],"additionalProperties":false});
    let mut parent =
        json!({"model":"p/old","instructions":"PARENT","sampling":{"maxOutputTokens":1000}});
    let mut child = json!({"model":"p/old","instructions":"CHILD","sampling":{"maxOutputTokens":1000},"end":end});
    if mode == "tool" {
        parent["tools"] = json!(["query"]);
        child["tools"] = json!(["query"]);
    }
    let mut config = json!({"name":"budget","version":"1","conversation":parent,"delegation":{"targets":{"worker":child},"maxGeneration":1,"maxChildren":2},"limits":{"timeoutMs":120000,"maxModelCalls":8,"maxToolCalls":8},"configuration":{"limits":{"maxModelCalls":{"min":1,"max":8},"maxToolCalls":{"min":1,"max":8}}}});
    if mode == "tool" {
        config["tools"] = json!(["query"]);
    }
    config["configuration"]["limits"]
        .as_object_mut()
        .unwrap()
        .retain(|name, _| {
            (mode == "model" && name == "maxModelCalls")
                || (mode == "tool" && name == "maxToolCalls")
        });
    define_interactive_channel(config, Arc::new(Input)).unwrap()
}
async fn budget_server(
    path: PathBuf,
    runtime: Arc<BudgetRuntime>,
    mode: &'static str,
) -> AgentServer {
    let channel = budget_channel(mode);
    let mut options = ServerOptions::new(
        path,
        vec![channel.clone()],
        vec![
            json!({"id":"p","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"test"},"models":[{"id":"old","wireModelId":"old","contextTokens":32000,"maxOutputTokens":8000}]}),
        ],
        std::collections::HashMap::from([(
            channel.config["name"].as_str().unwrap().to_owned(),
            "d".repeat(64),
        )]),
        runtime.clone(),
        runtime.clone(),
    );
    if mode == "tool" {
        options.registered_tools = vec![Tool::new(json!({"name":"query","description":"query","parameters":{"type":"object","properties":{"query":{"type":"string"}},"required":["query"],"additionalProperties":false}}), Arc::new(BudgetQuery(runtime.clone()))).unwrap()];
    }
    options.protocol = runtime;
    AgentServer::create(options).await.unwrap()
}
async fn run_budget(mode: &'static str) -> Value {
    let data = std::env::temp_dir().join(format!("solaris-configuration-{mode}-{}", id()));
    let runtime = Arc::new(BudgetRuntime {
        mode,
        calls: AtomicUsize::new(0),
        external_calls: AtomicUsize::new(0),
    });
    let session_id = id();
    let request_id = format!("{mode}-budget");
    let core = budget_server(data.clone(), runtime.clone(), mode).await;
    let session = core
        .create_session("budget", &session_id, owner(), None)
        .await
        .unwrap();
    let state = session.configuration().await.unwrap();
    let values = if mode == "model" {
        json!({"limits":{"maxModelCalls":2}})
    } else {
        json!({"limits":{"maxToolCalls":1}})
    };
    session
        .configure(values, state["branchId"].as_str().map(str::to_owned))
        .await
        .unwrap();
    let branch = session.view().await.unwrap()["branch"]["branchId"]
        .as_str()
        .map(str::to_owned);
    let submission = session
        .submit(
            &request_id,
            json!("task"),
            InputOptions {
                branch_id: branch,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let result = tokio::time::timeout(std::time::Duration::from_secs(20), submission.wait())
        .await
        .unwrap()
        .unwrap();
    let expected_code = if mode == "model" {
        "model-call-limit"
    } else {
        "tool-call-limit"
    };
    let usage_before_reopen = session.usage(Default::default()).await.unwrap();
    let attempts_before_reopen = usage_attempts(&usage_before_reopen);
    let input_before_reopen = session.find_input(&request_id).await.unwrap().unwrap();
    let within_limit = mode != "model" || attempts_before_reopen <= 2;
    core.close().await.unwrap();
    let external_before_reopen = runtime.external_calls.load(Ordering::SeqCst);
    let reopened = budget_server(data.clone(), runtime.clone(), mode).await;
    let cold = reopened
        .open_session("budget", &session_id, owner())
        .await
        .unwrap();
    let input = cold.find_input(&request_id).await.unwrap().unwrap();
    let usage = cold.usage(Default::default()).await.unwrap();
    let cold_stable = input["status"] == result["status"]
        && input["error"]["code"] == expected_code
        && usage_attempts(&usage) == attempts_before_reopen
        && stable_input(&input) == stable_input(&input_before_reopen)
        && (mode != "tool" || runtime.external_calls.load(Ordering::SeqCst) == 0)
        && external_before_reopen == runtime.external_calls.load(Ordering::SeqCst);
    reopened.close().await.unwrap();
    let _ = fs::remove_dir_all(data);
    if mode == "model" {
        json!({"status":input["status"],"code":input["error"]["code"],"withinLimit":within_limit,"coldStable":cold_stable})
    } else {
        json!({"status":input["status"],"code":input["error"]["code"],"externalCalls":external_before_reopen,"coldStable":cold_stable})
    }
}

struct AdmissionRaceRuntime {
    payloads: Mutex<Vec<Value>>,
    protocol_calls: AtomicUsize,
    gate_old: AtomicBool,
    deny_new: AtomicBool,
    old_entered: Notify,
    release_old: Notify,
}
#[async_trait]
impl Authorizer for AdmissionRaceRuntime {
    async fn authorize(&self, access: Value) -> Authorization {
        if access["action"] == "execute"
            && access["model"] == "p/old"
            && self.gate_old.swap(false, Ordering::SeqCst)
        {
            self.old_entered.notify_one();
            self.release_old.notified().await;
        }
        if access["action"] == "execute"
            && access["model"] == "p/new"
            && self.deny_new.load(Ordering::SeqCst)
        {
            Authorization::Denied
        } else {
            Authorization::Allowed
        }
    }
}
#[async_trait]
impl CredentialResolver for AdmissionRaceRuntime {
    async fn resolve(&self, _: Value, _: &str) -> Result<String> {
        Ok("credential".into())
    }
}
#[async_trait]
impl Protocol for AdmissionRaceRuntime {
    async fn stream(&self, request: Value) -> Result<ModelStream> {
        self.protocol_calls.fetch_add(1, Ordering::SeqCst);
        self.payloads
            .lock()
            .unwrap()
            .push(request["payload"].clone());
        Ok(Box::pin(stream::iter(vec![Ok(
            json!({"type":"result","text":"ok","stop":"stop"}),
        )])))
    }
}

async fn admission_race_server(
    path: PathBuf,
    runtime: Arc<AdmissionRaceRuntime>,
    directory: &str,
) -> AgentServer {
    let channel = define_interactive_channel(json!({
        "name":"chat","version":"1","conversation":{"model":"p/old","instructions":"OLD","sampling":{"maxOutputTokens":1000}},
        "limits":{"timeoutMs":120000},
        "configuration":{"conversations":{"main":{"instructions":{"review":{"label":"Review","value":"PRIVATE_REVIEW"}},"model":["p/old","p/new"],"maxOutputTokens":{"min":1,"max":4000}}},"limits":{"timeoutMs":{"min":1000,"max":120000}},"knowledge":{"directory":directory}}
    }), Arc::new(Input)).unwrap();
    let mut options = ServerOptions::new(
        path,
        vec![channel.clone()],
        vec![
            json!({"id":"p","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"test"},"models":[{"id":"old","wireModelId":"old","contextTokens":32000,"maxOutputTokens":8000},{"id":"new","wireModelId":"new","contextTokens":32000,"maxOutputTokens":8000}]}),
        ],
        std::collections::HashMap::from([(
            channel.config["name"].as_str().unwrap().to_owned(),
            "c".repeat(64),
        )]),
        runtime.clone(),
        runtime.clone(),
    );
    options.protocol = runtime;
    AgentServer::create(options).await.unwrap()
}

async fn run_admission_race(directory: &str) -> Value {
    let data = std::env::temp_dir().join(format!("solaris-configuration-admission-race-{}", id()));
    let session_id = id();
    let runtime = Arc::new(AdmissionRaceRuntime {
        payloads: Mutex::new(vec![]),
        protocol_calls: AtomicUsize::new(0),
        gate_old: AtomicBool::new(false),
        deny_new: AtomicBool::new(false),
        old_entered: Notify::new(),
        release_old: Notify::new(),
    });
    let core = admission_race_server(data.clone(), runtime.clone(), directory).await;
    let session = core
        .create_session("chat", &session_id, owner(), None)
        .await
        .unwrap();
    session.resume().await.unwrap();
    runtime.gate_old.store(true, Ordering::SeqCst);
    let branch = session.configuration().await.unwrap()["branchId"]
        .as_str()
        .map(str::to_owned);
    let pending_session = session.clone();
    let pending = tokio::spawn(async move {
        pending_session
            .submit(
                "admission-race",
                json!("race input"),
                InputOptions {
                    branch_id: branch,
                    ..Default::default()
                },
            )
            .await
    });
    runtime.old_entered.notified().await;
    let current = session.configuration().await.unwrap();
    session
        .configure(json!({
            "conversations":{"main":{"instructions":"review","model":"p/new","maxOutputTokens":2000}},
            "knowledge":["software-engineer/archtecture"]
        }), current["branchId"].as_str().map(str::to_owned))
        .await
        .unwrap();
    runtime.deny_new.store(true, Ordering::SeqCst);
    runtime.release_old.notify_one();
    let denied = pending.await.unwrap();
    let denied_before_acceptance = denied.is_err_and(|error| error.status == 403)
        && session
            .find_input("admission-race")
            .await
            .unwrap()
            .is_none()
        && runtime.protocol_calls.load(Ordering::SeqCst) == 0;

    runtime.deny_new.store(false, Ordering::SeqCst);
    let retry = submit(&session, "admission-race", "retry").await;
    let result = retry.wait().await.unwrap();
    let payloads = runtime.payloads.lock().unwrap().clone();
    let latest_selection = result["status"] == "completed"
        && payloads.len() == 1
        && projected(&payloads[0])
            == json!({"model":"new","output":2000,"review":true,"skill":true});
    let usage_before_reopen = session.usage(Default::default()).await.unwrap();
    let attempts_before_reopen = usage_attempts(&usage_before_reopen);
    let input_before_reopen = session.find_input("admission-race").await.unwrap().unwrap();
    core.close().await.unwrap();

    let reopened = admission_race_server(data.clone(), runtime.clone(), directory).await;
    let cold = reopened
        .open_session("chat", &session_id, owner())
        .await
        .unwrap();
    let selected = cold.configuration().await.unwrap()["values"].clone();
    let input = cold.find_input("admission-race").await.unwrap().unwrap();
    let usage = cold.usage(Default::default()).await.unwrap();
    let cold_stable = input["status"] == "completed"
        && selected["conversations"]["main"]["model"] == "p/new"
        && usage_attempts(&usage) == attempts_before_reopen
        && stable_input(&input) == stable_input(&input_before_reopen);
    reopened.close().await.unwrap();
    let _ = fs::remove_dir_all(data);
    json!({"deniedBeforeAcceptance":denied_before_acceptance,"latestSelection":latest_selection,"coldStable":cold_stable})
}

fn projected(payload: &Value) -> Value {
    let messages = payload["messages"].as_array().unwrap();
    let text = messages
        .iter()
        .map(|message| message["content"].as_str().unwrap_or(""))
        .collect::<String>();
    json!({"model":payload["model"],"output":payload["maxOutputTokens"],"review":text.contains("PRIVATE_REVIEW"),"skill":text.contains("PRIVATE_SKILL")})
}
async fn submit(
    session: &solaris_agent::Session,
    request_id: &str,
    text: &str,
) -> solaris_agent::Submission {
    let branch_id = session.view().await.unwrap()["branch"]["branchId"]
        .as_str()
        .map(str::to_owned);
    session
        .submit(
            request_id,
            json!(text),
            InputOptions {
                branch_id,
                ..Default::default()
            },
        )
        .await
        .unwrap()
}
#[tokio::main]
async fn main() {
    let directory = std::env::temp_dir().join(format!("solaris-configuration-skills-{}", id()));
    fs::create_dir_all(directory.join("software-engineer/archtecture")).unwrap();
    fs::write(
        directory.join("software-engineer/archtecture/SKILL.md"),
        "PRIVATE_SKILL",
    )
    .unwrap();
    let data = std::env::temp_dir().join(format!("solaris-configuration-runner-{}", id()));
    let runtime = Arc::new(Runtime {
        payloads: Mutex::new(vec![]),
        entered: Notify::new(),
        release: Notify::new(),
        blocked: AtomicBool::new(false),
    });
    let core = create(data.clone(), runtime.clone(), directory.to_str().unwrap()).await;
    let session_id = id();
    let session = core
        .create_session("chat", &session_id, owner(), None)
        .await
        .unwrap();
    let initial = session.configuration().await.unwrap();
    let private_hidden = !initial.to_string().contains("PRIVATE_REVIEW")
        && !initial.to_string().contains("PRIVATE_SKILL")
        && !initial.to_string().contains(directory.to_str().unwrap());
    let invalid = session
        .configure(
            json!({"conversations":{"main":{"maxOutputTokens":0}}}),
            initial["branchId"].as_str().map(str::to_owned),
        )
        .await;
    let invalid_atomic = invalid
        .as_ref()
        .is_err_and(|error| error.status == 400 && error.code == "invalid-configuration")
        && session.configuration().await.unwrap()["values"] == json!({});
    let a = submit(&session, "request-a", "A").await;
    runtime.entered.notified().await;
    let b = submit(&session, "request-b", "B").await;
    let current = session.configuration().await.unwrap();
    session.configure(json!({"conversations":{"main":{"instructions":"review","model":"p/new","maxOutputTokens":2000}},"limits":{"timeoutMs":60000},"knowledge":["software-engineer/archtecture"]}), current["branchId"].as_str().map(str::to_owned)).await.unwrap();
    let c = submit(&session, "request-c", "C").await;
    runtime.release.notify_one();
    let (ra, rb, rc) = tokio::join!(a.wait(), b.wait(), c.wait());
    let statuses = vec![
        ra.unwrap()["status"].clone(),
        rb.unwrap()["status"].clone(),
        rc.unwrap()["status"].clone(),
    ];
    let payloads = runtime
        .payloads
        .lock()
        .unwrap()
        .iter()
        .map(projected)
        .collect::<Vec<_>>();
    let queued_models_frozen = payloads.len() == 3
        && payloads[0]["model"] == "old"
        && payloads[1]["model"] == "old"
        && payloads[2]["model"] == "new";
    let usage_before_reopen = session.usage(Default::default()).await.unwrap();
    let attempts_before_reopen = usage_attempts(&usage_before_reopen);
    let mut terminal_before_reopen = Vec::new();
    for request_id in ["request-a", "request-b", "request-c"] {
        terminal_before_reopen.push(session.find_input(request_id).await.unwrap().unwrap());
    }
    core.close().await.unwrap();
    let reopened = create(data.clone(), runtime.clone(), directory.to_str().unwrap()).await;
    let cold = reopened
        .open_session("chat", &session_id, owner())
        .await
        .unwrap();
    let selected = cold.configuration().await.unwrap()["values"].clone();
    let usage = cold.usage(Default::default()).await.unwrap();
    let attempts = usage["totals"]["attempts"]
        .as_u64()
        .or_else(|| usage["attempts"].as_u64())
        .unwrap_or(0);
    let mut terminal_after_reopen = Vec::new();
    for request_id in ["request-a", "request-b", "request-c"] {
        terminal_after_reopen.push(cold.find_input(request_id).await.unwrap().unwrap());
    }
    let cold_stable = selected["conversations"]["main"]["model"] == "p/new"
        && attempts == attempts_before_reopen
        && terminal_before_reopen
            .iter()
            .map(stable_input)
            .collect::<Vec<_>>()
            == terminal_after_reopen
                .iter()
                .map(stable_input)
                .collect::<Vec<_>>();
    reopened.close().await.unwrap();
    let admission_race = run_admission_race(directory.to_str().unwrap()).await;
    let budgets = json!({"model":run_budget("model").await,"tool":run_budget("tool").await});
    let _ = fs::remove_dir_all(data);
    let _ = fs::remove_dir_all(directory);
    println!(
        "{}",
        json!({"skillIds":initial["options"]["knowledge"],"privateHidden":private_hidden,"invalidAtomic":invalid_atomic,"payloads":payloads,"queuedModelsFrozen":queued_models_frozen,"coldStable":cold_stable,"statuses":statuses,"admissionRace":admission_race,"budgets":budgets})
    );
}
