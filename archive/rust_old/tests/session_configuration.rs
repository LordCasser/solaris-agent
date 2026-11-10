use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::*;
use std::{
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

struct Runtime {
    payloads: Mutex<Vec<Value>>,
    deny_configure: AtomicBool,
    deny_selected_skill: AtomicBool,
    deny_old_model: AtomicBool,
}
#[async_trait]
impl Authorizer for Runtime {
    async fn authorize(&self, access: Value) -> Authorization {
        if access["action"] == "configure" && self.deny_configure.load(Ordering::SeqCst)
            || access["action"] == "execute"
                && access["model"] == "model/text"
                && self.deny_old_model.load(Ordering::SeqCst)
            || access["action"] == "execute"
                && access["sources"]
                    .as_array()
                    .is_some_and(|sources| sources.contains(&json!("skill:guide")))
                && self.deny_selected_skill.load(Ordering::SeqCst)
        {
            Authorization::Denied
        } else {
            Authorization::Allowed
        }
    }
}
#[async_trait]
impl CredentialResolver for Runtime {
    async fn resolve(&self, _: Value, _: &str) -> Result<String> {
        Ok("secret".into())
    }
}
#[async_trait]
impl Protocol for Runtime {
    async fn stream(&self, request: Value) -> Result<ModelStream> {
        self.payloads
            .lock()
            .unwrap()
            .push(request["payload"].clone());
        Ok(Box::pin(futures_util::stream::iter(vec![Ok(
            json!({"type":"result","text":"done","stop":"stop"}),
        )])))
    }
}
struct Handler;
#[async_trait]
impl solaris_agent::Handler for Handler {}

struct DuplicateRuntime {
    gate_execute: AtomicBool,
    denied_reads: AtomicUsize,
    deny_reads: AtomicBool,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    calls: AtomicUsize,
}
#[async_trait]
impl Authorizer for DuplicateRuntime {
    async fn authorize(&self, access: Value) -> Authorization {
        let selected_skill = access["sources"]
            .as_array()
            .is_some_and(|sources| sources.contains(&json!("skill:guide")));
        if access["action"] == "execute" && self.gate_execute.swap(false, Ordering::SeqCst) {
            self.entered.notify_one();
            self.release.notified().await;
        }
        if access["action"] == "read" && selected_skill && self.deny_reads.load(Ordering::SeqCst) {
            self.denied_reads.fetch_add(1, Ordering::SeqCst);
            Authorization::Denied
        } else {
            Authorization::Allowed
        }
    }
}
#[async_trait]
impl CredentialResolver for DuplicateRuntime {
    async fn resolve(&self, _: Value, _: &str) -> Result<String> {
        Ok("secret".into())
    }
}
#[async_trait]
impl Protocol for DuplicateRuntime {
    async fn stream(&self, _: Value) -> Result<ModelStream> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(Box::pin(futures_util::stream::iter(vec![Ok(
            json!({"type":"result","text":"done","stop":"stop"}),
        )])))
    }
}
fn owner() -> Value {
    json!({"id":"owner","namespace":"test","scope":"team"})
}
fn folder() -> PathBuf {
    std::env::temp_dir().join(format!("solaris-configuration-{}", uuid::Uuid::new_v4()))
}
async fn server(path: PathBuf, runtime: Arc<Runtime>, configuration: Value) -> AgentServer {
    let channel = define_interactive_channel(json!({
        "name":"chat","version":"1","conversation":{"model":"model/text","instructions":"base","sampling":{"maxOutputTokens":64}},
        "configuration":configuration
    }), Arc::new(Handler)).unwrap();
    let mut options = ServerOptions::new(
        path,
        vec![channel.clone()],
        vec![json!({
            "id":"model","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"test"},
            "models":[{"id":"text","contextTokens":8192,"maxOutputTokens":256},{"id":"other","contextTokens":8192,"maxOutputTokens":256}]
        })],
        std::collections::HashMap::from([(
            channel.config["name"].as_str().unwrap().to_owned(),
            "a".repeat(64),
        )]),
        runtime.clone(),
        runtime.clone(),
    );
    options.protocol = runtime;
    AgentServer::create(options).await.unwrap()
}
#[tokio::test]
async fn metadata_is_private_and_values_replace_atomically() {
    let runtime = Arc::new(Runtime {
        payloads: Mutex::new(vec![]),
        deny_configure: AtomicBool::new(false),
        deny_selected_skill: AtomicBool::new(false),
        deny_old_model: AtomicBool::new(false),
    });
    let core = server(folder(), runtime.clone(), json!({
        "conversations":{"main":{"instructions":{"review":{"label":"Review","value":"private prompt"}},"model":["model/text"],"maxOutputTokens":{"min":1,"max":128}}},
        "limits":{"timeoutMs":{"min":1000,"max":60000}}
    })).await;
    let session = core
        .create_session(
            "chat",
            "11111111-1111-4111-8111-111111111111",
            owner(),
            None,
        )
        .await
        .unwrap();
    let initial = session.configuration().await.unwrap();
    assert_eq!(initial["values"], json!({}));
    assert_eq!(
        initial["options"]["conversations"]["main"]["instructions"]["review"],
        json!({"label":"Review"})
    );
    assert!(!initial.to_string().contains("private"));
    let before = initial["commitSeq"].clone();
    assert_eq!(
        session
            .configure(
                json!({"conversations":{"main":{"instructions":"unknown"}}}),
                initial["branchId"].as_str().map(str::to_owned)
            )
            .await
            .unwrap_err()
            .code,
        "invalid-configuration"
    );
    assert_eq!(
        session.configure(json!({}), None).await.unwrap_err().code,
        "invalid-branch-id"
    );
    assert_eq!(session.configuration().await.unwrap()["commitSeq"], before);
    for values in [
        json!({"knowledge":[]}),
        json!({"delegation":{}}),
        json!({"conversations":{"main":{"tools":[]}}}),
    ] {
        assert_eq!(
            session
                .configure(values, initial["branchId"].as_str().map(str::to_owned))
                .await
                .unwrap_err()
                .code,
            "invalid-configuration"
        );
    }
    assert_eq!(session.configuration().await.unwrap()["commitSeq"], before);
    runtime.deny_configure.store(true, Ordering::SeqCst);
    assert_eq!(
        session
            .configure(json!({}), initial["branchId"].as_str().map(str::to_owned))
            .await
            .unwrap_err()
            .code,
        "forbidden"
    );
    runtime.deny_configure.store(false, Ordering::SeqCst);
    let values = json!({"conversations":{"main":{"instructions":"review","model":"model/text","maxOutputTokens":64}},"limits":{"timeoutMs":20000}});
    let branch = initial["branchId"].as_str().map(str::to_owned);
    let updated = session
        .configure(values.clone(), branch.clone())
        .await
        .unwrap();
    assert_eq!(updated["values"], values);
    let seq = updated["commitSeq"].clone();
    assert_eq!(
        session.configure(values, branch.clone()).await.unwrap()["commitSeq"],
        seq
    );
    assert_eq!(
        session.configure(json!({}), branch).await.unwrap()["values"],
        json!({})
    );
    core.close().await.unwrap();
}

struct SkillRuntime {
    calls: AtomicUsize,
    tools: AtomicUsize,
    deny_retained_skill: AtomicBool,
    tool_sources: Mutex<Vec<Value>>,
}
#[async_trait]
impl Authorizer for SkillRuntime {
    async fn authorize(&self, access: Value) -> Authorization {
        if access["action"] == "tool" {
            self.tool_sources
                .lock()
                .unwrap()
                .push(access["sources"].clone());
        }
        if self.deny_retained_skill.load(Ordering::SeqCst)
            && access["action"] == "tool"
            && access["sources"]
                .as_array()
                .is_some_and(|sources| sources.contains(&json!("skill:guide")))
        {
            Authorization::Denied
        } else {
            Authorization::Allowed
        }
    }
}
#[async_trait]
impl CredentialResolver for SkillRuntime {
    async fn resolve(&self, _: Value, _: &str) -> Result<String> {
        Ok("secret".into())
    }
}
#[async_trait]
impl Protocol for SkillRuntime {
    async fn stream(&self, _: Value) -> Result<ModelStream> {
        let event = match self.calls.fetch_add(1, Ordering::SeqCst) {
            0 => json!({"type":"result","text":"first turn","stop":"stop"}),
            1 => {
                json!({"type":"result","text":"","stop":"tools","toolCalls":[{"id":"query-1","name":"query","arguments":"{}"}]})
            }
            _ => json!({"type":"result","text":"second turn","stop":"stop"}),
        };
        Ok(Box::pin(futures_util::stream::iter(vec![Ok(event)])))
    }
}
struct SkillTool(Arc<SkillRuntime>);
#[async_trait]
impl ToolHandler for SkillTool {
    async fn execute(&self, _: Value, _: ToolContext) -> Result<Value> {
        self.0.tools.fetch_add(1, Ordering::SeqCst);
        Ok(json!({"data":"unexpected"}))
    }
}
#[tokio::test]
async fn deselecting_skill_does_not_authorize_use_of_retained_history() {
    let directory = folder();
    std::fs::create_dir_all(directory.join("guide")).unwrap();
    std::fs::write(directory.join("guide/SKILL.md"), "skill contents").unwrap();
    let runtime = Arc::new(SkillRuntime {
        calls: AtomicUsize::new(0),
        tools: AtomicUsize::new(0),
        deny_retained_skill: AtomicBool::new(false),
        tool_sources: Mutex::new(vec![]),
    });
    let tool = Tool::new(json!({"name":"query","description":"query","parameters":{"type":"object","properties":{},"additionalProperties":false}}), Arc::new(SkillTool(runtime.clone()))).unwrap();
    let channel = define_interactive_channel(json!({
        "name":"chat","version":"1","tools":["query"],
        "conversation":{"model":"model/text","instructions":"base","sampling":{"maxOutputTokens":64},"tools":["query"]},
        "configuration":{"conversations":{"main":{"tools":["query"]}},"knowledge":{"directory":directory}}
    }), Arc::new(Handler)).unwrap();
    let path = folder();
    let mut options = ServerOptions::new(
        path,
        vec![channel.clone()],
        vec![
            json!({"id":"model","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"test"},"models":[{"id":"text","contextTokens":8192,"maxOutputTokens":256}]}),
        ],
        std::collections::HashMap::from([(
            channel.config["name"].as_str().unwrap().to_owned(),
            "b".repeat(64),
        )]),
        runtime.clone(),
        runtime.clone(),
    );
    options.protocol = runtime.clone();
    options.registered_tools = vec![tool];
    let core = AgentServer::create(options).await.unwrap();
    let session = core
        .create_session(
            "chat",
            "11111111-1111-4111-8111-111111111112",
            owner(),
            None,
        )
        .await
        .unwrap();
    let branch = session.configuration().await.unwrap()["branchId"]
        .as_str()
        .map(str::to_owned);
    session
        .configure(json!({"knowledge":["guide"]}), branch.clone())
        .await
        .unwrap();
    let first = session
        .submit(
            "skill-first",
            json!("include skill"),
            InputOptions {
                branch_id: branch.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(first.wait().await.unwrap()["status"], "completed");
    session
        .configure(json!({"knowledge":[]}), branch.clone())
        .await
        .unwrap();
    runtime.deny_retained_skill.store(true, Ordering::SeqCst);
    let second = session
        .submit(
            "skill-second",
            json!("use query"),
            InputOptions {
                branch_id: branch,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let result = second.wait().await.unwrap();
    assert_eq!(result["status"], "completed");
    assert_eq!(
        runtime.tool_sources.lock().unwrap().iter().any(|sources| {
            sources
                .as_array()
                .is_some_and(|sources| sources.contains(&json!("skill:guide")))
        }),
        true,
        "{result}; calls={}",
        runtime.calls.load(Ordering::SeqCst)
    );
    assert_eq!(runtime.tools.load(Ordering::SeqCst), 0);
    core.close().await.unwrap();
    let _ = std::fs::remove_dir_all(directory);
}

#[tokio::test]
async fn selected_skill_execute_permission_is_checked_before_input_acceptance() {
    let directory = folder();
    std::fs::create_dir_all(directory.join("guide")).unwrap();
    std::fs::write(directory.join("guide/SKILL.md"), "private skill").unwrap();
    let runtime = Arc::new(Runtime {
        payloads: Mutex::new(vec![]),
        deny_configure: AtomicBool::new(false),
        deny_selected_skill: AtomicBool::new(false),
        deny_old_model: AtomicBool::new(false),
    });
    let core = server(
        folder(),
        runtime.clone(),
        json!({"knowledge":{"directory":directory}}),
    )
    .await;
    let session = core
        .create_session(
            "chat",
            "11111111-1111-4111-8111-111111111124",
            owner(),
            None,
        )
        .await
        .unwrap();
    let branch = session.configuration().await.unwrap()["branchId"]
        .as_str()
        .map(str::to_owned);
    session
        .configure(json!({"knowledge":["guide"]}), branch.clone())
        .await
        .unwrap();
    runtime.deny_selected_skill.store(true, Ordering::SeqCst);
    let result = session
        .submit(
            "denied-skill",
            json!("task"),
            InputOptions {
                branch_id: branch,
                ..Default::default()
            },
        )
        .await;
    assert!(result.is_err());
    assert_eq!(result.err().unwrap().code, "forbidden");
    assert!(session.find_input("denied-skill").await.unwrap().is_none());
    assert!(runtime.payloads.lock().unwrap().is_empty());
    core.close().await.unwrap();
    let _ = std::fs::remove_dir_all(directory);
}

#[tokio::test]
async fn new_input_authorization_uses_selected_model_instead_of_unused_channel_model() {
    let runtime = Arc::new(Runtime {
        payloads: Mutex::new(vec![]),
        deny_configure: AtomicBool::new(false),
        deny_selected_skill: AtomicBool::new(false),
        deny_old_model: AtomicBool::new(false),
    });
    let core = server(
        folder(),
        runtime.clone(),
        json!({"conversations":{"main":{"model":["model/text","model/other"]}}}),
    )
    .await;
    let session = core
        .create_session(
            "chat",
            "11111111-1111-4111-8111-111111111125",
            owner(),
            None,
        )
        .await
        .unwrap();
    let branch = session.configuration().await.unwrap()["branchId"]
        .as_str()
        .map(str::to_owned);
    session
        .configure(
            json!({"conversations":{"main":{"model":"model/other"}}}),
            branch.clone(),
        )
        .await
        .unwrap();
    session.resume().await.unwrap();
    runtime.deny_old_model.store(true, Ordering::SeqCst);
    let submission = session
        .submit(
            "selected-model",
            json!("task"),
            InputOptions {
                branch_id: branch,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(submission.wait().await.unwrap()["status"], "completed");
    assert_eq!(runtime.payloads.lock().unwrap()[0]["model"], "other");
    core.close().await.unwrap();
}

#[tokio::test]
async fn duplicate_submission_rechecks_read_authority_for_the_committed_input() {
    let directory = folder();
    std::fs::create_dir_all(directory.join("guide")).unwrap();
    std::fs::write(directory.join("guide/SKILL.md"), "private skill").unwrap();
    let runtime = Arc::new(DuplicateRuntime {
        gate_execute: AtomicBool::new(false),
        denied_reads: AtomicUsize::new(0),
        deny_reads: AtomicBool::new(false),
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
        calls: AtomicUsize::new(0),
    });
    let channel = define_interactive_channel(
        json!({
            "name":"chat","version":"1",
            "conversation":{"model":"model/text","instructions":"base","sampling":{"maxOutputTokens":64}},
            "configuration":{"knowledge":{"directory":directory}}
        }),
        Arc::new(Handler),
    )
    .unwrap();
    let mut options = ServerOptions::new(
        folder(),
        vec![channel.clone()],
        vec![
            json!({"id":"model","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"test"},"models":[{"id":"text","contextTokens":8192,"maxOutputTokens":256}]}),
        ],
        std::collections::HashMap::from([(
            channel.config["name"].as_str().unwrap().to_owned(),
            "a".repeat(64),
        )]),
        runtime.clone(),
        runtime.clone(),
    );
    options.protocol = runtime.clone();
    let core = AgentServer::create(options).await.unwrap();
    let session = core
        .create_session(
            "chat",
            "11111111-1111-4111-8111-111111111126",
            owner(),
            None,
        )
        .await
        .unwrap();
    let branch = session.configuration().await.unwrap()["branchId"]
        .as_str()
        .map(str::to_owned);
    session
        .configure(json!({"knowledge":["guide"]}), branch.clone())
        .await
        .unwrap();
    session.resume().await.unwrap();
    runtime.gate_execute.store(true, Ordering::SeqCst);
    let first_session = session.clone();
    let first = tokio::spawn(async move {
        first_session
            .submit(
                "shared-id",
                json!("first"),
                InputOptions {
                    branch_id: branch.clone(),
                    ..Default::default()
                },
            )
            .await
    });
    runtime.entered.notified().await;
    let duplicate_branch = session.configuration().await.unwrap()["branchId"]
        .as_str()
        .map(str::to_owned);
    let duplicate = session
        .submit(
            "shared-id",
            json!("duplicate"),
            InputOptions {
                branch_id: duplicate_branch,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(duplicate.wait().await.unwrap()["status"], "completed");
    runtime.deny_reads.store(true, Ordering::SeqCst);
    runtime.release.notify_one();
    let late = first.await.unwrap();
    assert!(late.is_err_and(|error| error.code == "forbidden"));
    assert_eq!(runtime.denied_reads.load(Ordering::SeqCst), 1);
    assert_eq!(runtime.calls.load(Ordering::SeqCst), 1);
    core.close().await.unwrap();
    let _ = std::fs::remove_dir_all(directory);
}

#[tokio::test]
async fn skills_are_frozen_per_new_session_and_cold_open_never_rescans_the_directory() {
    let directory = folder();
    std::fs::create_dir_all(directory.join("guide")).unwrap();
    std::fs::write(directory.join("guide/SKILL.md"), "FIRST_SKILL_BODY").unwrap();
    let runtime = Arc::new(Runtime {
        payloads: Mutex::new(vec![]),
        deny_configure: AtomicBool::new(false),
        deny_selected_skill: AtomicBool::new(false),
        deny_old_model: AtomicBool::new(false),
    });
    let channel = || {
        define_interactive_channel(
            json!({
                "name":"skills","version":"1",
                "conversation":{"model":"model/text","instructions":"base","sampling":{"maxOutputTokens":64}},
                "configuration":{"knowledge":{"directory":directory}}
            }),
            Arc::new(Handler),
        )
        .unwrap()
    };
    let data = folder();
    let build = |path: PathBuf| {
        let mut options = ServerOptions::new(
            path,
            vec![channel()],
            vec![
                json!({"id":"model","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"test"},"models":[{"id":"text","contextTokens":8192,"maxOutputTokens":256}]}),
            ],
            std::collections::HashMap::from([(
                channel().config["name"].as_str().unwrap().to_owned(),
                "f".repeat(64),
            )]),
            runtime.clone(),
            runtime.clone(),
        );
        options.protocol = runtime.clone();
        options
    };
    let core = AgentServer::create(build(data.clone())).await.unwrap();
    let first = core
        .create_session(
            "skills",
            "11111111-1111-4111-8111-111111111121",
            owner(),
            None,
        )
        .await
        .unwrap();
    let first_branch = first.configuration().await.unwrap()["branchId"]
        .as_str()
        .map(str::to_owned);
    first
        .configure(json!({"knowledge":["guide"]}), first_branch.clone())
        .await
        .unwrap();
    let first_input = first
        .submit(
            "skill-version-one",
            json!("use the skill"),
            InputOptions {
                branch_id: first_branch,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(first_input.wait().await.unwrap()["status"], "completed");
    std::fs::write(directory.join("guide/SKILL.md"), "SECOND_SKILL_BODY").unwrap();
    let second = core
        .create_session(
            "skills",
            "11111111-1111-4111-8111-111111111122",
            owner(),
            None,
        )
        .await
        .unwrap();
    let second_branch = second.configuration().await.unwrap()["branchId"]
        .as_str()
        .map(str::to_owned);
    second
        .configure(json!({"knowledge":["guide"]}), second_branch.clone())
        .await
        .unwrap();
    let second_input = second
        .submit(
            "skill-version-two",
            json!("use the skill"),
            InputOptions {
                branch_id: second_branch,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(second_input.wait().await.unwrap()["status"], "completed");
    let payloads = runtime.payloads.lock().unwrap();
    assert!(
        payloads[0]["messages"]
            .to_string()
            .contains("FIRST_SKILL_BODY")
    );
    assert!(
        payloads[1]["messages"]
            .to_string()
            .contains("SECOND_SKILL_BODY")
    );
    let count = payloads.len();
    drop(payloads);
    std::fs::remove_dir_all(&directory).unwrap();
    core.close().await.unwrap();
    let reopened = AgentServer::create(build(data.clone())).await.unwrap();
    let cold = reopened
        .open_session("skills", "11111111-1111-4111-8111-111111111121", owner())
        .await
        .unwrap();
    assert_eq!(
        cold.configuration().await.unwrap()["values"]["knowledge"],
        json!(["guide"])
    );
    let cold_metadata = cold.configuration().await.unwrap();
    cold.configure(
        json!({}),
        cold_metadata["branchId"].as_str().map(str::to_owned),
    )
    .await
    .unwrap();
    assert_eq!(cold.configuration().await.unwrap()["values"], json!({}));
    assert_eq!(
        cold.find_input("skill-version-one").await.unwrap().unwrap()["status"],
        "completed"
    );
    assert_eq!(runtime.payloads.lock().unwrap().len(), count);
    reopened.close().await.unwrap();
    let _ = std::fs::remove_dir_all(data);
    let _ = std::fs::remove_dir_all(directory);
}

struct WorkflowSelectionScript {
    payloads: Mutex<Vec<Value>>,
}
#[async_trait]
impl Protocol for WorkflowSelectionScript {
    async fn stream(&self, request: Value) -> Result<ModelStream> {
        self.payloads
            .lock()
            .unwrap()
            .push(request["payload"].clone());
        Ok(Box::pin(futures_util::stream::iter(vec![Ok(json!({
            "type":"result","text":"","stop":"tools",
            "toolCalls":[{"id":"p0","name":"end","arguments":"{\"answer\":\"done\"}"}]
        }))])))
    }
}
struct WorkflowSelectionHandler;
#[async_trait]
impl solaris_agent::Handler for WorkflowSelectionHandler {
    fn parse_input(&self, value: Value) -> Result<Value> {
        Ok(value)
    }
    async fn advance(&self, _: Value, ctx: WorkflowContext) -> Result<()> {
        let result = ctx.investigate("job", "worker", "material", None).await?;
        if result["status"] == "completed" {
            ctx.finish("done").await?;
        }
        Ok(())
    }
}

#[tokio::test]
async fn workflow_investigation_uses_frozen_input_configuration_not_business_payload() {
    let runtime = Arc::new(Runtime {
        payloads: Mutex::new(vec![]),
        deny_configure: AtomicBool::new(false),
        deny_selected_skill: AtomicBool::new(false),
        deny_old_model: AtomicBool::new(false),
    });
    let script = Arc::new(WorkflowSelectionScript {
        payloads: Mutex::new(vec![]),
    });
    let channel = define_workflow_channel(
        json!({
            "name":"flow","version":"1",
            "configurations":{"worker":{
                "model":"e/m","instructions":"WORKER_BASE","sampling":{"maxOutputTokens":256},"context":{"headroomTokens":0},
                "end":{"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"],"additionalProperties":false}
            }},
            "limits":{"timeoutMs":60000,"maxModelCalls":8,"maxToolCalls":8},
            "configuration":{
                "conversations":{
                    "worker":{
                        "instructions":{"picked":{"label":"Picked","value":"WORKER_SELECTED"},"other":{"label":"Other","value":"WORKER_OTHER"}},
                        "model":["e/m","e/alt"]
                    }
                }
            }
        }),
        Arc::new(WorkflowSelectionHandler),
    )
    .unwrap();
    let mut options = ServerOptions::new(
        folder(),
        vec![channel.clone()],
        vec![json!({"id":"e","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"test"},"models":[
            {"id":"m","wireModelId":"m-wire","contextTokens":32768,"maxOutputTokens":1024},
            {"id":"alt","wireModelId":"alt-wire","contextTokens":32768,"maxOutputTokens":4096}
        ]})],
        std::collections::HashMap::from([(
            channel.config["name"].as_str().unwrap().to_owned(),
            "a".repeat(64),
        )]),
        runtime.clone(),
        runtime.clone(),
    );
    options.protocol = script.clone();
    let core = AgentServer::create(options).await.unwrap();
    let session = core
        .create_session("flow", "11111111-1111-4111-8111-111111111130", owner(), None)
        .await
        .unwrap();
    let branch = session.configuration().await.unwrap()["branchId"]
        .as_str()
        .map(str::to_owned);
    session
        .configure(
            json!({"conversations":{"worker":{"instructions":"picked","model":"e/alt"}}}),
            branch.clone(),
        )
        .await
        .unwrap();
    let submission = session
        .submit(
            "frozen-selection",
            json!({"task":"report","configuration":{"conversations":{"worker":{"instructions":"other","model":"e/m"}}}}),
            InputOptions {
                branch_id: branch,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(submission.wait().await.unwrap()["status"], "completed");
    let payloads = script.payloads.lock().unwrap();
    assert_eq!(payloads.len(), 1);
    // The persisted input's frozen selection drives the investigation, and the
    // business payload's same-named `configuration` object is never a selection.
    assert_eq!(payloads[0]["model"], "alt-wire");
    let messages = payloads[0]["messages"].to_string();
    assert!(messages.contains("WORKER_SELECTED"));
    assert!(!messages.contains("WORKER_OTHER"));
    assert!(!messages.contains("WORKER_BASE"));
    core.close().await.unwrap();
}
