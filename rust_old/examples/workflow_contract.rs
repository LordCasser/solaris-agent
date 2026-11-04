//! Controlled cross-language contract adapter; uses only the public crate API.
use async_trait::async_trait;
use futures_util::stream;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorization, Authorizer, CredentialResolver, Error, Handler, ModelStream,
    Protocol, Result, ServerOptions, Tool, ToolContext, ToolFactsOptions, ToolHandler,
    WorkflowContext, define_workflow_channel,
};
use std::{
    io::Read,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};
struct Runtime {
    input: Value,
    models: AtomicUsize,
    tools: AtomicUsize,
    requests: Mutex<Vec<Value>>,
    reference: Mutex<Option<String>>,
    candidate: Mutex<Option<Value>>,
    call_ref: Mutex<Option<Value>>,
}
#[async_trait]
impl Authorizer for Runtime {
    async fn authorize(&self, a: Value) -> Authorization {
        if self.input["denyEnd"] == true && a["action"] == "tool" && a["tool"]["name"] == "end" {
            Authorization::Denied
        } else {
            Authorization::Allowed
        }
    }
}
#[async_trait]
impl CredentialResolver for Runtime {
    async fn resolve(&self, _: Value, _: &str) -> Result<String> {
        Ok("fixture".into())
    }
}
#[async_trait]
impl Protocol for Runtime {
    async fn stream(&self, r: Value) -> Result<ModelStream> {
        self.requests.lock().unwrap().push(r);
        let i = self.models.fetch_add(1, Ordering::SeqCst);
        let mut result = self.input["responses"][i].clone();
        if result.is_null() {
            return Err(Error::new("unexpected-model-call", 400));
        }
        result["type"] = json!("result");
        Ok(Box::pin(stream::iter(vec![Ok(result)])))
    }
}
#[async_trait]
impl ToolHandler for Runtime {
    async fn execute(&self, _: Value, _: ToolContext) -> Result<Value> {
        self.tools.fetch_add(1, Ordering::SeqCst);
        if self.input["toolThrows"] == true {
            return Err(Error::new("external-outcome-unknown", 400));
        }
        Ok(self.input["toolResult"].clone())
    }
}
#[async_trait]
impl Handler for Runtime {
    async fn advance(&self, _: Value, ctx: WorkflowContext) -> Result<()> {
        let r = ctx.investigate("step", "analyst", "material", None).await?;
        *self.reference.lock().unwrap() = r["ref"].as_str().map(str::to_owned);
        if r["status"] == "completed" {
            *self.candidate.lock().unwrap() = Some(r["candidate"]["value"].clone());
            *self.call_ref.lock().unwrap() = Some(r["callRef"].clone());
            ctx.finish(&r["candidate"]["value"].to_string()).await?;
        }
        Ok(())
    }
}
fn principal() -> Value {
    json!({"id":"fixture","namespace":"contract","scope":"test"})
}
async fn make(folder: PathBuf, rt: Arc<Runtime>) -> AgentServer {
    let mut role =
        json!({"model":"e/m","instructions":"Investigate","sampling":{"maxOutputTokens":256}});
    if !rt.input["endSchema"].is_null() {
        role["end"] = rt.input["endSchema"].clone();
    }
    let channel = define_workflow_channel(
        json!({"name":"flow","version":"1","tools":["lookup"],"configurations":{"analyst":role},"configuration":{"conversations":{"analyst":{"tools":["lookup"]}}},"limits":rt.input.get("limits").cloned().unwrap_or(json!({}))}),
        rt.clone(),
    )
    .unwrap();
    let tool=Tool::new(json!({"name":"lookup","description":"Lookup","parameters":{"type":"object","properties":{"query":{"type":"string"}},"required":["query"],"additionalProperties":false}}),rt.clone()).unwrap();
    let provider = json!({"id":"e","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"m","contextTokens":32768,"maxOutputTokens":1024}]});
    let mut opts = ServerOptions::new(
        folder,
        vec![channel.clone()],
        vec![provider],
        std::collections::HashMap::from([(
            channel.config["name"].as_str().unwrap().to_owned(),
            "a".repeat(64),
        )]),
        rt.clone(),
        rt.clone(),
    );
    opts.registered_tools = vec![tool];
    opts.protocol = rt;
    AgentServer::create(opts).await.unwrap()
}
#[tokio::main]
async fn main() {
    let mut text = String::new();
    std::io::stdin().read_to_string(&mut text).unwrap();
    let input: Value = serde_json::from_str(&text).unwrap();
    let rt = Arc::new(Runtime {
        input,
        models: AtomicUsize::new(0),
        tools: AtomicUsize::new(0),
        requests: Mutex::new(vec![]),
        reference: Mutex::new(None),
        candidate: Mutex::new(None),
        call_ref: Mutex::new(None),
    });
    let folder = std::env::temp_dir().join(format!("solaris-contract-{}", uuid::Uuid::new_v4()));
    let server = make(folder.clone(), rt.clone()).await;
    let sid = uuid::Uuid::new_v4().to_string();
    let session = server
        .create_session("flow", &sid, principal(), None)
        .await
        .unwrap();
    if let Some(tools) = rt.input.get("tools") {
        let branch_id = session
            .view()
            .await
            .ok()
            .and_then(|v| v["branch"]["branchId"].as_str().map(String::from));
        session
            .configure(
                json!({"conversations":{"analyst":{"tools":tools}}}),
                branch_id,
            )
            .await
            .unwrap();
    }
    let result = session
        .submit(
            "run",
            json!("work"),
            solaris_agent::InputOptions {
                branch_id: session
                    .view()
                    .await
                    .ok()
                    .and_then(|v| v["branch"]["branchId"].as_str().map(String::from)),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    let before = rt.models.load(Ordering::SeqCst);
    let reference = rt.reference.lock().unwrap().clone();
    let facts = if let Some(reference) = reference.as_deref() {
        Some(
            session
                .tool_facts(reference, ToolFactsOptions::new("run"))
                .await
                .unwrap(),
        )
    } else {
        None
    };
    let end_declared = {
        let requests = rt.requests.lock().unwrap();
        !requests.is_empty()
            && requests.iter().all(|r| {
                r["payload"]["tools"].as_array().is_some_and(|ts| {
                    ts.iter()
                        .any(|t| t["name"] == "end" && t["parameters"] == rt.input["endSchema"])
                }) && r["payload"]["messages"][0]["content"]
                    .as_str()
                    .is_some_and(|s| s.contains("calling end"))
            })
    };
    let candidate_matches = if let Some(facts) = facts.as_ref() {
        facts["items"].as_array().unwrap().iter().any(|f| {
            f["name"] == "end"
                && f["outcome"] == "succeeded"
                && Some(f["callRef"].clone()) == *rt.call_ref.lock().unwrap()
        })
    } else {
        false
    };
    server.close().await.unwrap();
    let reopened = make(folder.clone(), rt.clone()).await;
    let s = reopened
        .open_session("flow", &sid, principal())
        .await
        .unwrap();
    let stable = if let (Some(reference), Some(facts)) = (reference, facts.as_ref()) {
        let mut options = ToolFactsOptions::new("run");
        options.until_commit = facts["untilCommit"].as_u64();
        s.tool_facts(&reference, options).await.unwrap() == *facts
    } else {
        true
    };
    let fact_items=facts.as_ref().map(|f|f["items"].as_array().unwrap().iter().map(|f|json!({"name":f["name"],"outcome":f["outcome"],"code":f.get("code").unwrap_or(&Value::Null)})).collect::<Vec<_>>()).unwrap_or_default();
    let correction_histories = rt
        .requests
        .lock()
        .unwrap()
        .iter()
        .map(|r| {
            r["payload"]["messages"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|m| {
                    (m["role"] == "assistant"
                        && m["toolCalls"]
                            .as_array()
                            .is_none_or(|calls| calls.is_empty())
                        && m["content"]
                            .as_str()
                            .is_some_and(|text| !text.trim().is_empty()))
                        || (m["role"] == "system"
                            && m["content"]
                                .as_str()
                                .is_some_and(|text| text.starts_with("Runtime feedback:")))
                })
                .map(|m| json!({"role":m["role"],"content":m["content"]}))
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    let mut output = json!({"status":result["status"],"correctionHistories":correction_histories,"modelCalls":rt.models.load(Ordering::SeqCst),"toolExecutions":rt.tools.load(Ordering::SeqCst),"facts":fact_items,"endDeclared":end_declared,"candidateMatchesEnd":candidate_matches,"reopenStable":stable,"readModelCalls":rt.models.load(Ordering::SeqCst)-before});
    if result["status"] == "completed" {
        output["candidate"] = rt.candidate.lock().unwrap().clone().unwrap();
    } else {
        output["code"] = result["code"].clone();
    }
    reopened.close().await.unwrap();
    std::fs::remove_dir_all(folder).unwrap();
    println!("{output}");
}
