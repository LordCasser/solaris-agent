use async_trait::async_trait;
use futures_util::stream;
use serde_json::{Value, json};
use solaris_agent::*;
use std::{collections::HashMap, path::PathBuf, sync::{Arc, atomic::{AtomicUsize, Ordering}}};

struct Runtime { calls: AtomicUsize, tool_calls: AtomicUsize, arg: String }
#[async_trait]
impl Authorizer for Runtime { async fn authorize(&self, _: Value) -> Authorization { Authorization::Allowed } }
#[async_trait]
impl CredentialResolver for Runtime { async fn resolve(&self, _: Value, _: &str) -> Result<String> { Ok("fixture".into()) } }
#[async_trait]
impl Protocol for Runtime {
 async fn stream(&self, _: Value) -> Result<ModelStream> {
  let call = self.calls.fetch_add(1, Ordering::SeqCst);
  let event = if call == 0 { json!({"type":"result","text":"","stop":"tools","toolCalls":[{"id":"big-call","name":"big","arguments":self.arg}]}) } else { json!({"type":"result","text":"done","stop":"stop"}) };
  Ok(Box::pin(stream::iter(vec![Ok(event)])))
 }
}
#[async_trait]
impl ToolHandler for Runtime { async fn execute(&self, _: Value, _: ToolContext) -> Result<Value> { self.tool_calls.fetch_add(1, Ordering::SeqCst); Ok(json!({"data":"ok"})) } }
#[async_trait]
impl Handler for Runtime {}
#[tokio::main]
async fn main() {
 let arg_bytes: usize = std::env::args().nth(1).unwrap_or_else(||"490000".into()).parse().unwrap();
 let runtime = Arc::new(Runtime { calls: AtomicUsize::new(0), tool_calls: AtomicUsize::new(0), arg: serde_json::to_string(&json!({"blob":"x".repeat(arg_bytes)})).unwrap() });
 let tool = Tool::new(json!({"name":"big","description":"Accept blob","parameters":{"type":"object","properties":{"blob":{"type":"string"}},"required":["blob"],"additionalProperties":false},"sources":[]}), runtime.clone()).unwrap();
 let channel = define_interactive_channel(json!({"name":"chat","version":"1","tools":["big"],"conversation":{"model":"model/test","instructions":"Call big then answer","sampling":{"maxOutputTokens":200000}}}), runtime.clone()).unwrap();
 let mut options = ServerOptions::new(PathBuf::from(format!("/tmp/solaris-rust-tool-args-{}", uuid::Uuid::new_v4())), vec![channel.clone()], vec![json!({"id":"model","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"fixture"},"models":[{"id":"test","contextTokens":1000000,"maxOutputTokens":200000}]})], HashMap::from([("chat".to_owned(),"a".repeat(64))]), runtime.clone(), runtime.clone());
 options.registered_tools = vec![tool]; options.protocol = runtime.clone(); options.max_model_output_bytes = 1_000_000;
 let server = AgentServer::create(options).await.unwrap();
 let owner = json!({"namespace":"audit","id":"owner","scope":"test"});
 let session = server.create_session("chat", &uuid::Uuid::new_v4().to_string(), owner, None).await.unwrap();
 let branch_id = session.view().await.unwrap()["branch"]["branchId"].as_str().unwrap().to_owned();
 let submission = session.submit("r", json!("q".repeat(48000)), InputOptions { branch_id: Some(branch_id), ..Default::default() }).await.unwrap();
 let result = submission.wait().await.unwrap();
 println!("{}", json!({"argBytes":arg_bytes,"inputBytes":48000,"modelCalls":runtime.calls.load(Ordering::SeqCst),"toolCalls":runtime.tool_calls.load(Ordering::SeqCst),"result":result}));
 server.close().await.unwrap();
}
