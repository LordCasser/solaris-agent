use async_trait::async_trait;
use futures_util::stream;
use serde_json::{Value, json};
use solaris_agent::{AgentServer, Authorization, Authorizer, CredentialResolver, Handler, ModelStream, Protocol, Result, ServerOptions, define_generation_channel};
use std::{path::PathBuf, sync::Arc};
use tokio::sync::Notify;
struct App;
#[async_trait] impl Handler for App {}
#[async_trait] impl CredentialResolver for App { async fn resolve(&self, _: Value, _: &str) -> Result<String> { Ok("key".into()) } }
struct Gate { entered: Arc<Notify>, release: Arc<Notify>, enabled: bool }
#[async_trait] impl Authorizer for Gate {
 async fn authorize(&self, access: Value) -> Authorization {
   if self.enabled && access["action"]=="execute" && access["principal"]["id"]=="A" {
     self.entered.notify_one(); self.release.notified().await;
   }
   Authorization::Allowed
 }
}
#[async_trait] impl Protocol for App { async fn stream(&self, _: Value) -> Result<ModelStream> { Ok(Box::pin(stream::iter(vec![Ok(json!({"type":"result","text":"done","stop":"stop"}))]))) } }
fn options(path:PathBuf, auth:Arc<dyn Authorizer>)->ServerOptions {
 let channel=define_generation_channel(json!({"name":"text","version":"1","generate":{"model":"model/text","instructions":"Answer","sampling":{"maxOutputTokens":64}}}),Arc::new(App)).unwrap();
 let mut o=ServerOptions::new(path,vec![channel],vec![json!({"id":"model","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"text","contextTokens":8192,"maxOutputTokens":512}]})],std::collections::HashMap::from([("text".to_owned(),"a".repeat(64))]),auth,Arc::new(App)); o.protocol=Arc::new(App); o
}
#[tokio::main] async fn main() {
 let path=std::env::temp_dir().join(format!("solaris-recover-delete-{}",uuid::Uuid::new_v4())); std::fs::create_dir_all(&path).unwrap();
 let open=Arc::new(Gate{entered:Arc::new(Notify::new()),release:Arc::new(Notify::new()),enabled:false});
 let server=AgentServer::create(options(path.clone(),open)).await.unwrap();
 let owner_a=json!({"namespace":"x","id":"A","scope":"team"}); let owner_b=json!({"namespace":"x","id":"B","scope":"team"});
 let id_a="11111111-1111-4111-8111-111111111111"; let id_b="22222222-2222-4222-8222-222222222222";
 server.create_session("text",id_a,owner_a,None).await.unwrap();
 server.create_session("text",id_b,owner_b.clone(),None).await.unwrap(); server.close().await.unwrap();
 let entered=Arc::new(Notify::new()); let release=Arc::new(Notify::new());
 let recovering=AgentServer::create(options(path.clone(),Arc::new(Gate{entered:entered.clone(),release:release.clone(),enabled:true}))).await.unwrap();
 let worker_server=recovering.clone(); let task=tokio::spawn(async move {worker_server.recover().await});
 entered.notified().await;
 recovering.delete_session("text",id_b,owner_b).await.unwrap();
 release.notify_one();
 let first=task.await;
 let journal=path.join("text").join("sessions").join(id_b).join("main.jsonl");
 let first_exists=journal.exists(); let first_len=std::fs::metadata(&journal).map(|m|m.len()).ok();
 println!("first={}; deleted_session_journal_exists={first_exists}; deleted_session_journal_len={first_len:?}; path={}",if first.as_ref().is_ok_and(|r|r.is_err()){"returned-error"}else if first.as_ref().is_err_and(|e|e.is_panic()){"panic"}else{"other"},journal.display());
 let close=recovering.close().await;
 let second=AgentServer::create(options(path.clone(),Arc::new(Gate{entered:Arc::new(Notify::new()),release:Arc::new(Notify::new()),enabled:false}))).await.unwrap();
 let second_result=tokio::spawn({let second=second.clone();async move{second.recover().await}}).await;
 println!("close_first={}; second_cold_recover={}; journal_exists_after_second={}",if close.is_ok(){"ok"}else{"error"},if second_result.as_ref().is_ok_and(|r|r.is_err()){"returned-error"}else if second_result.as_ref().is_err_and(|e|e.is_panic()){"panic"}else{"other"},journal.exists());
 let _=second.close().await; let _=std::fs::remove_dir_all(path);
}
