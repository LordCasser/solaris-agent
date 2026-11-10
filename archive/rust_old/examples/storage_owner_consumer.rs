use std::{
    io::{self, BufRead, Write},
    path::PathBuf,
    sync::Arc,
};

use async_trait::async_trait;
use serde_json::Value;
use solaris_agent::{AgentServer, Authorization, Authorizer, CredentialResolver, ServerOptions};

struct Access;
#[async_trait]
impl Authorizer for Access {
    async fn authorize(&self, _access: Value) -> Authorization {
        Authorization::Allowed
    }
}
#[async_trait]
impl CredentialResolver for Access {
    async fn resolve(&self, _principal: Value, _reference: &str) -> solaris_agent::Result<String> {
        Ok("consumer-key".into())
    }
}

#[tokio::main]
async fn main() {
    let path = PathBuf::from(std::env::args().nth(1).expect("data directory"));
    let access = Arc::new(Access);
    let options = ServerOptions::new(
        path,
        vec![],
        vec![],
        std::collections::HashMap::new(),
        access.clone(),
        access,
    );
    let server = match AgentServer::create(options).await {
        Ok(server) => server,
        Err(error) => {
            println!(
                "OWNER_ERROR:{}:{}",
                error.code,
                serde_json::to_string(&error.details).unwrap()
            );
            io::stdout().flush().unwrap();
            return;
        }
    };
    println!("OWNER_READY");
    io::stdout().flush().unwrap();
    let mut command = String::new();
    io::stdin().lock().read_line(&mut command).unwrap();
    if command.trim() == "close" {
        server.close().await.unwrap();
        println!("OWNER_CLOSED");
        io::stdout().flush().unwrap();
    }
}
