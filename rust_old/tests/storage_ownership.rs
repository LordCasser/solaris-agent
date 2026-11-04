use std::{
    io::{BufRead, BufReader, Write},
    path::{Path, PathBuf},
    process::{Child, ChildStdin, ChildStdout, Command, Stdio},
    sync::Arc,
};

use async_trait::async_trait;
use futures_util::stream;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorization, Authorizer, CredentialResolver, Handler, InputOptions, ModelStream,
    Protocol, Result, ServerOptions, define_generation_channel,
};
use tokio::sync::Notify;
use uuid::Uuid;

const OWNER: &str = r#"{"namespace":"volume-owner-test","id":"owner","scope":"local"}"#;
struct App;
#[async_trait]
impl Handler for App {}

const SESSION_ID: &str = "9d50a4e8-1293-4d2f-84e4-48a711a66447";

struct Access;
#[async_trait]
impl Authorizer for Access {
    async fn authorize(&self, _access: Value) -> Authorization {
        Authorization::Allowed
    }
}
#[async_trait]
impl CredentialResolver for Access {
    async fn resolve(&self, _principal: Value, _reference: &str) -> Result<String> {
        Ok("test-key".into())
    }
}

struct ProcessProtocol {
    wait: bool,
    started: Option<Arc<Notify>>,
}
#[async_trait]
impl Protocol for ProcessProtocol {
    async fn stream(&self, _request: Value) -> Result<ModelStream> {
        if self.wait {
            if let Some(started) = &self.started {
                started.notify_one();
            } else {
                println!("REQUEST_STARTED");
                std::io::stdout().flush().unwrap();
            }
            Ok(Box::pin(stream::pending()))
        } else {
            Ok(Box::pin(stream::iter(vec![Ok(
                json!({"type":"result","text":"recovered","stop":"stop"}),
            )])))
        }
    }
}

fn options(path: PathBuf, protocol: Arc<dyn Protocol>) -> ServerOptions {
    let channel = define_generation_channel(
        json!({"name":"text","version":"1","limits":{"maxAttempts":5},"generate":{"model":"provider/text","instructions":"Answer.","sampling":{"maxOutputTokens":32}}}),
        Arc::new(App),
    )
    .unwrap();
    let access = Arc::new(Access);
    let mut options = ServerOptions::new(
        path,
        vec![channel.clone()],
        vec![
            json!({"id":"provider","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"test-key"},"models":[{"id":"text","contextTokens":2048,"maxOutputTokens":64}]}),
        ],
        std::collections::HashMap::from([(
            channel.config["name"].as_str().unwrap().to_owned(),
            "b".repeat(64),
        )]),
        access.clone(),
        access,
    );
    options.protocol = protocol;
    options
}

fn process_protocol(wait: bool, started: Option<Arc<Notify>>) -> Arc<dyn Protocol> {
    Arc::new(ProcessProtocol { wait, started })
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap()
}

struct OwnerProcess {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}
impl OwnerProcess {
    fn read_marker(&mut self, marker: &str) -> String {
        let mut line = String::new();
        loop {
            line.clear();
            assert_ne!(
                self.stdout.read_line(&mut line).unwrap(),
                0,
                "child ended before {marker}"
            );
            if line.contains(marker) {
                return line.trim().to_owned();
            }
        }
    }

    fn close(mut self) {
        self.stdin.write_all(b"close\n").unwrap();
        self.stdin.flush().unwrap();
        self.read_marker("OWNER_CLOSED");
        assert!(self.child.wait().unwrap().success());
    }
}

fn spawn_owner(path: &Path, mode: &str) -> OwnerProcess {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "storage_owner_child_fixture", "--nocapture"])
        .env("SOLARIS_STORAGE_OWNER_PATH", path)
        .env("SOLARIS_STORAGE_OWNER_MODE", mode)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    OwnerProcess {
        stdin: child.stdin.take().unwrap(),
        stdout: BufReader::new(child.stdout.take().unwrap()),
        child,
    }
}

#[test]
fn storage_owner_child_fixture() {
    let Ok(path) = std::env::var("SOLARIS_STORAGE_OWNER_PATH") else {
        return;
    };
    let mode = std::env::var("SOLARIS_STORAGE_OWNER_MODE").unwrap();
    let rt = runtime();
    let server = match rt.block_on(AgentServer::create(options(
        PathBuf::from(path),
        process_protocol(mode == "recover", None),
    ))) {
        Ok(server) => server,
        Err(error) => {
            println!(
                "OWNER_ERROR:{}:{}",
                error.code,
                serde_json::to_string(&error.details).unwrap()
            );
            return;
        }
    };
    println!("OWNER_READY");
    std::io::stdout().flush().unwrap();
    if mode == "recover" {
        if let Err(error) = rt.block_on(server.recover()) {
            println!("RECOVER_ERROR:{}", error.code);
            return;
        }
    }
    let mut command = String::new();
    std::io::stdin().lock().read_line(&mut command).unwrap();
    if command.trim() == "close" {
        rt.block_on(server.close()).unwrap();
        println!("OWNER_CLOSED");
        std::io::stdout().flush().unwrap();
    }
}

#[test]
fn separate_processes_enforce_alias_independent_volume_and_close_ownership() {
    use std::os::unix::fs::symlink;

    let root = std::env::temp_dir().join(format!("solaris-owner-{}", Uuid::new_v4()));
    let alias = root.with_extension("alias");
    let other = root.with_extension("other");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(root.join("sentinel"), b"unchanged").unwrap();
    symlink(&root, &alias).unwrap();

    let owner = spawn_owner(&root, "hold");
    let mut owner = owner;
    owner.read_marker("OWNER_READY");

    let mut rejected = spawn_owner(&alias, "hold");
    let rejection = rejected.read_marker("OWNER_ERROR:");
    assert!(rejection.contains("volume-already-open"), "{rejection}");
    assert!(rejection.contains(r#"{"constraint":"storage-owner"}"#));
    assert!(rejected.child.wait().unwrap().success());
    assert_eq!(std::fs::read(root.join("sentinel")).unwrap(), b"unchanged");

    let mut independent = spawn_owner(&other, "hold");
    independent.read_marker("OWNER_READY");
    independent.close();
    owner.close();

    let mut after_close = spawn_owner(&alias, "hold");
    after_close.read_marker("OWNER_READY");
    after_close.close();

    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_file(alias);
    let _ = std::fs::remove_dir_all(other);
}

#[tokio::test]
async fn killed_owner_releases_lock_and_pending_work_requires_explicit_resume() {
    let path = std::env::temp_dir().join(format!("solaris-owner-recover-{}", Uuid::new_v4()));
    let started = Arc::new(Notify::new());
    let server = AgentServer::create(options(
        path.clone(),
        process_protocol(true, Some(started.clone())),
    ))
    .await
    .unwrap();
    let session = server
        .create_session(
            "text",
            SESSION_ID,
            serde_json::from_str(OWNER).unwrap(),
            None,
        )
        .await
        .unwrap();
    let submission = session
        .submit("original-work", json!("work"), InputOptions::default())
        .await
        .unwrap();
    started.notified().await;
    server.close().await.unwrap();
    drop(submission);

    let mut recovering = spawn_owner(&path, "recover");
    recovering.read_marker("OWNER_READY");
    recovering.read_marker("REQUEST_STARTED");
    recovering.child.kill().unwrap();
    let _ = recovering.child.wait().unwrap();

    let recovered_server =
        AgentServer::create(options(path.clone(), process_protocol(false, None)))
            .await
            .unwrap();
    let recovered = recovered_server
        .open_session("text", SESSION_ID, serde_json::from_str(OWNER).unwrap())
        .await
        .unwrap();
    recovered.resume().await.unwrap();
    let result = recovered.submission("original-work").wait().await.unwrap();
    assert_eq!(result["status"], "completed", "{result}");
    recovered_server.close().await.unwrap();
    let _ = std::fs::remove_dir_all(path);
}
