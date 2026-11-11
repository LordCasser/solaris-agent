//! P0 持久不变量回归:卷所有权生命周期、closed server、faulted journal、
//! 尾行修复与 session registry 归属。
//!
//! 七个 Python 场景(`python/tests/test_p0_regressions.py`)逐条对齐,外加三条
//! 覆盖 Rust 侧同等或更强的保证。语言差异处的适配:
//! - Python 的 `O_EXCL` 语义在 Rust 是 `File::try_lock`,并以 `close(mut self)`
//!   按值消费服务(关闭后没有 `create_session` 入口)取代运行期 `closed` 标志,
//!   于是卷所有权断言在"显式 close 之前"与"close 之后"两侧各做一次;Python 用
//!   `try/finally` 保证非 `ServiceError` 异常也释放卷锁,Rust 对应"panic 展开时
//!   锁随服务 drop 一并释放"。
//! - Python 的 `_FailingWrite` 句柄替身注入到 `Journal._handle`;Rust 的追加
//!   句柄是私有 trait 对象,因此故障注入放在 `src/storage/journal.rs` 的单元测试
//!   (同一不变量:`write_all`/`sync_all` 失败置 faulted、后续 append 拒
//!   `storage-failed`、坏写不占 seq 不提交记录)。
//!
//! 本文件自带替身与临时目录,与其他集成测试二进制互不共享代码。

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Decision, Error, GenerationChannel, ModelStream, Protocol, ReadOutput,
    ServerOptions, define_generation_channel,
};
use uuid::Uuid;

/// 主体 A:用例默认的可信归属。
const ALICE: [&str; 2] = ["test", "alice"];

fn provider() -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}],
    })
}

fn principal(id: &str) -> Value {
    json!({"namespace": ALICE[0], "id": id})
}

/// 可注入协议替身:记录发送次数,按配置产出正文。
struct FakeProtocol {
    calls: AtomicUsize,
    text: String,
}

impl FakeProtocol {
    fn new(text: &str) -> Self {
        Self {
            calls: AtomicUsize::new(0),
            text: text.into(),
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Protocol for FakeProtocol {
    async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let result = json!({"type": "result", "text": self.text, "stop": "stop"});
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

/// 把正文转大写的输出校验,等同 Python 用例的 read_output。
fn uppercase() -> ReadOutput {
    Arc::new(|text: &str, _content: &Value| Ok(json!({"text": text.to_uppercase()})))
}

fn channel(name: &str, instructions: &str) -> GenerationChannel {
    GenerationChannel {
        name: name.into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: instructions.into(),
        read_output: Some(uppercase()),
        ..Default::default()
    }
}

fn options(
    data_dir: &std::path::Path,
    channels: Vec<GenerationChannel>,
    protocol: Arc<FakeProtocol>,
) -> ServerOptions {
    ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: channels
            .into_iter()
            .map(|channel| define_generation_channel(channel).unwrap().into())
            .collect(),
        providers: vec![provider()],
        authorize: Arc::new(|_access: &Value| Decision::Allow),
        resolve_credential: Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into())),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    }
}

/// 标准单 channel(`gen`)装配;失败时原样返回装配错误,供卷锁场景断言。
fn assemble(data_dir: &std::path::Path, protocol: Arc<FakeProtocol>) -> Result<AgentServer, Error> {
    AgentServer::create(options(
        data_dir,
        vec![channel("gen", "Answer briefly.")],
        protocol,
    ))
}

fn assembled(data_dir: &std::path::Path, protocol: Arc<FakeProtocol>) -> AgentServer {
    assemble(data_dir, protocol).unwrap()
}

/// 同时暴露 `gen` 与 `gen2` 两个 channel 的装配。
fn two_channel_server(data_dir: &std::path::Path, protocol: Arc<FakeProtocol>) -> AgentServer {
    AgentServer::create(options(
        data_dir,
        vec![
            channel("gen", "Answer briefly."),
            channel("gen2", "Answer again."),
        ],
        protocol,
    ))
    .unwrap()
}

fn journal_path(data_dir: &std::path::Path, channel: &str, session_id: &str) -> std::path::PathBuf {
    data_dir.join(channel).join(format!("{session_id}.jsonl"))
}

fn line(record: &Value) -> String {
    format!("{record}\n")
}

/// 手工写入的一条 session 初始化批次。
fn session_line(session_id: &str, channel: &str, owner: Option<&Value>) -> String {
    let mut value = json!({
        "sessionId": session_id,
        "channel": channel,
        "kind": "generation",
        "createdAt": "2026-01-01T00:00:00Z",
    });
    if let Some(owner) = owner {
        value["owner"] = owner.clone();
    }
    line(&json!({"version": 1, "seq": 1, "changes": [{"id": "session", "value": value}]}))
}

/// 手工写入的一条 input 批次。
fn input_line(seq: u64, request_id: &str, value: Value) -> String {
    line(
        &json!({"version": 1, "seq": seq, "changes": [{"id": format!("input:{request_id}"), "value": value}]}),
    )
}

fn write_journal(path: &std::path::Path, text: &str) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

fn completed_record() -> Value {
    json!({
        "requestId": "r1",
        "content": "hello",
        "status": "completed",
        "output": {"text": "ANSWER"},
        "completedAt": "2026-01-01T00:00:02Z",
    })
}

/// 卷所有权:显式 close 之前第二个实例被拒绝,close 之后才可成为 owner。
///
/// Rust 的 `close` 按值消费服务,没有"引用还在但已关闭"的窗口,因此 Python
/// 用例中 GC 锚定的那一段在这里表现为:服务对象存活期间锁必然有效,只有显式
/// `close`(或 drop)才释放。
#[tokio::test]
async fn volume_ownership_holds_until_explicit_close() {
    let data_dir = tempfile::tempdir().unwrap();
    let first = assembled(data_dir.path(), Arc::new(FakeProtocol::new("answer")));
    let second = assemble(data_dir.path(), Arc::new(FakeProtocol::new("answer")));
    let Err(busy) = second else {
        panic!("the volume stays owned while the first server lives");
    };
    assert_eq!(busy.code, "volume-already-open");
    assert_eq!(busy.status, 409);

    first.close().await;
    let lock_file = data_dir.path().join(".solaris-agent.lock");
    assert!(
        lock_file.exists(),
        "ownership is the OS lock, the lock file itself stays"
    );
    let third = assembled(data_dir.path(), Arc::new(FakeProtocol::new("answer")));
    third.close().await;
}

/// 显式 close 之前,即使服务对象被 drop,卷所有权也只在 drop 时释放。
///
/// Python 用类级强引用锚定 owner 以对抗 GC;Rust 没有 GC,锚定点是所有权本身:
/// 服务的生存期就是锁的生存期,`drop` 与 `close` 都是 `File` 关闭,于是两者都由
/// 操作系统释放 `flock`。该用例证明"先 drop 后接管"不会遗留永不释放的锁。
#[tokio::test]
async fn dropped_server_releases_the_volume() {
    let data_dir = tempfile::tempdir().unwrap();
    let first = assembled(data_dir.path(), Arc::new(FakeProtocol::new("answer")));
    assert_eq!(
        assemble(data_dir.path(), Arc::new(FakeProtocol::new("answer")))
            .err()
            .map(|error| error.code),
        Some("volume-already-open".to_owned()),
        "the live server owns the volume"
    );
    drop(first);

    let second = assembled(data_dir.path(), Arc::new(FakeProtocol::new("answer")));
    second.close().await;
}

/// 卷所有权不依赖"正常返回才收尾":持有者 panic 时锁同样被释放。
///
/// Python 用 `try/finally` 保证非 `ServiceError` 异常也释放卷锁;Rust 由所有权
/// 达成同一效果——panic 展开会 drop 服务,`VolumeLock` 内的文件描述随之关闭,
/// `flock` 由操作系统释放。
#[tokio::test]
async fn panicking_owner_still_releases_the_volume() {
    let data_dir = tempfile::tempdir().unwrap();
    let path = data_dir.path().to_path_buf();
    let holder = tokio::spawn(async move {
        let _server = assembled(&path, Arc::new(FakeProtocol::new("answer")));
        assert_eq!(
            assemble(&path, Arc::new(FakeProtocol::new("answer")))
                .err()
                .map(|error| error.code),
            Some("volume-already-open".to_owned()),
            "the volume is owned at the moment the panic starts unwinding"
        );
        panic!("the owner dies while still holding the volume");
    });
    assert!(holder.await.is_err(), "the owning task unwinds");
    let recovered = assembled(data_dir.path(), Arc::new(FakeProtocol::new("answer")));
    recovered.close().await;
}

/// 关闭的服务不再接受 `create_session`:Rust 用类型系统保证(close 消费 self),
/// 这里断言消费之后原卷可被新实例接管并继续服务,不存在复用已关闭服务的入口。
#[tokio::test]
async fn closed_server_volume_is_only_reusable_by_a_new_instance() {
    let data_dir = tempfile::tempdir().unwrap();
    let first = assembled(data_dir.path(), Arc::new(FakeProtocol::new("answer")));
    let session_id = Uuid::new_v4().to_string();
    first
        .create_session("gen", &session_id, principal("alice"), None)
        .await
        .unwrap();
    first.close().await;

    let reopened = assembled(data_dir.path(), Arc::new(FakeProtocol::new("answer")));
    let restored = reopened
        .create_session("gen", &session_id, principal("alice"), None)
        .await
        .unwrap();
    assert_eq!(restored.view().unwrap()["status"], "open");
    reopened.close().await;
}

/// 关闭的 Journal 拒绝后续追加,日志字节不被改动。
///
/// faulted 分支(写失败后拒后续 append、坏写不占 seq)需要替换追加句柄,
/// 而句柄是 storage 私有的 trait 对象,因此该场景在
/// `src/storage/journal.rs::append_failure_faults_the_journal_without_consuming_a_seq`
/// 里用注入的失败句柄验证;此处只覆盖端到端可观察的 `session-closed` 侧邻。
#[tokio::test]
async fn closed_journal_never_extends_the_log() {
    let data_dir = tempfile::tempdir().unwrap();
    let server = assembled(data_dir.path(), Arc::new(FakeProtocol::new("answer")));
    let session_id = Uuid::new_v4().to_string();
    let session = server
        .create_session("gen", &session_id, principal("alice"), None)
        .await
        .unwrap();
    let path = journal_path(data_dir.path(), "gen", &session_id);

    let submission = session.submit("r1", "hello").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": {"text": "ANSWER"}})
    );
    let committed = std::fs::read_to_string(&path).unwrap();
    let rows: Vec<Value> = committed
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let seqs: Vec<u64> = rows
        .iter()
        .map(|row| row["seq"].as_u64().unwrap())
        .collect();
    let contiguous: Vec<u64> = (1..=rows.len() as u64).collect();
    assert_eq!(
        seqs, contiguous,
        "every committed batch advances the seq by one"
    );
    let last = &rows.last().unwrap()["changes"][0];
    assert_eq!(last["id"], "input:r1");
    assert_eq!(last["value"]["status"], "completed");

    server.close().await;
    assert_eq!(std::fs::read_to_string(&path).unwrap(), committed);
    let reopened = assembled(data_dir.path(), Arc::new(FakeProtocol::new("answer")));
    let restored = reopened
        .create_session("gen", &session_id, principal("alice"), None)
        .await
        .unwrap();
    assert_eq!(restored.view().unwrap()["status"], "completed");
    assert_eq!(
        restored.submit("r2", "again").unwrap_err().code,
        "input-limit"
    );
    assert_eq!(std::fs::read_to_string(&path).unwrap(), committed);
    reopened.close().await;
}

/// 已提交的尾批只缺 `\n`:补上终止符并按原批次发布,不重跑协议。
#[tokio::test]
async fn completed_tail_without_newline_is_repaired_and_kept() {
    let data_dir = tempfile::tempdir().unwrap();
    let session_id = Uuid::new_v4().to_string();
    let complete = session_line(&session_id, "gen", Some(&principal("alice")))
        + &input_line(2, "r1", completed_record());
    let path = journal_path(data_dir.path(), "gen", &session_id);
    write_journal(&path, complete.strip_suffix('\n').unwrap());

    let protocol = Arc::new(FakeProtocol::new("other"));
    let server = assembled(data_dir.path(), protocol.clone());
    let session = server
        .create_session("gen", &session_id, principal("alice"), None)
        .await
        .unwrap();
    let submission = session.submit("r1", "hello").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": {"text": "ANSWER"}})
    );
    assert_eq!(
        protocol.calls(),
        0,
        "the committed result is reused, not re-run"
    );

    let repaired = std::fs::read_to_string(&path).unwrap();
    assert_eq!(repaired, complete);
    assert!(repaired.ends_with('\n'));
    server.close().await;
}

/// registry 以 (channel, sessionId) 为键:同 ID 的两个 channel 是两个 session。
#[tokio::test]
async fn registry_is_channel_scoped() {
    let data_dir = tempfile::tempdir().unwrap();
    let server = two_channel_server(data_dir.path(), Arc::new(FakeProtocol::new("answer")));
    let session_id = Uuid::new_v4().to_string();

    let gen_session = server
        .create_session("gen", &session_id, principal("alice"), None)
        .await
        .unwrap();
    let other = server
        .create_session("gen2", &session_id, principal("alice"), None)
        .await
        .unwrap();
    assert!(!Arc::ptr_eq(&gen_session, &other));
    assert_eq!(other.view().unwrap()["channel"], "gen2");
    assert!(journal_path(data_dir.path(), "gen2", &session_id).exists());
    server.close().await;
}

/// 放错 channel 目录的日志(记录里的 channel 与请求不符)按损坏拒绝。
#[tokio::test]
async fn misplaced_channel_record_is_corrupt() {
    let data_dir = tempfile::tempdir().unwrap();
    let session_id = Uuid::new_v4().to_string();
    let path = journal_path(data_dir.path(), "gen2", &session_id);
    write_journal(
        &path,
        &session_line(&session_id, "gen", Some(&principal("alice"))),
    );

    let server = two_channel_server(data_dir.path(), Arc::new(FakeProtocol::new("answer")));
    let Err(error) = server
        .create_session("gen2", &session_id, principal("alice"), None)
        .await
    else {
        panic!("a journal logged under another channel is corruption");
    };
    assert_eq!(error.code, "corrupt-session");
    assert_eq!(error.status, 503);
    server.close().await;
}

/// 另一主体不能重开同一 session:热路径与冷路径都是 `forbidden` 403,
/// 且不泄露该 session 是否存在;原主体仍可取回原 session。
#[tokio::test]
async fn other_principal_cannot_reopen_a_session() {
    let data_dir = tempfile::tempdir().unwrap();
    let session_id = Uuid::new_v4().to_string();
    let server = assembled(data_dir.path(), Arc::new(FakeProtocol::new("answer")));
    server
        .create_session("gen", &session_id, principal("alice"), None)
        .await
        .unwrap();

    let hot = server
        .create_session("gen", &session_id, principal("bob"), None)
        .await
        .err()
        .expect("expected an error");
    assert_eq!(hot.code, "forbidden");
    assert_eq!(hot.status, 403);
    server.close().await;

    let reopened = assembled(data_dir.path(), Arc::new(FakeProtocol::new("answer")));
    let cold = reopened
        .create_session("gen", &session_id, principal("bob"), None)
        .await
        .err()
        .expect("expected an error");
    assert_eq!(cold.code, "forbidden");
    assert_eq!(cold.status, 403);
    let same = reopened
        .create_session("gen", &session_id, principal("alice"), None)
        .await
        .unwrap();
    assert_eq!(same.view().unwrap()["status"], "open");
    reopened.close().await;
}

/// 归属随第一批初始化记录一起持久化,不含内部诊断字段。
#[tokio::test]
async fn ownership_is_persisted_with_the_session_record() {
    let data_dir = tempfile::tempdir().unwrap();
    let session_id = Uuid::new_v4().to_string();
    let server = assembled(data_dir.path(), Arc::new(FakeProtocol::new("answer")));
    server
        .create_session("gen", &session_id, principal("alice"), None)
        .await
        .unwrap();

    let text = std::fs::read_to_string(journal_path(data_dir.path(), "gen", &session_id)).unwrap();
    let first: Value = serde_json::from_str(text.lines().next().unwrap()).unwrap();
    let record = &first["changes"][0]["value"];
    assert_eq!(record["owner"], principal("alice"));
    assert_eq!(record["channel"], "gen");
    assert_eq!(record["kind"], "generation");
    server.close().await;
}
