//! 旧 requestId 重放的当前读取权回归（Tier 3）。
//!
//! 根合同 [timeline-branches](../../openspec/specs/timeline-branches/spec.md) 的
//! 「身份与实际消耗不回退」:在新分支重试旧 requestId 时,**当前读取权成立**才
//! 返回 A 的原记录。本文件用真实公开 `submit`/`submit_on_branch` 覆盖同一行为的
//! 四个断言组:
//!
//! ① 放行时全 session 幂等优先于 branch/content 校验——非法目标 branch 与不同
//!    正文都返回**同一个**原句柄,日志字节与协议调用次数不变;
//! ② `Deny` 是 `forbidden` 403、`Unknown` 是 `authorization-unavailable` 503,
//!    两者都零追加、不返回句柄、零模型调用(读取权先于任何放行);
//! ③ 授予时宿主回调重入 `session.view()`:询问宿主的这一刻 state 锁必须已释放,
//!    否则同一线程上的第二次加锁会卡住(以 `recv_timeout` 把卡死变成断言失败);
//! ④ 被拒的旧 ID 重放不占名额:同一 session 上的新 `b1` 随后照常接纳并完成。
//!
//! 语言差异:授权与幂等都在同步入口内完成,`Session` 是 `Arc`,故重入探针在
//! 独立线程里跑公开 `submit`,主线程只做有界等待。

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, Channel, Decision, Error, ModelStream, Protocol, ServerOptions,
    Session, Submission, define_interactive_channel,
};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(5);

#[derive(Default)]
struct Script {
    calls: AtomicUsize,
    responses: Mutex<Vec<Value>>,
}

impl Script {
    fn with_responses(responses: Vec<Value>) -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
            responses: Mutex::new(responses),
        })
    }
}

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, _: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let response = self.responses.lock().unwrap().remove(0);
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(response) },
        )))
    }
}

/// `read` 裁决可切换;布尔开关让下一次 `read` 询问从回调内部重入一个只读入口。
struct Policy {
    read: Mutex<Decision>,
    reads: AtomicUsize,
    reenter: AtomicBool,
    session: Mutex<Option<Arc<Session>>>,
    reentry: Mutex<Option<Result<Value, Error>>>,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            read: Mutex::new(Decision::Allow),
            reads: AtomicUsize::new(0),
            reenter: AtomicBool::new(false),
            session: Mutex::new(None),
            reentry: Mutex::new(None),
        }
    }
}

impl Policy {
    fn set(&self, decision: Decision) {
        *self.read.lock().unwrap() = decision;
    }

    fn reads(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }

    fn authorize(self: &Arc<Self>) -> Authorize {
        let policy = Arc::clone(self);
        Arc::new(move |access| {
            if access["action"] != "read" {
                return Decision::Allow;
            }
            policy.reads.fetch_add(1, Ordering::SeqCst);
            if policy.reenter.swap(false, Ordering::SeqCst) {
                let session = policy
                    .session
                    .lock()
                    .unwrap()
                    .clone()
                    .expect("the session slot is filled before any read");
                // 重入的是公开只读入口:它自己再问一次 `read`,而这一层的
                // `reenter` 已清空,所以只会正常返回。
                let observed = session.view();
                *policy.reentry.lock().unwrap() = Some(observed);
            }
            let decision = *policy.read.lock().unwrap();
            decision
        })
    }
}

fn result(text: &str) -> Value {
    json!({"type": "result", "text": text, "stop": "stop"})
}

fn server(path: &Path, protocol: Arc<Script>, authorize: Authorize) -> AgentServer {
    let channel: Channel = define_interactive_channel(solaris_agent::InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "chat".into(),
        ..Default::default()
    })
    .unwrap()
    .into();
    AgentServer::create(ServerOptions {
        data_dir: path.to_path_buf(),
        channels: vec![channel],
        mcp_sources: Vec::new(), registered_tools: Vec::new(),
        providers: vec![json!({"id": "prov", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"}, "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}]})],
        authorize,
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol),
    })
    .unwrap()
}

async fn open(owner: &AgentServer, id: &str) -> Arc<Session> {
    owner
        .create_session(
            "chat",
            id,
            json!({"namespace": "test", "id": "alice"}),
            None,
        )
        .await
        .unwrap()
}

async fn settled(submission: &Submission) -> Value {
    tokio::time::timeout(WAIT, submission.wait()).await.unwrap()
}

fn rows(path: &Path, id: &str) -> Vec<Value> {
    std::fs::read_to_string(path.join("chat").join(format!("{id}.jsonl")))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn records(rows: &[Value]) -> BTreeMap<String, Value> {
    let mut result = BTreeMap::new();
    for change in rows
        .iter()
        .flat_map(|row| row["changes"].as_array().unwrap())
    {
        result.insert(
            change["id"].as_str().unwrap().to_owned(),
            change["value"].clone(),
        );
    }
    result
}

#[tokio::test]
async fn replaying_an_admitted_request_id_requires_current_read_authority() {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let script = Script::with_responses(vec![result("A answer"), result("B answer")]);
    let policy = Arc::new(Policy::default());
    let owner = server(directory.path(), Arc::clone(&script), policy.authorize());
    let session = open(&owner, &id).await;
    *policy.session.lock().unwrap() = Some(Arc::clone(&session));

    let original = session.submit("a1", "A question").unwrap();
    assert_eq!(settled(&original).await["status"], "completed");
    let page = session.safe_points(None, None, None).unwrap();
    let branch_a = page["branch"]["branchId"].as_str().unwrap().to_owned();
    let point = page["items"].as_array().unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap();
    let receipt = session
        .rewind(
            "rewind-b",
            point,
            &branch_a,
            page["branch"]["head"].as_str().unwrap(),
        )
        .unwrap();
    let branch_b = receipt["branch"]["branchId"].as_str().unwrap().to_owned();
    assert_ne!(branch_a, branch_b);

    let before = rows(directory.path(), &id);
    let calls_before = script.calls.load(Ordering::SeqCst);

    // ① 放行:非法目标 branch 与不同正文都不再校验,同一原句柄原结果。
    let reads_before = policy.reads();
    let replay = session
        .submit_on_branch("a1", "a different retry body", "no-such-branch")
        .unwrap();
    assert!(Arc::ptr_eq(&original, &replay));
    assert_eq!(settled(&replay).await["status"], "completed");
    assert_eq!(policy.reads(), reads_before + 1);
    assert_eq!(rows(directory.path(), &id), before);
    assert_eq!(script.calls.load(Ordering::SeqCst), calls_before);

    let reads_before = policy.reads();
    let current = session.submit("a1", "another retry body").unwrap();
    assert!(Arc::ptr_eq(&original, &current));
    assert_eq!(policy.reads(), reads_before + 1);
    assert_eq!(rows(directory.path(), &id), before);
    assert_eq!(script.calls.load(Ordering::SeqCst), calls_before);

    // ② 撤权与无法确认:读取权先于返回句柄,零追加、零派发。
    policy.set(Decision::Deny);
    let denied = session
        .submit_on_branch("a1", "denied retry", &branch_a)
        .err()
        .expect("a denied read must not deliver the original submission");
    assert_eq!((denied.code.as_str(), denied.status), ("forbidden", 403));
    assert_eq!(rows(directory.path(), &id), before);
    assert_eq!(script.calls.load(Ordering::SeqCst), calls_before);

    policy.set(Decision::Unknown);
    let unknown = session.submit("a1", "unknown retry").err().unwrap();
    assert_eq!(
        (unknown.code.as_str(), unknown.status),
        ("authorization-unavailable", 503)
    );
    assert_eq!(rows(directory.path(), &id), before);
    assert_eq!(script.calls.load(Ordering::SeqCst), calls_before);

    // ③ 授予时宿主回调重入只读入口:询问宿主时 state 锁必须已释放。
    policy.set(Decision::Allow);
    policy.reenter.store(true, Ordering::SeqCst);
    let probing = Arc::clone(&session);
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = sender.send(probing.submit("a1", "reentrant retry"));
    });
    let probed = receiver
        .recv_timeout(WAIT)
        .expect("replayed admission must not hold the state lock across authorization")
        .unwrap();
    assert!(Arc::ptr_eq(&original, &probed));
    let observed = policy
        .reentry
        .lock()
        .unwrap()
        .take()
        .expect("the authorize callback re-entered a read entry");
    let observed = observed.unwrap();
    assert_eq!(observed["status"], "open");
    assert_eq!(observed["active"], false);
    assert_eq!(observed["branch"], receipt["branch"]);
    assert_eq!(rows(directory.path(), &id), before);
    assert_eq!(script.calls.load(Ordering::SeqCst), calls_before);

    // ④ 被拒的旧 ID 重放不占名额:新输入照常接纳、按自己的分支执行。
    policy.set(Decision::Allow);
    let on_b = session
        .submit_on_branch("b1", "B question", &branch_b)
        .unwrap();
    assert_eq!(settled(&on_b).await["status"], "completed");
    assert_eq!(
        records(&rows(directory.path(), &id))["input:b1"]["branchId"],
        branch_b
    );
    assert_eq!(script.calls.load(Ordering::SeqCst), calls_before + 1);
    owner.close().await;
}
