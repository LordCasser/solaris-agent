//! 等待依赖:唤醒、join、完成就绪与等待环检测。
//!
//! 活动等待从原未完成 ToolCall 的派发事实和当前 turn 派生,不新增持久依赖
//! 账本;边是"谁在等谁":父 join 未收尾 child 是隐式边,已接纳且尚未持久结束的
//! observe(wait) 是一整组显式边。目标终态、空目标或当前可读消息都不是删边
//! 依据。该等待的配对回执提交后调用不再是 running,这组边随之消失,恢复
//! 不会把已结束调用的依赖建回来。调用方当前读得到的消息只决定这次调用能否
//! 返回,不参与构边。候选目标沿现有依赖可达调用方(含自身)即成环,返回
//! `wait-deadlock`,不挂起也不停止目标。

use std::collections::HashMap;

use serde_json::Value;
use tokio::sync::watch;

use super::{message, state};
use crate::core::conversation::delegation::state::Entry;
use crate::core::tool::evidence;
use crate::errors::{Error, Result};
use crate::session::{Session, Submission, Target};

/// 一次等待的结果:被唤醒后重读事实,或停止信号已生效。
pub(crate) enum Wake {
    Notified,
    Stopped,
}

/// 唤醒全部等待方;事实由各等待点醒来后重读。
pub(crate) fn notify(session: &Session) {
    session.notify_waiters();
}

/// 订阅等待唤醒;一次阻塞等待的整个事实复核循环共用一个订阅。
///
/// 订阅必须先于第一次事实检查:唤醒信号是单调计数,任何在其后发生的终态
/// 提交都会让 `changed()` 立即返回,完成与登记的竞争因此不丢失结果。
pub(crate) fn subscribe(session: &Session) -> watch::Receiver<u64> {
    session.wake_watch()
}

/// 等待下一次唤醒;期限到期按 `deadline` 失败,停止信号立即返回。
///
/// 唤醒只是通知:返回后调用方重新读取已提交事实。等待不占模型或外部
/// 工具许可,也不创建独立等待任务。
pub(crate) async fn wait(
    wake: &mut watch::Receiver<u64>,
    submission: &Submission,
    deadline: Option<&str>,
) -> Result<Wake> {
    let notified = wake.changed();
    tokio::pin!(notified);
    tokio::select! {
        changed = &mut notified => {
            if changed.is_err() {
                return Ok(Wake::Stopped);
            }
            Ok(Wake::Notified)
        }
        () = submission.cancelled() => Ok(Wake::Stopped),
        _ = expire(deadline) => Err(Error::deadline()),
    }
}

/// 期限计时;没有期限时永不到期。
async fn expire(deadline: Option<&str>) {
    match deadline {
        Some(deadline) => tokio::time::sleep(crate::util::remaining(deadline)).await,
        None => std::future::pending::<()>().await,
    }
}

/// 等待一个 turn 创建的全部 child 收尾;每次唤醒后重读事实。
pub(crate) async fn join_children(
    session: &Session,
    submission: &Submission,
    turn_id: &str,
    request_id: &str,
    deadline: Option<&str>,
) -> Result<()> {
    let mut wake = subscribe(session);
    loop {
        if !state::children_of(session, turn_id)
            .iter()
            .any(|key| working_child(session, key))
        {
            return Ok(());
        }
        let current_deadline = session.effective_tree_deadline(request_id);
        let active_deadline = current_deadline.as_deref().or(deadline);
        match wait(&mut wake, submission, active_deadline).await? {
            Wake::Notified => continue,
            // 停止批已按取消闭合 child;完成路径交给已收尾守卫空转。
            Wake::Stopped => return Ok(()),
        }
    }
}

/// 成功提交前的就绪检查:先判定已接纳消息,再 join 全部 child。
///
/// 完成门三态:仍可投递的消息按原规则推迟完成(消费返回 true);明确拒绝让这次
/// 完成以 `conversation-forbidden` 失败;授权不可确认以 `authorization-unavailable`
/// 停住,消息与恢复位置都保留。三者都不是把已接纳消息静默丢弃的成功。
///
/// 来源检查与 join 都会重入宿主,所以每次回到这条路径后都重读本次输入的期限:
/// 回调期间到期的完成按 `deadline` 失败,不成为一次迟到的成功。
///
/// join 期间新接纳的消息留给下一轮判定:消息消费返回 true 时调用方继续
/// 循环,完成由下一个模型轮次裁定。
pub(crate) async fn ready_to_finish(
    session: &Session,
    submission: &Submission,
    record: &Value,
    target: Target<'_>,
    turn_id: &str,
    qualification: Option<&dyn crate::core::execution::qualification::Qualification>,
) -> Result<bool> {
    // 每条待投递消息按它在接纳时冻结的来源检查接收方当前 read;空来源不问宿主。
    let gate = message::completion_pending(session, target, turn_id)?;
    // 来源检查重入宿主:回调期间到期时,期限先于这次成功候选(与停止决定同序)。
    let request_id = record["requestId"].as_str().unwrap_or_default();
    let current_deadline = session.effective_tree_deadline(request_id);
    if crate::util::expired(
        current_deadline
            .as_deref()
            .or_else(|| record["deadlineAt"].as_str()),
    ) {
        return Err(Error::deadline());
    }
    if message::consume_qualified(session, target, turn_id, qualification)? {
        return Ok(false);
    }
    // 来源检查重入宿主,期间新接纳的消息不在这次判定覆盖内:候选推迟,不绕过它。
    if !message::unjudged_pending(session, target, turn_id, &gate).is_empty() {
        return Ok(false);
    }
    if let Some(error) = gate_error(session, target, &gate) {
        return Err(error);
    }
    let deadline = record["deadlineAt"].as_str();
    join_children(session, submission, turn_id, request_id, deadline).await?;
    if message::consume_qualified(session, target, turn_id, qualification)? {
        return Ok(false);
    }
    // join 期间可能又有消息被接纳,消费也可能被新一轮裁决拒绝:成功后重读同一份
    // 事实,绝不让一条仍待投递或已被拒绝的消息随成功终态被静默丢下。
    let gate = message::completion_pending(session, target, turn_id)?;
    if !gate.consumable.is_empty()
        || !message::unjudged_pending(session, target, turn_id, &gate).is_empty()
    {
        return Ok(false);
    }
    match gate_error(session, target, &gate) {
        None => {
            // join 与最后一次来源检查都重入过宿主:到期同样先于这次成功候选。
            let final_deadline = session.effective_tree_deadline(request_id);
            if crate::util::expired(
                final_deadline
                    .as_deref()
                    .or_else(|| record["deadlineAt"].as_str()),
            ) {
                return Err(Error::deadline());
            }
            Ok(true)
        }
        Some(error) => Err(error),
    }
}

/// 完成门的非允许状态:拒绝优先于不可确认;两者都为空时继续完成。
fn gate_error(
    session: &Session,
    target: Target<'_>,
    gate: &message::CompletionGate,
) -> Option<Error> {
    message::completion_error(gate, &conversation_id_of(session, target))
}

/// 一条对话记录里的公开 conversationId;记录缺失时不写进诊断。
fn conversation_id_of(session: &Session, target: Target<'_>) -> String {
    let state = session.lock();
    state
        .conversation_of(target)
        .and_then(|conversation| conversation["conversationId"].as_str())
        .unwrap_or_default()
        .to_owned()
}

/// 当前依赖边:父 join 未收尾 child(隐式)+ 已接纳阻塞等待(显式)。
fn edges(session: &Session) -> Result<HashMap<String, Vec<String>>> {
    let mut edges: HashMap<String, Vec<String>> = HashMap::new();
    let index = state::conversations(session);
    for entry in &index {
        let Some(parent_key) = entry.parent.as_deref() else {
            continue;
        };
        let Some(parent) = index.iter().find(|item| item.key == parent_key) else {
            continue;
        };
        if state::working(entry) && state::working(parent) {
            edges
                .entry(parent.key.clone())
                .or_default()
                .push(entry.key.clone());
        }
    }
    for entry in &index {
        wait_edges(session, &index, &mut edges, entry)?;
    }
    Ok(edges)
}

/// 一条对话已接纳、尚未持久结束的 observe(wait) 贡献的整组显式边。
///
/// 调用还是 running 时,每个仍能解析到的目标都留一条边,包括已经离开 working
/// 的目标。目标状态可以再被写成 working,用它删边不是单调的。结束事实提交后
/// 这次调用不再被 `suspended_wait` 看见,边不会因为目标写回 working 而复活。
/// 调用方此刻读得到的消息不在这里看:那次 read 能被收回,用它删边会在收回后留下真环。
fn wait_edges(
    session: &Session,
    index: &[Entry],
    edges: &mut HashMap<String, Vec<String>>,
    entry: &Entry,
) -> Result<()> {
    let Some(turn_id) = entry.turn_id.as_deref() else {
        return Ok(());
    };
    let target = state::target_of(entry);
    let Some(call) = state::suspended_wait(session, target, turn_id) else {
        return Ok(());
    };
    // 超限原文只留下 argumentsRef。还原失败是会话损坏，不能把标记当成没有目标。
    let raw = evidence::restore_arguments(
        &session.artifacts_dir(),
        call["rawArguments"].as_str().unwrap_or_default(),
    )?;
    let Ok(arguments) = serde_json::from_str::<Value>(&raw) else {
        return Ok(());
    };
    let mut ids: Vec<String> = Vec::new();
    match arguments["conversationIds"].as_array() {
        Some(explicit) => {
            for identity in explicit {
                if let Some(text) = identity.as_str() {
                    ids.push(text.to_owned());
                }
            }
        }
        // 省略 ids:等自己的全部直接 child。
        None => {
            for key in state::children_of(session, turn_id) {
                if let Some(child) = session.lock().child(&key) {
                    ids.push(
                        child.conversation["conversationId"]
                            .as_str()
                            .unwrap_or_default()
                            .to_owned(),
                    );
                }
            }
        }
    }
    // 空列表没有可指向的目标。解析不到的 id 沿原口径跳过,不因此丢掉同组其余目标。
    for identity in ids {
        if let Some(target_entry) = state::find(index, &identity) {
            edges
                .entry(entry.key.clone())
                .or_default()
                .push(target_entry.key.clone());
        }
    }
    Ok(())
}

/// 第一个沿现有依赖可达调用方的候选目标;没有则为 None。
///
/// 不自己串行化接纳。`observe` 必须在同一次阻塞接纳临界区里调用它,并在
/// 离开临界区之前提交或拒绝;单独调用只反映调用瞬间的已提交事实。
pub(crate) fn deadlock_target(
    session: &Session,
    caller: &Entry,
    targets: &[Entry],
) -> Result<Option<Entry>> {
    let graph = edges(session)?;
    for target in targets {
        if reaches(&graph, &target.key, &caller.key) {
            return Ok(Some(target.clone()));
        }
    }
    Ok(None)
}

/// 依赖图上 start 是否可达 goal。
fn reaches(edges: &HashMap<String, Vec<String>>, start: &str, goal: &str) -> bool {
    let mut pending = vec![start.to_owned()];
    let mut seen = Vec::new();
    while let Some(node) = pending.pop() {
        if node == goal {
            return true;
        }
        if seen.contains(&node) {
            continue;
        }
        seen.push(node.clone());
        if let Some(next) = edges.get(&node) {
            pending.extend(next.iter().cloned());
        }
    }
    false
}

/// 一个 child 是否仍未收尾。
fn working_child(session: &Session, key: &str) -> bool {
    session
        .lock()
        .child(key)
        .is_some_and(|child| child.conversation["status"] == "working")
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use async_trait::async_trait;
    use serde_json::{Value, json};

    use super::edges;
    use crate::definitions::{GenerationChannel, define_generation_channel};
    use crate::llm::{ModelStream, Protocol};
    use crate::session::{CHILD_PREFIX, ChildState, Decision, Session, SessionParts, Submission};
    use crate::storage::Journal;

    struct Unused;

    #[async_trait]
    impl Protocol for Unused {
        async fn stream(&self, _: Value) -> Result<ModelStream, crate::errors::Error> {
            panic!("the wait graph does not dispatch")
        }
    }

    fn session() -> (tempfile::TempDir, Session) {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.jsonl");
        let channel = define_generation_channel(GenerationChannel {
            name: "gen".into(),
            version: "1".into(),
            model: "prov/text".into(),
            ..Default::default()
        })
        .unwrap()
        .into();
        let opened = Session::new(
            SessionParts {
                session_id: "wait-edge".into(),
                channel,
                journal: Journal::open(&path).unwrap(),
                available_hash: "h".into(),
                provider: Value::Null,
                model_entry: Value::Null,
                protocol: Some(Arc::new(Unused)),
                authorize: Arc::new(|_| Decision::Allow),
                resolve_credential: Arc::new(|_, _| Ok("secret".into())),
                principal: json!({}),
                registry: Arc::new(crate::core::tool::Registry::new()),
                tools: vec![],
                configurations: vec![],
                delegation: None,
            },
            "2026-01-01T00:00:00Z".into(),
        )
        .unwrap();
        (directory, opened)
    }

    fn child(id: &str, status: &str, messages: Vec<Value>) -> (String, ChildState) {
        let key = format!("{CHILD_PREFIX}turn:{id}");
        let conversation = json!({
            "key": key,
            "conversationId": id,
            "generation": 1,
            "status": status,
            "turnId": "turn",
            "requestId": "r1",
            "target": "probe",
            "parent": {"conversationKey": "root", "turnId": "turn"},
        });
        (
            key,
            ChildState {
                conversation,
                messages,
                submission: Arc::new(Submission::new(id.into())),
                task: None,
            },
        )
    }

    /// 已结束的等待不再贡献边,即使目标状态被写回 working。
    #[test]
    fn an_ended_wait_does_not_revive_when_its_target_returns_to_working() {
        let (_directory, session) = session();
        let (a_key, a) = child(
            "a",
            "working",
            vec![json!({
                "role": "assistant",
                "turnId": "turn",
                "toolCalls": [{
                    "name": "conversation_observe",
                    "callRef": "call-a",
                    "arguments": "{\"conversationIds\":[\"b\",\"c\"],\"wait\":true}"
                }]
            })],
        );
        let (b_key, b) = child("b", "working", Vec::new());
        let (c_key, c) = child("c", "completed", Vec::new());
        {
            let mut state = session.lock();
            state.calls.insert(
                "call-a".into(),
                json!({
                    "callRef": "call-a",
                    "name": "conversation_observe",
                    "status": "running",
                    "turnId": "turn",
                    "requestId": "r1",
                    "dispatchStarted": true,
                    "rawArguments": "{\"conversationIds\":[\"b\",\"c\"],\"wait\":true}",
                    "prepared": {"conversationIds": ["b", "c"], "wait": true}
                }),
            );
            state.children.insert(a_key.clone(), a);
            state.children.insert(b_key.clone(), b);
            state.children.insert(c_key.clone(), c);
        }
        let while_running = edges(&session).unwrap();
        let running_targets = while_running.get(&a_key).cloned().unwrap_or_default();
        assert!(
            running_targets.contains(&b_key) && running_targets.contains(&c_key),
            "a running wait keeps edges to resolved targets, including one that is already terminal: {while_running:?}"
        );

        session.lock().calls.get_mut("call-a").unwrap()["status"] = json!("succeeded");
        session
            .lock()
            .children
            .get_mut(&c_key)
            .unwrap()
            .conversation["status"] = json!("working");
        let revived = edges(&session).unwrap();
        assert!(
            revived.get(&a_key).is_none(),
            "call-a already ended; writing c back to working must not rebuild its edges: {revived:?}"
        );
    }
}
