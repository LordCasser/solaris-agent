//! conversation_observe:有界快照与原调用的持久阻塞等待。

use std::sync::Arc;

use serde_json::{Value, json};

use super::state::{self, Entry};
use super::{message, receipts, wait_graph};
use crate::core::execution::qualification::Qualification;
use crate::core::tool::{arguments as tool_arguments, receipt};
use crate::errors::{Error, Result};
use crate::session::{Session, Submission, Target};

/// 一次阻塞等待的结局。
enum Outcome {
    /// 本等待所属 turn 已出现可投递消息;消息优先于目标终态。
    Message,
    /// 至少一个目标已终结;回执读取提交事实。
    Completed,
    /// 停止信号生效:不写回执,由停止批闭合未配对调用。
    Stopped,
}

/// 解析观测目标:显式 ids 或调用方的直接 child。
fn resolve_targets(
    session: &Session,
    caller: &Entry,
    turn_id: &str,
    prepared: &Value,
) -> Result<Vec<Entry>> {
    match prepared["conversationIds"].as_array() {
        None => {
            let children = state::children_of(session, turn_id);
            if children.len() > state::MAX_TARGETS {
                return Err(Error::new("observation-too-large", 400));
            }
            children.iter().map(|key| entry_of(session, key)).collect()
        }
        Some(ids) => {
            let valid = (1..=state::MAX_TARGETS).contains(&ids.len())
                && ids.iter().all(|identity| identity.is_string())
                && ids.iter().collect::<std::collections::HashSet<_>>().len() == ids.len();
            if !valid {
                return Err(Error::new("invalid-arguments", 400));
            }
            ids.iter()
                .map(|identity| {
                    state::require_same_tree(
                        session,
                        &caller.key,
                        identity.as_str().unwrap_or_default(),
                        true,
                    )
                })
                .collect()
        }
    }
}

/// 一次 conversation_observe 调用;停止信号生效时回执为 None。
///
/// wait=false 从已提交事实返回快照;wait=true 先看本等待所属 turn 当前可投递的
/// 消息,再看任一目标是否终结。两者都不成立时,先结算同一 session 里其他已接纳
/// 且已经能返回的等待(提交配对回执),再按最新事实做环检测,然后才持久挂起原
/// ToolCall:接纳即把调用落为 running,唤醒后重读事实,不靠内存 future。
pub(crate) async fn run(
    session: &Session,
    submission: &Submission,
    record: &Value,
    target: Target<'_>,
    call: &Value,
    turn: &str,
    prepared: &Value,
    qualification: Option<&dyn Qualification>,
) -> Result<Option<Value>> {
    let caller = caller_entry(session, target)?;
    let entries = resolve_targets(session, &caller, turn, prepared)?;
    if !prepared["wait"].as_bool().unwrap_or(false) {
        return Ok(Some(receipt_value(session, &entries, "snapshot")?));
    }
    if !message::consumable_pending(session, target, turn)?.is_empty() {
        return Ok(Some(receipt_value(session, &entries, "message")?));
    }
    if entries.is_empty() || entries.iter().any(|entry| !state::working(entry)) {
        return Ok(Some(receipt_value(session, &entries, "completed")?));
    }
    // 先写下已经能返回的等待的结束事实,再构图。省略边之后异步补回执会让
    // 目标状态写回 working 时把边复活。
    settle_ready_waits(session, qualification)?;
    if let Some(cycle) = wait_graph::deadlock_target(session, &caller, &entries) {
        return Err(Error::new("wait-deadlock", 400).with_details(json!({
            "constraint": "wait-cycle",
            "conversationId": caller.conversation_id,
            "targetConversationId": cycle.conversation_id,
        })));
    }
    if session.closing() || session.input_settled(&submission.request_id) {
        return Ok(None);
    }
    let deadline = record["deadlineAt"].as_str();
    if crate::util::expired(deadline) {
        return Err(Error::deadline());
    }
    // 只有实际挂起才持久接纳原调用；prepared 保留等待意图供冷恢复识别。
    receipt::open_running(
        session,
        call,
        record,
        turn,
        Some(prepared),
        None,
        qualification,
    )?;
    let reason = match await_targets(session, submission, target, turn, &entries, deadline).await? {
        Outcome::Message => "message",
        Outcome::Completed => "completed",
        Outcome::Stopped => return Ok(None),
    };
    Ok(Some(receipt_value(session, &entries, reason)?))
}

/// 每轮模型请求前:先恢复挂起的等待,再消费已接纳的内部消息。
pub(crate) async fn before_round(
    session: &Arc<Session>,
    submission: &Submission,
    record: &Value,
    target: Target<'_>,
    turn: &str,
    qualification: Option<&dyn Qualification>,
) -> Result<()> {
    if let Some(call_record) = state::suspended_wait(session, target, turn) {
        resume(
            session,
            submission,
            record,
            target,
            turn,
            &call_record,
            qualification,
        )
        .await?;
    }
    message::consume_qualified(session, target, turn, qualification)?;
    Ok(())
}

/// 恢复中断前已接纳的等待:接纳时已过环检测,这里只重读事实并补回执。
async fn resume(
    session: &Arc<Session>,
    submission: &Submission,
    record: &Value,
    target: Target<'_>,
    turn: &str,
    call_record: &Value,
    qualification: Option<&dyn Qualification>,
) -> Result<()> {
    let prepared = if call_record["prepared"].is_object() {
        call_record["prepared"].clone()
    } else {
        // 旧串行已接纳等待未保存 prepared，沿原 raw 参数续等。
        let spec = super::specs::spec_of("conversation_observe").expect("locked spec");
        let raw = call_record["rawArguments"].as_str().unwrap_or_default();
        tool_arguments::prepare(raw, &spec["parameters"], None)?
    };
    let caller = caller_entry(session, target)?;
    let entries = resolve_targets(session, &caller, turn, &prepared)?;
    let deadline = record["deadlineAt"].as_str();
    let reason = {
        let _activity = session.track_tool(call_record["callRef"].as_str().unwrap_or_default());
        match await_targets(session, submission, target, turn, &entries, deadline).await? {
            Outcome::Message => "message",
            Outcome::Completed => "completed",
            Outcome::Stopped => return Ok(()),
        }
    };
    let call = original_call(session, target, call_record)?;
    receipts::succeed(
        session,
        target,
        record,
        &call,
        turn,
        &prepared,
        &receipt_value(session, &entries, reason)?,
        None,
        &[],
        qualification,
    )?;
    receipt::close_unstarted_siblings(
        session,
        target,
        turn,
        record["requestId"].as_str().unwrap_or_default(),
        call["callRef"].as_str().unwrap_or_default(),
    )?;
    Ok(())
}

/// 挂起等待的复核循环:先看本次等待所属 turn 的可投递消息,再看目标终态。
///
/// `turn_id` 是等待所在对话自己的 turn,不是 `record` 点名的 turn:首次派发取
/// batch owner 的 turn,恢复取该对话自己的 turn,外部 input 记录里的主/父 turn
/// 不属于这次等待。两个事实都在进入等待前与每次唤醒后重读已提交记录,消息优先
/// 于 completed,即使目标同时终结;唤醒只要求重看一次,本身不携带事实。
async fn await_targets(
    session: &Session,
    submission: &Submission,
    target: Target<'_>,
    turn_id: &str,
    entries: &[Entry],
    deadline: Option<&str>,
) -> Result<Outcome> {
    let ids: Vec<String> = entries
        .iter()
        .map(|entry| entry.conversation_id.clone())
        .collect();
    let mut wake = wait_graph::subscribe(session);
    loop {
        if !message::consumable_pending(session, target, turn_id)?.is_empty() {
            return Ok(Outcome::Message);
        }
        if ids.iter().any(|identity| settled(session, identity)) {
            return Ok(Outcome::Completed);
        }
        match wait_graph::wait(&mut wake, submission, deadline).await? {
            wait_graph::Wake::Notified => continue,
            wait_graph::Wake::Stopped => return Ok(Outcome::Stopped),
        }
    }
}

/// 接纳新的阻塞等待之前,结算同一 session 里已经能返回的既有等待。
///
/// 每个等待的配对回执在构图前同步提交。授权、停止、期限或原执行资格使结束
/// 事实写不下去时,这次等待保持 running,继续贡献依赖边。
fn settle_ready_waits(session: &Session, qualification: Option<&dyn Qualification>) -> Result<()> {
    let keys: Vec<String> = state::conversations(session)
        .into_iter()
        .map(|entry| entry.key)
        .collect();
    for key in keys {
        settle_one(session, &key, qualification)?;
    }
    Ok(())
}

/// 结算一条对话上已接纳且返回条件成立的等待;没有这样的等待则什么都不写。
fn settle_one(
    session: &Session,
    key: &str,
    qualification: Option<&dyn Qualification>,
) -> Result<()> {
    let Some(entry) = entry_by_key(session, key) else {
        return Ok(());
    };
    let Some(turn) = entry.turn_id.clone() else {
        return Ok(());
    };
    let Some(call) = state::suspended_wait(session, state::target_of(&entry), &turn) else {
        return Ok(());
    };
    if !can_finish(session, &entry)? {
        return Ok(());
    }
    let Some(prepared) = prepared_of(&call)? else {
        return Ok(());
    };
    let Some(mut reason) = release_reason(session, &entry, &turn, &prepared)? else {
        return Ok(());
    };
    let model_call = match original_call(session, state::target_of(&entry), &call) {
        Ok(model_call) => model_call,
        Err(error) if keeps_edge(&error) => return Ok(()),
        Err(error) => return Err(error),
    };
    // 回执构建会重入宿主。提交前再看一次返回条件:读授权已经收回,或目标
    // 不再满足 wait-any 时,不能把还没写完的等待当成已经结束。
    for _ in 0..3 {
        let Some(entry) = entry_by_key(session, key) else {
            return Ok(());
        };
        if !can_finish(session, &entry)?
            || state::suspended_wait(session, state::target_of(&entry), &turn).is_none()
        {
            return Ok(());
        }
        let Some(targets) = settled_targets(session, &entry, &turn, &prepared)? else {
            return Ok(());
        };
        let value = match receipt_value(session, &targets, reason) {
            Ok(value) => value,
            Err(error) if keeps_edge(&error) => return Ok(()),
            Err(error) => return Err(error),
        };
        let Some(entry) = entry_by_key(session, key) else {
            return Ok(());
        };
        if !can_finish(session, &entry)? {
            return Ok(());
        }
        let Some(again) = release_reason(session, &entry, &turn, &prepared)? else {
            return Ok(());
        };
        if again != reason {
            reason = again;
            continue;
        }
        if state::suspended_wait(session, state::target_of(&entry), &turn).is_none() {
            return Ok(());
        }
        let Some((_, input)) = owner_input(session, &entry)? else {
            return Ok(());
        };
        receipts::succeed(
            session,
            state::target_of(&entry),
            &input,
            &model_call,
            &turn,
            &prepared,
            &value,
            None,
            &[],
            qualification,
        )?;
        // 兄弟占位仍由这条等待自己的 resume 收束。这里只提交结束事实；
        // 提前闭合会把还在同一批里、尚未派发的调用写成 result-unknown。
        wait_graph::notify(session);
        return Ok(());
    }
    Ok(())
}

/// 这条等待现在能不能写完成回执。停止、期限和已经离开 working 的对话都不能。
fn can_finish(session: &Session, entry: &Entry) -> Result<bool> {
    if session.closing() || !state::working(entry) {
        return Ok(false);
    }
    let Some((request_id, input)) = owner_input(session, entry)? else {
        return Ok(false);
    };
    if session.input_settled(&request_id) {
        return Ok(false);
    }
    Ok(!crate::util::expired(input["deadlineAt"].as_str()))
}

/// 等待所属输入:没有可核对的期限与停止事实时不结算。
fn owner_input(session: &Session, entry: &Entry) -> Result<Option<(String, Value)>> {
    let state = session.lock();
    let Some(conversation) = state.conversation_of(state::target_of(entry)) else {
        return Ok(None);
    };
    let Some(request_id) = conversation["requestId"].as_str() else {
        return Ok(None);
    };
    let request_id = request_id.to_owned();
    Ok(state
        .input(&request_id)
        .cloned()
        .map(|input| (request_id, input)))
}

/// 已保存的 prepared;旧串行记录才回退到原参数。形状不成立则不结算。
fn prepared_of(call: &Value) -> Result<Option<Value>> {
    if call["prepared"]["wait"].as_bool() == Some(true) {
        return Ok(Some(call["prepared"].clone()));
    }
    let spec = super::specs::spec_of("conversation_observe").expect("locked spec");
    let raw = call["rawArguments"].as_str().unwrap_or_default();
    match tool_arguments::prepare(raw, &spec["parameters"], None) {
        Ok(prepared) if prepared["wait"].as_bool() == Some(true) => Ok(Some(prepared)),
        Ok(_) => Ok(None),
        Err(error) if keeps_edge(&error) => Ok(None),
        Err(error) => Err(error),
    }
}

/// 消息优先于目标终态。消息读无法确认时不当作可投递,终态仍可单独成立。
fn release_reason(
    session: &Session,
    entry: &Entry,
    turn: &str,
    prepared: &Value,
) -> Result<Option<&'static str>> {
    let deliverable = match message::consumable_pending(session, state::target_of(entry), turn) {
        Ok(pending) => !pending.is_empty(),
        Err(error) if keeps_edge(&error) => false,
        Err(error) => return Err(error),
    };
    if deliverable {
        return Ok(Some("message"));
    }
    let Some(targets) = settled_targets(session, entry, turn, prepared)? else {
        return Ok(None);
    };
    if targets.is_empty() || targets.iter().any(|target| !state::working(target)) {
        Ok(Some("completed"))
    } else {
        Ok(None)
    }
}

/// 这次等待当前解析到的目标;目标不再可读时无法确认返回条件。
fn settled_targets(
    session: &Session,
    entry: &Entry,
    turn: &str,
    prepared: &Value,
) -> Result<Option<Vec<Entry>>> {
    match resolve_targets(session, entry, turn, prepared) {
        Ok(targets) => Ok(Some(targets)),
        Err(error) if keeps_edge(&error) => Ok(None),
        Err(error) => Err(error),
    }
}

/// 这些失败表示结束事实写不下去,等待仍占边;存储和会话损坏继续上抛。
fn keeps_edge(error: &Error) -> bool {
    matches!(
        error.code.as_str(),
        "authorization-unavailable"
            | "forbidden"
            | "conversation-forbidden"
            | "invalid-arguments"
            | "observation-too-large"
    )
}

fn entry_by_key(session: &Session, key: &str) -> Option<Entry> {
    state::conversations(session)
        .into_iter()
        .find(|entry| entry.key == key)
}

/// 一个 conversationId 当前是否已离开 working。
fn settled(session: &Session, conversation_id: &str) -> bool {
    let entries = state::conversations(session);
    state::find(&entries, conversation_id).is_none_or(|entry| !state::working(entry))
}

/// 有界摘要回执:等待结果读取提交事实,不是等待时刻的缓存。
fn receipt_value(session: &Session, entries: &[Entry], reason: &str) -> Result<Value> {
    let index = state::conversations(session);
    let items: Vec<Value> = entries
        .iter()
        .map(|entry| match state::find(&index, &entry.conversation_id) {
            Some(current) => state::summary(session, current),
            None => state::summary(session, entry),
        })
        .collect::<Result<_>>()?;
    Ok(json!({"items": items, "reason": reason}))
}

/// 调用方自己的索引条目。
fn caller_entry(session: &Session, target: Target<'_>) -> Result<Entry> {
    let key = target.record_id();
    state::conversations(session)
        .into_iter()
        .find(|entry| entry.key == key)
        .ok_or_else(|| Error::new("corrupt-session", 503))
}

/// 按记录 id 取一条索引条目。
fn entry_of(session: &Session, key: &str) -> Result<Entry> {
    state::conversations(session)
        .into_iter()
        .find(|entry| entry.key == key)
        .ok_or_else(|| Error::new("corrupt-session", 503))
}

/// 从历史找回已接纳调用的原始模型事实(id 用于配对回执)。
fn original_call(session: &Session, target: Target<'_>, call_record: &Value) -> Result<Value> {
    let call_ref = call_record["callRef"].as_str().unwrap_or_default();
    for message in session.history_of(target)? {
        for call in message["toolCalls"].as_array().into_iter().flatten() {
            if call["callRef"].as_str() == Some(call_ref) {
                return Ok(call.clone());
            }
        }
    }
    Err(Error::new("corrupt-session", 503))
}
