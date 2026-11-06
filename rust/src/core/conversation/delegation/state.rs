//! 委派状态的会话侧视图:对话索引、有界摘要、同树归属与挂起等待。

use serde_json::{Value, json};

use crate::core::conversation::RECORD_KEY;
use crate::errors::{Error, Result};
use crate::records::checkpoint;
use crate::session::{CHILD_PREFIX, INBOX_PREFIX, Session, SessionState, Target};

/// child 记录的合法状态词汇。
pub(crate) const CHILD_STATUSES: [&str; 4] = ["working", "completed", "failed", "cancelled"];
/// observe 不带显式 ids 时的目标数上限;超过拒绝,不静默截断。
pub(crate) const MAX_TARGETS: usize = 100;

/// 一条 child 对话记录的日志 id:`conversation:child:<父turn>:<稳定key>`。
pub(crate) fn child_key(turn_id: &str, delegation_key: &str) -> String {
    format!("{CHILD_PREFIX}{turn_id}:{delegation_key}")
}

/// 一条收件箱消息的日志 id;callRef 即稳定消息身份。
pub(crate) fn inbox_key(message_id: &str) -> String {
    format!("{INBOX_PREFIX}{message_id}")
}

/// 索引里的一条对话:归属树遍历、摘要与等待图只用这些有界事实。
#[derive(Clone)]
pub(crate) struct Entry {
    /// 对话记录在日志里的变更 id。
    pub key: String,
    pub conversation_id: String,
    pub generation: u64,
    pub status: String,
    /// 当前绑定的 turn;空闲主对话没有。
    pub turn_id: Option<String>,
    /// 父对话记录 id;主 conversation 是树的根。
    pub parent: Option<String>,
}

/// 是否仍在工作:等待与 join 只关心未收尾的对话。
pub(crate) fn working(entry: &Entry) -> bool {
    entry.status == "working"
}

/// 一个 session 的委派树:根(interactive 的主 conversation 或流程 kind 的
/// 各条调查)加全部委派 child,按键有序。
///
/// 调查是第 0 代根:它的 child 以调查记录 id 为父,调用方在树内按同一套同树
/// 规则解析目标。interactive 没有调查,流程 session 没有主 conversation。
pub(crate) fn conversations(session: &Session) -> Vec<Entry> {
    let state = session.lock();
    let mut entries = if state.interactive() {
        vec![main_entry(&state)]
    } else {
        investigation_entries(&state)
    };
    let mut keys: Vec<&String> = state.children.keys().collect();
    keys.sort_unstable();
    for key in keys {
        let child = &state.children[key];
        entries.push(Entry {
            key: key.clone(),
            conversation_id: child.conversation["conversationId"]
                .as_str()
                .unwrap_or_default()
                .to_owned(),
            generation: child.conversation["generation"]
                .as_u64()
                .unwrap_or_default(),
            status: child.conversation["status"]
                .as_str()
                .unwrap_or("working")
                .to_owned(),
            turn_id: child.conversation["turnId"].as_str().map(str::to_owned),
            parent: child.conversation["parent"]["conversationKey"]
                .as_str()
                .map(str::to_owned),
        });
    }
    entries
}

/// 主 conversation 的索引条目:第 0 代,树的根。
fn main_entry(state: &SessionState) -> Entry {
    let turn_id = state
        .active
        .as_ref()
        .and_then(|request_id| state.input(request_id))
        .and_then(|record| record["turnId"].as_str().map(str::to_owned));
    let conversation_id = state
        .conversation
        .as_ref()
        .and_then(|record| record["conversationId"].as_str())
        .unwrap_or_default()
        .to_owned();
    Entry {
        key: RECORD_KEY.to_owned(),
        conversation_id,
        generation: 0,
        status: main_status(state),
        turn_id,
        parent: None,
    }
}

/// 主对话状态:活动 turn 即 working,否则最近一个终态输入的结果。
fn main_status(state: &SessionState) -> String {
    for request_id in state.order.iter().rev() {
        if let Some(record) = state.input(request_id) {
            let status = record["status"].as_str().unwrap_or_default();
            if crate::session::TERMINAL.contains(&status) {
                return status.to_owned();
            }
        }
    }
    "working".to_owned()
}

/// 本 session 登记过的调查:第 0 代,各自是一棵委派树的根,按键有序。
///
/// 状态以检查点为权威来源(它记录每条调查的终态),对话记录取自日志,因此
/// 已收尾的调查条目仍在索引里:重放时 working child 的父级必须能被找到。
fn investigation_entries(state: &SessionState) -> Vec<Entry> {
    let entries = state
        .checkpoint
        .as_ref()
        .and_then(|workflow| workflow["investigations"].as_object());
    let mut indexed: Vec<Entry> = entries
        .into_iter()
        .flatten()
        .filter_map(|(_, entry)| {
            let record_id = entry["conversationKey"].as_str()?;
            // 活动调查在投影里,已收尾的只在日志里(收养只重建活动调查)。
            let conversation = state
                .investigation(record_id)
                .map(|held| &held.conversation)
                .or_else(|| state.journal.records().get(record_id))?;
            Some(Entry {
                key: record_id.to_owned(),
                conversation_id: conversation["conversationId"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
                generation: 0,
                status: shown_status(entry),
                turn_id: conversation["turnId"].as_str().map(str::to_owned),
                parent: None,
            })
        })
        .collect();
    indexed.sort_by(|left, right| left.key.cmp(&right.key));
    indexed
}

/// 一条调查条目在委派树里的状态:仍 `active` 即 `working`。
///
/// 条目只有 active/completed/failed 三个词;因取消而失败的调查显示
/// `cancelled`,与 child 的终态词一致。
fn shown_status(entry: &Value) -> String {
    match entry["status"].as_str().unwrap_or("active") {
        "active" => "working".to_owned(),
        "failed" if entry["code"] == "cancelled" => "cancelled".to_owned(),
        status => status.to_owned(),
    }
}

/// 按 conversationId 找索引条目。
pub(crate) fn find<'a>(entries: &'a [Entry], conversation_id: &str) -> Option<&'a Entry> {
    entries
        .iter()
        .find(|entry| entry.conversation_id == conversation_id)
}

/// 一个 turn 创建的全部直接 child(按键有序,键含稳定 key)。
pub(crate) fn children_of(session: &Session, turn_id: &str) -> Vec<String> {
    children_of_by_state(&session.lock(), turn_id)
}

/// 同上,但在已持有状态锁的临界区内使用。
pub(crate) fn children_of_by_state(state: &SessionState, turn_id: &str) -> Vec<String> {
    let mut keys: Vec<String> = state
        .children
        .iter()
        .filter(|(_, child)| child.conversation["parent"]["turnId"].as_str() == Some(turn_id))
        .map(|(key, _)| key.clone())
        .collect();
    keys.sort_unstable();
    keys
}

/// 沿父链接取一条对话的树根。
fn root_key<'a>(entries: &'a [Entry], mut entry: &'a Entry) -> Result<&'a str> {
    let corrupt = || Error::new("corrupt-session", 503);
    while let Some(parent) = entry.parent.as_deref() {
        entry = entries
            .iter()
            .find(|item| item.key == parent)
            .ok_or_else(corrupt)?;
    }
    Ok(&entry.key)
}

/// 在调用方自己的归属树内解析一个可观测目标。
///
/// 目标不存在、指向自身但调用不允许自引用、或与调用方不同根,都是
/// `conversation-forbidden`:不生成等待,也不泄露目标状态。
pub(crate) fn require_same_tree(
    session: &Session,
    caller_key: &str,
    conversation_id: &str,
    allow_self: bool,
) -> Result<Entry> {
    let forbidden = || Error::new("conversation-forbidden", 403);
    let entries = conversations(session);
    let caller = entries
        .iter()
        .find(|entry| entry.key == caller_key)
        .ok_or_else(forbidden)?;
    let target = find(&entries, conversation_id).ok_or_else(forbidden)?;
    crate::session::history::require_target(session, &caller.key)?;
    crate::session::history::require_target(session, &target.key)?;
    if caller.key == target.key {
        if allow_self {
            return Ok(target.clone());
        }
        return Err(forbidden());
    }
    if root_key(&entries, target)? != root_key(&entries, caller)? {
        return Err(forbidden());
    }
    Ok(target.clone())
}

/// 一条对话的有界活动摘要;不返回历史或调查正文。
pub(crate) fn summary(session: &Session, entry: &Entry) -> Result<Value> {
    let target = target_of(entry);
    let messages = session.history_of(target)?;
    Ok(json!({
        "conversationId": entry.conversation_id,
        "generation": entry.generation,
        "status": entry.status,
        "activity": activity(entry, &messages),
        "modelCalls": messages.iter().filter(|message| message["role"] == "assistant").count(),
        "toolCalls": messages.iter().filter(|message| message["role"] == "tool").count(),
    }))
}

/// 对话此刻在做什么:工具批、模型采样或已终态。
fn activity(entry: &Entry, messages: &[Value]) -> String {
    if !working(entry) {
        return entry.status.clone();
    }
    let receipted = |call_ref: &str| {
        messages
            .iter()
            .any(|message| message["role"] == "tool" && message["callRef"] == call_ref)
    };
    for message in messages.iter().rev() {
        if message["role"] != "assistant"
            || message["toolCalls"]
                .as_array()
                .is_none_or(|calls| calls.is_empty())
        {
            continue;
        }
        let open = message["toolCalls"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|call| !receipted(call["callRef"].as_str().unwrap_or_default()));
        return if open { "tool" } else { "model" }.to_owned();
    }
    "model".to_owned()
}

/// 一条索引条目对应的消息目标:child 与调查各按自己的记录 id,主对话是 Main。
pub(crate) fn target_of(entry: &Entry) -> Target<'_> {
    if entry.key.starts_with(CHILD_PREFIX) {
        Target::Child(&entry.key)
    } else if entry.key.starts_with(checkpoint::INVESTIGATION_PREFIX) {
        Target::Investigation(&entry.key)
    } else {
        Target::Main
    }
}

/// 一条对话尾部的已接纳 observe(wait) 调用记录,若仍在挂起。
///
/// 最后一条带 toolCalls 的 assistant 消息里，prepared 明示 wait=true 且已接纳的
/// running observe 才是等待位置；旧串行无派发标记、无 prepared 的接纳事实保留原语义。
pub(crate) fn suspended_wait(
    session: &Session,
    target: Target<'_>,
    turn_id: &str,
) -> Option<Value> {
    let state = session.lock();
    let messages = state.messages_of(target);
    let mut last = None;
    for message in messages.iter().rev() {
        if message["turnId"].as_str() != Some(turn_id) || message["role"] != "assistant" {
            continue;
        }
        if message["toolCalls"]
            .as_array()
            .is_none_or(|calls| calls.is_empty())
        {
            continue;
        }
        last = Some(message.clone());
        break;
    }
    let message = last?;
    for call in message["toolCalls"].as_array().into_iter().flatten() {
        let reference = call["callRef"].as_str().unwrap_or_default();
        let Some(record) = state.calls.get(reference) else {
            continue;
        };
        if call["name"] == "conversation_observe"
            && record["status"] == "running"
            && record["dispatchStarted"].as_bool() != Some(false)
            && (record["prepared"]["wait"].as_bool() == Some(true)
                || (record.get("dispatchStarted").is_none() && record["prepared"].is_null()))
        {
            return Some(record.clone());
        }
    }
    None
}
