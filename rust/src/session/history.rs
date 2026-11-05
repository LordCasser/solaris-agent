//! 固定分支历史:锁内解析路径与物理版本,锁外检查当前读取权并交付消息。

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};

use super::{Session, SessionState, Target};
use crate::core::context::project_history;
use crate::core::conversation::RECORD_KEY;
use crate::core::tool::{dispatch, evidence};
use crate::errors::{Error, Result};
use crate::records::timeline;

/// 主 conversation 的固定历史查询。缺省捕获当前分支及提交上界。
///
/// `cursor` 是上一页返回的不透明字符串;显式分支、head 与上界须与它一致。
/// `limit` 缺省 50,有效范围为 1..=200。非 interactive 返回 unsupported-capability。
#[derive(Clone, Debug, Default)]
pub struct MessageQuery {
    pub branch_id: Option<String>,
    pub head: Option<String>,
    pub cursor: Option<String>,
    pub limit: Option<u64>,
    pub until_commit: Option<u64>,
}

/// 每个 id 都是所选路径中的固定版本。order 仍是 journal 的物理首插序。
pub(super) struct HistorySnapshot {
    pub records: BTreeMap<String, Value>,
    pub branch_id: Option<String>,
    pub head: Option<String>,
    pub until_commit: u64,
    order: Vec<String>,
}

struct Cursor {
    branch_id: Option<String>,
    head: Option<String>,
    until_commit: u64,
    conversation_id: String,
    next_physical_index: u64,
}

impl HistorySnapshot {
    /// 调用方持有 session 锁;全卷 timeline 只解析关系,数据取祖先 seq 集合的版本。
    pub(super) fn capture(state: &SessionState, query: &MessageQuery) -> Result<Self> {
        let index = timeline::checked_timeline(state.journal.records())?;
        let until = query.until_commit.unwrap_or(state.journal.seq());
        if until > state.journal.seq() || until == 0 {
            return Err(invalid_input());
        }
        let mut range = timeline::visible(&index, query.branch_id.as_deref(), None)?
            .ok_or_else(|| Error::new("invalid-branch-id", 400))?;
        if let Some(branch_id) = range.branch_id.as_deref() {
            if until < index.branches[branch_id].created_seq {
                return Err(invalid_input());
            }
        }
        let head = match query.head.as_deref() {
            Some(head) => Some(head),
            None => range.nodes.iter().rev()
                .find(|node| index.nodes[*node].seq <= until)
                .map(String::as_str),
        };
        if query.head.is_some() && range.branch_id.is_none() {
            return Err(Error::new("invalid-head", 400));
        }
        if let Some(head) = head {
            range = timeline::visible(&index, range.branch_id.as_deref(), Some(head))?
                .ok_or_else(|| Error::new("invalid-head", 400))?;
        }
        if range.until_seq.is_some_and(|seq| seq > until) {
            return Err(invalid_input());
        }
        let records = state.journal.snapshot(range.seqs.as_ref(), Some(until));
        let order = state.journal.order().iter()
            .filter(|id| records.contains_key(*id)).cloned().collect();
        Ok(Self {
            records, branch_id: range.branch_id, head: range.head,
            until_commit: until, order,
        })
    }

    pub(super) fn messages(&self, target: Target<'_>) -> Result<Vec<Value>> {
        let key = target.record_id();
        let conversation = self.records.get(&key).ok_or_else(|| {
            if matches!(target, Target::Main) { corrupt() } else { conversation_forbidden() }
        })?;
        project_history(&self.records, conversation)
    }

    /// 只沿实际消息的 callRef 及协调调用的原冻结请求/回执展开,不扫描全卷 calls。
    pub(super) fn authorize(&self, session: &Session, target: Target<'_>, messages: &[Value]) -> Result<()> {
        session.check("read")?;
        let mut pending = referenced_calls(messages);
        let mut checked = BTreeSet::new();
        while let Some((reference, required)) = pending.pop() {
            if !checked.insert(reference.clone()) {
                continue;
            }
            let Some(call) = self.records.get(&format!("call:{reference}")) else {
                // 已保存 assistant 批中的调用可能尚未开始,故还没有 call 记录。
                if required { return Err(corrupt()); }
                continue;
            };
            let Some(prepared) = call.get("prepared").filter(|value| !value.is_null()) else {
                continue;
            };
            let prepared = if prepared.as_object().is_some_and(|fields| {
                fields.len() == 2 && fields.contains_key("preparedRef") && fields.contains_key("bytes")
            }) {
                let reference = prepared["preparedRef"].as_str().ok_or_else(corrupt)?;
                serde_json::from_slice(&evidence::read(&session.artifacts_dir(), reference)?)
                    .map_err(|_| corrupt())?
            } else {
                prepared.clone()
            };
            let name = call["name"].as_str().ok_or_else(corrupt)?;
            dispatch::authorize(session, "read", json!({"name": name, "arguments": prepared}),
                &session.declared_sources(name))?;
            if name == "conversation_message" && prepared["mode"] != "send" {
                // ask 的来源是当时实际冻结的目标闭合历史,不是 child 的最新历史。
                let identity = prepared["conversationId"].as_str().ok_or_else(corrupt)?;
                self.require_conversation(identity)?;
                if call.get("evidence").is_some() {
                    let call_key = format!("call:{reference}");
                    let position = self.order.iter().position(|id| id == &call_key).ok_or_else(corrupt)?;
                    let request = self.order[..position].iter().rev()
                        .filter_map(|id| id.starts_with("request:").then(|| &self.records[id]))
                        .find(|request| request["purpose"] == "ask"
                            && request["owner"]["turnId"] == call["turnId"])
                        .ok_or_else(corrupt)?;
                    let history = request["messages"].as_array().ok_or_else(corrupt)?;
                    pending.extend(referenced_calls(history));
                }
            } else if name == "conversation_observe" {
                // 回执只引用这些目标当时已计入的消息,后续 child 消息不能扩大来源。
                if let Some(evidence) = call.get("evidence") {
                    let value = crate::core::tool::evidence_value(evidence, &session.artifacts_dir())?;
                    for item in value["items"].as_array().into_iter().flatten() {
                        let identity = item["conversationId"].as_str().ok_or_else(corrupt)?;
                        let key = self.require_conversation(identity)?;
                        let target = if key == RECORD_KEY { Target::Main }
                            else if key.starts_with(super::CHILD_PREFIX) { Target::Child(key) }
                            else { Target::Investigation(key) };
                        let history = self.messages(target)?;
                        pending.extend(referenced_calls(&observed_receipts(&history, item)?));
                    }
                }
            }
        }
        // A child 的定位表可以包含兄弟路径,身份必须在所选版本中仍可达。
        if !matches!(target, Target::Main) && !self.records.contains_key(&target.record_id()) {
            return Err(conversation_forbidden());
        }
        Ok(())
    }

    fn require_conversation(&self, identity: &str) -> Result<&str> {
        self.order.iter().find(|id| id.starts_with("conversation:")
            && self.records[*id]["conversationId"].as_str() == Some(identity))
            .map(String::as_str).ok_or_else(conversation_forbidden)
    }
}

pub(super) fn messages(session: &Session, query: MessageQuery) -> Result<Value> {
    if !session.channel().is_interactive() {
        return Err(Error::new("unsupported-capability", 400));
    }
    let limit = query.limit.unwrap_or(50);
    if !(1..=200).contains(&limit) { return Err(invalid_input()); }
    let state = session.lock();
    let journal_seq = state.journal.seq();
    if query.branch_id.as_deref() == Some("") {
        return Err(Error::new("invalid-branch-id", 400));
    }
    if query.head.as_deref() == Some("") {
        return Err(Error::new("invalid-head", 400));
    }
    if query.until_commit.is_some_and(|until| until == 0 || until > journal_seq) {
        return Err(invalid_input());
    }
    let cursor = query.cursor.as_deref().map(|token| decode_cursor(session, token)).transpose()?;
    if let Some(cursor) = &cursor {
        if query.branch_id.as_ref().is_some_and(|id| Some(id) != cursor.branch_id.as_ref())
            || query.head.as_ref().is_some_and(|head| Some(head) != cursor.head.as_ref())
            || query.until_commit.is_some_and(|until| until != cursor.until_commit) {
            return Err(invalid_cursor());
        }
    }
    let bound = cursor.as_ref().map(|cursor| MessageQuery {
        branch_id: cursor.branch_id.clone(), head: cursor.head.clone(),
        until_commit: Some(cursor.until_commit), ..Default::default()
    });
    let snapshot = HistorySnapshot::capture(&state, bound.as_ref().unwrap_or(&query))
        .map_err(|error| if cursor.is_some() && error.status == 400 { invalid_cursor() } else { error })?;
    let conversation_id = snapshot.records.get(RECORD_KEY)
        .and_then(|conversation| conversation["conversationId"].as_str())
        .ok_or_else(corrupt)?.to_owned();
    if cursor.as_ref().is_some_and(|cursor| cursor.conversation_id != conversation_id
        || cursor.branch_id != snapshot.branch_id || cursor.head != snapshot.head) {
        return Err(invalid_cursor());
    }
    let history = snapshot.messages(Target::Main)?;
    drop(state);
    snapshot.authorize(session, Target::Main, &history)?;
    let start = cursor.as_ref().map_or(0, |cursor| cursor.next_physical_index);
    let mut page = crate::core::surface::message_page(&history, start, limit)?;
    let next = page["nextCursor"].as_u64().map(|next| {
        encode_cursor(session, &snapshot, &conversation_id, next)
    });
    page["nextCursor"] = json!(next);
    page["branchId"] = json!(snapshot.branch_id);
    page["head"] = json!(snapshot.head);
    page["untilCommit"] = json!(snapshot.until_commit);
    Ok(page)
}

pub(super) fn history(session: &Session, target: Target<'_>) -> Result<Vec<Value>> {
    let state = session.lock();
    let snapshot = HistorySnapshot::capture(&state, &MessageQuery::default())?;
    let messages = snapshot.messages(target)?;
    drop(state);
    snapshot.authorize(session, target, &messages)?;
    Ok(messages)
}

/// 当前路径目标对话实际声明或回执的已提交调用:只读派生,不发起授权。
///
/// 引用只取该对话消息里的 `callRef`;调用记录从同一次固定快照读取。已声明
/// 但尚未开始的调用没有记录,因此不提供材料归属。结果供执行层定位原产出,
/// 不把物理调用表或兄弟分支的引用带进来。
pub(super) fn artifact_calls(session: &Session, target: Target<'_>) -> Result<Vec<Value>> {
    let state = session.lock();
    let snapshot = HistorySnapshot::capture(&state, &MessageQuery::default())?;
    let messages = snapshot.messages(target)?;
    let mut seen = BTreeSet::new();
    let mut calls = Vec::new();
    for (reference, _) in referenced_calls(&messages) {
        if !seen.insert(reference.clone()) {
            continue;
        }
        if let Some(call) = snapshot.records.get(&format!("call:{reference}")) {
            calls.push(call.clone());
        }
    }
    Ok(calls)
}

/// 可定位并不等于可读取:供现有委派寻址在消费历史前作最小路径核对。
pub(crate) fn require_target(session: &Session, key: &str) -> Result<()> {
    let state = session.lock();
    let snapshot = HistorySnapshot::capture(&state, &MessageQuery::default())?;
    if snapshot.records.contains_key(key) { Ok(()) } else { Err(conversation_forbidden()) }
}

fn referenced_calls(messages: &[Value]) -> Vec<(String, bool)> {
    let mut calls = Vec::new();
    for message in messages {
        for call in message["toolCalls"].as_array().into_iter().flatten() {
            if let Some(reference) = call["callRef"].as_str() { calls.push((reference.to_owned(), false)); }
        }
        if message["role"] == "tool" {
            if let Some(reference) = message["callRef"].as_str() { calls.push((reference.to_owned(), true)); }
        }
    }
    calls
}

/// 原 observe 回执实际消费前缀里的 tool 回执。
///
/// model/tool 计数一起固定当时的消费边界:assistant 计数只用于定位和验证
/// 前缀,其中尚未配对的工具声明不能导入之后才出现的 prepared/result。计数
/// 缺失、前缀不足或结构越过边界都按损坏拒绝,不静默跳过。
fn observed_receipts(history: &[Value], item: &Value) -> Result<Vec<Value>> {
    let mut model_left = item["modelCalls"].as_u64().ok_or_else(corrupt)?;
    let mut tool_left = item["toolCalls"].as_u64().ok_or_else(corrupt)?;
    let mut receipts = Vec::new();
    for message in history {
        if model_left == 0 && tool_left == 0 { break; }
        match message["role"].as_str() {
            Some("assistant") => {
                if model_left == 0 { return Err(corrupt()); }
                model_left -= 1;
            }
            Some("tool") => {
                if tool_left == 0 { return Err(corrupt()); }
                tool_left -= 1;
                receipts.push(message.clone());
            }
            _ => {}
        }
    }
    if model_left != 0 || tool_left != 0 { return Err(corrupt()); }
    Ok(receipts)
}

/// 所有 session 游标共用的 JSON Value ↔ hex 原始编解码。
pub(super) fn encode_cursor_value(value: &Value) -> String {
    serde_json::to_vec(value)
        .expect("JSON value serializes")
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

pub(super) fn decode_cursor_value(token: &str) -> Option<Value> {
    if token.len() % 2 != 0 || !token.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let bytes: Vec<u8> = token
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| {
            let digit = |byte: u8| (byte as char).to_digit(16).unwrap_or_default() as u8;
            digit(pair[0]) * 16 + digit(pair[1])
        })
        .collect();
    serde_json::from_slice(&bytes).ok()
}

fn encode_cursor(session: &Session, snapshot: &HistorySnapshot, conversation_id: &str, next: u64) -> String {
    let value = json!({"channel": session.channel().name(), "sessionId": session.session_id(),
        "kind": "messages", "conversationId": conversation_id, "branchId": snapshot.branch_id,
        "head": snapshot.head, "untilCommit": snapshot.until_commit, "nextPhysicalIndex": next});
    encode_cursor_value(&value)
}

fn decode_cursor(session: &Session, token: &str) -> Result<Cursor> {
    let value = decode_cursor_value(token).ok_or_else(invalid_cursor)?;
    if value.as_object().is_none_or(|fields| fields.len() != 8)
        || value["channel"] != session.channel().name() || value["sessionId"] != session.session_id()
        || value["kind"] != "messages" { return Err(invalid_cursor()); }
    let optional = |key| match &value[key] {
        Value::Null => Ok(None),
        Value::String(text) if !text.is_empty() => Ok(Some(text.clone())),
        _ => Err(invalid_cursor()),
    };
    let branch_id = optional("branchId")?;
    let head = optional("head")?;
    if branch_id.is_some() != head.is_some() { return Err(invalid_cursor()); }
    Ok(Cursor {
        branch_id, head,
        until_commit: value["untilCommit"].as_u64().ok_or_else(invalid_cursor)?,
        conversation_id: value["conversationId"].as_str().filter(|id| !id.is_empty()).ok_or_else(invalid_cursor)?.to_owned(),
        next_physical_index: value["nextPhysicalIndex"].as_u64().ok_or_else(invalid_cursor)?,
    })
}

fn invalid_input() -> Error { Error::new("invalid-input", 400) }
fn invalid_cursor() -> Error { Error::new("invalid-cursor", 400) }
fn corrupt() -> Error { Error::new("corrupt-session", 503) }
fn conversation_forbidden() -> Error { Error::new("conversation-forbidden", 403) }
