//! 已压缩历史的确定性召回:参数形状、稳定引用、语料单元、精读分页与词法检索。
//!
//! 本模块只消费调用方已选定并核验过的单一已采用压缩范围;不读日志、不授权、
//! 不做辅助模型采样。`offset` 恒为原始公开正文的 UTF-8 字节偏移,JSON 转义不
//! 移动该偏移。

pub(crate) mod synthesis;

use std::collections::{BTreeMap, HashMap, HashSet};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::core::conversation::message_id;
use crate::core::tool::{read_artifact_spec, receipt};
use crate::errors::{Error, Result};

/// 单条成功 recall 回执的 UTF-8 字节上限。
pub(crate) const RECALL_RECEIPT_BYTES: usize = 4096;

/// 单次查询至多扫描的闭合工具交换单元数(由新到旧)。
pub(crate) const RECALL_PAGE_UNITS: usize = 128;

/// 单次查询至多返回的证据摘录条数。
pub(crate) const RECALL_EVIDENCE_LIMIT: usize = 4;

/// 首次采用时附加到新 replacement 摘要块上的固定短指引。
pub(crate) const RECALL_HINT: &str = "查询已压缩掉的事实，按返回坐标读原文，附件走 read_artifact。";

/// `recall-not-found` 失败详情里的固定查询提示。
pub(crate) const NOT_FOUND_HINT: &str = "按问题检索已压缩历史";

const REF_VERSION: &str = "recall-ref-v1";
const CURSOR_VERSION: &str = "recall-cursor-v1";
const DEFAULT_READ_LIMIT: usize = 2048;

const QUERY_KEYS: [&str; 2] = ["query", "cursor"];
const READ_KEYS: [&str; 3] = ["ref", "offset", "limit"];

/// 系统 `recall` 工具的模型可见声明;冻结后的完整结构即系统身份。
pub(crate) fn spec() -> Value {
    json!({
        "name": "recall",
        "description": "查询已压缩掉的事实，按返回坐标读原文，附件走 read_artifact。参数只接受 {query,cursor?} 或 {ref,offset?,limit?}。查询返回证据坐标；精读返回该坐标的一页原文。",
        "parameters": {
            "type": "object",
            "properties": {
                "query": {"type": "string"},
                "cursor": {"type": "string"},
                "ref": {"type": "string"},
                "offset": {"type": "integer"},
                "limit": {"type": "integer"},
            },
        },
    })
}

/// 一份冻结请求是否声明了系统 `recall` 身份(而非历史同名业务工具)。
pub(crate) fn declares_system_recall(request: &Value) -> bool {
    let expected = spec();
    request
        .get("tools")
        .and_then(Value::as_array)
        .is_some_and(|tools| {
            tools
                .iter()
                .find(|tool| tool.get("name").and_then(Value::as_str) == Some("recall"))
                .is_some_and(|declared| declared == &expected)
        })
}

/// 按名去重地追加系统 `recall` 与 `read_artifact`。
///
/// 若原冻结列表已存在同名工具(例如历史同名业务工具),原样保留不覆盖。
pub(crate) fn with_recall_tools(existing: Option<&[Value]>) -> Vec<Value> {
    let mut next = existing.map(ToOwned::to_owned).unwrap_or_default();
    for tool in [spec(), read_artifact_spec()] {
        let Some(name) = tool.get("name").and_then(Value::as_str) else {
            continue;
        };
        if !next
            .iter()
            .any(|item| item.get("name").and_then(Value::as_str) == Some(name))
        {
            next.push(tool);
        }
    }
    next
}

/// 已采用压缩块对话上的后续 answer 工具声明。
///
/// 尚未采用压缩的请求原样保留其工具列表(含空列表);generation、summary、ask
/// 与 direct 请求从不调用这里。
pub(crate) fn adopted_answer_tools(tools: &[Value], adopted: bool) -> Vec<Value> {
    if !adopted {
        return tools.to_vec();
    }
    with_recall_tools(Some(tools))
}

/// `recall` 接受的两种互斥参数形态。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RecallArguments {
    Query {
        query: String,
        cursor: Option<String>,
    },
    Read {
        reference: String,
        offset: usize,
        limit: usize,
    },
}

fn invalid_arguments() -> Error {
    Error::new("invalid-arguments", 400)
}

pub(crate) fn not_found() -> Error {
    Error::new("recall-not-found", 404).with_details(json!({"hint": NOT_FOUND_HINT}))
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}

/// 只接受 `{query, cursor?}` 或 `{ref, offset?, limit?}` 两种互斥对象形态。
pub(crate) fn parse_arguments(value: &Value) -> Result<RecallArguments> {
    let Some(map) = value.as_object() else {
        return Err(invalid_arguments());
    };
    if map.is_empty() {
        return Err(invalid_arguments());
    }
    let query_shape =
        map.contains_key("query") && map.keys().all(|key| QUERY_KEYS.contains(&key.as_str()));
    let read_shape =
        map.contains_key("ref") && map.keys().all(|key| READ_KEYS.contains(&key.as_str()));
    if query_shape == read_shape {
        return Err(invalid_arguments());
    }
    if query_shape {
        let raw_query = map["query"].as_str().ok_or_else(invalid_arguments)?;
        let query = raw_query.trim();
        let count = query.chars().count();
        if !(1..=256).contains(&count) {
            return Err(invalid_arguments());
        }
        let cursor = match map.get("cursor") {
            None => None,
            Some(value) => {
                let token = value.as_str().ok_or_else(invalid_arguments)?;
                if !(1..=512).contains(&token.len()) {
                    return Err(invalid_arguments());
                }
                Some(token.to_owned())
            }
        };
        return Ok(RecallArguments::Query {
            query: query.to_owned(),
            cursor,
        });
    }
    let reference = map["ref"].as_str().ok_or_else(invalid_arguments)?;
    if !(1..=512).contains(&reference.len()) {
        return Err(invalid_arguments());
    }
    let offset = match map.get("offset") {
        None => 0,
        Some(value) => {
            let parsed = receipt::safe_integer(value).ok_or_else(invalid_arguments)?;
            usize::try_from(parsed).map_err(|_| invalid_arguments())?
        }
    };
    let limit = match map.get("limit") {
        None => DEFAULT_READ_LIMIT,
        Some(value) => {
            let parsed = receipt::safe_integer(value)
                .filter(|number| (1..=RECALL_RECEIPT_BYTES as u64).contains(number))
                .ok_or_else(invalid_arguments)?;
            usize::try_from(parsed).map_err(|_| invalid_arguments())?
        }
    };
    Ok(RecallArguments::Read {
        reference: reference.to_owned(),
        offset,
        limit,
    })
}

/// 单条被替换消息在单一已采用范围内的域分离稳定引用(不授权)。
pub(crate) fn recall_ref(
    instance: &str,
    branch: &str,
    conversation: &str,
    adoption: &str,
    msg_id: &str,
) -> String {
    let payload = [
        REF_VERSION,
        instance,
        branch,
        conversation,
        adoption,
        msg_id,
    ]
    .join("\0");
    let digest = Sha256::digest(payload.as_bytes());
    let mut hex = String::with_capacity(20);
    for byte in &digest[..10] {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

/// 绑定到单一已采用范围的身份元组。
pub(crate) struct RecallIdentity<'a> {
    pub(crate) instance: &'a str,
    pub(crate) branch: &'a str,
    pub(crate) conversation: &'a str,
    pub(crate) adoption: &'a str,
}

/// 范围内一条可交付的公开正文(assistant 正文或已配对 tool 模型可见回执)。
#[derive(Debug, Clone)]
pub(crate) struct RecallItem {
    pub(crate) reference: String,
    pub(crate) message_id: String,
    pub(crate) role: &'static str,
    pub(crate) index: usize,
    pub(crate) text: String,
    pub(crate) provider_ids: Vec<String>,
    pub(crate) message: Value,
}

/// 按完整工具交换闭合组织的一个召回单元。
#[derive(Debug, Clone)]
pub(crate) struct RecallUnit {
    pub(crate) items: Vec<RecallItem>,
}

/// 一条 assistant 声明中的单次调用是否是产出它的冻结请求上的系统 `recall` 工具。
///
/// 历史同名业务工具的冻结 schema 不等于系统 `recall` 声明，产出请求不可读时也不
/// 视为系统 `recall`，两者都原样保留。
pub(crate) fn is_system_recall_call(
    message: &Value,
    call: &Value,
    records: Option<&BTreeMap<String, Value>>,
) -> bool {
    let Some(records) = records else {
        return false;
    };
    if call.get("name").and_then(Value::as_str) != Some("recall") {
        return false;
    }
    let Some(response_ref) = message
        .get("responseRef")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
    else {
        return false;
    };
    let Some(request) = records.get(&format!("request:{response_ref}")) else {
        return false;
    };
    declares_system_recall(request)
}

/// 核对一段消息中所有工具声明与回执按 `callRef` 闭合配对。
fn check_pairing(messages: &[Value]) -> Result<()> {
    let mut open = HashSet::new();
    for message in messages {
        match message.get("role").and_then(Value::as_str) {
            Some("assistant") => {
                if let Some(calls) = message.get("toolCalls").and_then(Value::as_array) {
                    for call in calls {
                        let call_ref = call
                            .get("callRef")
                            .and_then(Value::as_str)
                            .filter(|value| !value.is_empty())
                            .ok_or_else(corrupt)?;
                        open.insert(call_ref);
                    }
                }
            }
            Some("tool") => {
                let call_ref = message
                    .get("callRef")
                    .and_then(Value::as_str)
                    .filter(|value| !value.is_empty())
                    .ok_or_else(corrupt)?;
                if !open.remove(call_ref) {
                    return Err(corrupt());
                }
            }
            _ => {}
        }
    }
    if !open.is_empty() {
        return Err(corrupt());
    }
    Ok(())
}

/// 从闭合交换列表里剔除已按冻结 schema 证明的系统 `recall` 调用及对应回执。
///
/// 同一 assistant 决策里的普通调用及其回执按原顺序保留；只声明系统 `recall` 且
/// 无独立正文的 assistant 条目整条移除。删除前后都在原 `callRef` 上核对配对；
/// 调用方保留物理 span，本函数不移动 `from` 或 `to`。
pub(crate) fn omit_system_recall(
    messages: &[Value],
    records: Option<&BTreeMap<String, Value>>,
) -> Result<Vec<Value>> {
    check_pairing(messages)?;
    let mut dropped = HashSet::new();
    let mut kept = Vec::with_capacity(messages.len());
    for message in messages {
        if message.get("role").and_then(Value::as_str) == Some("assistant")
            && let Some(calls) = message.get("toolCalls").and_then(Value::as_array)
            && !calls.is_empty()
        {
            let mut has_system = false;
            for call in calls {
                if is_system_recall_call(message, call, records) {
                    let call_ref = call
                        .get("callRef")
                        .and_then(Value::as_str)
                        .filter(|value| !value.is_empty())
                        .ok_or_else(corrupt)?;
                    dropped.insert(call_ref.to_owned());
                    has_system = true;
                }
            }
            if !has_system {
                kept.push(message.clone());
                continue;
            }
            let rest: Vec<Value> = calls
                .iter()
                .filter(|call| {
                    call.get("callRef")
                        .and_then(Value::as_str)
                        .is_none_or(|call_ref| !dropped.contains(call_ref))
                })
                .cloned()
                .collect();
            let content = message.get("content").and_then(Value::as_str).unwrap_or("");
            if rest.is_empty() && content.is_empty() {
                continue;
            }
            let mut copy = message.clone();
            if let Some(object) = copy.as_object_mut() {
                if rest.is_empty() {
                    object.remove("toolCalls");
                } else {
                    object.insert("toolCalls".to_owned(), Value::Array(rest));
                }
            }
            kept.push(copy);
            continue;
        }
        if message.get("role").and_then(Value::as_str) == Some("tool")
            && let Some(call_ref) = message.get("callRef").and_then(Value::as_str)
            && dropped.contains(call_ref)
        {
            continue;
        }
        kept.push(message.clone());
    }
    check_pairing(&kept)?;
    Ok(kept)
}

/// 还原一条成功合成 `recall` 回执保存的全部候选消息定位(含未引用候选)。
///
/// 定位只在调用方给定的同一提交历史上匹配，本身不授权，也不把 recall 页当成自身证据。
pub(crate) fn recall_candidate_messages(
    records: &BTreeMap<String, Value>,
    messages: &[Value],
    call_ref: &str,
    recall_request_ref: &str,
) -> Result<Vec<Value>> {
    let request = records
        .get(&format!("request:{recall_request_ref}"))
        .filter(|value| value.is_object())
        .ok_or_else(corrupt)?;
    if request["purpose"] != "recall" {
        return Err(corrupt());
    }
    let link =
        crate::core::model::parse_recall_link(request.get("recallFor").ok_or_else(corrupt)?)?;
    if link.call_ref != call_ref {
        return Err(corrupt());
    }
    let by_index: HashMap<usize, &Value> = messages
        .iter()
        .filter_map(|message| {
            message
                .get("index")
                .and_then(Value::as_u64)
                .and_then(|value| usize::try_from(value).ok())
                .map(|index| (index, message))
        })
        .collect();
    let mut picked = Vec::with_capacity(link.candidates.len());
    for candidate in &link.candidates {
        let message = by_index.get(&candidate.index).ok_or_else(corrupt)?;
        if message.get("role").and_then(Value::as_str) != Some(candidate.role.as_str()) {
            return Err(corrupt());
        }
        if crate::core::context::is_interrupt_note(message) {
            return Err(corrupt());
        }
        if let Some(expected_call) = candidate.call_ref.as_deref()
            && message.get("callRef").and_then(Value::as_str) != Some(expected_call)
        {
            return Err(corrupt());
        }
        if let Some(expected_response) = candidate.response_ref.as_deref()
            && message.get("responseRef").and_then(Value::as_str) != Some(expected_response)
        {
            return Err(corrupt());
        }
        picked.push((*message).clone());
    }
    Ok(picked)
}

/// 从已核验的单一已采用压缩区间提取可召回语料单元。
///
/// 跳过逐字保留的 user 输入、系统指令、私有 reasoning、工具参数、技能正文、
/// 成功 `read_artifact` 页、已证明的系统 `recall` 页与未配对回执。传入 `records`
/// 时先用冻结 schema 证明系统 `recall` 身份并过滤；缺省则保持未过滤，以免误删
/// 无法验证身份的历史同名业务工具。
pub(crate) fn recall_units(
    messages: &[Value],
    span: &Value,
    identity: &RecallIdentity<'_>,
    records: Option<&BTreeMap<String, Value>>,
) -> Result<Vec<RecallUnit>> {
    let history_id = span["historyId"]
        .as_str()
        .filter(|id| !id.is_empty())
        .ok_or_else(corrupt)?;
    let from = span["from"]
        .as_u64()
        .and_then(|v| usize::try_from(v).ok())
        .ok_or_else(corrupt)?;
    let to = span["to"]
        .as_u64()
        .and_then(|v| usize::try_from(v).ok())
        .ok_or_else(corrupt)?;
    let mut covered = Vec::new();
    for message in messages {
        let index = message
            .get("index")
            .and_then(Value::as_u64)
            .and_then(|v| usize::try_from(v).ok())
            .ok_or_else(corrupt)?;
        if index >= from && index < to && !crate::core::context::is_interrupt_note(message) {
            covered.push(message.clone());
        }
    }
    let range = match records {
        Some(records) => omit_system_recall(&covered, Some(records))?,
        None => covered,
    };
    let mut units: Vec<RecallUnit> = Vec::new();
    let mut open: HashMap<String, usize> = HashMap::new();
    let mut provider_of: HashMap<String, String> = HashMap::new();
    for message in &range {
        let index = message
            .get("index")
            .and_then(Value::as_u64)
            .and_then(|v| usize::try_from(v).ok())
            .ok_or_else(corrupt)?;
        let role = message.get("role").and_then(Value::as_str).unwrap_or("");
        if role == "assistant" {
            let unit_index = units.len();
            let mut items = Vec::new();
            let content = message.get("content").and_then(Value::as_str).unwrap_or("");
            if !content.is_empty() {
                let id = message_id(history_id, index);
                items.push(RecallItem {
                    reference: recall_ref(
                        identity.instance,
                        identity.branch,
                        identity.conversation,
                        identity.adoption,
                        &id,
                    ),
                    message_id: id,
                    role: "assistant",
                    index,
                    text: content.to_owned(),
                    provider_ids: Vec::new(),
                    message: message.clone(),
                });
            }
            if let Some(calls) = message.get("toolCalls").and_then(Value::as_array) {
                for call in calls {
                    if let Some(call_ref) = call.get("callRef").and_then(Value::as_str) {
                        open.insert(call_ref.to_owned(), unit_index);
                        if let Some(provider_id) = call.get("id").and_then(Value::as_str) {
                            provider_of.insert(call_ref.to_owned(), provider_id.to_owned());
                        }
                    }
                }
            }
            units.push(RecallUnit { items });
            continue;
        }
        if role != "tool" {
            continue;
        }
        let Some(call_ref) = message.get("callRef").and_then(Value::as_str) else {
            continue;
        };
        if message.get("name").and_then(Value::as_str) == Some("read_artifact")
            && message.get("isError").and_then(Value::as_bool) != Some(true)
        {
            continue;
        }
        let Some(unit_index) = open.remove(call_ref) else {
            continue;
        };
        let content = message.get("content").and_then(Value::as_str).unwrap_or("");
        if content.is_empty() {
            continue;
        }
        let id = message_id(history_id, index);
        let provider_ids = provider_of
            .get(call_ref)
            .cloned()
            .into_iter()
            .collect::<Vec<_>>();
        units[unit_index].items.push(RecallItem {
            reference: recall_ref(
                identity.instance,
                identity.branch,
                identity.conversation,
                identity.adoption,
                &id,
            ),
            message_id: id,
            role: "tool",
            index,
            text: content.to_owned(),
            provider_ids,
            message: message.clone(),
        });
    }
    units.retain(|unit| !unit.items.is_empty());
    Ok(units)
}

/// 精读页或查询证据项。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RecallPage {
    pub(crate) reference: String,
    pub(crate) role: &'static str,
    pub(crate) offset: usize,
    pub(crate) text: String,
    pub(crate) next_offset: usize,
    pub(crate) done: bool,
}

impl RecallPage {
    pub(crate) fn value(&self) -> Value {
        json!({
            "ref": self.reference,
            "role": self.role,
            "offset": self.offset,
            "text": self.text,
            "nextOffset": self.next_offset,
            "done": self.done,
        })
    }
}

fn encode_page(item: &RecallItem, start: usize, end: usize) -> (RecallPage, String) {
    let text = item.text[start..end].to_owned();
    let page = RecallPage {
        reference: item.reference.clone(),
        role: item.role,
        offset: start,
        text,
        next_offset: end,
        done: end >= item.text.len(),
    };
    let content = serde_json::to_string(&page.value()).unwrap_or_default();
    (page, content)
}

/// 编码一页精读结果:起点落在码点中、越界或 `limit` 装不下下一码点报 `invalid-arguments`,
/// 完整 JSON 超出 `max_json_bytes` 时按码点边界二分收缩,连单码点都装不下报 `context-budget`。
pub(crate) fn recall_page(
    item: &RecallItem,
    offset: usize,
    limit: usize,
    max_json_bytes: usize,
) -> Result<(RecallPage, String)> {
    let data_len = item.text.len();
    if offset > data_len {
        return Err(invalid_arguments());
    }
    if offset < data_len && !item.text.is_char_boundary(offset) {
        return Err(invalid_arguments());
    }
    if offset == data_len {
        let (page, content) = encode_page(item, offset, offset);
        if content.len() > max_json_bytes {
            return Err(Error::new("context-budget", 400));
        }
        return Ok((page, content));
    }
    let next_char = item.text[offset..]
        .chars()
        .next()
        .ok_or_else(invalid_arguments)?;
    if next_char.len_utf8() > limit {
        return Err(invalid_arguments());
    }
    let mut end = data_len.min(offset.saturating_add(limit));
    while end > offset && !item.text.is_char_boundary(end) {
        end -= 1;
    }
    if end == offset {
        return Err(invalid_arguments());
    }
    let (full_page, full_content) = encode_page(item, offset, end);
    if full_content.len() <= max_json_bytes {
        return Ok((full_page, full_content));
    }
    let mut boundaries = Vec::new();
    for pos in (offset + 1)..=end {
        if item.text.is_char_boundary(pos) {
            boundaries.push(pos);
        }
    }
    let mut lo = 0usize;
    let mut hi = boundaries.len();
    let mut best: Option<(RecallPage, String)> = None;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let candidate = encode_page(item, offset, boundaries[mid]);
        if candidate.1.len() <= max_json_bytes && boundaries[mid] > offset {
            best = Some(candidate);
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    best.ok_or_else(|| Error::new("context-budget", 400))
}

enum Alias<'a> {
    One(&'a RecallItem),
    Many,
}

/// 仅当引用在当前已采用范围内唯一指向一条可交付正文时返回该项;否则 `recall-not-found`。
pub(crate) fn recall_item<'a>(units: &'a [RecallUnit], reference: &str) -> Result<&'a RecallItem> {
    let mut found: HashMap<&str, Alias<'a>> = HashMap::new();
    let mut add = |key: &'a str, item: &'a RecallItem| match found.get_mut(key) {
        None => {
            found.insert(key, Alias::One(item));
        }
        Some(slot) => match slot {
            Alias::One(existing) if std::ptr::eq(*existing, item) => {}
            _ => *slot = Alias::Many,
        },
    };
    for unit in units {
        for item in &unit.items {
            add(&item.reference, item);
            add(&item.message_id, item);
            for pid in &item.provider_ids {
                add(pid, item);
            }
        }
    }
    match found.get(reference) {
        Some(Alias::One(item)) => Ok(*item),
        _ => Err(not_found()),
    }
}

fn cursor_token(scope: &str, query: &str, next_index: usize) -> String {
    let payload = [CURSOR_VERSION, scope, query, &next_index.to_string()].join("\0");
    let digest = Sha256::digest(payload.as_bytes());
    let mut mac = String::with_capacity(24);
    for byte in &digest[..12] {
        use std::fmt::Write as _;
        let _ = write!(&mut mac, "{byte:02x}");
    }
    format!("{mac}.{next_index}")
}

fn cursor_index(scope: &str, query: &str, cursor: &str, limit: usize) -> Result<usize> {
    let Some((_mac, raw_index)) = cursor.rsplit_once('.') else {
        return Err(not_found());
    };
    let index: usize = raw_index.parse().map_err(|_| not_found())?;
    if index > limit || cursor_token(scope, query, index) != cursor {
        return Err(not_found());
    }
    Ok(index)
}

fn is_han(c: char) -> bool {
    matches!(
        c as u32,
        0x3400..=0x4DBF
            | 0x4E00..=0x9FFF
            | 0xF900..=0xFAFF
            | 0x20000..=0x2A6DF
            | 0x2A700..=0x2B73F
            | 0x2B740..=0x2B81F
            | 0x2B820..=0x2CEAF
            | 0x2CEB0..=0x2EBEF
            | 0x30000..=0x323AF
    )
}

struct QueryTerms {
    phrase: String,
    phrase_lower: String,
    terms: Vec<String>,
}

fn query_terms(query: &str) -> QueryTerms {
    let mut seen = HashSet::new();
    let mut terms = Vec::new();
    let mut push = |term: String| {
        if !term.is_empty() && seen.insert(term.clone()) {
            terms.push(term);
        }
    };
    let lower = query.to_lowercase();
    for part in lower.split(|c: char| !c.is_alphanumeric()) {
        if !part.is_empty() {
            push(part.to_owned());
        }
    }
    let mut run = Vec::new();
    for c in query.chars() {
        if is_han(c) {
            run.push(c);
        } else if !run.is_empty() {
            flush_han_run(&run, &mut push);
            run.clear();
        }
    }
    if !run.is_empty() {
        flush_han_run(&run, &mut push);
    }
    QueryTerms {
        phrase: query.to_owned(),
        phrase_lower: lower,
        terms,
    }
}

fn flush_han_run(run: &[char], push: &mut impl FnMut(String)) {
    if run.len() == 1 {
        push(run[0].to_string());
        return;
    }
    for window in run.windows(2) {
        let mut bigram = String::with_capacity(window[0].len_utf8() + window[1].len_utf8());
        bigram.push(window[0]);
        bigram.push(window[1]);
        push(bigram);
    }
}

fn count_of(haystack: &str, needle: &str) -> usize {
    if needle.is_empty() {
        return 0;
    }
    haystack.match_indices(needle).count()
}

fn lexical_score(text_lower: &str, terms: &QueryTerms, doc_lowers: &[String]) -> i64 {
    let mut score: i64 = 0;
    if !terms.phrase_lower.is_empty() && text_lower.contains(&terms.phrase_lower) {
        score += 10_000 + terms.phrase.chars().count() as i64;
    }
    let total = doc_lowers.len() as f64;
    for term in &terms.terms {
        let tf = count_of(text_lower, term);
        if tf == 0 {
            continue;
        }
        let df = doc_lowers
            .iter()
            .filter(|doc| count_of(doc, term) > 0)
            .count() as f64;
        let idf = (1000.0 * (1.0 + (total + 1.0) / (df + 1.0)).ln()).round() as i64;
        score += (tf as i64) * (idf + term.chars().count() as i64);
    }
    score
}

/// 在原文本中找到 `phrase` 首次大小写不敏感命中的合法 UTF-8 字节偏移;未命中返回 0。
pub(crate) fn hit_offset(text: &str, phrase: &str) -> usize {
    if phrase.is_empty() {
        return 0;
    }
    if let Some(at) = text.find(phrase) {
        return at;
    }
    let needle_chars: Vec<char> = phrase.to_lowercase().chars().collect();
    if needle_chars.is_empty() {
        return 0;
    }
    let text_chars: Vec<(usize, char)> = text.char_indices().collect();
    for start in 0..text_chars.len() {
        let mut matched = 0;
        let mut pos = start;
        while matched < needle_chars.len() && pos < text_chars.len() {
            let mut ok = true;
            for lc in text_chars[pos].1.to_lowercase() {
                if matched >= needle_chars.len() || lc != needle_chars[matched] {
                    ok = false;
                    break;
                }
                matched += 1;
            }
            if !ok {
                matched = 0;
                break;
            }
            pos += 1;
        }
        if matched == needle_chars.len() {
            return text_chars[start].0;
        }
    }
    0
}

fn query_result_value(
    status: &str,
    evidence: &[RecallPage],
    synthesis: &str,
    next: Option<&Value>,
) -> Value {
    json!({
        "status": status,
        "evidence": evidence.iter().map(RecallPage::value).collect::<Vec<_>>(),
        "synthesis": synthesis,
        "answer": Value::Null,
        "citations": [],
        "next": next.cloned().unwrap_or(Value::Null),
    })
}

/// 按给定 `synthesis` 状态与完整 JSON 字节上限为候选构造时间顺序的证据摘录页。
pub(crate) fn recall_evidence_excerpts(
    items: &[&RecallItem],
    phrase: &str,
    max_json_bytes: usize,
    status: &str,
    next: Option<&Value>,
    synthesis: &str,
) -> Result<Vec<RecallPage>> {
    let encoded_len = |pages: &[RecallPage]| -> usize {
        serde_json::to_string(&query_result_value(status, pages, synthesis, next))
            .map(|text| text.len())
            .unwrap_or(usize::MAX)
    };
    if encoded_len(&[]) > max_json_bytes {
        return Err(Error::new("context-budget", 400));
    }
    let mut pages: Vec<RecallPage> = Vec::new();
    for item in items {
        let bytes = item.text.len();
        let offset = hit_offset(&item.text, phrase);
        let room = max_json_bytes.saturating_sub(encoded_len(&pages));
        if room < 48 {
            break;
        }
        let limit = RECALL_RECEIPT_BYTES.min(bytes.saturating_sub(offset).max(1));
        match recall_page(item, offset, limit, room) {
            Ok((page, _)) => {
                let mut candidate = pages.clone();
                candidate.push(page.clone());
                if encoded_len(&candidate) <= max_json_bytes {
                    pages.push(page);
                }
            }
            Err(error) if error.code == "context-budget" || error.code == "invalid-arguments" => {
                if offset == 0 {
                    continue;
                }
                match recall_page(item, 0, limit.min(256), room) {
                    Ok((page, _)) => {
                        let mut candidate = pages.clone();
                        candidate.push(page.clone());
                        if encoded_len(&candidate) <= max_json_bytes {
                            pages.push(page);
                        }
                    }
                    Err(again) if again.code == "context-budget" => {}
                    Err(again) => return Err(again),
                }
            }
            Err(error) => return Err(error),
        }
    }
    if !items.is_empty() && pages.is_empty() {
        return Err(Error::new("context-budget", 400));
    }
    Ok(pages)
}

/// 一次词法检索页的中间结果(未编码摘录或合成)。
pub(crate) struct RecallSearch<'a> {
    pub(crate) status: &'static str,
    pub(crate) selected: Vec<&'a RecallItem>,
    pub(crate) phrase: String,
    pub(crate) next: Option<Value>,
}

/// 由新到旧扫描一页(至多 128 个闭合单元)并选出候选与续查游标。
///
/// `authorize` 在本批候选被选出后、任何正文参与评分/邻项/摘录之前执行。
pub(crate) fn search_recall_query<'a, F>(
    units: &'a [RecallUnit],
    query: &str,
    scope: &str,
    cursor: Option<&str>,
    mut authorize: F,
) -> Result<RecallSearch<'a>>
where
    F: FnMut(&[&'a RecallItem]) -> Result<()>,
{
    let newest: Vec<&RecallUnit> = units.iter().rev().collect();
    if newest.is_empty() {
        if cursor.is_some() {
            return Err(not_found());
        }
        authorize(&[])?;
        let terms = query_terms(query);
        return Ok(RecallSearch {
            status: "no-match",
            selected: Vec::new(),
            phrase: terms.phrase,
            next: None,
        });
    }
    let start = match cursor {
        None => 0,
        Some(token) => cursor_index(scope, query, token, newest.len())?,
    };
    if start >= newest.len() {
        return Err(not_found());
    }
    let end = newest.len().min(start.saturating_add(RECALL_PAGE_UNITS));
    let scanned = &newest[start..end];
    if scanned.is_empty() {
        return Err(not_found());
    }
    let documents: Vec<&RecallItem> = scanned.iter().flat_map(|unit| unit.items.iter()).collect();
    authorize(&documents)?;
    let reached = start + scanned.len() >= newest.len();
    let terms = query_terms(query);
    let doc_lowers: Vec<String> = documents
        .iter()
        .map(|item| item.text.to_lowercase())
        .collect();
    let mut ranked: Vec<(&RecallItem, i64)> = documents
        .iter()
        .enumerate()
        .filter_map(|(at, item)| {
            let score = lexical_score(&doc_lowers[at], &terms, &doc_lowers);
            (score > 0).then_some((*item, score))
        })
        .collect();
    ranked.sort_by(|left, right| {
        right
            .1
            .cmp(&left.1)
            .then_with(|| left.0.index.cmp(&right.0.index))
    });
    let mut selected: Vec<&RecallItem> = Vec::new();
    let mut selected_indices: HashSet<usize> = HashSet::new();
    for (item, _) in ranked {
        if selected.len() == RECALL_EVIDENCE_LIMIT {
            break;
        }
        if selected_indices.insert(item.index) {
            selected.push(item);
        }
    }
    if !selected.is_empty() {
        for unit in scanned {
            if !unit
                .items
                .iter()
                .any(|item| selected_indices.contains(&item.index))
            {
                continue;
            }
            for item in &unit.items {
                if selected.len() == RECALL_EVIDENCE_LIMIT {
                    break;
                }
                if selected_indices.insert(item.index) {
                    selected.push(item);
                }
            }
        }
    }
    selected.sort_by_key(|item| item.index);
    let next_index = start + scanned.len();
    let next = (!reached).then(|| {
        json!({
            "query": query,
            "cursor": cursor_token(scope, query, next_index),
        })
    });
    let status = if !reached {
        "partial"
    } else if selected.is_empty() {
        "no-match"
    } else {
        "matches"
    };
    Ok(RecallSearch {
        status,
        selected,
        phrase: terms.phrase,
        next,
    })
}

/// 由新到旧扫描一页(至多 128 个闭合单元)并做确定性词法检索。
///
/// `authorize` 在本批候选被选出后、任何正文参与评分/邻项/摘录之前执行。
pub(crate) fn recall_query<F>(
    units: &[RecallUnit],
    query: &str,
    scope: &str,
    cursor: Option<&str>,
    max_json_bytes: usize,
    authorize: F,
) -> Result<(Value, String)>
where
    F: FnMut(&[&RecallItem]) -> Result<()>,
{
    let search = search_recall_query(units, query, scope, cursor, authorize)?;
    let evidence = recall_evidence_excerpts(
        &search.selected,
        &search.phrase,
        max_json_bytes,
        search.status,
        search.next.as_ref(),
        "off",
    )?;
    let value = query_result_value(search.status, &evidence, "off", search.next.as_ref());
    let content = serde_json::to_string(&value).unwrap_or_default();
    if content.len() > max_json_bytes {
        return Err(Error::new("context-budget", 400));
    }
    Ok((value, content))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_locator_on_an_interrupt_note_is_corrupt_and_units_skip_it() {
        let messages = vec![
            json!({"index": 1, "role": "user", "content": "keep", "turnId": "t"}),
            json!({
                "index": 2, "role": "assistant", "kind": "interrupt",
                "content": "本轮回答采样已被打断。", "turnId": "t", "requestId": "intr",
            }),
            json!({"index": 3, "role": "assistant", "content": "answer", "turnId": "t", "responseRef": "resp-1"}),
        ];
        let mut records = BTreeMap::new();
        records.insert(
            "request:recall-1".into(),
            json!({
                "purpose": "recall",
                "recallFor": {
                    "callRef": "c1", "answerRef": "a1", "query": "耗时",
                    "status": "matches", "next": null, "cap": 4096,
                    "candidates": [
                        {"ref": "r1", "messageId": "message:main:2", "role": "assistant", "index": 2}
                    ]
                }
            }),
        );
        assert_eq!(
            recall_candidate_messages(&records, &messages, "c1", "recall-1")
                .unwrap_err()
                .code,
            "corrupt-session"
        );
        let span = json!({"historyId": "main", "from": 1, "to": 4});
        let units = recall_units(
            &messages,
            &span,
            &RecallIdentity {
                instance: "s",
                branch: "b",
                conversation: "main",
                adoption: "a",
            },
            None,
        )
        .unwrap();
        assert!(
            units
                .iter()
                .flat_map(|unit| &unit.items)
                .all(|item| item.index != 2)
        );
        assert!(
            units
                .iter()
                .flat_map(|unit| &unit.items)
                .any(|item| item.index == 3)
        );
    }

    #[test]
    fn arguments_accept_only_the_two_exclusive_shapes() {
        assert_eq!(
            parse_arguments(&json!({"query": "  耗时  "})).unwrap(),
            RecallArguments::Query {
                query: "耗时".into(),
                cursor: None,
            }
        );
        assert_eq!(
            parse_arguments(&json!({"ref": "abc", "offset": 4, "limit": 128})).unwrap(),
            RecallArguments::Read {
                reference: "abc".into(),
                offset: 4,
                limit: 128,
            }
        );
        assert_eq!(
            parse_arguments(&json!({"ref": "abc"})).unwrap(),
            RecallArguments::Read {
                reference: "abc".into(),
                offset: 0,
                limit: 2048,
            }
        );
        for bad in [
            json!(null),
            json!([]),
            json!({}),
            json!({"query": ""}),
            json!({"query": "   "}),
            json!({"query": "a".repeat(257)}),
            json!({"query": "ok", "ref": "r1"}),
            json!({"query": "ok", "extra": 1}),
            json!({"query": "ok", "cursor": ""}),
            json!({"query": "ok", "cursor": "c".repeat(513)}),
            json!({"query": "ok", "cursor": null}),
            json!({"ref": ""}),
            json!({"ref": "r".repeat(513)}),
            json!({"ref": "r1", "offset": -1}),
            json!({"ref": "r1", "offset": 1.5}),
            json!({"ref": "r1", "limit": 0}),
            json!({"ref": "r1", "limit": 4097}),
            json!({"ref": "r1", "extra": true}),
        ] {
            assert_eq!(
                parse_arguments(&bad).unwrap_err().code,
                "invalid-arguments",
                "{bad}"
            );
        }
    }

    #[test]
    fn precise_pages_shrink_on_code_point_boundaries_and_restore_original() {
        let text = format!("{}中文", "\"".repeat(3000));
        let item = RecallItem {
            reference: "r".into(),
            message_id: "message:c:1".into(),
            role: "tool",
            index: 1,
            text: text.clone(),
            provider_ids: Vec::new(),
            message: Value::Null,
        };
        let mut offset = 0usize;
        let mut restored = String::new();
        let mut pages = 0usize;
        loop {
            let (page, content) = recall_page(&item, offset, 4096, 4096).unwrap();
            assert!(content.len() <= 4096);
            let parsed: Value = serde_json::from_str(&content).unwrap();
            assert_eq!(parsed["offset"], offset);
            restored.push_str(&page.text);
            assert!(page.done || page.next_offset > offset);
            offset = page.next_offset;
            pages += 1;
            if page.done {
                break;
            }
        }
        assert!(pages >= 2);
        assert_eq!(restored, text);
        // Exact EOF produces an empty tail page.
        let (eof, _) = recall_page(&item, text.len(), 64, 4096).unwrap();
        assert_eq!(eof.text, "");
        assert_eq!(eof.offset, text.len());
        assert_eq!(eof.next_offset, text.len());
        assert!(eof.done);
        // Mid-codepoint offset and limit smaller than next codepoint fail.
        let zh_start = 3000;
        assert_eq!(
            recall_page(&item, zh_start + 1, 64, 4096).unwrap_err().code,
            "invalid-arguments"
        );
        assert_eq!(
            recall_page(&item, zh_start, 2, 4096).unwrap_err().code,
            "invalid-arguments"
        );
    }

    #[test]
    fn unit_129_is_reached_only_through_partial_next_and_cursor_is_bound_to_query() {
        let units: Vec<RecallUnit> = (0..=RECALL_PAGE_UNITS)
            .map(|index| RecallUnit {
                items: vec![RecallItem {
                    reference: format!("r{index}"),
                    message_id: format!("message:c:{index}"),
                    role: "tool",
                    index,
                    text: if index == 0 {
                        "唯一证据ALPHA129".into()
                    } else {
                        format!("noise-{index}")
                    },
                    provider_ids: Vec::new(),
                    message: Value::Null,
                }],
            })
            .collect();
        let mut authorized = 0usize;
        let (first, _) = recall_query(&units, "ALPHA129", "scope", None, 4096, |items| {
            authorized = items.len();
            Ok(())
        })
        .unwrap();
        assert_eq!(authorized, RECALL_PAGE_UNITS);
        assert_eq!(first["status"], "partial");
        assert_eq!(first["evidence"], json!([]));
        assert_eq!(first["synthesis"], "off");
        assert!(first["answer"].is_null());
        assert_eq!(first["citations"], json!([]));
        assert_eq!(first["next"]["query"], "ALPHA129");
        let cursor = first["next"]["cursor"].as_str().unwrap();

        let (second, _) =
            recall_query(&units, "ALPHA129", "scope", Some(cursor), 4096, |_| Ok(())).unwrap();
        assert_eq!(second["status"], "matches");
        assert_eq!(second["evidence"][0]["text"], "ALPHA129");
        assert_eq!(second["evidence"][0]["offset"], "唯一证据".len());
        assert!(second["next"].is_null());

        let mismatch = recall_query(&units, "其他问题", "scope", Some(cursor), 4096, |_| {
            Ok(())
        })
        .unwrap_err();
        assert_eq!(mismatch.code, "recall-not-found");
        assert_eq!(mismatch.details, Some(json!({"hint": NOT_FOUND_HINT})));
    }

    #[test]
    fn historical_namesake_is_not_recognized_as_system_recall_and_is_preserved() {
        let business = json!({
            "name": "recall",
            "description": "Legacy business recall tool.",
            "parameters": {"type": "object", "properties": {"id": {"type": "string"}}},
        });
        assert!(!declares_system_recall(&json!({"tools": [business]})));
        assert!(declares_system_recall(&json!({"tools": [spec()]})));
        let merged = with_recall_tools(Some(std::slice::from_ref(&business)));
        assert_eq!(merged[0], business);
        assert!(merged.iter().any(|tool| tool["name"] == "read_artifact"));
        assert!(!declares_system_recall(&json!({"tools": merged})));
    }
}
