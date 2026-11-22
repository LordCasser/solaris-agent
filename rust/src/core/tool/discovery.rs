//! 延迟工具目录:单次回答的延迟展示、有界目录搜索与候选准入。
//!
//! 宿主的 `deferred_tools` 只改变一次回答中普通工具 schema 的展示方式。
//! 搜索只读一次已发布的注册表快照与当前 `read` 裁决,不派发目标、不刷新目录、
//! 也不采样模型。成功回执在同一提交中原子替换本 turn 的有序候选;下一普通回答
//! 按命中序试放放得下的完整 schema,并说明装入、预算落选、定义漂移与当前不可读。

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, LazyLock, Mutex};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::Registry;
use crate::definitions::{Replay, ToolDefinition};
use crate::errors::{Error, Result};

/// 系统延迟工具目录检索的保留工具名。
pub(crate) const SEARCH_TOOL_NAME: &str = "search_tools";

/// 一次成功检索回执的完整 UTF-8 JSON 字节上限。
pub(crate) const SEARCH_RECEIPT_BYTES: usize = 2048;

/// 一次检索至多返回的目录条目数。
pub(crate) const SEARCH_MATCH_LIMIT: usize = 5;

/// 冻结请求上模型可见的延迟准入状态说明前缀(历史搜索回执不是该说明)。
pub(crate) const DISCOVERY_NOTE_PREFIX: &str = "Deferred tools:";

/// `query` 去除首尾空白后的最大 UTF-8 字节数。
const QUERY_BYTES: usize = 256;

/// 随成功搜索回执提交的一条有序候选及其定义指纹。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DiscoveryCandidate {
    pub(crate) name: String,
    pub(crate) fingerprint: String,
}

impl DiscoveryCandidate {
    pub(crate) fn to_value(&self) -> Value {
        json!({
            "name": self.name,
            "fingerprint": self.fingerprint,
        })
    }
}

/// 写在成功 `search_tools` 调用记录上的候选替换事实。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DiscoveryCommit {
    pub(crate) request_ref: String,
    pub(crate) candidates: Vec<DiscoveryCandidate>,
}

impl DiscoveryCommit {
    pub(crate) fn to_value(&self) -> Value {
        json!({
            "requestRef": self.request_ref,
            "candidates": self
                .candidates
                .iter()
                .map(DiscoveryCandidate::to_value)
                .collect::<Vec<_>>(),
        })
    }
}

/// 一次延迟工具准入的结果:最终可见工具表、实际准入的候选及可选状态说明。
pub(crate) struct Admitted {
    pub(crate) tools: Vec<Value>,
    pub(crate) admitted: Vec<DiscoveryCandidate>,
    pub(crate) note: Option<String>,
}

/// 进程内冻结准入钉:防止后续刷新把已冻结请求转派给同名新处理器。
///
/// 冷恢复没有进程内钉,只接受当前发布注册表中指纹仍完全一致的定义。
static ADMISSION_PINS: LazyLock<Mutex<HashMap<String, HashMap<String, Arc<ToolDefinition>>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// 一条普通工具定义的稳定身份指纹:名称、描述、参数 schema、来源与 replay。
///
/// 后续刷新只要改动其中任意一项即视为不同定义。指纹不是 provider 字段也不是 schema。
pub(crate) fn definition_fingerprint(tool: &ToolDefinition) -> String {
    let payload = json!({
        "name": tool.name,
        "description": tool.description,
        "parameters": tool.parameters,
        "sources": tool.sources,
        "replay": match tool.replay {
            Replay::Safe => "safe",
            Replay::Unsafe => "unsafe",
        },
    });
    let serialized = serde_json::to_string(&payload).expect("tool definition serializes");
    format!("{:x}", Sha256::digest(serialized.as_bytes()))
}

/// 把刚读取的同一快照上的成功检索回执映射为带指纹的候选提交。
pub(crate) fn search_discovery(
    request_ref: &str,
    content: &str,
    registry: &Registry,
) -> Result<DiscoveryCommit> {
    if request_ref.is_empty() {
        return Err(Error::new("internal-error", 500));
    }
    let parsed: Value =
        serde_json::from_str(content).map_err(|_| Error::new("internal-error", 500))?;
    let Some(matches) = parsed.get("matches").and_then(Value::as_array) else {
        return Err(Error::new("internal-error", 500));
    };
    let mut candidates = Vec::with_capacity(matches.len());
    for item in matches {
        let Some(name) = item.get("name").and_then(Value::as_str) else {
            return Err(Error::new("internal-error", 500));
        };
        let Some(tool) = registry.get(name) else {
            return Err(Error::new("internal-error", 500));
        };
        candidates.push(DiscoveryCandidate {
            name: tool.name.clone(),
            fingerprint: definition_fingerprint(tool),
        });
    }
    Ok(DiscoveryCommit {
        request_ref: request_ref.to_owned(),
        candidates,
    })
}

/// 读取同一 turn 最新已配对的系统目录替换结果。
///
/// 只有回执已配对且发起它的请求仍证明声明了系统 `search_tools` schema 的成功调用才生效;
/// 空命中同样构成一次替换。后续已冻结普通回答若因预算收窄了集合,落选项在下一次成功搜索前
/// 保持退出。
pub(crate) fn committed_discovery(
    records: &BTreeMap<String, Value>,
    order: &[String],
    history: &[Value],
    turn_id: &str,
    request_id: &str,
) -> (bool, Vec<DiscoveryCandidate>) {
    let mut best_index: Option<u64> = None;
    let mut best_call: Option<String> = None;
    let mut best: Option<Vec<DiscoveryCandidate>> = None;

    for (id, value) in records {
        let Some(call_ref) = id.strip_prefix("call:") else {
            continue;
        };
        if value["callRef"].as_str() != Some(call_ref)
            || value["name"].as_str() != Some(SEARCH_TOOL_NAME)
            || value["status"].as_str() != Some("succeeded")
            || value["turnId"].as_str() != Some(turn_id)
            || value["requestId"].as_str() != Some(request_id)
        {
            continue;
        }
        let Some(discovery) = value.get("discovery").and_then(parse_discovery_commit) else {
            continue;
        };
        let Some(request) = records.get(&format!("request:{}", discovery.request_ref)) else {
            continue;
        };
        if !declares_system_search(request) {
            continue;
        }
        if request["owner"]["turnId"].as_str() != Some(turn_id)
            || request["owner"]["submissionId"].as_str() != Some(request_id)
        {
            continue;
        }
        let Some(receipt_index) = history.iter().find_map(|message| {
            (message["role"].as_str() == Some("tool")
                && message["callRef"].as_str() == Some(call_ref)
                && message["isError"].as_bool() != Some(true))
            .then(|| message["index"].as_u64())
            .flatten()
        }) else {
            continue;
        };
        if best_index.is_some_and(|current| receipt_index <= current) {
            continue;
        }
        best_index = Some(receipt_index);
        best_call = Some(id.clone());
        best = Some(discovery.candidates);
    }

    let (Some(best_call), Some(hits)) = (best_call, best) else {
        return (false, Vec::new());
    };

    let mut narrowed: Option<Vec<DiscoveryCandidate>> = None;
    let mut after = false;
    for id in order {
        if !after {
            if id == &best_call {
                after = true;
            }
            continue;
        }
        if !id.starts_with("request:") {
            continue;
        }
        let Some(value) = records.get(id) else {
            continue;
        };
        if let Some(admitted) = admission_of(value, turn_id, request_id) {
            narrowed = Some(
                admitted
                    .into_iter()
                    .filter(|item| {
                        hits.iter()
                            .any(|hit| hit.name == item.name && hit.fingerprint == item.fingerprint)
                    })
                    .collect(),
            );
        }
    }
    (true, narrowed.unwrap_or(hits))
}

/// 记住一次冻结实际准入的工具定义,防止后续刷新把已冻结请求转派给同名新处理器。
pub(crate) fn pin_admission(
    request_ref: &str,
    admitted: &[DiscoveryCandidate],
    registry: &Registry,
) {
    let mut pinned = HashMap::new();
    for item in admitted {
        if let Some(tool) = registry.get(&item.name)
            && definition_fingerprint(tool) == item.fingerprint
        {
            pinned.insert(item.name.clone(), Arc::clone(tool));
        }
    }
    let mut guard = ADMISSION_PINS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if pinned.is_empty() {
        guard.remove(request_ref);
    } else {
        guard.insert(request_ref.to_owned(), pinned);
    }
}

/// 读取一次冻结回答(或其 W-05 replacement 继承的源请求)钉住的原定义。
pub(crate) fn pinned_tool(
    request_ref: Option<&str>,
    replaces: Option<&str>,
    name: &str,
    fingerprint: &str,
) -> Option<Arc<ToolDefinition>> {
    let guard = ADMISSION_PINS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    for reference in [request_ref, replaces].into_iter().flatten() {
        if let Some(tool) = guard.get(reference).and_then(|map| map.get(name))
            && definition_fingerprint(tool) == fingerprint
        {
            return Some(Arc::clone(tool));
        }
    }
    None
}

/// 该 turn 自己的已冻结回答是否声明了系统目录工具(而非历史同名业务工具)。
pub(crate) fn turn_declares_system_search(
    records: &BTreeMap<String, Value>,
    turn_id: &str,
    request_id: &str,
) -> bool {
    if turn_id.is_empty() || request_id.is_empty() {
        return false;
    }
    records.iter().any(|(id, value)| {
        id.starts_with("request:")
            && value["owner"]["turnId"].as_str() == Some(turn_id)
            && value["owner"]["submissionId"].as_str() == Some(request_id)
            && declares_system_search(value)
    })
}

/// 按命中序试放完整 schema:放不下则跳过不截断,明确区分装入、预算落选、漂移与不可读。
///
/// `estimate` 对固定请求加上候选工具与状态说明按实际发送投影估算,判据与发送相同(`P < B`)。
/// `budget` 为 `None` 表示未设上下文窗口上限;为 `Some(b)` 时要求 `estimate < b`。
#[allow(clippy::too_many_arguments)]
pub(crate) fn admit_deferred<R, E>(
    fixed: &[Value],
    discoverable: &[String],
    searched: bool,
    candidates: &[DiscoveryCandidate],
    registry: &Registry,
    mut read: R,
    mut estimate: E,
    budget: Option<u64>,
) -> Result<Admitted>
where
    R: FnMut(&ToolDefinition) -> Result<bool>,
    E: FnMut(&[Value], Option<&str>) -> Result<u64>,
{
    if !searched {
        return Ok(Admitted {
            tools: fixed.to_vec(),
            admitted: Vec::new(),
            note: None,
        });
    }
    let ceiling: HashSet<&str> = discoverable.iter().map(String::as_str).collect();
    let mut drifted = Vec::new();
    let mut unreadable = Vec::new();
    let mut eligible: Vec<(DiscoveryCandidate, Value)> = Vec::new();
    let mut seen = HashSet::new();

    for candidate in candidates {
        if !seen.insert(candidate.name.as_str()) {
            continue;
        }
        let Some(tool) = registry.get(&candidate.name) else {
            drifted.push(candidate.name.clone());
            continue;
        };
        if !ceiling.contains(candidate.name.as_str())
            || definition_fingerprint(tool) != candidate.fingerprint
        {
            drifted.push(candidate.name.clone());
            continue;
        }
        if !read(tool)? {
            unreadable.push(candidate.name.clone());
            continue;
        }
        eligible.push((
            candidate.clone(),
            json!({
                "name": tool.name,
                "description": tool.description,
                "parameters": tool.parameters,
            }),
        ));
    }

    let mut chosen: Vec<usize> = Vec::new();
    for (index, _) in eligible.iter().enumerate() {
        let mut trial_indices = chosen.clone();
        trial_indices.push(index);
        let trial_names: Vec<&str> = trial_indices
            .iter()
            .map(|&i| eligible[i].0.name.as_str())
            .collect();
        let omitted_names: Vec<&str> = eligible
            .iter()
            .enumerate()
            .filter(|(i, _)| !trial_indices.contains(i))
            .map(|(_, (candidate, _))| candidate.name.as_str())
            .collect();
        let note = discovery_note(&trial_names, &omitted_names, &drifted, &unreadable);
        let mut trial_tools = Vec::with_capacity(fixed.len() + trial_indices.len());
        trial_tools.extend(fixed.iter().cloned());
        trial_tools.extend(trial_indices.iter().map(|&i| eligible[i].1.clone()));
        let tokens = estimate(&trial_tools, Some(&note))?;
        if budget.is_none_or(|limit| tokens < limit) {
            chosen.push(index);
        }
    }

    let chosen_names: Vec<&str> = chosen
        .iter()
        .map(|&i| eligible[i].0.name.as_str())
        .collect();
    let omitted_names: Vec<&str> = eligible
        .iter()
        .enumerate()
        .filter(|(i, _)| !chosen.contains(i))
        .map(|(_, (candidate, _))| candidate.name.as_str())
        .collect();
    let note = discovery_note(&chosen_names, &omitted_names, &drifted, &unreadable);
    let mut tools = Vec::with_capacity(fixed.len() + chosen.len());
    tools.extend(fixed.iter().cloned());
    tools.extend(chosen.iter().map(|&i| eligible[i].1.clone()));
    let admitted = chosen.into_iter().map(|i| eligible[i].0.clone()).collect();

    Ok(Admitted {
        tools,
        admitted,
        note: Some(note),
    })
}

/// 把延迟准入结果应用到尚未持久化的普通回答请求上。固定 schema 保持不动。
#[allow(clippy::too_many_arguments)]
pub(crate) fn apply_deferred_admission<R, E>(
    request: &mut Value,
    records: &BTreeMap<String, Value>,
    order: &[String],
    history: &[Value],
    registry: &Registry,
    read: R,
    estimate: E,
    budget: Option<u64>,
) -> Result<Vec<DiscoveryCandidate>>
where
    R: FnMut(&ToolDefinition) -> Result<bool>,
    E: FnMut(&[Value], Option<&str>) -> Result<u64>,
{
    let Some(fixed) = request.get("tools").and_then(Value::as_array).cloned() else {
        return Ok(Vec::new());
    };
    let Some(turn_id) = request["owner"]["turnId"].as_str().map(str::to_owned) else {
        return Ok(Vec::new());
    };
    let Some(submission_id) = request["owner"]["submissionId"].as_str().map(str::to_owned) else {
        return Ok(Vec::new());
    };
    let discoverable: Vec<String> = request
        .get("discoverableTools")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    let (searched, candidates) =
        committed_discovery(records, order, history, &turn_id, &submission_id);
    let outcome = admit_deferred(
        &fixed,
        &discoverable,
        searched,
        &candidates,
        registry,
        read,
        estimate,
        budget,
    )?;
    request["tools"] = Value::Array(outcome.tools);
    if let Some(note) = outcome.note {
        let mut messages = request["messages"].as_array().cloned().unwrap_or_default();
        messages.push(json!({"role": "system", "content": note}));
        request["messages"] = Value::Array(messages);
    }
    if !outcome.admitted.is_empty() {
        request["admittedTools"] = Value::Array(
            outcome
                .admitted
                .iter()
                .map(DiscoveryCandidate::to_value)
                .collect(),
        );
    }
    Ok(outcome.admitted)
}

/// 读取冻结请求上已有的延迟状态说明(供 W-05 replacement 继承)。
pub(crate) fn discovery_status_text(messages: &[Value]) -> Option<String> {
    messages.iter().rev().find_map(|message| {
        (message["role"].as_str() == Some("system"))
            .then(|| message["content"].as_str())
            .flatten()
            .filter(|content| content.starts_with(DISCOVERY_NOTE_PREFIX))
            .map(str::to_owned)
    })
}

/// 恢复一条已有合法目录证据但未配对回执的 `running` 系统搜索调用。
///
/// 只按原证据补完回执,不重查目录;未写下 `discovery` 的记录仍不产生候选。
pub(crate) fn saved_directory_receipt(record: &Value) -> Option<(Value, String)> {
    if record["name"].as_str() != Some(SEARCH_TOOL_NAME)
        || record["status"].as_str() != Some("running")
    {
        return None;
    }
    let body = record.get("evidence")?.get("value")?;
    let status = body.get("status")?.as_str()?;
    if status != "matches" && status != "no_match" {
        return None;
    }
    let matches = body.get("matches")?.as_array()?;
    let mut entries = Vec::with_capacity(matches.len());
    for item in matches {
        let name = item.get("name").and_then(Value::as_str)?;
        let description = item.get("description").and_then(Value::as_str)?;
        entries.push(DirectoryEntry {
            name: name.to_owned(),
            description: description.to_owned(),
            sources: Vec::new(),
        });
    }
    let content = if status == "no_match" && entries.is_empty() {
        r#"{"status":"no_match","matches":[]}"#.to_owned()
    } else if status == "matches" {
        encode_matches(&entries)
    } else {
        serde_json::to_string(body).ok()?
    };
    let mut closed = record.clone();
    if let Some(object) = closed.as_object_mut() {
        object.remove("error");
        object.insert("status".to_owned(), json!("succeeded"));
    }
    Some((closed, content))
}

fn discovery_note(
    admitted: &[&str],
    budget_omitted: &[&str],
    drifted: &[String],
    unreadable: &[String],
) -> String {
    let mut parts = vec![format!(
        "admitted {}",
        if admitted.is_empty() {
            "none".to_owned()
        } else {
            admitted.join(", ")
        }
    )];
    if !budget_omitted.is_empty() {
        parts.push(format!("budget omitted {}", budget_omitted.join(", ")));
    }
    if !drifted.is_empty() {
        parts.push(format!(
            "definition changed, search again for {}",
            drifted.join(", ")
        ));
    }
    if !unreadable.is_empty() {
        parts.push(format!(
            "not readable, search again for {}",
            unreadable.join(", ")
        ));
    }
    format!("{DISCOVERY_NOTE_PREFIX} {}.", parts.join("; "))
}

fn admission_of(value: &Value, turn_id: &str, request_id: &str) -> Option<Vec<DiscoveryCandidate>> {
    if value["purpose"].as_str() != Some("answer")
        || value["owner"]["turnId"].as_str() != Some(turn_id)
        || value["owner"]["submissionId"].as_str() != Some(request_id)
    {
        return None;
    }
    let messages = value.get("messages")?.as_array()?;
    let has_note = messages.iter().any(|message| {
        message["role"].as_str() == Some("system")
            && message["content"]
                .as_str()
                .is_some_and(|content| content.starts_with(DISCOVERY_NOTE_PREFIX))
    });
    if !has_note {
        return None;
    }
    let Some(items) = value.get("admittedTools").and_then(Value::as_array) else {
        return Some(Vec::new());
    };
    let mut admitted = Vec::with_capacity(items.len());
    for item in items {
        let Some(candidate) = parse_candidate(item) else {
            return Some(Vec::new());
        };
        admitted.push(candidate);
    }
    Some(admitted)
}

fn parse_discovery_commit(value: &Value) -> Option<DiscoveryCommit> {
    let request_ref = value
        .get("requestRef")
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())?;
    let items = value.get("candidates")?.as_array()?;
    let mut candidates = Vec::with_capacity(items.len());
    for item in items {
        candidates.push(parse_candidate(item)?);
    }
    Some(DiscoveryCommit {
        request_ref: request_ref.to_owned(),
        candidates,
    })
}

fn parse_candidate(value: &Value) -> Option<DiscoveryCandidate> {
    let name = value
        .get("name")
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())?;
    let fingerprint = value
        .get("fingerprint")
        .and_then(Value::as_str)
        .filter(|hex| is_sha256_hex(hex))?;
    Some(DiscoveryCandidate {
        name: name.to_owned(),
        fingerprint: fingerprint.to_owned(),
    })
}

pub(crate) fn is_sha256_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

/// 系统 `search_tools` 的模型可见工具声明。
pub(crate) fn spec() -> Value {
    json!({
        "name": SEARCH_TOOL_NAME,
        "description": "Search the deferred tool directory. Accepts only {query: string}. Returns {status, matches}; each match is {name, description}.",
        "parameters": {
            "type": "object",
            "properties": {
                "query": { "type": "string" }
            },
            "required": ["query"]
        }
    })
}

/// 冻结请求上的工具表是否声明了系统 `search_tools` schema(而非历史同名业务工具)。
pub(crate) fn declares_system_search(request: &Value) -> bool {
    let expected = spec();
    request
        .get("tools")
        .and_then(Value::as_array)
        .is_some_and(|tools| {
            tools
                .iter()
                .find(|tool| tool["name"].as_str() == Some(SEARCH_TOOL_NAME))
                .is_some_and(|declared| declared == &expected)
        })
}

/// 一次回答应用 `deferred_tools` 后的可见工具表与私有可发现上限。
pub(crate) struct Presented {
    pub(crate) specs: Vec<Value>,
    pub(crate) discoverable: Vec<String>,
}

/// 隐藏落入延迟名单的普通工具 schema;交集非空时注入系统 `search_tools`。
///
/// 系统工具 schema 保持原样;交集为空或原本无工具时原样返回,不增加 `search_tools`。
pub(crate) fn present_deferred(specs: &[Value], deferred: Option<&[String]>) -> Presented {
    let Some(deferred) = deferred.filter(|names| !names.is_empty()) else {
        return Presented {
            specs: specs.to_vec(),
            discoverable: Vec::new(),
        };
    };
    if specs.is_empty() {
        return Presented {
            specs: Vec::new(),
            discoverable: Vec::new(),
        };
    }
    let hidden: HashSet<&str> = deferred.iter().map(String::as_str).collect();
    let mut discoverable = Vec::new();
    let mut visible = Vec::with_capacity(specs.len() + 1);
    for entry in specs {
        if let Some(name) = entry["name"].as_str()
            && hidden.contains(name)
        {
            discoverable.push(name.to_owned());
        } else {
            visible.push(entry.clone());
        }
    }
    if discoverable.is_empty() {
        return Presented {
            specs: specs.to_vec(),
            discoverable: Vec::new(),
        };
    }
    visible.push(spec());
    Presented {
        specs: visible,
        discoverable,
    }
}

/// 严格校验 `{query: string}`:拒绝额外字段,去首尾空白后为 1..=256 UTF-8 字节。
pub(crate) fn parse_query(value: &Value) -> Result<Value> {
    let invalid = || {
        Error::new("invalid-arguments", 400).with_details(json!({
            "constraint": "arguments",
            "field": "$.query",
            "expected": "string",
        }))
    };
    let Some(fields) = value.as_object() else {
        return Err(invalid());
    };
    if fields.len() != 1 {
        return Err(invalid());
    }
    let Some(raw) = fields.get("query").and_then(Value::as_str) else {
        return Err(invalid());
    };
    let query = raw.trim();
    if !(1..=QUERY_BYTES).contains(&query.len()) {
        return Err(invalid());
    }
    Ok(json!({ "query": query }))
}

/// 一次已发布快照中一条可读的目录项。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DirectoryEntry {
    pub(crate) name: String,
    pub(crate) description: String,
    pub(crate) sources: Vec<String>,
}

/// 单条注册定义的目录读取来源:`tool-definition:<完整注册名>` 加该定义声明的来源。
pub(crate) fn directory_sources(tool: &ToolDefinition) -> Vec<String> {
    let mut sources = Vec::with_capacity(tool.sources.len() + 1);
    sources.push(format!("tool-definition:{}", tool.name));
    for source in &tool.sources {
        if !sources.contains(source) {
            sources.push(source.clone());
        }
    }
    sources
}

/// 在当前可读条目内匹配并排序:精确注册名优先,同分按完整注册名字节序。
pub(crate) fn rank_directory(query: &str, entries: &[DirectoryEntry]) -> Vec<DirectoryEntry> {
    let tokens: Vec<&str> = query
        .split(|c: char| !(c.is_ascii_alphanumeric() || matches!(c, '_' | '-')))
        .filter(|token| !token.is_empty() && *token != query)
        .collect();
    struct Ranked {
        entry: DirectoryEntry,
        tier: u8,
        token_hits: usize,
    }
    let mut ranked: Vec<Ranked> = entries
        .iter()
        .filter_map(|entry| {
            let exact = entry.name == query;
            let phrase = entry.name.contains(query) || entry.description.contains(query);
            let token_hits = tokens
                .iter()
                .filter(|token| entry.name.contains(**token) || entry.description.contains(**token))
                .count();
            let tier = if exact {
                Some(0)
            } else if phrase {
                Some(1)
            } else if token_hits > 0 {
                Some(2)
            } else {
                None
            }?;
            Some(Ranked {
                entry: entry.clone(),
                tier,
                token_hits,
            })
        })
        .collect();
    ranked.sort_by(|left, right| {
        left.tier
            .cmp(&right.tier)
            .then_with(|| {
                if left.tier == 2 {
                    right.token_hits.cmp(&left.token_hits)
                } else {
                    Ordering::Equal
                }
            })
            .then_with(|| left.entry.name.as_bytes().cmp(right.entry.name.as_bytes()))
    });
    ranked.into_iter().map(|item| item.entry).collect()
}

/// 一次成功检索的有界回执文本与实际交付的条目集合。
pub(crate) struct DirectoryReceipt {
    pub(crate) content: String,
    pub(crate) delivered: Vec<DirectoryEntry>,
}

/// 生成完整 UTF-8 JSON 回执(至多 5 项、2048 字节):只缩短描述,不截断名称。
pub(crate) fn directory_receipt(entries: &[DirectoryEntry]) -> Result<DirectoryReceipt> {
    if entries.is_empty() {
        return Ok(DirectoryReceipt {
            content: r#"{"status":"no_match","matches":[]}"#.to_owned(),
            delivered: Vec::new(),
        });
    }
    let mut delivered: Vec<DirectoryEntry> =
        entries.iter().take(SEARCH_MATCH_LIMIT).cloned().collect();
    let mut index = delivered.len();
    while index > 0 && encode_matches(&delivered).len() > SEARCH_RECEIPT_BYTES {
        index -= 1;
        let original = delivered[index].description.clone();
        let boundaries: Vec<usize> = std::iter::once(0)
            .chain(
                original
                    .char_indices()
                    .map(|(offset, ch)| offset + ch.len_utf8()),
            )
            .collect();
        let mut low = 0usize;
        let mut high = boundaries.len() - 1;
        while low < high {
            let mid = (low + high).div_ceil(2);
            delivered[index].description = original[..boundaries[mid]].to_owned();
            if encode_matches(&delivered).len() <= SEARCH_RECEIPT_BYTES {
                low = mid;
            } else {
                high = mid - 1;
            }
        }
        delivered[index].description = original[..boundaries[low]].to_owned();
    }
    let content = encode_matches(&delivered);
    if content.len() > SEARCH_RECEIPT_BYTES {
        return Err(Error::new("internal-error", 500));
    }
    Ok(DirectoryReceipt { content, delivered })
}

fn encode_matches(entries: &[DirectoryEntry]) -> String {
    let mut out = String::from(r#"{"status":"matches","matches":["#);
    for (index, entry) in entries.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        out.push_str(r#"{"name":"#);
        out.push_str(&serde_json::to_string(&entry.name).expect("string serializes"));
        out.push_str(r#","description":"#);
        out.push_str(&serde_json::to_string(&entry.description).expect("string serializes"));
        out.push('}');
    }
    out.push_str("]}");
    out
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{
        DirectoryEntry, SEARCH_RECEIPT_BYTES, declares_system_search, directory_receipt,
        parse_query, present_deferred, rank_directory, spec,
    };

    fn entry(name: &str, description: &str) -> DirectoryEntry {
        DirectoryEntry {
            name: name.into(),
            description: description.into(),
            sources: vec![format!("tool-definition:{name}")],
        }
    }

    #[test]
    fn present_deferred_hides_intersection_and_adds_search_only_when_nonempty() {
        let specs = vec![
            json!({"name": "clock", "description": "Read clock", "parameters": {"type": "object"}}),
            json!({"name": "orders_lookup", "description": "Look up", "parameters": {"type": "object"}}),
            json!({"name": "read_artifact", "description": "Read", "parameters": {"type": "object"}}),
        ];
        let untouched = present_deferred(&specs, None);
        assert_eq!(untouched.specs, specs);
        assert!(untouched.discoverable.is_empty());

        let empty_hit = present_deferred(&specs, Some(&["other".to_owned()]));
        assert_eq!(empty_hit.specs, specs);
        assert!(empty_hit.discoverable.is_empty());

        let presented = present_deferred(&specs, Some(&["orders_lookup".to_owned()]));
        assert_eq!(presented.discoverable, vec!["orders_lookup"]);
        let names: Vec<&str> = presented
            .specs
            .iter()
            .filter_map(|item| item["name"].as_str())
            .collect();
        assert_eq!(names, vec!["clock", "read_artifact", "search_tools"]);
        assert!(declares_system_search(&json!({"tools": presented.specs})));
        assert!(!declares_system_search(&json!({
            "tools": [{"name": "search_tools", "description": "legacy", "parameters": {"type": "object"}}]
        })));
    }

    #[test]
    fn parse_query_enforces_exact_key_and_utf8_byte_bounds() {
        assert_eq!(
            parse_query(&json!({"query": "  orders  "})).unwrap(),
            json!({"query": "orders"})
        );
        assert_eq!(
            parse_query(&json!({"query": "a".repeat(256)})).unwrap()["query"]
                .as_str()
                .unwrap()
                .len(),
            256
        );
        for bad in [
            json!({}),
            json!({"query": "   "}),
            json!({"query": "a".repeat(257)}),
            json!({"query": "界".repeat(86)}),
            json!({"query": "clock", "limit": 1}),
            json!({"query": 42}),
        ] {
            let err = parse_query(&bad).unwrap_err();
            assert_eq!(err.code, "invalid-arguments");
            assert_eq!(err.details.unwrap()["field"], "$.query");
        }
    }

    #[test]
    fn rank_and_receipt_enforce_order_cap_and_utf8_json_budget() {
        let ranked = rank_directory(
            "exact_hit",
            &[
                entry("other_hit", "exact_hit mentioned"),
                entry("exact_hit", "other"),
            ],
        );
        assert_eq!(
            ranked
                .iter()
                .map(|item| item.name.as_str())
                .collect::<Vec<_>>(),
            vec!["exact_hit", "other_hit"]
        );

        let tied = rank_directory(
            "shared",
            &[entry("b_item", "shared"), entry("a_item", "shared")],
        );
        assert_eq!(
            tied.iter()
                .map(|item| item.name.as_str())
                .collect::<Vec<_>>(),
            vec!["a_item", "b_item"]
        );

        let long_desc = "界\"".repeat(1200);
        let receipt = directory_receipt(&[entry("long_lookup", &long_desc)]).unwrap();
        assert!(receipt.content.len() <= SEARCH_RECEIPT_BYTES);
        let parsed: serde_json::Value = serde_json::from_str(&receipt.content).unwrap();
        assert_eq!(parsed["status"], "matches");
        assert_eq!(parsed["matches"][0]["name"], "long_lookup");
        assert!(parsed["matches"][0]["description"].as_str().unwrap().len() < long_desc.len());

        let none = directory_receipt(&[]).unwrap();
        assert_eq!(none.content, r#"{"status":"no_match","matches":[]}"#);
        assert!(none.delivered.is_empty());
        assert_eq!(spec()["name"], "search_tools");
    }

    #[test]
    fn committed_discovery_rejects_business_namesake_and_narrows_after_budget_omission() {
        use std::collections::BTreeMap;

        use super::{DiscoveryCandidate, committed_discovery};

        let fp_a = "a".repeat(64);
        let fp_b = "b".repeat(64);
        let business_records = BTreeMap::from([
            (
                "request:old".to_owned(),
                json!({
                    "purpose": "answer",
                    "tools": [{"name": "search_tools", "description": "Business lookup.", "parameters": {"type": "object", "properties": {}}}],
                    "owner": {"turnId": "turn-old", "submissionId": "input-old"},
                }),
            ),
            (
                "call:old".to_owned(),
                json!({
                    "callRef": "old",
                    "name": "search_tools",
                    "status": "succeeded",
                    "turnId": "turn-old",
                    "requestId": "input-old",
                    "discovery": {"requestRef": "old", "candidates": [{"name": "alpha", "fingerprint": fp_a}]},
                }),
            ),
        ]);
        let order = vec!["request:old".to_owned(), "call:old".to_owned()];
        let history = vec![json!({"index": 1, "role": "tool", "callRef": "old", "isError": false})];
        assert_eq!(
            committed_discovery(&business_records, &order, &history, "turn-old", "input-old"),
            (false, Vec::new())
        );

        let system_records = BTreeMap::from([
            (
                "request:r1".to_owned(),
                json!({
                    "purpose": "answer",
                    "tools": [spec()],
                    "owner": {"turnId": "t1", "submissionId": "s1"},
                }),
            ),
            (
                "call:c1".to_owned(),
                json!({
                    "callRef": "c1",
                    "name": "search_tools",
                    "status": "succeeded",
                    "turnId": "t1",
                    "requestId": "s1",
                    "discovery": {
                        "requestRef": "r1",
                        "candidates": [
                            {"name": "alpha", "fingerprint": fp_a},
                            {"name": "beta", "fingerprint": fp_b},
                        ],
                    },
                }),
            ),
            (
                "request:r2".to_owned(),
                json!({
                    "purpose": "answer",
                    "tools": [spec()],
                    "messages": [{"role": "system", "content": "Deferred tools: admitted beta; budget omitted alpha."}],
                    "admittedTools": [{"name": "beta", "fingerprint": fp_b}],
                    "owner": {"turnId": "t1", "submissionId": "s1"},
                }),
            ),
        ]);
        let order_before = vec!["request:r1".to_owned(), "call:c1".to_owned()];
        let history_s1 =
            vec![json!({"index": 2, "role": "tool", "callRef": "c1", "isError": false})];
        assert_eq!(
            committed_discovery(&system_records, &order_before, &history_s1, "t1", "s1"),
            (
                true,
                vec![
                    DiscoveryCandidate {
                        name: "alpha".into(),
                        fingerprint: fp_a.clone()
                    },
                    DiscoveryCandidate {
                        name: "beta".into(),
                        fingerprint: fp_b.clone()
                    },
                ]
            )
        );
        let order_after = vec![
            "request:r1".to_owned(),
            "call:c1".to_owned(),
            "request:r2".to_owned(),
        ];
        assert_eq!(
            committed_discovery(&system_records, &order_after, &history_s1, "t1", "s1"),
            (
                true,
                vec![DiscoveryCandidate {
                    name: "beta".into(),
                    fingerprint: fp_b
                }]
            )
        );
    }

    #[test]
    fn admit_deferred_skips_oversized_and_reports_drift_and_unreadable() {
        use std::collections::HashMap;
        use std::sync::Arc;

        use super::{
            DiscoveryCandidate, admit_deferred, definition_fingerprint, saved_directory_receipt,
        };
        use crate::definitions::{Replay, ToolDefinition};

        let make = |name: &str, desc: &str| {
            Arc::new(ToolDefinition {
                name: name.into(),
                description: desc.into(),
                parameters: json!({"type": "object", "properties": {}}),
                parse: None,
                execute: Arc::new(|_| Box::pin(async { Ok(json!("ok")) })),
                to_model: None,
                sources: Vec::new(),
                replay: Replay::Unsafe,
            })
        };
        let alpha = make("alpha", "alpha orders");
        let beta = make("beta", "beta orders");
        let gamma = make("gamma", "gamma orders");
        let fp_alpha = definition_fingerprint(&alpha);
        let fp_beta = definition_fingerprint(&beta);
        let fp_gamma = definition_fingerprint(&gamma);
        let mut registry = HashMap::new();
        registry.insert("alpha".to_owned(), Arc::clone(&alpha));
        registry.insert("beta".to_owned(), Arc::clone(&beta));
        registry.insert("gamma".to_owned(), Arc::clone(&gamma));

        let candidates = vec![
            DiscoveryCandidate {
                name: "alpha".into(),
                fingerprint: fp_alpha,
            },
            DiscoveryCandidate {
                name: "beta".into(),
                fingerprint: fp_beta,
            },
            DiscoveryCandidate {
                name: "gamma".into(),
                fingerprint: "0".repeat(64),
            },
        ];
        let fixed = vec![spec()];
        let discoverable = vec!["alpha".to_owned(), "beta".to_owned(), "gamma".to_owned()];
        let admitted = admit_deferred(
            &fixed,
            &discoverable,
            true,
            &candidates,
            &registry,
            |tool| Ok(tool.name != "beta"),
            |tools, _| {
                if tools.iter().any(|t| t["name"] == "alpha") {
                    Ok(100)
                } else {
                    Ok(10)
                }
            },
            Some(50),
        )
        .unwrap();
        assert!(admitted.admitted.is_empty());
        let note = admitted.note.unwrap();
        assert!(note.contains("admitted none"));
        assert!(note.contains("budget omitted alpha"));
        assert!(note.contains("definition changed, search again for gamma"));
        assert!(note.contains("not readable, search again for beta"));

        let running_with_evidence = json!({
            "callRef": "c1",
            "name": "search_tools",
            "status": "running",
            "evidence": {"value": {"status": "matches", "matches": [{"name": "alpha", "description": "alpha orders"}]}},
        });
        let (closed, content) = saved_directory_receipt(&running_with_evidence).unwrap();
        assert_eq!(closed["status"], "succeeded");
        assert!(closed.get("discovery").is_none());
        assert_eq!(
            content,
            r#"{"status":"matches","matches":[{"name":"alpha","description":"alpha orders"}]}"#
        );
        let _ = fp_gamma;
    }
}
