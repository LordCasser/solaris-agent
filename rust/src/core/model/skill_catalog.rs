//! 按输入上限、当前 `read` 与双预算决定一次 answer 的技能目录披露。
//!
//! 输入预选的 `knowledge` 留在正文展开清单;目录、搜索命中或历史回执引入的
//! `skill:<id>` 只作为授权来源写进 `catalogSkills` 与 `sources`,绝不触发
//! `SKILL.md` 正文展开。大目录保持固定搜索提示,后续 answer 仅按本 turn 最近
//! 一次已配对的成功系统搜索结果开放精确加载。W-05 替换请求直接重放已冻结的
//! `skillDisclosure` 提示,不重跑本选择。

use std::collections::{BTreeMap, HashSet};

use serde_json::{Value, json};

use crate::core::tool::skill_tools::{
    SEARCH_HINT, SEARCH_SKILLS_NAME, SkillDisclosure, SkillDisclosureMode, SkillMeta,
    load_skill_spec, search_skills_spec,
};
use crate::errors::{Error, Result};
use crate::session::Decision;
use crate::session::skills::SkillCatalog;

const LIST_TAIL: &str = "需要正文时调用 load_skill，参数为列出的完整 ID。";
const SKILL_PREFIX: &str = "skill:";

/// 已冻结 `skillDisclosure` 对应的系统提示文本;搜索模式绝不列举条目。
pub(crate) fn disclosure_prompt(disclosure: &Value) -> Result<String> {
    let parsed = SkillDisclosure::from_value(disclosure)?;
    Ok(match parsed.mode {
        SkillDisclosureMode::Search => SEARCH_HINT.to_owned(),
        SkillDisclosureMode::List => list_prompt(&parsed.entries),
    })
}

/// 为一次 answer 请求附加技能目录披露与对应系统工具声明。
///
/// 目录为空或输入未冻结非空 `discoverableSkills` 时原样返回。任一候选读权不可
/// 确认在修改请求前即失败为 `authorization-unavailable`;目录预算连最小搜索声明
/// 都容不下时失败为 `skill-catalog-budget`。完整输入超出上下文窗口时仍保留声明,
/// 交由既有压缩与预算检查决定。
#[allow(clippy::too_many_arguments)]
pub(crate) fn disclose_answer_skills<R, E>(
    request: &mut Value,
    catalog: &SkillCatalog,
    input_record: Option<&Value>,
    records: &BTreeMap<String, Value>,
    messages: &[Value],
    turn_id: &str,
    request_id: &str,
    allowance: Option<u64>,
    mut read: R,
    mut estimate: E,
) -> Result<()>
where
    R: FnMut(&str) -> Result<Decision>,
    E: FnMut(&[Value], Option<&[Value]>) -> Result<u64>,
{
    if catalog.entries.is_empty() || catalog.catalog_budget_tokens < 1 {
        return Ok(());
    }
    let ceiling = discoverable_selection(input_record)?;
    let preselected: HashSet<String> = input_record
        .map(super::selection::skill_sources)
        .transpose()?
        .flatten()
        .unwrap_or_default()
        .into_iter()
        .map(|source| source[SKILL_PREFIX.len()..].to_owned())
        .collect();
    let Some(ceiling) = ceiling.filter(|items| !items.is_empty()) else {
        attach_consumed_tags(request, records, messages, &preselected);
        return Ok(());
    };
    let allowed: HashSet<&str> = ceiling.iter().map(String::as_str).collect();
    let mut eligible = Vec::new();
    for entry in &catalog.entries {
        if !allowed.contains(entry.id.as_str()) || preselected.contains(&entry.id) {
            continue;
        }
        match read(&entry.id)? {
            Decision::Allow => eligible.push(SkillMeta {
                id: entry.id.clone(),
                description: entry.description.clone(),
                when_to_use: entry.when_to_use.clone(),
            }),
            Decision::Deny => {}
            Decision::Unknown => return Err(Error::new("authorization-unavailable", 503)),
        }
    }
    if eligible.is_empty() {
        attach_consumed_tags(request, records, messages, &preselected);
        return Ok(());
    }
    let base_messages = request["messages"]
        .as_array()
        .cloned()
        .ok_or_else(corrupt)?;
    let base_tools = request.get("tools").and_then(Value::as_array).cloned();
    let base = estimate(&base_messages, base_tools.as_deref())?;

    let mut list_tools = base_tools.clone().unwrap_or_default();
    list_tools.push(load_skill_spec());
    let list_note = list_prompt(&eligible);
    let mut list_messages = base_messages.clone();
    list_messages.push(json!({"role": "system", "content": list_note}));
    let listed = estimate(&list_messages, Some(&list_tools))?;
    let fits_window = allowance.is_none_or(|limit| listed < limit);
    if listed.saturating_sub(base) <= catalog.catalog_budget_tokens && fits_window {
        let loadable = eligible.iter().map(|entry| entry.id.clone()).collect();
        let disclosure = SkillDisclosure {
            mode: SkillDisclosureMode::List,
            entries: eligible,
            loadable,
            catalog_budget_tokens: catalog.catalog_budget_tokens,
        };
        publish(
            request,
            disclosure,
            list_note,
            list_tools,
            records,
            messages,
            &preselected,
        );
        return Ok(());
    }

    let hits: Vec<SkillMeta> = latest_skill_hits(records, messages, turn_id, request_id)?
        .unwrap_or_default()
        .into_iter()
        .filter(|hit| eligible.iter().any(|entry| entry.id == hit.id))
        .collect();
    let mut search_tools = base_tools.unwrap_or_default();
    search_tools.push(search_skills_spec());
    if !hits.is_empty() {
        search_tools.push(load_skill_spec());
    }
    let mut search_messages = base_messages;
    search_messages.push(json!({"role": "system", "content": SEARCH_HINT}));
    let searched = estimate(&search_messages, Some(&search_tools))?;
    if searched.saturating_sub(base) > catalog.catalog_budget_tokens {
        return Err(Error::new("skill-catalog-budget", 400));
    }
    let disclosure = SkillDisclosure {
        mode: SkillDisclosureMode::Search,
        entries: eligible,
        loadable: hits.into_iter().map(|hit| hit.id).collect(),
        catalog_budget_tokens: catalog.catalog_budget_tokens,
    };
    publish(
        request,
        disclosure,
        SEARCH_HINT.to_owned(),
        search_tools,
        records,
        messages,
        &preselected,
    );
    Ok(())
}

fn list_prompt(entries: &[SkillMeta]) -> String {
    let mut lines = Vec::with_capacity(entries.len() * 3 + 2);
    lines.push("可加载的参考手册：".to_owned());
    for entry in entries {
        lines.push(format!("- id: {}", entry.id));
        lines.push(format!("  description: {}", entry.description));
        lines.push(format!("  whenToUse: {}", entry.when_to_use));
    }
    lines.push(LIST_TAIL.to_owned());
    lines.join("\n")
}

fn publish(
    request: &mut Value,
    disclosure: SkillDisclosure,
    note: String,
    tools: Vec<Value>,
    records: &BTreeMap<String, Value>,
    messages: &[Value],
    preselected: &HashSet<String>,
) {
    if let Some(existing) = request.get_mut("messages").and_then(Value::as_array_mut) {
        existing.push(json!({"role": "system", "content": note}));
    }
    request["tools"] = Value::Array(tools);
    let mut catalog_tags = Vec::new();
    if disclosure.mode == SkillDisclosureMode::List {
        for entry in &disclosure.entries {
            push_unique(&mut catalog_tags, format!("{SKILL_PREFIX}{}", entry.id));
        }
    }
    for tag in consumed_skill_tags(records, messages) {
        if !preselected.contains(&tag[SKILL_PREFIX.len()..]) {
            push_unique(&mut catalog_tags, tag);
        }
    }
    request["skillDisclosure"] = disclosure.to_value();
    record_catalog_tags(request, catalog_tags);
}

fn attach_consumed_tags(
    request: &mut Value,
    records: &BTreeMap<String, Value>,
    messages: &[Value],
    preselected: &HashSet<String>,
) {
    let mut catalog_tags = Vec::new();
    for tag in consumed_skill_tags(records, messages) {
        if !preselected.contains(&tag[SKILL_PREFIX.len()..]) {
            push_unique(&mut catalog_tags, tag);
        }
    }
    record_catalog_tags(request, catalog_tags);
}

fn record_catalog_tags(request: &mut Value, catalog_tags: Vec<String>) {
    if catalog_tags.is_empty() {
        return;
    }
    request["catalogSkills"] = json!(catalog_tags);
    let mut merged: Vec<String> = request
        .get("sources")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect();
    for tag in catalog_tags {
        push_unique(&mut merged, tag);
    }
    request["sources"] = json!(merged);
}

fn discoverable_selection(input_record: Option<&Value>) -> Result<Option<Vec<String>>> {
    let Some(selection) = input_record
        .and_then(|record| record.get("selection"))
        .and_then(Value::as_object)
    else {
        return Ok(None);
    };
    let Some(listed) = selection.get("discoverableSkills") else {
        return Ok(None);
    };
    let Some(items) = listed.as_array() else {
        return Err(corrupt());
    };
    let mut ids = Vec::with_capacity(items.len());
    for item in items {
        let Some(id) = item.as_str().filter(|id| !id.is_empty()) else {
            return Err(corrupt());
        };
        ids.push(id.to_owned());
    }
    Ok(Some(ids))
}

/// 本对话已消费历史中的非预选技能来源(工具回执的 `sources` 与助手请求上的 `catalogSkills`)。
pub(crate) fn consumed_skill_tags(
    records: &BTreeMap<String, Value>,
    messages: &[Value],
) -> Vec<String> {
    let mut found = Vec::new();
    for message in messages {
        if message["role"] == "tool"
            && let Some(call_ref) = message.get("callRef").and_then(Value::as_str)
            && let Some(saved) = records.get(&format!("call:{call_ref}"))
        {
            push_skill_tags(saved.get("sources"), &mut found);
        }
        if message["role"] == "assistant"
            && let Some(response_ref) = message.get("responseRef").and_then(Value::as_str)
            && let Some(saved) = records.get(&format!("request:{response_ref}"))
        {
            push_skill_tags(saved.get("catalogSkills"), &mut found);
        }
    }
    found
}

fn push_skill_tags(value: Option<&Value>, found: &mut Vec<String>) {
    let Some(items) = value.and_then(Value::as_array) else {
        return;
    };
    for item in items {
        if let Some(tag) = item.as_str()
            && tag.starts_with(SKILL_PREFIX)
            && tag.len() > SKILL_PREFIX.len()
        {
            push_unique(found, tag.to_owned());
        }
    }
}

fn push_unique(list: &mut Vec<String>, item: String) {
    if !list.iter().any(|existing| existing == &item) {
        list.push(item);
    }
}

/// 本输入、分支、对话与 turn 内最近一次已配对的成功系统 `search_skills` 命中列表。
///
/// 空命中返回 `Some(vec![])` 并清空更早命中;`None` 表示本 turn 尚未有过配对成功的系统搜索。
pub(crate) fn latest_skill_hits(
    records: &BTreeMap<String, Value>,
    messages: &[Value],
    turn_id: &str,
    request_id: &str,
) -> Result<Option<Vec<SkillMeta>>> {
    let mut receipts: Vec<(u64, &str)> = messages
        .iter()
        .filter_map(|message| {
            if message["role"] != "tool" || message["name"].as_str() != Some(SEARCH_SKILLS_NAME) {
                return None;
            }
            let call_ref = message.get("callRef").and_then(Value::as_str)?;
            let index = message.get("index").and_then(Value::as_u64).unwrap_or(0);
            Some((index, call_ref))
        })
        .collect();
    receipts.sort_by_key(|(index, _)| *index);
    let mut hits: Option<Vec<SkillMeta>> = None;
    for (_, call_ref) in receipts {
        let Some(saved) = records.get(&format!("call:{call_ref}")) else {
            continue;
        };
        if saved["status"].as_str() != Some("succeeded")
            || saved["turnId"].as_str() != Some(turn_id)
            || saved["requestId"].as_str() != Some(request_id)
        {
            continue;
        }
        let Some(raw_hits) = saved.get("skillHits").and_then(Value::as_array) else {
            continue;
        };
        let mut parsed = Vec::with_capacity(raw_hits.len());
        for item in raw_hits {
            parsed.push(SkillMeta::from_value(item)?);
        }
        hits = Some(parsed);
    }
    Ok(hits)
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}
