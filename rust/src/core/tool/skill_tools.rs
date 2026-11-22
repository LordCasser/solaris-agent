//! 系统技能发现工具:`search_skills` 与 `load_skill`。
//!
//! 身份只认冻结请求上的精确系统 schema 与 `skillDisclosure`,不凭工具名猜测,
//! 历史同名业务工具保持原定义与执行路径。两工具均只读本 session 私有快照,
//! 不扫描部署目录、不跟随符号链接、不返回冻结可加载集之外的正文。

use std::collections::BTreeMap;

use serde_json::{Map, Value, json};

use super::projection::PROJECTION_LIMIT;
use crate::errors::{Error, Result};
use crate::session::Decision;

pub(crate) const SEARCH_SKILLS_NAME: &str = "search_skills";
pub(crate) const LOAD_SKILL_NAME: &str = "load_skill";
/// 完整目录超出预算时的固定通用提示,不拼接任何受限条目或统计。
pub(crate) const SEARCH_HINT: &str = "可搜索本会话的参考手册，按返回的完整 ID 加载";

const QUERY_BYTES: usize = 256;
const SEARCH_LIMIT: usize = 5;

/// 一条冻结的可发现技能元数据。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SkillMeta {
    pub id: String,
    pub description: String,
    pub when_to_use: String,
}

impl SkillMeta {
    pub(crate) fn to_value(&self) -> Value {
        json!({
            "id": self.id,
            "description": self.description,
            "whenToUse": self.when_to_use,
        })
    }

    pub(crate) fn from_value(value: &Value) -> Result<Self> {
        let obj = value.as_object().ok_or_else(corrupt)?;
        if obj.len() != 3 {
            return Err(corrupt());
        }
        let id = obj
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(corrupt)?;
        let description = obj
            .get("description")
            .and_then(Value::as_str)
            .ok_or_else(corrupt)?;
        let when_to_use = obj
            .get("whenToUse")
            .and_then(Value::as_str)
            .ok_or_else(corrupt)?;
        Ok(Self {
            id: id.to_owned(),
            description: description.to_owned(),
            when_to_use: when_to_use.to_owned(),
        })
    }
}

/// 一次 answer 冻结的技能披露模式。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SkillDisclosureMode {
    List,
    Search,
}

impl SkillDisclosureMode {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::List => "list",
            Self::Search => "search",
        }
    }
}

/// 一次 answer 冻结的技能目录披露事实。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SkillDisclosure {
    pub mode: SkillDisclosureMode,
    pub entries: Vec<SkillMeta>,
    pub loadable: Vec<String>,
    pub catalog_budget_tokens: u64,
}

impl SkillDisclosure {
    pub(crate) fn to_value(&self) -> Value {
        json!({
            "mode": self.mode.as_str(),
            "entries": self.entries.iter().map(SkillMeta::to_value).collect::<Vec<_>>(),
            "loadable": self.loadable,
            "catalogBudgetTokens": self.catalog_budget_tokens,
        })
    }

    pub(crate) fn from_value(value: &Value) -> Result<Self> {
        let obj = value.as_object().ok_or_else(corrupt)?;
        let mode = match obj.get("mode").and_then(Value::as_str) {
            Some("list") => SkillDisclosureMode::List,
            Some("search") => SkillDisclosureMode::Search,
            _ => return Err(corrupt()),
        };
        let raw_entries = obj
            .get("entries")
            .and_then(Value::as_array)
            .ok_or_else(corrupt)?;
        let mut entries = Vec::with_capacity(raw_entries.len());
        for item in raw_entries {
            entries.push(SkillMeta::from_value(item)?);
        }
        let raw_loadable = obj
            .get("loadable")
            .and_then(Value::as_array)
            .ok_or_else(corrupt)?;
        let mut loadable = Vec::with_capacity(raw_loadable.len());
        for item in raw_loadable {
            let id = item
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or_else(corrupt)?;
            loadable.push(id.to_owned());
        }
        let catalog_budget_tokens = obj
            .get("catalogBudgetTokens")
            .and_then(Value::as_u64)
            .filter(|budget| *budget >= 1)
            .ok_or_else(corrupt)?;
        Ok(Self {
            mode,
            entries,
            loadable,
            catalog_budget_tokens,
        })
    }
}

/// 系统 `search_skills` 的模型可见工具声明。
pub(crate) fn search_skills_spec() -> Value {
    json!({
        "name": SEARCH_SKILLS_NAME,
        "description": "Search the session skill catalog. Accepts only {query: string}. Returns {items: [{id, description, whenToUse}]}.",
        "parameters": {
            "type": "object",
            "properties": {
                "query": { "type": "string" }
            },
            "required": ["query"],
            "additionalProperties": false
        }
    })
}

/// 系统 `load_skill` 的模型可见工具声明。
pub(crate) fn load_skill_spec() -> Value {
    json!({
        "name": LOAD_SKILL_NAME,
        "description": "Load one skill by its exact id. Accepts only {id: string}. Returns {id, body}.",
        "parameters": {
            "type": "object",
            "properties": {
                "id": { "type": "string" }
            },
            "required": ["id"],
            "additionalProperties": false
        }
    })
}

/// 工具表是否包含精确系统 `search_skills` schema(排除历史同名业务工具)。
pub(crate) fn declares_skill_search_tools(tools: Option<&[Value]>) -> bool {
    declares(tools, &search_skills_spec())
}

/// 工具表是否包含精确系统 `load_skill` schema(排除历史同名业务工具)。
pub(crate) fn declares_skill_load_tools(tools: Option<&[Value]>) -> bool {
    declares(tools, &load_skill_spec())
}

/// 冻结请求是否以系统身份声明了 `search_skills`。
pub(crate) fn declares_system_skill_search(request: &Value) -> bool {
    let Some(disclosure) = request.get("skillDisclosure") else {
        return false;
    };
    disclosure.get("mode").and_then(Value::as_str) == Some("search")
        && declares_skill_search_tools(
            request
                .get("tools")
                .and_then(Value::as_array)
                .map(Vec::as_slice),
        )
}

/// 冻结请求是否以系统身份声明了 `load_skill`。
pub(crate) fn declares_system_skill_load(request: &Value) -> bool {
    let Some(disclosure) = request.get("skillDisclosure") else {
        return false;
    };
    let wants_load = disclosure.get("mode").and_then(Value::as_str) == Some("list")
        || disclosure
            .get("loadable")
            .and_then(Value::as_array)
            .is_some_and(|items| !items.is_empty());
    wants_load
        && declares_skill_load_tools(
            request
                .get("tools")
                .and_then(Value::as_array)
                .map(Vec::as_slice),
        )
}

fn declares(tools: Option<&[Value]>, expected: &Value) -> bool {
    let name = expected["name"].as_str().unwrap_or_default();
    tools.is_some_and(|list| {
        list.iter()
            .find(|tool| tool["name"].as_str() == Some(name))
            .is_some_and(|declared| declared == expected)
    })
}

/// 该 turn 自己的已冻结回答是否以系统身份声明了指定技能工具(排除历史同名业务工具)。
///
/// 只认 `skillDisclosure` 与精确系统 schema;工具名、相似 schema 或模型参数均不构成身份。
pub(crate) fn turn_declares_system_skill(
    records: &BTreeMap<String, Value>,
    turn_id: &str,
    request_id: &str,
    name: &str,
) -> bool {
    if turn_id.is_empty() || request_id.is_empty() {
        return false;
    }
    let check: fn(&Value) -> bool = match name {
        SEARCH_SKILLS_NAME => declares_system_skill_search,
        LOAD_SKILL_NAME => declares_system_skill_load,
        _ => return false,
    };
    records.iter().any(|(id, value)| {
        id.starts_with("request:")
            && value["owner"]["turnId"].as_str() == Some(turn_id)
            && value["owner"]["submissionId"].as_str() == Some(request_id)
            && check(value)
    })
}

/// 恢复一条已有精确已提交回执证据但未配对的 `running` 系统技能调用。
///
/// 只按原证据补配对一次,不重新搜索、不重新加载、不重读快照或目录:
/// - `search_skills`:精确 `{items: [{id, description, whenToUse}, ...]}`,同时写回 `skillHits`。
/// - `load_skill`:精确 `{id, body}`(`id` 非空字符串,`body` 字符串),无多余字段。
/// 其余任何形态(包括同名业务工具)一律返回 `None`,交由调用方按结果未知收束。
pub(crate) fn saved_skill_receipt(record: &Value) -> Option<(Value, String)> {
    if record["status"].as_str() != Some("running") {
        return None;
    }
    let body = record.get("evidence")?.get("value")?;
    let fields = body.as_object()?;
    match record["name"].as_str()? {
        SEARCH_SKILLS_NAME => {
            let hits = search_items(fields)?;
            let content = serde_json::to_string(body).ok()?;
            let mut sources: Vec<String> = Vec::with_capacity(hits.len());
            for item in &hits {
                let tag = format!("skill:{}", item.id);
                if !sources.contains(&tag) {
                    sources.push(tag);
                }
            }
            let mut closed = record.clone();
            if let Some(object) = closed.as_object_mut() {
                object.remove("error");
                object.insert("status".to_owned(), json!("succeeded"));
                object.insert("sources".to_owned(), json!(sources));
                object.insert(
                    "skillHits".to_owned(),
                    Value::Array(hits.iter().map(SkillMeta::to_value).collect()),
                );
            }
            Some((closed, content))
        }
        LOAD_SKILL_NAME => {
            if !load_body(fields) {
                return None;
            }
            let skill_id = fields.get("id")?.as_str()?;
            let content = serde_json::to_string(body).ok()?;
            let mut closed = record.clone();
            if let Some(object) = closed.as_object_mut() {
                object.remove("error");
                object.insert("status".to_owned(), json!("succeeded"));
                object.insert("sources".to_owned(), json!([format!("skill:{skill_id}")]));
            }
            Some((closed, content))
        }
        _ => None,
    }
}

fn search_items(fields: &Map<String, Value>) -> Option<Vec<SkillMeta>> {
    if fields.len() != 1 {
        return None;
    }
    let items = fields.get("items")?.as_array()?;
    let mut hits = Vec::with_capacity(items.len());
    for item in items {
        hits.push(SkillMeta::from_value(item).ok()?);
    }
    Some(hits)
}

fn load_body(fields: &Map<String, Value>) -> bool {
    fields.len() == 2
        && fields
            .get("id")
            .and_then(Value::as_str)
            .is_some_and(|id| !id.is_empty())
        && fields.get("body").and_then(Value::as_str).is_some()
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
    if query.is_empty() || query.len() > QUERY_BYTES {
        return Err(invalid());
    }
    Ok(json!({ "query": query }))
}

/// 严格校验 `{id: string}`:拒绝额外字段与空串;不做成员资格判断。
pub(crate) fn parse_load(value: &Value) -> Result<Value> {
    let invalid = || {
        Error::new("invalid-arguments", 400).with_details(json!({
            "constraint": "arguments",
            "field": "$.id",
            "expected": "string",
        }))
    };
    let Some(fields) = value.as_object() else {
        return Err(invalid());
    };
    if fields.len() != 1 {
        return Err(invalid());
    }
    let Some(id) = fields.get("id").and_then(Value::as_str) else {
        return Err(invalid());
    };
    if id.is_empty() {
        return Err(invalid());
    }
    Ok(json!({ "id": id }))
}

pub(crate) struct SkillSearchReceipt {
    pub content: String,
    pub sources: Vec<String>,
    pub hits: Vec<SkillMeta>,
}

pub(crate) struct SkillLoadReceipt {
    pub content: String,
    pub sources: Vec<String>,
}

/// 在冻结元数据内检索当前可读条目。
///
/// 明确拒绝的条目不参与匹配、排序或计数;任一读取权不可确认则整次检索失败为
/// `authorization-unavailable`。精确 ID 优先,其余字面子串按宿主声明顺序。至多 5 项,
/// 只裁掉整项;有匹配却连一个完整条目也装不下时返回 `skill-catalog-budget`。
pub(crate) fn skill_search<F>(
    disclosure: &SkillDisclosure,
    prepared: &Value,
    mut read: F,
) -> Result<SkillSearchReceipt>
where
    F: FnMut(&str) -> Result<Decision>,
{
    let Some(query) = prepared.get("query").and_then(Value::as_str) else {
        return Err(Error::new("internal-error", 500));
    };
    let mut visible = Vec::new();
    for entry in &disclosure.entries {
        match read(&entry.id)? {
            Decision::Allow => visible.push(entry.clone()),
            Decision::Deny => {}
            Decision::Unknown => return Err(Error::new("authorization-unavailable", 503)),
        }
    }
    let ranked = rank(query, &visible);
    let mut kept: Vec<SkillMeta> = Vec::new();
    for item in ranked.into_iter().take(SEARCH_LIMIT) {
        let mut next: Vec<Value> = kept.iter().map(SkillMeta::to_value).collect();
        next.push(item.to_value());
        let serialized = serde_json::to_string(&json!({ "items": next }))
            .map_err(|_| Error::new("internal-error", 500))?;
        if !receipt_fits(&serialized, disclosure.catalog_budget_tokens) {
            if kept.is_empty() {
                return Err(Error::new("skill-catalog-budget", 400));
            }
            break;
        }
        kept.push(item);
    }
    for item in &kept {
        match read(&item.id)? {
            Decision::Allow => {}
            Decision::Deny => return Err(Error::new("forbidden", 403)),
            Decision::Unknown => return Err(Error::new("authorization-unavailable", 503)),
        }
    }
    let items: Vec<Value> = kept.iter().map(SkillMeta::to_value).collect();
    let content = serde_json::to_string(&json!({ "items": items }))
        .map_err(|_| Error::new("internal-error", 500))?;
    let sources = kept
        .iter()
        .map(|item| format!("skill:{}", item.id))
        .collect();
    Ok(SkillSearchReceipt {
        content,
        sources,
        hits: kept,
    })
}

/// 按冻结可加载集精确加载一条快照正文。范围外按 `invalid-arguments` 拒绝,不暴露存在性。
///
/// 完整 JSON 回执(含转义与 UTF-8 字节)超过 8192 字节时返回 `skill-too-large`,零正文。
pub(crate) fn skill_load<'a, B, F>(
    disclosure: &SkillDisclosure,
    prepared: &Value,
    body_of: B,
    mut read: F,
) -> Result<SkillLoadReceipt>
where
    B: FnOnce(&str) -> Option<&'a str>,
    F: FnMut(&str) -> Result<Decision>,
{
    let Some(id) = prepared.get("id").and_then(Value::as_str) else {
        return Err(Error::new("internal-error", 500));
    };
    if !disclosure.loadable.iter().any(|allowed| allowed == id) {
        return Err(Error::new("invalid-arguments", 400));
    }
    match read(id)? {
        Decision::Allow => {}
        Decision::Deny => return Err(Error::new("forbidden", 403)),
        Decision::Unknown => return Err(Error::new("authorization-unavailable", 503)),
    }
    let Some(body) = body_of(id) else {
        return Err(corrupt());
    };
    let content = serde_json::to_string(&json!({ "id": id, "body": body }))
        .map_err(|_| Error::new("internal-error", 500))?;
    if content.len() > PROJECTION_LIMIT {
        return Err(Error::new("skill-too-large", 400));
    }
    Ok(SkillLoadReceipt {
        content,
        sources: vec![format!("skill:{id}")],
    })
}

fn rank(query: &str, entries: &[SkillMeta]) -> Vec<SkillMeta> {
    let mut exact = Vec::new();
    let mut rest = Vec::new();
    for entry in entries {
        if entry.id == query {
            exact.push(entry.clone());
        } else if entry.id.contains(query)
            || entry.description.contains(query)
            || entry.when_to_use.contains(query)
        {
            rest.push(entry.clone());
        }
    }
    exact.extend(rest);
    exact
}

/// 搜索回执的完整 JSON 须同时满足模型文本字节上限与目录 token 预算。
fn receipt_fits(content: &str, budget: u64) -> bool {
    let bytes = content.len();
    bytes <= PROJECTION_LIMIT && (bytes.div_ceil(3) as u64) <= budget
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn meta(id: &str, description: &str, when_to_use: &str) -> SkillMeta {
        SkillMeta {
            id: id.into(),
            description: description.into(),
            when_to_use: when_to_use.into(),
        }
    }

    #[test]
    fn parse_query_and_load_reject_extra_fields_and_bad_bounds() {
        assert_eq!(
            parse_query(&json!({"query": "  refund  "})).unwrap(),
            json!({"query": "refund"})
        );
        for bad in [
            json!({}),
            json!({"query": "   "}),
            json!({"query": "a".repeat(257)}),
            json!({"query": "ok", "extra": true}),
            json!({"query": 1}),
        ] {
            assert_eq!(parse_query(&bad).unwrap_err().code, "invalid-arguments");
        }
        assert_eq!(
            parse_load(&json!({"id": "a/b"})).unwrap(),
            json!({"id": "a/b"})
        );
        for bad in [
            json!({}),
            json!({"id": ""}),
            json!({"id": "a/b", "resource": "x"}),
            json!({"id": 1}),
        ] {
            assert_eq!(parse_load(&bad).unwrap_err().code, "invalid-arguments");
        }
    }

    #[test]
    fn declares_system_schema_only_matches_exact_schema_and_disclosure() {
        let legacy = json!({
            "tools": [{"name": "load_skill", "description": "business", "parameters": {"type": "object"}}]
        });
        assert!(!declares_system_skill_load(&legacy));
        assert!(!declares_skill_load_tools(
            legacy["tools"].as_array().map(Vec::as_slice)
        ));
        let sys = json!({
            "tools": [load_skill_spec()],
            "skillDisclosure": {"mode": "list", "entries": [], "loadable": ["doc"], "catalogBudgetTokens": 512}
        });
        assert!(declares_system_skill_load(&sys));
    }

    #[test]
    fn search_ranks_exact_id_first_caps_at_five_and_checks_budget() {
        let entries = vec![
            meta("sales/refund-policy", "refund rules", "when refund"),
            meta("refund", "exact match", "always"),
            meta("a", "refund 1", "w"),
            meta("b", "refund 2", "w"),
            meta("c", "refund 3", "w"),
            meta("d", "refund 4", "w"),
        ];
        let disclosure = SkillDisclosure {
            mode: SkillDisclosureMode::Search,
            entries,
            loadable: vec![],
            catalog_budget_tokens: 512,
        };
        let receipt = skill_search(&disclosure, &json!({"query": "refund"}), |_| {
            Ok(Decision::Allow)
        })
        .unwrap();
        assert_eq!(receipt.hits.len(), 5);
        assert_eq!(receipt.hits[0].id, "refund");
        assert_eq!(receipt.hits[1].id, "sales/refund-policy");

        let tight = SkillDisclosure {
            catalog_budget_tokens: 5,
            ..disclosure
        };
        assert_eq!(
            skill_search(&tight, &json!({"query": "refund"}), |_| Ok(Decision::Allow))
                .err()
                .unwrap()
                .code,
            "skill-catalog-budget"
        );
    }

    #[test]
    fn load_enforces_exact_json_byte_limit_including_escapes() {
        let disclosure = SkillDisclosure {
            mode: SkillDisclosureMode::List,
            entries: vec![meta("doc", "d", "w")],
            loadable: vec!["doc".into()],
            catalog_budget_tokens: 512,
        };
        let escaped = "\"".repeat(4100);
        assert!(escaped.len() < PROJECTION_LIMIT);
        let err = skill_load(
            &disclosure,
            &json!({"id": "doc"}),
            |_| Some(escaped.as_str()),
            |_| Ok(Decision::Allow),
        )
        .err()
        .unwrap();
        assert_eq!(err.code, "skill-too-large");

        // Exact boundary at 8192 bytes succeeds.
        let overhead = serde_json::to_string(&json!({"id": "doc", "body": ""}))
            .unwrap()
            .len();
        let exact = "x".repeat(PROJECTION_LIMIT - overhead);
        let ok = skill_load(
            &disclosure,
            &json!({"id": "doc"}),
            |_| Some(exact.as_str()),
            |_| Ok(Decision::Allow),
        )
        .unwrap();
        assert_eq!(ok.content.len(), PROJECTION_LIMIT);
    }

    #[test]
    fn turn_declares_system_skill_requires_disclosure_and_exact_schema() {
        let mut records = BTreeMap::new();
        records.insert(
            "request:r1".into(),
            json!({
                "owner": {"turnId": "t1", "submissionId": "s1"},
                "tools": [{"name": "load_skill", "description": "business", "parameters": {"type": "object"}}],
            }),
        );
        assert!(!turn_declares_system_skill(
            &records,
            "t1",
            "s1",
            "load_skill"
        ));
        records.insert(
            "request:r2".into(),
            json!({
                "owner": {"turnId": "t2", "submissionId": "s2"},
                "skillDisclosure": {"mode": "search", "entries": [], "loadable": [], "catalogBudgetTokens": 256},
                "tools": [search_skills_spec()],
            }),
        );
        assert!(turn_declares_system_skill(
            &records,
            "t2",
            "s2",
            "search_skills"
        ));
        assert!(!turn_declares_system_skill(
            &records,
            "t2",
            "s2",
            "load_skill"
        ));
        records.insert(
            "request:r3".into(),
            json!({
                "owner": {"turnId": "t3", "submissionId": "s3"},
                "skillDisclosure": {"mode": "list", "entries": [], "loadable": ["doc"], "catalogBudgetTokens": 256},
                "tools": [load_skill_spec()],
            }),
        );
        assert!(turn_declares_system_skill(
            &records,
            "t3",
            "s3",
            "load_skill"
        ));
        assert!(!turn_declares_system_skill(
            &records,
            "t3",
            "s3",
            "search_skills"
        ));
    }

    #[test]
    fn saved_skill_receipt_accepts_only_exact_running_receipt_bodies() {
        let search = json!({
            "callRef": "c1",
            "name": "search_skills",
            "status": "running",
            "evidence": {
                "value": {
                    "items": [{"id": "doc", "description": "d", "whenToUse": "w"}]
                }
            }
        });
        let (closed, content) = saved_skill_receipt(&search).unwrap();
        assert_eq!(closed["status"], "succeeded");
        assert_eq!(
            closed["skillHits"],
            json!([{"id": "doc", "description": "d", "whenToUse": "w"}])
        );
        assert_eq!(
            serde_json::from_str::<Value>(&content).unwrap(),
            json!({"items": [{"id": "doc", "description": "d", "whenToUse": "w"}]})
        );

        let load = json!({
            "callRef": "c2",
            "name": "load_skill",
            "status": "running",
            "evidence": {
                "value": {"id": "doc", "body": "CONTENT"}
            }
        });
        let (closed, content) = saved_skill_receipt(&load).unwrap();
        assert_eq!(closed["status"], "succeeded");
        assert!(closed.get("skillHits").is_none());
        assert_eq!(
            serde_json::from_str::<Value>(&content).unwrap(),
            json!({"id": "doc", "body": "CONTENT"})
        );

        // Extra fields, missing evidence, empty id, or non-running status are rejected.
        for bad in [
            json!({"callRef": "c", "name": "load_skill", "status": "running"}),
            json!({"callRef": "c", "name": "load_skill", "status": "failed", "evidence": {"value": {"id": "doc", "body": "x"}}}),
            json!({"callRef": "c", "name": "load_skill", "status": "running", "evidence": {"value": {"id": "doc", "body": "x", "extra": 1}}}),
            json!({"callRef": "c", "name": "load_skill", "status": "running", "evidence": {"value": {"id": "", "body": "x"}}}),
            json!({"callRef": "c", "name": "search_skills", "status": "running", "evidence": {"value": {"items": [], "extra": 1}}}),
            json!({"callRef": "c", "name": "work", "status": "running", "evidence": {"value": {"id": "doc", "body": "x"}}}),
        ] {
            assert!(
                saved_skill_receipt(&bad).is_none(),
                "unexpected match for {bad}"
            );
        }
    }
}
