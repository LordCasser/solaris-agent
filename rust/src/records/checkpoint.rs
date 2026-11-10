//! workflow 检查点记录:日志键、形状、revision helper 与重放校验。
//!
//! 检查点是一条 workflow 输入的持久锚:每次 `advance` 推进都以同一日志 id
//! 重新追加它,冷重放因此读到最后一次提交的 revision。进度(`saved`)、调查
//! 与直接请求缓存都只经这里提交,不在别处保存第二份。
//!
//! 一条 loop 轮沿用同一形状，带自己的 round/schedule；显式 continuation 另带
//! UUID scope。scope_of 优先显式 scope 再读 loop round，只给新调查分配命名空间，
//! 已继承条目的 conversationKey 保持原身份。

use serde_json::{Map, Value, json};

use crate::errors::{Error, Result};
use crate::util::clone;

/// 检查点记录在日志里的变更 id。
pub(crate) const WORKFLOW_KEY: &str = "workflow";
/// 调查 conversation 记录 id 的前缀;完整 id 是 `conversation:investigation:[<scope>:]<key>`。
pub(crate) const INVESTIGATION_PREFIX: &str = "conversation:investigation:";
/// 调查条目的合法状态。
const INVESTIGATION_STATUSES: [&str; 3] = ["active", "completed", "failed"];

/// 稳定 key 形状:字母数字起始,后续允许 `-`/`_`/`.`/`:`,至多 64。
///
/// 稳定 key 直接构成日志记录 id 的后半段,因此与记录 id 同形。
pub(crate) fn valid_key(key: &str) -> bool {
    let mut chars = key.chars();
    let head_ok = chars.next().is_some_and(|c| c.is_ascii_alphanumeric());
    head_ok
        && (1..=64).contains(&key.chars().count())
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | ':'))
}

/// 一条调查的 conversation 记录 id,限定在给定轮命名空间里。
///
/// 初始 workflow 使用空 scope；loop 用轮序，显式续行用 UUID scope。
pub(crate) fn investigation_key(key: &str, scope: &str) -> String {
    if scope.is_empty() {
        return format!("{INVESTIGATION_PREFIX}{key}");
    }
    format!("{INVESTIGATION_PREFIX}{scope}:{key}")
}

/// 一份检查点的调查命名空间:显式 continuation scope 优先，其次是 loop 轮序。
pub(crate) fn scope_of(workflow: &Value) -> String {
    if let Some(scope) = workflow["scope"].as_str() {
        return scope.to_owned();
    }
    match workflow["round"].as_i64() {
        Some(round) => format!("r{round}"),
        None => String::new(),
    }
}

/// 首个 revision:解析后的状态、空进度表与空登记表。
///
/// 一条 loop 轮带上它的轮序与可信调度(`source`/`scheduledAt`,声明了期限时
/// 还有 `deadlineAt`),因此本轮的 `advance` 能读到自己那个固定时点。
pub(crate) fn initial_record(state: Value, round: Option<i64>, schedule: Option<Value>) -> Value {
    let mut record = json!({"state": state, "saved": {}, "investigations": {}, "requests": {}});
    if let Some(round) = round {
        record["round"] = json!(round);
    }
    if let Some(schedule) = schedule {
        record["schedule"] = schedule;
    }
    record
}

/// 宿主回调收到独立的普通检查点副本,不暴露私有业务投影。
pub(crate) fn callback_view(workflow: &Value) -> Value {
    let mut view = workflow.clone();
    if let Some(object) = view.as_object_mut() {
        object.remove("progress");
    }
    view
}

/// 一个 revision:按顺序追加一条阶段结果。
pub(crate) fn with_saved(workflow: &Value, value: Value) -> Value {
    let mut saved = workflow["saved"].as_object().cloned().unwrap_or_default();
    let next = (saved.len() + 1).to_string();
    saved.insert(next, value);
    revised(workflow, "saved", saved)
}

/// 一个 revision:登记或更新单条调查条目。
pub(crate) fn with_investigation(workflow: &Value, key: &str, entry: Value) -> Value {
    let mut investigations = investigations(workflow);
    investigations.insert(key.to_owned(), entry);
    revised(workflow, "investigations", investigations)
}

/// 一个 revision:一次合并多条调查条目。
pub(crate) fn with_investigations(workflow: &Value, entries: &[(String, Value)]) -> Value {
    let mut investigations = investigations(workflow);
    for (key, entry) in entries {
        investigations.insert(key.clone(), entry.clone());
    }
    revised(workflow, "investigations", investigations)
}

/// 一个 revision:按稳定 key 缓存一次直接请求的正文与实际采样引用。
pub(crate) fn with_request(
    workflow: &Value,
    key: &str,
    text: &str,
    response_ref: Option<&'_ str>,
) -> Value {
    let mut requests = workflow["requests"]
        .as_object()
        .cloned()
        .unwrap_or_default();
    let mut entry = json!({"status": "completed", "text": text});
    if let Some(reference) = response_ref {
        entry["responseRef"] = json!(reference);
    }
    requests.insert(key.to_owned(), entry);
    revised(workflow, "requests", requests)
}

/// 绑定当前检查点的 input;续行只重绑已存在且属于固定 source 的归属。
///
/// 保留完整逻辑值,不创建 revision 或重新求值宿主投影。
pub(crate) fn bind_input(
    workflow: &Value,
    request_id: &str,
    expected_previous: Option<&str>,
) -> Result<Value> {
    let mut workflow = checked(workflow)?;
    if request_id.is_empty() || expected_previous.is_some_and(str::is_empty) {
        return Err(corrupt());
    }
    match (workflow.get("inputRef"), expected_previous) {
        (Some(previous), expected) => {
            if previous.as_str() != Some(expected.unwrap_or(request_id)) {
                return Err(corrupt());
            }
            workflow["inputRef"] = json!(request_id);
        }
        (None, None) => workflow["inputRef"] = json!(request_id),
        (None, Some(_)) => {}
    }
    Ok(workflow)
}

/// 一条已登记调查的条目。
pub(crate) fn entry<'a>(workflow: &'a Value, key: &str) -> Option<&'a Value> {
    workflow["investigations"]
        .get(key)
        .filter(|entry| entry.is_object())
}

/// 一条已缓存直接请求的正文。
pub(crate) fn cached_request<'a>(workflow: &'a Value, key: &str) -> Option<&'a str> {
    let cached = workflow["requests"].get(key)?;
    (cached["status"] == "completed")
        .then(|| cached["text"].as_str())
        .flatten()
}

/// 校验一条重放出的检查点记录;任何偏离都是会话损坏。
pub(crate) fn checked(workflow: &Value) -> Result<Value> {
    if !workflow.is_object() {
        return Err(corrupt());
    }
    for field in ["saved", "investigations", "requests"] {
        if !workflow[field].is_object() {
            return Err(corrupt());
        }
    }
    for entry in workflow["investigations"]
        .as_object()
        .into_iter()
        .flat_map(Map::values)
    {
        checked_entry(entry)?;
    }
    for cached in workflow["requests"]
        .as_object()
        .into_iter()
        .flat_map(Map::values)
    {
        if cached["status"] != "completed" || !cached["text"].is_string() {
            return Err(corrupt());
        }
    }
    if let Some(scope) = workflow.get("scope") {
        if scope
            .as_str()
            .is_none_or(|scope| scope.len() != 36 || uuid::Uuid::parse_str(scope).is_err())
        {
            return Err(corrupt());
        }
    }
    if workflow
        .get("inputRef")
        .is_some_and(|reference| reference.as_str().is_none_or(str::is_empty))
    {
        return Err(corrupt());
    }
    checked_round(workflow)?;
    Ok(clone(workflow))
}

/// 轮字段只允许 loop 轮的形状:轮序是正整数,调度至少带本轮的固定时点。
fn checked_round(workflow: &Value) -> Result<()> {
    if let Some(round) = workflow.get("round") {
        if round.as_i64().is_none_or(|value| value < 1) {
            return Err(corrupt());
        }
    }
    let Some(schedule) = workflow.get("schedule") else {
        return Ok(());
    };
    if !schedule.is_object()
        || !schedule["scheduledAt"].is_string()
        || !schedule["source"].is_string()
    {
        return Err(corrupt());
    }
    if schedule
        .get("deadlineAt")
        .is_some_and(|deadline| !deadline.is_string())
    {
        return Err(corrupt());
    }
    Ok(())
}

fn checked_entry(entry: &Value) -> Result<()> {
    if !entry.is_object()
        || !INVESTIGATION_STATUSES.contains(&entry["status"].as_str().unwrap_or_default())
    {
        return Err(corrupt());
    }
    if !entry["conversationKey"].is_string() {
        return Err(corrupt());
    }
    if entry["status"] == "completed" && entry.get("candidate").is_none() {
        return Err(corrupt());
    }
    Ok(())
}

fn investigations(workflow: &Value) -> Map<String, Value> {
    workflow["investigations"]
        .as_object()
        .cloned()
        .unwrap_or_default()
}

/// 换掉一个字段,其余事实原样保留。
fn revised(workflow: &Value, field: &str, value: Map<String, Value>) -> Value {
    let mut revised = workflow.clone();
    revised[field] = Value::Object(value);
    revised
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::{
        cached_request, checked, initial_record, investigation_key, scope_of, valid_key,
        with_investigation, with_request, with_saved,
    };

    #[test]
    fn revisions_keep_every_field_and_number_phases_in_order() {
        let first = initial_record(json!({"question": "q"}), None, None);
        let second = with_saved(&first, json!({"phase": 1}));
        let third = with_saved(&second, json!({"phase": 2}));
        assert_eq!(first["saved"], json!({}));
        assert_eq!(second["saved"], json!({"1": {"phase": 1}}));
        assert_eq!(
            third["saved"],
            json!({"1": {"phase": 1}, "2": {"phase": 2}})
        );
        assert_eq!(third["state"], json!({"question": "q"}));
        assert_eq!(third["investigations"], json!({}));
        assert!(
            third.get("round").is_none() && third.get("schedule").is_none(),
            "普通 workflow 不带轮字段"
        );
        assert_eq!(scope_of(&third), "");
    }

    #[test]
    fn a_round_carries_its_ordinal_and_trusted_schedule() {
        let schedule = json!({"source": "schedule", "scheduledAt": "2026-01-01T11:00:00.000Z"});
        let record = initial_record(json!({"question": "q"}), Some(2), Some(schedule.clone()));
        assert_eq!(record["round"], 2);
        assert_eq!(record["schedule"], schedule);
        assert_eq!(scope_of(&record), "r2");
        let mut continued = record.clone();
        let scope = crate::util::new_ref();
        continued["scope"] = json!(scope);
        assert_eq!(
            scope_of(&continued),
            scope,
            "显式续行 scope 优先于 loop round"
        );
        assert!(checked(&continued).is_ok());
        continued["scope"] = json!("");
        assert!(checked(&continued).is_err());
        assert_eq!(
            investigation_key("k", "r2"),
            "conversation:investigation:r2:k"
        );
        assert_eq!(investigation_key("k", ""), "conversation:investigation:k");
        // 同名稳定 key 在不同轮里是两条记录 id,因此两条对话互不覆盖。
        assert_ne!(investigation_key("k", "r1"), investigation_key("k", "r2"));
    }

    #[test]
    fn investigations_and_requests_are_keyed_by_their_stable_names() {
        let workflow = initial_record(json!({}), None, None);
        let registered = with_investigation(
            &workflow,
            "lookup",
            json!({"status": "active", "conversationKey": "c"}),
        );
        assert_eq!(registered["investigations"]["lookup"]["status"], "active");
        let cached = with_request(&registered, "q1", "direct", None);
        assert_eq!(
            cached["requests"],
            json!({"q1": {"status": "completed", "text": "direct"}})
        );
        assert_eq!(cached_request(&cached, "q1"), Some("direct"));
        assert_eq!(cached_request(&cached, "q2"), None);
        let referenced = with_request(&cached, "q2", "same text", Some("actual-ref"));
        assert_eq!(
            referenced["requests"]["q2"],
            json!({"status":"completed","text":"same text","responseRef":"actual-ref"})
        );
        assert_eq!(referenced["requests"]["q1"], cached["requests"]["q1"]);
        assert!(cached["requests"].get("q2").is_none());
        assert_eq!(cached_request(&referenced, "q2"), Some("same text"));
    }

    #[test]
    fn callback_copy_hides_only_private_progress_and_revisions_keep_it() {
        let mut record = initial_record(
            json!({"progress": "business state"}),
            Some(2),
            Some(json!({"source":"schedule", "scheduledAt":"t"})),
        );
        record["scope"] = json!(crate::util::new_ref());
        record["progress"] = json!(false);
        let mut view = super::callback_view(&record);
        assert!(view.get("progress").is_none());
        assert_eq!(view["state"]["progress"], "business state");
        assert_eq!(view["scope"], record["scope"]);
        assert_eq!(view["round"], record["round"]);
        assert_eq!(view["schedule"], record["schedule"]);
        view["state"] = json!("changed");
        assert_eq!(record["state"]["progress"], "business state");
        assert_eq!(checked(&record).unwrap()["progress"], false);
        assert_eq!(with_saved(&record, json!(null))["progress"], false);
        assert_eq!(
            with_request(&record, "k", "answer", None)["progress"],
            false
        );
        assert_eq!(
            with_investigation(&record, "k", json!({}))["progress"],
            false
        );
    }

    #[test]
    fn input_binding_preserves_complete_json_and_legacy_absence() {
        let mut original = initial_record(json!({"business":true}), Some(2), None);
        original["requests"] = json!({"stable":{
            "status":"completed", "text":"original", "responseRef":"future-ref",
            "metadata":{"nested":[null,false,42]}
        }});
        original["unknown"] = json!({"keep":[1,2]});
        original["progress"] = json!(false);
        assert!(original.get("inputRef").is_none());
        let mut bound = super::bind_input(&original, "A", None).unwrap();
        let mut expected = original.clone();
        expected["inputRef"] = json!("A");
        assert_eq!(bound, expected);
        assert!(bound.get("revision").is_none());
        assert_eq!(super::bind_input(&bound, "A", None).unwrap(), expected);
        let mut continued = expected.clone();
        continued["inputRef"] = json!("B");
        assert_eq!(
            super::bind_input(&bound, "B", Some("A")).unwrap(),
            continued
        );
        assert_eq!(
            super::bind_input(&original, "B", Some("A")).unwrap(),
            original
        );
        assert_eq!(with_saved(&bound, json!(1))["inputRef"], "A");
        assert_eq!(with_request(&bound, "next", "text", None)["inputRef"], "A");
        assert_eq!(with_investigation(&bound, "i", json!({}))["inputRef"], "A");
        assert_eq!(super::with_investigations(&bound, &[])["inputRef"], "A");
        assert_eq!(super::callback_view(&bound)["inputRef"], "A");
        bound["requests"]["stable"]["metadata"]["nested"][0] = json!("changed");
        assert_eq!(
            original["requests"]["stable"]["metadata"]["nested"][0],
            Value::Null
        );
    }

    #[test]
    fn invalid_input_refs_and_binding_mismatches_are_corruption() {
        let original = initial_record(json!({}), None, None);
        for invalid in [
            json!(null),
            json!(""),
            json!(false),
            json!(1),
            json!([]),
            json!({}),
        ] {
            let mut record = original.clone();
            record["inputRef"] = invalid;
            for error in [
                checked(&record).unwrap_err(),
                super::bind_input(&record, "B", Some("A")).unwrap_err(),
            ] {
                assert_eq!(error.code, "corrupt-session");
                assert_eq!(error.status, 503);
            }
        }
        let bound = super::bind_input(&original, "A", None).unwrap();
        for (record, request, previous) in [
            (&bound, "B", None),
            (&bound, "B", Some("wrong")),
            (&bound, "", Some("A")),
            (&bound, "B", Some("")),
            (&original, "", None),
            (&original, "B", Some("")),
        ] {
            let error = super::bind_input(record, request, previous).unwrap_err();
            assert_eq!(error.code, "corrupt-session");
            assert_eq!(error.status, 503);
        }
        assert!(super::bind_input(&json!(null), "A", None).is_err());
    }

    #[test]
    fn stable_keys_share_the_record_id_shape() {
        assert!(valid_key("lookup"));
        assert!(valid_key("phase.1:ask"));
        assert!(!valid_key(""));
        assert!(!valid_key("-lookup"));
        assert!(!valid_key("bad key"));
        assert!(!valid_key(&"x".repeat(65)));
    }

    #[test]
    fn replayed_records_are_validated_before_use() {
        assert!(checked(&initial_record(json!({}), None, None)).is_ok());
        assert_eq!(checked(&json!(null)).unwrap_err().code, "corrupt-session");
        assert_eq!(
            checked(&json!({"state": {}})).unwrap_err().code,
            "corrupt-session"
        );
        let broken = json!({"state": {}, "saved": {}, "requests": {},
                            "investigations": {"k": {"status": "active"}}});
        assert_eq!(checked(&broken).unwrap_err().code, "corrupt-session");
        let completed = json!({"state": {}, "saved": {}, "requests": {},
                               "investigations": {"k": {"status": "completed", "conversationKey": "c"}}});
        assert_eq!(checked(&completed).unwrap_err().code, "corrupt-session");
        let cached = json!({"state": {}, "saved": {}, "investigations": {},
                            "requests": {"q1": {"status": "completed", "text": 5}}});
        assert_eq!(checked(&cached).unwrap_err().code, "corrupt-session");
    }

    #[test]
    fn malformed_round_fields_are_corruption() {
        let schedule = json!({"source": "schedule", "scheduledAt": "2026-01-01T11:00:00.000Z"});
        let round = |value: serde_json::Value| {
            json!({"state": {}, "saved": {}, "investigations": {}, "requests": {},
                                                      "round": value, "schedule": schedule})
        };
        assert!(checked(&round(json!(1))).is_ok());
        assert_eq!(
            checked(&round(json!(0))).unwrap_err().code,
            "corrupt-session"
        );
        assert_eq!(
            checked(&round(json!("1"))).unwrap_err().code,
            "corrupt-session"
        );
        let missing_instant = json!({"state": {}, "saved": {}, "investigations": {}, "requests": {},
                                     "round": 1, "schedule": {"source": "schedule"}});
        assert_eq!(
            checked(&missing_instant).unwrap_err().code,
            "corrupt-session"
        );
        let missing_source = json!({"state": {}, "saved": {}, "investigations": {}, "requests": {},
                                    "round": 1, "schedule": {"scheduledAt": "t"}});
        assert_eq!(
            checked(&missing_source).unwrap_err().code,
            "corrupt-session"
        );
        let bad_deadline = json!({"state": {}, "saved": {}, "investigations": {}, "requests": {},
                                  "round": 1, "schedule": {"scheduledAt": "t", "source": "s", "deadlineAt": 5}});
        assert_eq!(checked(&bad_deadline).unwrap_err().code, "corrupt-session");
    }
}
