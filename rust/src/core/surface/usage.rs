//! 固定物理记录快照上的 usage 范围选择与原 attempt 聚合；不读取运行态。

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};

use crate::errors::{Error, Result};
use crate::records::attempt::select_attempts;
use crate::records::checkpoint::INVESTIGATION_PREFIX;

const FIELDS: [&str; 5] = ["input", "output", "cacheRead", "cacheWrite", "reasoning"];
const MAX_SAFE: u64 = 9_007_199_254_740_991;

type Records = BTreeMap<String, Value>;

use super::request::{Owner, check_owner, conversation, owner, request, turn_owner};

struct Row<'a> {
    model: &'a str,
    origin: &'a str,
    purpose: &'a str,
    owner: Owner<'a>,
    values: [Option<u64>; 5],
    final_fields: [bool; 5],
}

/// Project one fixed physical snapshot. The caller owns snapshotting and current
/// read authorization; this function only reads identity, attribution and usage.
/// `order` is the first-insertion order of the same snapshot as `records`.
pub(crate) fn usage_view(
    records: &Records,
    order: &[String],
    commit_seq: u64,
    request_id: Option<&str>,
    investigation_ref: Option<&str>,
) -> Result<Value> {
    if request_id == Some("")
        || investigation_ref == Some("")
        || (request_id.is_none() && investigation_ref.is_some())
    {
        return Err(Error::new("invalid-usage-scope", 400));
    }
    let session = record(records, "session")?;
    let mut scope = json!({
        "channel": text(session, "channel")?,
        "sessionId": text(session, "sessionId")?,
    });
    // Validate original attempts before narrowing: a damaged grouping identity
    // must never silently remove a row and leave a smaller, complete total.
    let rows = rows(records, order)?;
    let mut selected: Vec<&Row<'_>> = rows.iter().collect();
    if let Some(request_id) = request_id {
        let input = records
            .get(&format!("input:{request_id}"))
            .ok_or_else(not_found)?;
        if text(input, "requestId")? != request_id {
            return Err(corrupt());
        }
        scope["requestId"] = json!(request_id);
        if let Some(reference) = investigation_ref {
            let members = investigation_members(records, session, request_id, reference)?;
            selected.retain(|row| {
                row.owner.submission.is_some()
                    && row
                        .owner
                        .conversation
                        .is_some_and(|key| members.contains(key))
            });
            scope["investigationRef"] = json!(reference);
        } else if execution_unbound(input)? {
            // pending 与认领前 discarded 可以带目标 turnId,但执行范围仍为空。
            // queued 带 turnId 是损坏;不占已纳入轮的共享归属。
            selected.clear();
        } else {
            let turn = optional_text(input, "turnId")?;
            let canonical = turn.map(|turn| turn_owner(records, turn)).transpose()?;
            selected.retain(|row| {
                row.owner.submission == Some(request_id)
                    || (canonical.is_some() && row.owner.submission == canonical)
                    || (turn.is_some() && row.owner.turn == turn)
            });
        }
    }
    Ok(json!({
        "scope": scope,
        "snapshot": {"commitSeq": commit_seq},
        "totals": aggregate(&selected)?,
        "byModel": groups(&selected, "model", |row| row.model)?,
        "byOrigin": groups(&selected, "origin", |row| row.origin)?,
        "byPurpose": groups(&selected, "purpose", |row| row.purpose)?,
    }))
}

fn rows<'a>(records: &'a Records, order: &'a [String]) -> Result<Vec<Row<'a>>> {
    let mut rows = Vec::new();
    for attempt in select_attempts(records, order)? {
        let value = attempt.value;
        if !value.is_object()
            || attempt.request_reference.is_empty()
            || !(1..=MAX_SAFE).contains(&attempt.number)
        {
            return Err(corrupt());
        }
        agrees(value, "requestRef", attempt.request_reference)?;
        let request = request(records, attempt.request_reference)?;
        let owner = owner(records, attempt.request_reference, request)?;
        let (values, final_fields) = checked_usage(value)?;
        rows.push(Row {
            model: text(request, "model")?,
            origin: text(request, "origin")?,
            purpose: text(request, "purpose")?,
            owner,
            values,
            final_fields,
        });
    }
    Ok(rows)
}

fn investigation_members<'a>(
    records: &'a Records,
    session: &Value,
    request_id: &str,
    reference: &'a str,
) -> Result<BTreeSet<&'a str>> {
    if !matches!(session["kind"].as_str(), Some("workflow" | "loop"))
        || !reference.starts_with(INVESTIGATION_PREFIX)
        || !records.contains_key(reference)
    {
        return Err(not_found());
    }
    let root = conversation(records, reference)?;
    if root.get("parent").is_some_and(|parent| !parent.is_null()) {
        return Err(not_found());
    }
    let owner = turn_owner(records, text(root, "turnId")?)?;
    agrees(root, "requestId", owner)?;
    if owner != request_id {
        return Err(not_found());
    }
    // Use frozen parent identities, never the active workflow registration.
    let mut by_id = BTreeMap::new();
    for key in records
        .keys()
        .filter(|key| key.starts_with("conversation:"))
    {
        let value = conversation(records, key)?;
        if by_id
            .insert(text(value, "conversationId")?, key.as_str())
            .is_some()
        {
            return Err(corrupt());
        }
    }
    let mut parents = BTreeMap::new();
    for key in by_id.values() {
        let value = &records[*key];
        let Some(parent) = value.get("parent").filter(|parent| !parent.is_null()) else {
            continue;
        };
        // A recovered investigation keeps its key but replaces its lifecycle
        // id. The child's frozen parent key/turn remain authoritative; its old
        // parent conversationId must not be matched to the latest lifecycle.
        let parent_key = text(parent, "conversationKey")?;
        let parent_record = conversation(records, parent_key)?;
        let parent_id = text(parent, "conversationId")?;
        if by_id
            .get(parent_id)
            .is_some_and(|known_key| *known_key != parent_key)
            || !parent_key.starts_with(INVESTIGATION_PREFIX)
                && text(parent_record, "conversationId")? != parent_id
        {
            return Err(corrupt());
        }
        let parent_turn = text(parent, "turnId")?;
        let parent_owner = turn_owner(records, parent_turn)?;
        check_owner(
            records,
            Owner {
                submission: Some(parent_owner),
                turn: Some(parent_turn),
                conversation: Some(parent_key),
            },
        )?;
        let child_owner = turn_owner(records, text(value, "turnId")?)?;
        if parent_owner != child_owner {
            return Err(corrupt());
        }
        parents.insert(*key, parent_key);
    }
    let mut members = BTreeSet::from([reference]);
    for key in by_id.values() {
        let mut current = *key;
        let mut seen = BTreeSet::new();
        loop {
            if !seen.insert(current) {
                return Err(corrupt());
            }
            if current == reference {
                members.insert(*key);
            }
            match parents.get(current) {
                Some(parent) => current = parent,
                None => break,
            }
        }
    }
    Ok(members)
}

/// pending、未纳入或排队输入没有执行范围。queued 出现 turnId 是损坏。
fn execution_unbound(input: &Value) -> Result<bool> {
    let turn = input.get("turnId");
    match input["status"].as_str() {
        Some("pending") => {
            if optional_text(input, "turnId")?.is_none() {
                return Err(corrupt());
            }
            Ok(true)
        }
        Some("queued") => {
            if turn.is_some() {
                return Err(corrupt());
            }
            Ok(true)
        }
        Some("discarded") => {
            if let Some(value) = turn
                && value
                    .as_str()
                    .filter(|turn_id| !turn_id.is_empty())
                    .is_none()
            {
                return Err(corrupt());
            }
            Ok(true)
        }
        _ => Ok(false),
    }
}

fn checked_usage(attempt: &Value) -> Result<([Option<u64>; 5], [bool; 5])> {
    if !matches!(
        attempt["status"].as_str(),
        Some("pending" | "succeeded" | "failed" | "cancelled")
    ) {
        return Err(corrupt());
    }
    let mut values = [None; 5];
    if let Some(usage) = attempt.get("usage").filter(|usage| !usage.is_null()) {
        for (field, value) in usage.as_object().ok_or_else(corrupt)? {
            let index = FIELDS
                .iter()
                .position(|known| *known == field)
                .ok_or_else(corrupt)?;
            values[index] = Some(metric(value).ok_or_else(corrupt)?);
        }
    }
    let mut final_fields = [false; 5];
    if let Some(fields) = attempt
        .get("finalFields")
        .filter(|fields| !fields.is_null())
    {
        for field in fields.as_array().ok_or_else(corrupt)? {
            let field = field.as_str().ok_or_else(corrupt)?;
            let index = FIELDS
                .iter()
                .position(|known| *known == field)
                .ok_or_else(corrupt)?;
            if values[index].is_none() {
                return Err(corrupt());
            }
            final_fields[index] = true;
        }
    }
    // Temporary components can be corrected later. Only final components must
    // depend on a final total and fit inside it.
    for (component, total) in [(2, 0), (3, 0), (4, 1)] {
        if final_fields[component] && (!final_fields[total] || values[component] > values[total]) {
            return Err(corrupt());
        }
    }
    Ok((values, final_fields))
}

fn metric(value: &Value) -> Option<u64> {
    if let Some(integer) = value.as_u64() {
        return (integer <= MAX_SAFE).then_some(integer);
    }
    // serde_json distinguishes integer and float representations; the contract
    // treats JSON 1, 1.0 and 1e0 as the same non-negative safe integer.
    let number = value.as_f64()?;
    (number.is_finite() && number >= 0.0 && number <= MAX_SAFE as f64 && number.fract() == 0.0)
        .then_some(number as u64)
}

fn aggregate(rows: &[&Row<'_>]) -> Result<Value> {
    let attempts = add(0, rows.len() as u64)?;
    let mut observed = [0; 5];
    let mut reported = [0; 5];
    let mut confirmed = [0; 5];
    let mut incomplete = 0;
    let mut eligible = 0;
    let mut eligible_input = 0;
    let mut hits = 0;
    for row in rows {
        for index in 0..5 {
            if let Some(value) = row.values[index] {
                observed[index] = add(observed[index], value)?;
                reported[index] = add(reported[index], 1)?;
            }
            if row.final_fields[index] {
                confirmed[index] = add(confirmed[index], 1)?;
            }
        }
        if !row.final_fields[0] || !row.final_fields[1] {
            incomplete = add(incomplete, 1)?;
        }
        if row.final_fields[0] && row.final_fields[2] {
            eligible = add(eligible, 1)?;
            eligible_input = add(eligible_input, row.values[0].expect("checked final input"))?;
            hits = add(hits, row.values[2].expect("checked final cacheRead"))?;
        }
    }
    let mut tokens = json!({});
    for index in 0..5 {
        tokens[FIELDS[index]] = json!({
            "observed": if reported[index] > 0 || attempts == 0 { Some(observed[index]) } else { None },
            "reportedAttempts": reported[index],
            "finalAttempts": confirmed[index],
        });
    }
    tokens["total"] = json!(if incomplete == 0 {
        Some(add(observed[0], observed[1])?)
    } else {
        None
    });
    let every_input = confirmed[0] == attempts;
    let every_read = confirmed[2] == attempts;
    Ok(json!({
        "attempts": attempts,
        "incompleteAttempts": incomplete,
        "tokens": tokens,
        "cache": {
            "eligibleAttempts": eligible,
            "eligibleInputTokens": eligible_input,
            "hitTokens": hits,
            "hitRate": ratio(hits, eligible_input),
            "attemptCoverage": ratio(eligible, attempts),
            "inputCoverage": if every_input { ratio(eligible_input, observed[0]) } else { None },
            "nonReadInputTokens": if every_input && every_read { Some(observed[0] - observed[2]) } else { None },
        },
    }))
}

fn groups<'a>(
    rows: &[&'a Row<'a>],
    field: &str,
    key: impl Fn(&Row<'a>) -> &'a str,
) -> Result<Vec<Value>> {
    // Rust string ordering is lexicographic UTF-8 byte ordering.
    let mut groups: BTreeMap<&str, Vec<&Row<'_>>> = BTreeMap::new();
    for row in rows {
        groups.entry(key(row)).or_default().push(row);
    }
    let mut result = Vec::new();
    for (key, rows) in groups {
        let mut group = json!({"usage": aggregate(&rows)?});
        group[field] = json!(key);
        result.push(group);
    }
    Ok(result)
}

fn add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .filter(|sum| *sum <= MAX_SAFE)
        .ok_or_else(|| Error::new("usage-overflow", 503))
}

fn ratio(numerator: u64, denominator: u64) -> Option<f64> {
    (denominator > 0).then(|| numerator as f64 / denominator as f64)
}

fn record<'a>(records: &'a Records, key: &str) -> Result<&'a Value> {
    records
        .get(key)
        .filter(|value| value.is_object())
        .ok_or_else(corrupt)
}

fn text<'a>(value: &'a Value, field: &str) -> Result<&'a str> {
    value
        .get(field)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(corrupt)
}

fn optional_text<'a>(value: &'a Value, field: &str) -> Result<Option<&'a str>> {
    match value.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(_) => text(value, field).map(Some),
    }
}

fn agrees(value: &Value, field: &str, identity: &str) -> Result<()> {
    if value.get(field).is_some() && text(value, field)? != identity {
        return Err(corrupt());
    }
    Ok(())
}

fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}

fn not_found() -> Error {
    Error::new("usage-scope-not-found", 404)
}

#[cfg(test)]
mod tests {
    use super::{MAX_SAFE, Records, usage_view};
    use serde_json::{Value, json};

    struct Snapshot {
        records: Records,
        order: Vec<String>,
    }

    impl Snapshot {
        fn new(kind: &str) -> Self {
            let mut snapshot = Self {
                records: Records::new(),
                order: Vec::new(),
            };
            snapshot.put(
                "session",
                json!({"channel": "test", "sessionId": "s1", "kind": kind}),
            );
            snapshot.put(
                "input:r1",
                json!({"requestId": "r1", "status": "completed"}),
            );
            snapshot
        }

        fn put(&mut self, key: &str, value: Value) {
            if !self.records.contains_key(key) {
                self.order.push(key.to_owned());
            }
            self.records.insert(key.to_owned(), value);
        }

        fn sample(&mut self, reference: &str, owner: Value, usage: Value, final_fields: Value) {
            self.put(
                &format!("request:{reference}"),
                json!({
                    "model": "p/model", "wireModel": "same-wire", "origin": "generation",
                    "purpose": "answer", "owner": owner,
                }),
            );
            self.put(
                &format!("attempt:{reference}:1"),
                json!({
                    "number": 1, "status": "failed", "code": "transport",
                    "usage": usage, "finalFields": final_fields,
                }),
            );
        }

        fn view(&self, request: Option<&str>, investigation: Option<&str>) -> Value {
            usage_view(&self.records, &self.order, 17, request, investigation).unwrap()
        }

        fn error(&self, request: Option<&str>, investigation: Option<&str>) -> (String, u16) {
            let error =
                usage_view(&self.records, &self.order, 17, request, investigation).unwrap_err();
            (error.code, error.status)
        }

        fn turn(&mut self, turn: &str, request: &str) {
            self.put(
                &format!("turn:{turn}"),
                json!({"turnId": turn, "requestId": request, "status": "completed"}),
            );
        }

        fn root(&mut self, key: &str, id: &str, turn: &str) {
            self.put(
                key,
                json!({"key": key, "conversationId": id, "turnId": turn, "messageCount": 0}),
            );
        }
    }

    fn direct() -> Value {
        json!({"submissionId": "r1"})
    }

    fn owned(turn: &str, conversation: &str) -> Value {
        json!({"submissionId": "r1", "turnId": turn, "conversationKey": conversation})
    }

    #[test]
    fn empty_unknown_and_known_zero_are_distinct() {
        let mut snapshot = Snapshot::new("generation");
        let empty = snapshot.view(None, None);
        assert_eq!(
            empty["scope"],
            json!({"channel": "test", "sessionId": "s1"})
        );
        assert_eq!(empty["snapshot"], json!({"commitSeq": 17}));
        assert_eq!(empty["totals"]["tokens"]["input"]["observed"], 0);
        assert_eq!(empty["totals"]["tokens"]["total"], 0);
        assert_eq!(empty["totals"]["cache"]["nonReadInputTokens"], 0);
        assert!(empty["totals"]["cache"]["attemptCoverage"].is_null());
        for axis in ["byModel", "byOrigin", "byPurpose"] {
            assert_eq!(empty[axis], json!([]));
        }
        snapshot.sample("unknown", direct(), Value::Null, Value::Null);
        let unknown = snapshot.view(None, None);
        assert_eq!(unknown["totals"]["attempts"], 1);
        assert_eq!(unknown["totals"]["incompleteAttempts"], 1);
        for field in super::FIELDS {
            assert_eq!(
                unknown["totals"]["tokens"][field],
                json!({
                    "observed": null, "reportedAttempts": 0, "finalAttempts": 0,
                })
            );
        }
        snapshot.records.get_mut("attempt:unknown:1").unwrap()["usage"] =
            json!({"input": 0, "output": 0, "cacheRead": 0});
        snapshot.records.get_mut("attempt:unknown:1").unwrap()["finalFields"] =
            json!(["input", "output", "cacheRead", "input"]);
        let zero = snapshot.view(None, None);
        assert_eq!(zero["totals"]["tokens"]["total"], 0);
        assert_eq!(zero["totals"]["cache"]["eligibleAttempts"], 1);
        assert_eq!(zero["totals"]["cache"]["attemptCoverage"], 1.0);
        assert!(zero["totals"]["cache"]["hitRate"].is_null());
        assert!(zero["totals"]["cache"]["inputCoverage"].is_null());
    }

    #[test]
    fn partial_final_fields_preserve_temporary_components_and_failed_consumption() {
        let mut snapshot = Snapshot::new("generation");
        snapshot.sample(
            "a",
            direct(),
            json!({"input": 100, "output": 20, "cacheRead": 200}),
            json!(["input", "output"]),
        );
        let totals = snapshot.view(None, None)["totals"].clone();
        assert_eq!(totals["tokens"]["total"], 120);
        assert_eq!(totals["incompleteAttempts"], 0);
        assert_eq!(
            totals["tokens"]["cacheRead"],
            json!({"observed": 200, "reportedAttempts": 1, "finalAttempts": 0})
        );
        assert!(totals["tokens"]["cacheWrite"]["observed"].is_null());
        assert_eq!(totals["cache"]["eligibleAttempts"], 0);
        assert!(totals["cache"]["nonReadInputTokens"].is_null());
        snapshot.records.get_mut("attempt:a:1").unwrap()["finalFields"] = json!(["input"]);
        let totals = snapshot.view(None, None)["totals"].clone();
        assert_eq!(totals["incompleteAttempts"], 1);
        assert!(totals["tokens"]["total"].is_null());
    }

    #[test]
    fn cache_ratios_use_final_samples_and_weighted_coverage() {
        let mut snapshot = Snapshot::new("generation");
        snapshot.sample(
            "a",
            direct(),
            json!({"input": 100, "output": 20, "cacheRead": 90, "cacheWrite": 5, "reasoning": 3}),
            json!(["input", "output", "cacheRead", "cacheWrite", "reasoning"]),
        );
        snapshot.sample(
            "b",
            direct(),
            json!({"input": 900, "output": 30}),
            json!(["input", "output"]),
        );
        assert_eq!(
            snapshot.view(None, None)["totals"]["cache"],
            json!({
                "eligibleAttempts": 1, "eligibleInputTokens": 100, "hitTokens": 90,
                "hitRate": 0.9, "attemptCoverage": 0.5, "inputCoverage": 0.1,
                "nonReadInputTokens": null,
            })
        );
        snapshot.records.get_mut("attempt:b:1").unwrap()["usage"]["cacheRead"] = json!(0);
        snapshot.records.get_mut("attempt:b:1").unwrap()["finalFields"] =
            json!(["input", "output", "cacheRead"]);
        let totals = snapshot.view(None, None)["totals"].clone();
        assert_eq!(totals["tokens"]["total"], 1050);
        assert_eq!(totals["cache"]["hitRate"], 0.09);
        assert_eq!(totals["cache"]["attemptCoverage"], 1.0);
        assert_eq!(totals["cache"]["inputCoverage"], 1.0);
        assert_eq!(totals["cache"]["nonReadInputTokens"], 910);
    }

    #[test]
    fn json_integer_representations_are_equal_and_invalid_metrics_reject_the_read() {
        let mut snapshot = Snapshot::new("generation");
        snapshot.sample(
            "a",
            direct(),
            serde_json::from_str(r#"{"input":1.0,"output":1e0}"#).unwrap(),
            json!(["input", "output"]),
        );
        assert_eq!(snapshot.view(None, None)["totals"]["tokens"]["total"], 2);
        for usage in [
            json!({"input": -1}),
            json!({"input": true}),
            json!({"input": 1.5}),
            json!({"input": MAX_SAFE + 1}),
            json!({"total": 2}),
            json!([]),
        ] {
            snapshot.records.get_mut("attempt:a:1").unwrap()["usage"] = usage;
            assert_eq!(snapshot.error(None, None), ("corrupt-session".into(), 503));
        }
    }

    #[test]
    fn final_fields_must_report_real_metrics_and_components_need_final_totals() {
        for (usage, fields) in [
            (json!({"input": 1}), json!(["output"])),
            (json!({"input": 1}), json!(["total"])),
            (json!({"input": 1}), json!("input")),
            (json!({"input": 1, "cacheRead": 1}), json!(["cacheRead"])),
            (
                json!({"input": 1, "cacheWrite": 2}),
                json!(["input", "cacheWrite"]),
            ),
            (
                json!({"output": 1, "reasoning": 2}),
                json!(["output", "reasoning"]),
            ),
        ] {
            let mut snapshot = Snapshot::new("generation");
            snapshot.sample("a", direct(), usage, fields);
            assert_eq!(snapshot.error(None, None).0, "corrupt-session");
        }
    }

    #[test]
    fn aggregate_and_total_overflow_are_errors_instead_of_rounding() {
        let mut snapshot = Snapshot::new("generation");
        snapshot.sample(
            "a",
            direct(),
            json!({"input": MAX_SAFE, "output": 1}),
            json!(["input", "output"]),
        );
        assert_eq!(snapshot.error(None, None), ("usage-overflow".into(), 503));
        snapshot.records.get_mut("attempt:a:1").unwrap()["finalFields"] = json!([]);
        snapshot.sample("b", direct(), json!({"input": 1}), json!([]));
        assert_eq!(snapshot.error(None, None).0, "usage-overflow");
    }

    #[test]
    fn groups_partition_the_same_attempts_by_frozen_identity_in_utf8_order() {
        let mut snapshot = Snapshot::new("generation");
        for (reference, model, origin, purpose, input) in [
            ("a", "z/shared", "generation", "answer", 300),
            ("b", "a/shared", "generation", "summary", 100),
            ("c", "a/shared", "child-workflow", "ask", 50),
        ] {
            snapshot.sample(
                reference,
                direct(),
                json!({"input": input, "output": 0}),
                json!(["input", "output"]),
            );
            let request = snapshot
                .records
                .get_mut(&format!("request:{reference}"))
                .unwrap();
            request["model"] = json!(model);
            request["origin"] = json!(origin);
            request["purpose"] = json!(purpose);
        }
        let view = snapshot.view(None, None);
        assert_eq!(view["byModel"][0]["model"], "a/shared");
        assert_eq!(view["byModel"][0]["usage"]["tokens"]["total"], 150);
        assert_eq!(view["byOrigin"][0]["origin"], "child-workflow");
        assert_eq!(view["byPurpose"][0]["purpose"], "answer");
        for axis in ["byModel", "byOrigin", "byPurpose"] {
            let sum: u64 = view[axis]
                .as_array()
                .unwrap()
                .iter()
                .map(|group| group["usage"]["tokens"]["total"].as_u64().unwrap())
                .sum();
            assert_eq!(sum, 450);
        }
        snapshot.records.get_mut("request:b").unwrap()["model"] = json!(false);
        assert_eq!(snapshot.error(None, None).0, "corrupt-session");
    }

    #[test]
    fn mixed_suffix_forms_count_once_and_attempts_need_their_original_request() {
        let mut snapshot = Snapshot::new("generation");
        snapshot.sample("a", direct(), json!({"input": 5}), json!(["input"]));
        snapshot.put(
            "attempt:a",
            json!({"number": 1, "status": "pending", "usage": {"input": 99}}),
        );
        snapshot.put("attempt:a:2", json!({"number": 2, "status": "failed", "usage": {"input": 7}, "finalFields": ["input"]}));
        let view = snapshot.view(None, None);
        assert_eq!(view["totals"]["attempts"], 2);
        assert_eq!(view["totals"]["tokens"]["input"]["observed"], 12);
        snapshot.records.remove("request:a");
        assert_eq!(snapshot.error(None, None).0, "corrupt-session");
    }

    #[test]
    fn mismatched_attempt_and_request_identity_cannot_shrink_totals() {
        for (key, field, value) in [
            ("attempt:a:1", "requestRef", json!("other")),
            ("attempt:a:1", "number", json!(2)),
            ("request:a", "requestRef", json!("other")),
            ("request:a", "origin", json!(null)),
            ("request:a", "purpose", json!("")),
            ("request:a", "owner", json!({"submissionId": "missing"})),
        ] {
            let mut snapshot = Snapshot::new("generation");
            snapshot.sample("a", direct(), json!({"input": 1}), json!([]));
            snapshot.records.get_mut(key).unwrap()[field] = value;
            assert_eq!(snapshot.error(None, None).0, "corrupt-session");
        }
    }

    #[test]
    fn pending_or_unclaimed_discard_has_an_empty_range_and_included_shares_the_turn() {
        let mut snapshot = Snapshot::new("interactive");
        snapshot.turn("main", "r1");
        snapshot.put(
            "input:r1",
            json!({"requestId": "r1", "status": "accepted", "turnId": "main"}),
        );
        snapshot.root("conversation:main", "main-id", "main");
        snapshot.sample(
            "main",
            owned("main", "conversation:main"),
            json!({"input": 4, "output": 1}),
            json!(["input", "output"]),
        );
        snapshot.put(
            "input:intr",
            json!({"requestId": "intr", "status": "pending", "turnId": "main"}),
        );
        assert_eq!(snapshot.view(Some("intr"), None)["totals"]["attempts"], 0);
        snapshot.put(
            "input:intr",
            json!({"requestId": "intr", "status": "discarded", "turnId": "main", "reason": "stopped"}),
        );
        assert_eq!(snapshot.view(Some("intr"), None)["totals"]["attempts"], 0);
        snapshot.put(
            "input:intr",
            json!({"requestId": "intr", "status": "included", "turnId": "main"}),
        );
        let included = snapshot.view(Some("intr"), None);
        assert_eq!(included["totals"]["attempts"], 1);
        assert_eq!(included["totals"]["tokens"]["input"]["observed"], 4);
    }

    #[test]
    fn a_cancelled_attempt_keeps_confirmed_usage_without_adding_incomplete() {
        let mut snapshot = Snapshot::new("generation");
        snapshot.sample(
            "a",
            direct(),
            json!({"input": 3, "output": 2}),
            json!(["input", "output"]),
        );
        snapshot.records.get_mut("attempt:a:1").unwrap()["status"] = json!("cancelled");
        let view = snapshot.view(None, None);
        assert_eq!(view["totals"]["attempts"], 1);
        assert_eq!(view["totals"]["incompleteAttempts"], 0);
        assert_eq!(view["totals"]["tokens"]["input"]["observed"], 3);
        assert_eq!(view["totals"]["tokens"]["total"], 5);
        snapshot.records.get_mut("attempt:a:1").unwrap()["status"] = json!("aborted");
        assert_eq!(snapshot.error(None, None).0, "corrupt-session");
    }

    #[test]
    fn shared_main_turn_includes_canonical_owner_descendants_and_sender_ask() {
        let mut snapshot = Snapshot::new("interactive");
        snapshot.turn("main-turn", "r1");
        snapshot.turn("child-turn", "r1");
        snapshot.put(
            "input:r1",
            json!({"requestId": "r1", "turnId": "main-turn", "status": "accepted"}),
        );
        snapshot.put(
            "input:steer",
            json!({"requestId": "steer", "turnId": "main-turn", "status": "accepted"}),
        );
        snapshot.put(
            "input:queued",
            json!({"requestId": "queued", "status": "queued"}),
        );
        snapshot.put(
            "input:discarded",
            json!({"requestId": "discarded", "status": "discarded"}),
        );
        // Main has already advanced; the original owner turn still exists.
        snapshot.root("conversation:main", "main-id", "later-turn");
        snapshot.root(
            "conversation:child:main-turn:child",
            "child-id",
            "child-turn",
        );
        snapshot
            .records
            .get_mut("conversation:child:main-turn:child")
            .unwrap()["parent"] = json!({"conversationId": "main-id", "conversationKey": "conversation:main", "turnId": "main-turn"});
        snapshot.sample(
            "main",
            owned("main-turn", "conversation:main"),
            json!({"input": 1}),
            json!(["input"]),
        );
        snapshot.sample(
            "child",
            owned("child-turn", "conversation:child:main-turn:child"),
            json!({"input": 2}),
            json!(["input"]),
        );
        snapshot.sample(
            "ask",
            owned("child-turn", "conversation:child:main-turn:child"),
            json!({"input": 4}),
            json!(["input"]),
        );
        snapshot.records.get_mut("request:ask").unwrap()["purpose"] = json!("ask");
        snapshot.records.get_mut("request:ask").unwrap()["model"] = json!("target/locked");
        for input in ["r1", "steer"] {
            let view = snapshot.view(Some(input), None);
            assert_eq!(view["totals"]["attempts"], 3);
            assert_eq!(view["totals"]["tokens"]["input"]["observed"], 7);
            assert_eq!(view["byModel"][1]["model"], "target/locked");
        }
        for input in ["queued", "discarded"] {
            assert_eq!(snapshot.view(Some(input), None)["totals"]["attempts"], 0);
        }
        assert_eq!(snapshot.view(None, None)["totals"]["attempts"], 3);
    }

    fn investigations() -> Snapshot {
        let mut snapshot = Snapshot::new("loop");
        snapshot.put(
            "input:r2",
            json!({"requestId": "r2", "status": "completed"}),
        );
        snapshot.turn("t1", "r1");
        snapshot.turn("t2", "r2");
        snapshot.turn("child-turn", "r1");
        snapshot.root("conversation:investigation:r1:scan", "old-root", "t1");
        snapshot.root("conversation:investigation:r2:scan", "new-root", "t2");
        snapshot.root("conversation:child:t1:child", "child-id", "child-turn");
        snapshot
            .records
            .get_mut("conversation:child:t1:child")
            .unwrap()["parent"] = json!({"conversationId": "old-root", "conversationKey": "conversation:investigation:r1:scan", "turnId": "t1"});
        snapshot.put("workflow", json!({"round": 2, "investigations": {"scan": {"conversationKey": "conversation:investigation:r2:scan"}}}));
        snapshot.sample(
            "old",
            owned("t1", "conversation:investigation:r1:scan"),
            json!({"input": 1}),
            json!(["input"]),
        );
        snapshot.sample("new", json!({"submissionId": "r2", "turnId": "t2", "conversationKey": "conversation:investigation:r2:scan"}), json!({"input": 16}), json!(["input"]));
        snapshot.sample(
            "child",
            owned("child-turn", "conversation:child:t1:child"),
            json!({"input": 2}),
            json!(["input"]),
        );
        snapshot.sample(
            "summary",
            owned("t1", "conversation:investigation:r1:scan"),
            json!({"input": 4}),
            json!(["input"]),
        );
        snapshot.records.get_mut("request:summary").unwrap()["summaryFor"] = json!("old");
        snapshot.records.get_mut("request:summary").unwrap()["purpose"] = json!("summary");
        snapshot.sample(
            "ask",
            owned("child-turn", "conversation:child:t1:child"),
            json!({"input": 8}),
            json!(["input"]),
        );
        snapshot.records.get_mut("request:ask").unwrap()["purpose"] = json!("ask");
        snapshot
    }

    #[test]
    fn loop_scopes_use_original_inputs_and_frozen_trees_including_summary_and_ask() {
        let snapshot = investigations();
        let root = "conversation:investigation:r1:scan";
        let view = snapshot.view(Some("r1"), Some(root));
        assert_eq!(view["scope"]["investigationRef"], root);
        assert_eq!(view["totals"]["attempts"], 4);
        assert_eq!(view["totals"]["tokens"]["input"]["observed"], 15);
        assert_eq!(snapshot.view(Some("r1"), None)["totals"], view["totals"]);
        assert_eq!(
            snapshot.view(Some("r2"), Some("conversation:investigation:r2:scan"))["totals"]["tokens"]
                ["input"]["observed"],
            16
        );
        assert_eq!(
            snapshot.view(None, None)["totals"]["tokens"]["input"]["observed"],
            31
        );
    }

    #[test]
    fn scope_validation_refuses_aliases_and_allows_a_real_root_without_attempts() {
        let mut snapshot = investigations();
        assert_eq!(
            snapshot.error(None, Some("scan")),
            ("invalid-usage-scope".into(), 400)
        );
        assert_eq!(snapshot.error(Some(""), None).0, "invalid-usage-scope");
        assert_eq!(
            snapshot.error(Some("missing"), None),
            ("usage-scope-not-found".into(), 404)
        );
        for reference in [
            "scan",
            "old-root",
            "conversation:main",
            "conversation:child:t1:child",
            "conversation:investigation:r2:scan",
        ] {
            assert_eq!(
                snapshot.error(Some("r1"), Some(reference)).0,
                "usage-scope-not-found"
            );
        }
        snapshot.root("conversation:investigation:empty", "empty-id", "t1");
        assert_eq!(
            snapshot.view(Some("r1"), Some("conversation:investigation:empty"))["totals"]["tokens"]
                ["total"],
            0
        );
        snapshot.records.get_mut("session").unwrap()["kind"] = json!("interactive");
        assert_eq!(
            snapshot
                .error(Some("r1"), Some("conversation:investigation:r1:scan"))
                .0,
            "usage-scope-not-found"
        );
    }

    #[test]
    fn summary_links_resolve_source_owner_without_changing_group_identity() {
        let mut snapshot = investigations();
        // A valid summary retains its source's complete owner while keeping
        // its own frozen sampling identity for grouping.
        let summary = snapshot.records.get_mut("request:summary").unwrap();
        summary["model"] = json!("summary/model");
        let view = snapshot.view(Some("r1"), Some("conversation:investigation:r1:scan"));
        assert_eq!(view["totals"]["attempts"], 4);
        assert_eq!(view["byModel"][1]["model"], "summary/model");
        snapshot.records.get_mut("request:summary").unwrap()["owner"]["conversationKey"] =
            json!("conversation:investigation:r2:scan");
        assert_eq!(snapshot.error(None, None), ("corrupt-session".into(), 503));
        snapshot.records.get_mut("request:summary").unwrap()["owner"]["conversationKey"] =
            json!("conversation:investigation:r1:scan");
        assert_eq!(
            snapshot.view(Some("r1"), Some("conversation:investigation:r1:scan"))["totals"],
            view["totals"]
        );
        snapshot.records.get_mut("request:summary").unwrap()["summaryFor"] = json!("missing");
        assert_eq!(snapshot.error(None, None).0, "corrupt-session");
        snapshot.records.get_mut("request:summary").unwrap()["summaryFor"] = json!("summary");
        assert_eq!(snapshot.error(None, None).0, "corrupt-session");
        snapshot.records.get_mut("request:summary").unwrap()["summaryFor"] = json!("new");
        assert_eq!(snapshot.error(None, None).0, "corrupt-session");
    }

    #[test]
    fn recovered_investigation_keeps_old_attempts_and_frozen_child_parent_links() {
        let mut snapshot = investigations();
        let key = "conversation:investigation:r1:scan";
        snapshot.turn("recovered-turn", "r1");
        // This is the real create/recovery shape: the same public root key is
        // overwritten with a new lifecycle id and turn; old frozen facts stay.
        snapshot.root(key, "recovered-root-id", "recovered-turn");
        snapshot.sample(
            "recovered",
            owned("recovered-turn", key),
            json!({"input": 32}),
            json!(["input"]),
        );
        let scoped = snapshot.view(Some("r1"), Some(key));
        assert_eq!(scoped["totals"]["attempts"], 5);
        assert_eq!(scoped["totals"]["tokens"]["input"]["observed"], 47);
        assert_eq!(snapshot.view(Some("r1"), None)["totals"], scoped["totals"]);
        assert_eq!(
            snapshot.view(None, None)["totals"]["tokens"]["input"]["observed"],
            63
        );
        assert_eq!(snapshot.records["request:old"]["owner"]["turnId"], "t1");
        assert_eq!(
            snapshot.records["conversation:child:t1:child"]["parent"]["conversationId"],
            "old-root"
        );
    }

    #[test]
    fn recall_purpose_validates_recall_for_and_aggregates_under_by_purpose() {
        let mut snapshot = investigations();
        let key = "conversation:investigation:r1:scan";
        snapshot.records.insert(
            "call:rc-1".into(),
            json!({
                "callRef": "rc-1",
                "name": "recall",
                "status": "succeeded",
                "turnId": "t1",
                "requestId": "r1",
            }),
        );
        snapshot.order.push("call:rc-1".into());
        snapshot.sample(
            "recall-1",
            owned("t1", key),
            json!({"input": 17, "output": 6}),
            json!(["input", "output"]),
        );
        let req = snapshot.records.get_mut("request:recall-1").unwrap();
        req["purpose"] = json!("recall");
        req["recallFor"] = json!({
            "callRef": "rc-1",
            "answerRef": "old",
            "query": "耗时",
            "status": "matches",
            "next": null,
            "cap": 4096,
            "candidates": [
                {"ref": "r-a", "messageId": "message:old-root:2", "role": "tool", "index": 2}
            ]
        });
        let view = snapshot.view(Some("r1"), Some(key));
        let group = view["byPurpose"]
            .as_array()
            .unwrap()
            .iter()
            .find(|g| g["purpose"] == "recall")
            .expect("byPurpose.recall");
        assert_eq!(group["usage"]["attempts"], 1);
        assert_eq!(group["usage"]["tokens"]["input"]["observed"], 17);
        assert_eq!(group["usage"]["tokens"]["output"]["observed"], 6);

        // 损坏的 recallFor 或 purpose 不匹配均报 corrupt-session (503)。
        snapshot.records.get_mut("request:recall-1").unwrap()["recallFor"]["callRef"] =
            json!("missing-call");
        assert_eq!(snapshot.error(None, None), ("corrupt-session".into(), 503));
        snapshot.records.get_mut("request:recall-1").unwrap()["recallFor"]["callRef"] =
            json!("rc-1");
        snapshot.records.get_mut("request:recall-1").unwrap()["purpose"] = json!("answer");
        assert_eq!(snapshot.error(None, None), ("corrupt-session".into(), 503));
    }

    #[test]
    fn explicit_turn_submission_and_fixed_conversation_mismatches_are_corruption() {
        let mut snapshot = investigations();
        snapshot.records.get_mut("turn:t1").unwrap()["requestId"] = json!("r2");
        assert_eq!(snapshot.error(None, None).0, "corrupt-session");

        let mut snapshot = investigations();
        snapshot.turn("other-child-turn", "r1");
        snapshot.records.get_mut("request:child").unwrap()["owner"]["turnId"] =
            json!("other-child-turn");
        assert_eq!(snapshot.error(None, None).0, "corrupt-session");

        let mut snapshot = investigations();
        snapshot
            .records
            .get_mut("conversation:child:t1:child")
            .unwrap()["requestId"] = json!("r2");
        assert_eq!(snapshot.error(None, None).0, "corrupt-session");

        let mut snapshot = investigations();
        snapshot.turn("other-investigation-turn", "r1");
        snapshot.root(
            "conversation:investigation:other",
            "other-id",
            "other-investigation-turn",
        );
        snapshot.records.get_mut("request:old").unwrap()["owner"]["turnId"] =
            json!("other-investigation-turn");
        assert_eq!(snapshot.error(None, None).0, "corrupt-session");

        let mut snapshot = investigations();
        // A current root of another input cannot receive this old owner's rows.
        snapshot
            .records
            .get_mut("conversation:investigation:r1:scan")
            .unwrap()["turnId"] = json!("t2");
        assert_eq!(snapshot.error(None, None).0, "corrupt-session");
    }

    #[test]
    fn investigation_identity_and_frozen_parent_damage_are_not_ignored() {
        for (key, field, value) in [
            (
                "conversation:investigation:r1:scan",
                "key",
                json!("conversation:investigation:alias"),
            ),
            (
                "conversation:investigation:r1:scan",
                "requestId",
                json!("r2"),
            ),
            (
                "conversation:child:t1:child",
                "parent",
                json!({"conversationId": "missing"}),
            ),
            (
                "conversation:child:t1:child",
                "parent",
                json!({"conversationId": "new-root", "conversationKey": "conversation:investigation:r1:scan", "turnId": "t1"}),
            ),
            (
                "conversation:child:t1:child",
                "parent",
                json!({"conversationId": "child-id", "conversationKey": "conversation:child:t1:child", "turnId": "child-turn"}),
            ),
        ] {
            let mut snapshot = investigations();
            snapshot.records.get_mut(key).unwrap()[field] = value;
            assert_eq!(
                snapshot
                    .error(Some("r1"), Some("conversation:investigation:r1:scan"))
                    .0,
                "corrupt-session"
            );
        }
    }
}
