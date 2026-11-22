//! Bounded tool facts from an already selected, immutable branch snapshot.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};

use super::fact_scope::{FactScope, Selection, corrupt, select, text, turn_owner};
use crate::core::tool::evidence;
use crate::errors::{Error, Result};

#[derive(Default)]
pub(crate) struct FactsRuntime {
    pub(crate) active_tool_calls: BTreeSet<String>,
}

/// The caller fixes the branch, commit boundary and local actual-call set.
/// Offsets are private page positions; public cursors, authorization, artifact
/// reads and continuation inheritance belong to Session.
#[allow(clippy::too_many_arguments)]
pub(crate) fn tool_facts(
    records: &BTreeMap<String, Value>,
    _order: &[String],
    commit_seq: u64,
    scope: &FactScope<'_>,
    runtime: &FactsRuntime,
    cursor: usize,
    limit: usize,
    force_refs: bool,
) -> Result<Value> {
    if !(1..=100).contains(&limit) {
        return Err(Error::new("invalid-fact-range", 400));
    }
    let selection = select(records, scope)?;
    let mut items = BTreeMap::new();
    for (key, call) in records.iter().filter(|(key, _)| key.starts_with("call:")) {
        let turn = text(call, "turnId")?;
        if text(call, "requestId")? == selection.submission && !selection.known_turns.contains(turn)
        {
            return Err(corrupt());
        }
        let Some(conversation_id) = selection.conversations.get(turn) else {
            continue;
        };
        let reference = text(call, "callRef")?;
        if key != &format!("call:{reference}")
            || turn_owner(records, turn)? != selection.submission
            || text(call, "requestId")? != selection.submission
        {
            return Err(corrupt());
        }
        let name = text(call, "name")?;
        let status = call_status(records, reference, call, turn, conversation_id, runtime)?;
        let mut item = json!({"callRef": reference, "name": name, "status": status,
            "turnId": turn, "conversationId": conversation_id});
        if let Some(root) = scope.investigation_ref {
            item["investigationRef"] = json!(root);
        }
        if let Some(code) = error_code(call)? {
            item["code"] = json!(code);
        }
        if let Some(details) = error_details(call)? {
            item["details"] = details;
        }
        if let Some(prepared) = call.get("prepared").filter(|value| !value.is_null()) {
            item["prepared"] = prepared_value(reference, prepared, force_refs)?;
        }
        if let Some(value) = call.get("evidence").filter(|value| !value.is_null()) {
            item["evidence"] = evidence_ref(reference, value)?;
        }
        if items.insert(reference, item).is_some() {
            return Err(corrupt());
        }
    }
    for (reference, item) in undeclared_calls(records, &selection, scope)? {
        if items.insert(reference, item).is_some() {
            return Err(corrupt());
        }
    }
    if cursor > items.len() {
        return Err(Error::new("invalid-fact-range", 400));
    }
    let end = cursor.saturating_add(limit).min(items.len());
    let next = (end < items.len()).then_some(end);
    Ok(json!({"untilCommit": commit_seq,
        "items": items.into_values().skip(cursor).take(limit).collect::<Vec<_>>(),
        "nextCursor": next}))
}

/// A declared call that never received a `call:` record has not crossed its
/// own dispatch point. Project it as metadata-only `not-executed`. This does
/// not write the journal; recovery still closes the call through the receipt
/// path. Recorded calls, including a running dispatch, stay on their own rule.
fn undeclared_calls<'a>(
    records: &'a BTreeMap<String, Value>,
    selection: &Selection<'a>,
    scope: &FactScope<'_>,
) -> Result<Vec<(&'a str, Value)>> {
    let mut projected = Vec::new();
    let mut seen = BTreeSet::new();
    for (key, message) in records
        .iter()
        .filter(|(key, _)| key.starts_with("message:"))
    {
        if message["role"] != "assistant" {
            continue;
        }
        let Some(calls) = message.get("toolCalls").filter(|value| !value.is_null()) else {
            continue;
        };
        let Some(turn) = message
            .get("turnId")
            .and_then(Value::as_str)
            .filter(|turn| !turn.is_empty())
        else {
            continue;
        };
        let Some(&conversation_id) = selection.conversations.get(turn) else {
            continue;
        };
        let calls = calls.as_array().ok_or_else(corrupt)?;
        let pending: Vec<&Value> = calls
            .iter()
            .filter(|call| {
                call.get("callRef")
                    .and_then(Value::as_str)
                    .filter(|reference| !reference.is_empty())
                    .is_some_and(|reference| !records.contains_key(&format!("call:{reference}")))
            })
            .collect();
        if pending.is_empty() {
            continue;
        }
        check_message(key, message, conversation_id, turn)?;
        for call in pending {
            let reference = text(call, "callRef")?;
            let name = text(call, "name")?;
            if !seen.insert(reference) {
                return Err(corrupt());
            }
            let mut item = json!({"callRef": reference, "name": name, "status": "not-executed",
                "turnId": turn, "conversationId": conversation_id});
            if let Some(root) = scope.investigation_ref {
                item["investigationRef"] = json!(root);
            }
            projected.push((reference, item));
        }
    }
    Ok(projected)
}

/// The shared call-status rule: persisted pairing plus actual call activity.
/// Tool facts and the watch's tool metadata projection deliberately share it,
/// so neither can reinterpret a call's observable status.
pub(crate) fn call_status(
    records: &BTreeMap<String, Value>,
    reference: &str,
    call: &Value,
    turn: &str,
    conversation: &str,
    runtime: &FactsRuntime,
) -> Result<&'static str> {
    let paired = paired_receipt(records, reference, turn, conversation, text(call, "name")?)?;
    Ok(match text(call, "status")? {
        "succeeded" if paired && call.get("evidence").is_some_and(|value| !value.is_null()) => {
            "completed"
        }
        "succeeded" => "unknown",
        "running" => match call.get("dispatchStarted") {
            Some(Value::Bool(false)) => "not-executed",
            None | Some(Value::Bool(true)) if runtime.active_tool_calls.contains(reference) => {
                "running"
            }
            None | Some(Value::Bool(true)) => "unknown",
            _ => return Err(corrupt()),
        },
        "failed" => match error_code(call)? {
            Some("cancelled") => "cancelled",
            Some("result-unknown" | "stop-unknown") => "unknown",
            _ => "failed",
        },
        "not-executed" => "not-executed",
        _ => return Err(corrupt()),
    })
}

fn error_code(call: &Value) -> Result<Option<&str>> {
    match call.get("error") {
        None | Some(Value::Null) => Ok(None),
        Some(error) => text(error, "code").map(Some),
    }
}

/// 复制非空 object 诊断。缺省、null 与空对象省略;非对象是损坏记录。
fn error_details(call: &Value) -> Result<Option<Value>> {
    let Some(error) = call.get("error").filter(|value| !value.is_null()) else {
        return Ok(None);
    };
    match error.get("details") {
        None | Some(Value::Null) => Ok(None),
        Some(details) if details.as_object().is_some_and(|fields| fields.is_empty()) => Ok(None),
        Some(details) if details.is_object() => Ok(Some(crate::util::clone(details))),
        Some(_) => Err(corrupt()),
    }
}

/// Match only persisted pairing metadata. Message content and raw model
/// arguments are deliberately never read, parsed or copied into the projection.
fn paired_receipt(
    records: &BTreeMap<String, Value>,
    reference: &str,
    turn: &str,
    conversation: &str,
    name: &str,
) -> Result<bool> {
    let mut declaration = None;
    let mut receipts = Vec::new();
    for (key, message) in records
        .iter()
        .filter(|(key, _)| key.starts_with("message:"))
    {
        if message["role"] == "assistant" {
            let Some(calls) = message.get("toolCalls").filter(|value| !value.is_null()) else {
                continue;
            };
            for call in calls.as_array().ok_or_else(corrupt)? {
                if call["callRef"].as_str() != Some(reference) {
                    continue;
                }
                let index = check_message(key, message, conversation, turn)?;
                if text(call, "name")? != name
                    || declaration.replace((text(call, "id")?, index)).is_some()
                {
                    return Err(corrupt());
                }
            }
        } else if message["role"] == "tool" && message["callRef"].as_str() == Some(reference) {
            let index = check_message(key, message, conversation, turn)?;
            if text(message, "name")? != name {
                return Err(corrupt());
            }
            receipts.push((
                text(message, "callId")?,
                message["isError"].as_bool().ok_or_else(corrupt)?,
                index,
            ));
        }
    }
    if receipts.len() > 1 {
        return Err(corrupt());
    }
    let Some((provider_id, declaration_index)) = declaration else {
        return Ok(false);
    };
    let Some((receipt_id, is_error, receipt_index)) = receipts.first() else {
        return Ok(false);
    };
    if *receipt_id != provider_id || declaration_index >= *receipt_index {
        return Err(corrupt());
    }
    Ok(!is_error)
}

fn check_message(key: &str, value: &Value, conversation: &str, turn: &str) -> Result<u64> {
    let (id, index) = key
        .strip_prefix("message:")
        .and_then(|key| key.rsplit_once(':'))
        .ok_or_else(corrupt)?;
    let index = index.parse::<u64>().map_err(|_| corrupt())?;
    if id != conversation
        || value["index"].as_u64() != Some(index)
        || text(value, "turnId")? != turn
    {
        return Err(corrupt());
    }
    Ok(index)
}

fn prepared_value(reference: &str, value: &Value, force_refs: bool) -> Result<Value> {
    if let Some(fields) = value.as_object()
        && fields.len() == 2
        && fields.contains_key("preparedRef")
        && fields.contains_key("bytes")
    {
        return marker(reference, "arguments", value, "preparedRef");
    }
    let bytes = evidence::serialize(value).len();
    if force_refs || bytes > evidence::INLINE_LIMIT {
        Ok(value_ref(
            reference,
            "arguments",
            bytes as u64,
            &evidence::ref_for(value),
        ))
    } else {
        Ok(json!({"value": value.clone()}))
    }
}

fn evidence_ref(reference: &str, value: &Value) -> Result<Value> {
    let fields = value.as_object().ok_or_else(corrupt)?;
    if fields.len() == 1 && fields.contains_key("value") {
        let value = &value["value"];
        return Ok(value_ref(
            reference,
            "evidence",
            evidence::serialize(value).len() as u64,
            &evidence::ref_for(value),
        ));
    }
    if fields.len() == 2 && fields.contains_key("artifactRef") && fields.contains_key("bytes") {
        return marker(reference, "evidence", value, "artifactRef");
    }
    Err(corrupt())
}

fn marker(reference: &str, field: &str, value: &Value, key: &str) -> Result<Value> {
    let sha = text(value, key)?;
    let bytes = value["bytes"]
        .as_u64()
        .filter(|bytes| *bytes > 0 && *bytes <= 9_007_199_254_740_991)
        .ok_or_else(corrupt)?;
    if sha.len() != 64
        || !sha
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(corrupt());
    }
    Ok(value_ref(reference, field, bytes, sha))
}

fn value_ref(reference: &str, field: &str, bytes: u64, sha: &str) -> Value {
    json!({"ref": {"callRef": reference, "field": field, "bytes": bytes, "sha256": sha}})
}

#[cfg(test)]
mod tests {
    use super::*;

    const MAIN: &str = "conversation:main";
    const ROOT: &str = "conversation:investigation:r1:scan";
    const CHILD: &str = "conversation:child:t1:probe";
    const OTHER: &str = "conversation:investigation:r2:scan";

    struct Snapshot {
        records: BTreeMap<String, Value>,
        order: Vec<String>,
        runtime: FactsRuntime,
    }
    impl Snapshot {
        fn new(kind: &str) -> Self {
            let mut result = Self {
                records: BTreeMap::new(),
                order: Vec::new(),
                runtime: FactsRuntime::default(),
            };
            result.put("session", json!({"kind": kind}));
            result.input("r1", (kind == "interactive").then_some("t1"));
            result.turn("t1", "r1");
            result
        }
        fn put(&mut self, key: &str, value: Value) {
            if !self.records.contains_key(key) {
                self.order.push(key.into());
            }
            self.records.insert(key.into(), value);
        }
        fn input(&mut self, id: &str, turn: Option<&str>) {
            self.put(
                &format!("input:{id}"),
                json!({"requestId": id, "turnId": turn, "status": "accepted"}),
            );
        }
        fn turn(&mut self, turn: &str, input: &str) {
            self.put(
                &format!("turn:{turn}"),
                json!({"turnId": turn, "requestId": input, "status": "completed"}),
            );
        }
        fn conversation(&mut self, key: &str, id: &str, turn: &str) {
            self.put(
                key,
                json!({"key": key, "conversationId": id, "turnId": turn}),
            );
            self.put(&format!("message:{id}:1"), json!({"role": "user", "turnId": turn, "index": 1, "content": {"never": "inspect this body"}}));
        }
        fn child(
            &mut self,
            key: &str,
            id: &str,
            turn: &str,
            parent: &str,
            parent_id: &str,
            parent_turn: &str,
        ) {
            let input = self.records[&format!("turn:{parent_turn}")]["requestId"]
                .as_str()
                .unwrap()
                .to_owned();
            self.turn(turn, &input);
            self.conversation(key, id, turn);
            self.records.get_mut(key).unwrap()["parent"] = json!({"conversationKey": parent, "conversationId": parent_id, "turnId": parent_turn});
        }
        fn request(&mut self, turn: &str, key: &str) {
            let input = self.records[&format!("turn:{turn}")]["requestId"].clone();
            self.put(&format!("request:{turn}"), json!({"owner": {"submissionId": input, "turnId": turn, "conversationKey": key}, "messages": "unread"}));
        }
        fn call(
            &mut self,
            reference: &str,
            turn: &str,
            key: &str,
            id: &str,
            status: &str,
            index: usize,
        ) {
            self.request(turn, key);
            let input = self.records[&format!("turn:{turn}")]["requestId"].clone();
            self.put(&format!("call:{reference}"), json!({"callRef": reference, "name": "fetch", "turnId": turn,
                "requestId": input, "status": status, "prepared": {"q": reference}, "rawArguments": "invalid JSON; do not parse"}));
            self.put(&format!("message:{id}:{index}"), json!({"role": "assistant", "index": index, "turnId": turn,
                "toolCalls": [{"callRef": reference, "name": "fetch", "id": format!("provider:{reference}"), "arguments": false}], "content": null}));
        }
        fn receipt(&mut self, reference: &str, turn: &str, id: &str, index: usize, is_error: bool) {
            self.put(&format!("message:{id}:{index}"), json!({"role": "tool", "index": index, "turnId": turn,
                "callRef": reference, "name": "fetch", "callId": format!("provider:{reference}"), "isError": is_error, "content": {"invalid": "model body"}}));
        }
        fn page(
            &self,
            input: &str,
            conversation: Option<&str>,
            investigation: Option<&str>,
            cursor: usize,
            limit: usize,
            refs: bool,
        ) -> Result<Value> {
            tool_facts(
                &self.records,
                &self.order,
                23,
                &FactScope {
                    request_id: input,
                    conversation_id: conversation,
                    investigation_ref: investigation,
                },
                &self.runtime,
                cursor,
                limit,
                refs,
            )
        }
        fn view(
            &self,
            input: &str,
            conversation: Option<&str>,
            investigation: Option<&str>,
        ) -> Value {
            self.page(input, conversation, investigation, 0, 50, false)
                .unwrap()
        }
        fn error(
            &self,
            input: &str,
            conversation: Option<&str>,
            investigation: Option<&str>,
        ) -> (String, u16) {
            let error = self
                .page(input, conversation, investigation, 0, 50, false)
                .unwrap_err();
            (error.code, error.status)
        }
    }

    fn interactive() -> Snapshot {
        let mut snapshot = Snapshot::new("interactive");
        snapshot.conversation(MAIN, "main-id", "t1");
        snapshot
    }
    fn program(kind: &str) -> Snapshot {
        let mut snapshot = Snapshot::new(kind);
        snapshot.conversation(ROOT, "root-id", "t1");
        snapshot
    }

    #[test]
    fn fact_copies_object_details_and_rejects_a_non_object() {
        let mut snapshot = interactive();
        snapshot.call("c1", "t1", MAIN, "main-id", "failed", 2);
        snapshot.records.get_mut("call:c1").unwrap()["error"] = json!({
            "code": "invalid-arguments",
            "message": "Tool error: invalid-arguments.",
            "details": {"constraint": "arguments", "field": "$.word", "expected": "string"}
        });
        let item = &snapshot.view("r1", Some("main-id"), None)["items"][0];
        assert_eq!(item["details"]["field"], "$.word");
        snapshot.records.get_mut("call:c1").unwrap()["error"]["details"] = json!({});
        assert!(
            snapshot.view("r1", Some("main-id"), None)["items"][0]
                .get("details")
                .is_none()
        );
        snapshot.records.get_mut("call:c1").unwrap()["error"]["details"] = json!("nope");
        assert_eq!(
            snapshot.error("r1", Some("main-id"), None),
            ("corrupt-session".into(), 503)
        );
    }

    #[test]
    fn facts_scope_shape_kind_and_unknown_are_distinct_from_real_empty() {
        let snapshot = interactive();
        assert_eq!(
            snapshot.view("r1", Some("main-id"), None),
            json!({"untilCommit": 23, "items": [], "nextCursor": null})
        );
        for (input, cid, root) in [
            ("", Some("main-id"), None),
            ("r1", None, None),
            ("r1", Some(""), None),
            ("r1", None, Some("")),
            ("r1", Some("main-id"), Some(ROOT)),
            ("r1", None, Some(ROOT)),
        ] {
            assert_eq!(
                snapshot.error(input, cid, root),
                ("invalid-fact-scope".into(), 400)
            );
        }
        for (input, cid) in [("unknown", "main-id"), ("r1", "missing"), ("r1", MAIN)] {
            assert_eq!(
                snapshot.error(input, Some(cid), None),
                ("investigation-forbidden".into(), 403)
            );
        }
        for kind in ["workflow", "loop", "generation"] {
            let snapshot = program(kind);
            assert_eq!(
                snapshot.error("r1", Some("root-id"), None).0,
                "invalid-fact-scope"
            );
            if kind != "generation" {
                assert_eq!(snapshot.view("r1", None, Some(ROOT))["items"], json!([]));
            } else {
                assert_eq!(
                    snapshot.error("r1", None, Some(ROOT)).0,
                    "invalid-fact-scope"
                );
            }
        }
        for limit in [0, 101] {
            assert_eq!(
                snapshot
                    .page("r1", Some("main-id"), None, 0, limit, false)
                    .unwrap_err()
                    .code,
                "invalid-fact-range"
            );
        }
        assert_eq!(
            snapshot
                .page("r1", Some("main-id"), None, 1, 50, false)
                .unwrap_err()
                .code,
            "invalid-fact-range"
        );
    }

    #[test]
    fn facts_main_uses_original_turn_shared_steer_and_child_uses_own_turn() {
        let mut snapshot = interactive();
        snapshot.input("steer", Some("t1"));
        snapshot.input("r2", Some("t2"));
        snapshot.turn("t2", "r2");
        snapshot.records.get_mut(MAIN).unwrap()["turnId"] = json!("t2");
        snapshot.child(CHILD, "child-id", "ct", MAIN, "main-id", "t1");
        snapshot.child(
            "conversation:child:t2:sibling",
            "sibling-id",
            "st",
            MAIN,
            "main-id",
            "t2",
        );
        snapshot.call("old", "t1", MAIN, "main-id", "failed", 2);
        snapshot.call("new", "t2", MAIN, "main-id", "failed", 4);
        snapshot.call("child", "ct", CHILD, "child-id", "failed", 2);
        for input in ["r1", "steer"] {
            let main = snapshot.view(input, Some("main-id"), None);
            assert_eq!(main["items"].as_array().unwrap().len(), 1);
            assert_eq!(main["items"][0]["callRef"], "old");
            let child = snapshot.view(input, Some("child-id"), None);
            assert_eq!(child["items"][0]["turnId"], "ct");
            assert_eq!(child["items"][0]["conversationId"], "child-id");
            assert!(child["items"][0].get("investigationRef").is_none());
            assert_eq!(
                snapshot.error(input, Some("sibling-id"), None).0,
                "investigation-forbidden"
            );
        }
        assert_eq!(
            snapshot.view("r2", Some("main-id"), None)["items"][0]["callRef"],
            "new"
        );
        assert_eq!(
            snapshot.error("r2", Some("child-id"), None).0,
            "investigation-forbidden"
        );
        // 夹具把缺省 turn 写成 null。这是 G 波之前的合法 queued/discarded，不进入事实。
        for status in ["queued", "discarded"] {
            snapshot.input(status, None);
            snapshot
                .records
                .get_mut(&format!("input:{status}"))
                .unwrap()["status"] = json!(status);
            assert_eq!(
                snapshot.error(status, Some("main-id"), None).0,
                "investigation-forbidden"
            );
        }
    }

    #[test]
    fn facts_program_root_frozen_descendants_loop_rounds_and_alias_rejection() {
        for kind in ["workflow", "loop"] {
            let mut snapshot = program(kind);
            snapshot.child(CHILD, "child-id", "ct", ROOT, "root-id", "t1");
            snapshot.child(
                "conversation:child:ct:grand",
                "grand-id",
                "gt",
                CHILD,
                "child-id",
                "ct",
            );
            snapshot.input("r2", None);
            snapshot.turn("t2", "r2");
            snapshot.conversation(OTHER, "other-id", "t2");
            snapshot.call("a-root", "t1", ROOT, "root-id", "failed", 2);
            snapshot.call("b-child", "ct", CHILD, "child-id", "failed", 2);
            snapshot.call(
                "c-grand",
                "gt",
                "conversation:child:ct:grand",
                "grand-id",
                "failed",
                2,
            );
            snapshot.call("other", "t2", OTHER, "other-id", "failed", 2);
            snapshot.put(
                "workflow",
                json!({"round": 2, "investigations": {"scan": {"conversationKey": OTHER}}}),
            );
            snapshot.put("loop", json!({"active": "r2"}));
            let view = snapshot.view("r1", None, Some(ROOT));
            assert_eq!(view["items"].as_array().unwrap().len(), 3);
            for (index, cid) in ["root-id", "child-id", "grand-id"].into_iter().enumerate() {
                assert_eq!(view["items"][index]["conversationId"], cid);
                assert_eq!(view["items"][index]["investigationRef"], ROOT);
            }
            for alias in [
                "scan",
                "root-id",
                "conversation:main",
                CHILD,
                OTHER,
                "absent",
            ] {
                assert_eq!(
                    snapshot.error("r1", None, Some(alias)),
                    ("investigation-forbidden".into(), 403)
                );
            }
        }
    }

    #[test]
    fn facts_recovery_keeps_original_root_lifecycle_for_old_calls_and_children() {
        let mut snapshot = program("workflow");
        snapshot.child(CHILD, "child-id", "ct", ROOT, "root-id", "t1");
        snapshot.call("old", "t1", ROOT, "root-id", "succeeded", 2);
        snapshot.receipt("old", "t1", "root-id", 3, false);
        snapshot.records.get_mut("call:old").unwrap()["evidence"] = json!({"value": null});
        snapshot.call("child", "ct", CHILD, "child-id", "failed", 2);
        snapshot.turn("recovered", "r1");
        snapshot.conversation(ROOT, "recovered-id", "recovered");
        snapshot.call("new", "recovered", ROOT, "recovered-id", "failed", 2);
        let view = snapshot.view("r1", None, Some(ROOT));
        assert_eq!(view["items"].as_array().unwrap().len(), 3);
        assert_eq!(view["items"][2]["callRef"], "old");
        assert_eq!(view["items"][2]["conversationId"], "root-id");
        assert_eq!(view["items"][2]["turnId"], "t1");
        assert_eq!(view["items"][2]["status"], "completed");
        snapshot.records.remove("message:root-id:1");
        assert_eq!(
            snapshot.view("r1", None, Some(ROOT))["items"][2]["conversationId"],
            "root-id",
            "frozen child parent is a historical witness"
        );
        snapshot.records.get_mut(CHILD).unwrap()["parent"]["conversationId"] =
            json!("contradictory-id");
        assert_eq!(
            snapshot.error("r1", None, Some(ROOT)).0,
            "corrupt-session",
            "declaration must retain its original conversation"
        );
    }

    #[test]
    fn facts_statuses_use_actual_dispatch_and_successful_original_pair_only() {
        let mut snapshot = interactive();
        for (index, (reference, status)) in [
            ("a", "running"),
            ("b", "running"),
            ("c", "running"),
            ("d", "succeeded"),
            ("e", "succeeded"),
            ("f", "failed"),
            ("g", "failed"),
            ("h", "failed"),
            ("i", "failed"),
            ("j", "not-executed"),
            ("k", "failed"),
            ("l", "succeeded"),
        ]
        .into_iter()
        .enumerate()
        {
            snapshot.call(reference, "t1", MAIN, "main-id", status, index * 2 + 2);
        }
        snapshot.records.get_mut("call:a").unwrap()["dispatchStarted"] = json!(false);
        snapshot
            .runtime
            .active_tool_calls
            .extend(["a".into(), "b".into()]);
        snapshot.receipt("d", "t1", "main-id", 9, false);
        snapshot.records.get_mut("call:d").unwrap()["evidence"] = json!({"value": true});
        snapshot.records.get_mut("call:e").unwrap()["evidence"] =
            json!({"value": {"present": true}});
        snapshot.records.get_mut("call:f").unwrap()["error"] = json!({"code": "result-unknown"});
        snapshot.records.get_mut("call:g").unwrap()["error"] = json!({"code": "stop-unknown"});
        snapshot.records.get_mut("call:h").unwrap()["error"] = json!({"code": "ordinary-error"});
        snapshot.records.get_mut("call:i").unwrap()["error"] = json!({"code": "cancelled"});
        snapshot.receipt("l", "t1", "main-id", 25, true);
        let view = snapshot.view("r1", Some("main-id"), None);
        let statuses: Vec<_> = view["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["status"].as_str().unwrap())
            .collect();
        assert_eq!(
            statuses,
            [
                "not-executed",
                "running",
                "unknown",
                "completed",
                "unknown",
                "unknown",
                "unknown",
                "failed",
                "cancelled",
                "not-executed",
                "failed",
                "unknown"
            ]
        );
        assert_eq!(view["items"][7]["code"], "ordinary-error");
        snapshot.records.remove("message:main-id:8");
        assert_eq!(
            snapshot.view("r1", Some("main-id"), None)["items"][3]["status"],
            "unknown",
            "receipt alone cannot establish its provider identity"
        );
    }

    #[test]
    fn facts_project_a_declared_call_without_a_record_as_not_executed() {
        let mut snapshot = interactive();
        snapshot.call("entered", "t1", MAIN, "main-id", "running", 2);
        let message = snapshot.records.get_mut("message:main-id:2").unwrap();
        message["toolCalls"]
            .as_array_mut()
            .unwrap()
            .push(json!({"callRef": "pending", "name": "later", "id": "provider:pending", "arguments": "{\"unread\":true}"}));
        let before = snapshot.records.clone();
        let view = snapshot.view("r1", Some("main-id"), None);
        let items = view["items"].as_array().unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0]["callRef"], "entered");
        assert_eq!(items[0]["status"], "unknown");
        assert_eq!(items[0]["prepared"], json!({"value": {"q": "entered"}}));
        assert_eq!(items[1]["callRef"], "pending");
        assert_eq!(items[1]["name"], "later");
        assert_eq!(items[1]["status"], "not-executed");
        assert_eq!(items[1]["turnId"], "t1");
        assert_eq!(items[1]["conversationId"], "main-id");
        assert!(items[1].get("prepared").is_none());
        assert!(items[1].get("evidence").is_none());
        assert!(items[1].get("code").is_none());
        assert_eq!(
            snapshot.records, before,
            "the projection does not invent a call record"
        );
        snapshot.records.get_mut("message:main-id:2").unwrap()["toolCalls"]
            .as_array_mut()
            .unwrap()
            .push(json!({"callRef": "pending", "name": "later", "id": "again"}));
        assert_eq!(
            snapshot.error("r1", Some("main-id"), None).0,
            "corrupt-session"
        );
    }

    #[test]
    fn facts_successful_pair_without_persisted_evidence_is_unknown() {
        let mut snapshot = interactive();
        snapshot.call("a", "t1", MAIN, "main-id", "succeeded", 2);
        snapshot.receipt("a", "t1", "main-id", 3, false);
        let view = snapshot.view("r1", Some("main-id"), None);
        assert_eq!(view["items"][0]["status"], "unknown");
        assert!(view["items"][0].get("evidence").is_none());
    }

    #[test]
    fn facts_successful_pair_with_top_level_null_evidence_is_unknown() {
        let mut snapshot = interactive();
        snapshot.call("a", "t1", MAIN, "main-id", "succeeded", 2);
        snapshot.receipt("a", "t1", "main-id", 3, false);
        snapshot.records.get_mut("call:a").unwrap()["evidence"] = Value::Null;
        assert_eq!(
            snapshot.view("r1", Some("main-id"), None)["items"][0]["status"],
            "unknown"
        );
    }

    #[test]
    fn facts_success_requires_evidence_pair_and_successful_closure() {
        for stored in [
            json!({"value": null}),
            json!({"value": false}),
            json!({"value": 0}),
            json!({"value": ""}),
            json!({"value": []}),
            json!({"value": {}}),
            json!({"artifactRef": "a".repeat(64), "bytes": 4}),
        ] {
            for (status, paired, expected) in [
                ("succeeded", true, "completed"),
                ("succeeded", false, "unknown"),
                ("running", true, "unknown"),
            ] {
                let mut snapshot = interactive();
                snapshot.call("a", "t1", MAIN, "main-id", status, 2);
                snapshot.records.get_mut("call:a").unwrap()["evidence"] = stored.clone();
                if paired {
                    snapshot.receipt("a", "t1", "main-id", 3, false);
                }
                let view = snapshot.view("r1", Some("main-id"), None);
                assert_eq!(
                    view["items"][0]["status"], expected,
                    "{stored}, {status}, {paired}"
                );
                assert!(view["items"][0]["evidence"].get("ref").is_some());
            }
        }
    }

    #[test]
    fn facts_successful_pair_with_malformed_evidence_is_corrupt() {
        for stored in [
            json!(false),
            json!({}),
            json!({"value": null, "extra": true}),
            json!({"artifactRef": "bad", "bytes": 4}),
            json!({"artifactRef": "a".repeat(64), "bytes": 0}),
        ] {
            let mut snapshot = interactive();
            snapshot.call("a", "t1", MAIN, "main-id", "succeeded", 2);
            snapshot.receipt("a", "t1", "main-id", 3, false);
            snapshot.records.get_mut("call:a").unwrap()["evidence"] = stored.clone();
            assert_eq!(
                snapshot.error("r1", Some("main-id"), None),
                ("corrupt-session".into(), 503),
                "{stored}"
            );
        }
    }

    #[test]
    fn facts_unreachable_stored_statuses_are_corrupt() {
        for status in ["cancelled", "system"] {
            let mut snapshot = interactive();
            snapshot.call("a", "t1", MAIN, "main-id", status, 2);
            assert_eq!(
                snapshot.error("r1", Some("main-id"), None),
                ("corrupt-session".into(), 503),
                "{status}"
            );
        }
    }

    #[test]
    fn facts_pairing_requires_declaration_before_receipt() {
        for (declaration_index, receipt_index) in [(2, 2), (3, 2), (2, 3)] {
            let mut snapshot = interactive();
            snapshot.call("a", "t1", MAIN, "main-id", "succeeded", declaration_index);
            snapshot.records.get_mut("call:a").unwrap()["evidence"] =
                json!({"value": {"ok": true}});
            if declaration_index == receipt_index {
                let declaration = snapshot.records.remove("message:main-id:2").unwrap();
                snapshot.put("message:main-id:02", declaration);
            }
            snapshot.receipt("a", "t1", "main-id", receipt_index, false);
            if declaration_index < receipt_index {
                assert_eq!(
                    snapshot.view("r1", Some("main-id"), None)["items"][0]["status"],
                    "completed"
                );
            } else {
                assert_eq!(
                    snapshot.error("r1", Some("main-id"), None),
                    ("corrupt-session".into(), 503),
                    "declaration {declaration_index}, receipt {receipt_index}"
                );
            }
        }
        for missing in ["message:main-id:2", "message:main-id:3"] {
            let mut snapshot = interactive();
            snapshot.call("a", "t1", MAIN, "main-id", "succeeded", 2);
            snapshot.records.get_mut("call:a").unwrap()["evidence"] =
                json!({"value": {"ok": true}});
            snapshot.receipt("a", "t1", "main-id", 3, false);
            snapshot.records.remove(missing);
            assert_eq!(
                snapshot.view("r1", Some("main-id"), None)["items"][0]["status"],
                "unknown",
                "missing {missing}"
            );
        }
    }

    #[test]
    fn facts_mismatched_pairing_metadata_is_corrupt_instead_of_success() {
        for (target, field, value) in [
            ("message:main-id:2", "turnId", json!("other")),
            ("message:main-id:2", "index", json!(99)),
            ("message:main-id:3", "turnId", json!("other")),
            ("message:main-id:3", "name", json!("other")),
            ("message:main-id:3", "callId", json!("other")),
            ("message:main-id:3", "isError", json!(null)),
            ("call:a", "requestId", json!("other")),
            ("call:a", "callRef", json!("other")),
        ] {
            let mut snapshot = interactive();
            snapshot.call("a", "t1", MAIN, "main-id", "succeeded", 2);
            snapshot.receipt("a", "t1", "main-id", 3, false);
            snapshot.records.get_mut(target).unwrap()[field] = value;
            assert_eq!(
                snapshot.error("r1", Some("main-id"), None),
                ("corrupt-session".into(), 503),
                "{target}.{field}"
            );
        }
        for field in ["id", "name"] {
            let mut snapshot = interactive();
            snapshot.call("a", "t1", MAIN, "main-id", "succeeded", 2);
            snapshot.receipt("a", "t1", "main-id", 3, false);
            snapshot.records.get_mut("message:main-id:2").unwrap()["toolCalls"][0][field] =
                json!("other");
            assert_eq!(
                snapshot.error("r1", Some("main-id"), None).0,
                "corrupt-session"
            );
        }
        let mut snapshot = interactive();
        snapshot.call("a", "t1", MAIN, "main-id", "succeeded", 2);
        snapshot.receipt("a", "t1", "child-id", 3, false);
        assert_eq!(
            snapshot.error("r1", Some("main-id"), None).0,
            "corrupt-session"
        );
    }

    #[test]
    fn facts_arguments_threshold_force_refs_evidence_address_and_owned_clones() {
        let mut snapshot = interactive();
        snapshot.call("a", "t1", MAIN, "main-id", "failed", 2);
        let boundary = json!("é".repeat(4095)); // 8190 UTF-8 bytes plus two JSON quotes.
        assert_eq!(evidence::serialize(&boundary).len(), 8192);
        snapshot.records.get_mut("call:a").unwrap()["prepared"] = boundary.clone();
        snapshot.records.get_mut("call:a").unwrap()["evidence"] = json!({"value": ["é", {"n": 1}]});
        let before = snapshot.records.clone();
        let mut page = snapshot.view("r1", Some("main-id"), None);
        assert_eq!(page["items"][0]["prepared"], json!({"value": boundary}));
        assert_eq!(
            page["items"][0]["evidence"],
            value_ref(
                "a",
                "evidence",
                evidence::serialize(&json!(["é", {"n": 1}])).len() as u64,
                &evidence::ref_for(&json!(["é", {"n": 1}]))
            )
        );
        let forced = snapshot
            .page("r1", Some("main-id"), None, 0, 50, true)
            .unwrap();
        assert_eq!(
            forced["items"][0]["prepared"],
            value_ref("a", "arguments", 8192, &evidence::ref_for(&boundary))
        );
        page["items"][0]["prepared"]["value"] = json!("mutated");
        assert_eq!(snapshot.records, before);
        snapshot.records.get_mut("call:a").unwrap()["prepared"] = json!("x".repeat(8191));
        assert_eq!(
            snapshot.view("r1", Some("main-id"), None)["items"][0]["prepared"]["ref"]["bytes"],
            8193
        );
        snapshot.records.get_mut("call:a").unwrap()["prepared"] = Value::Null;
        assert!(
            snapshot.view("r1", Some("main-id"), None)["items"][0]
                .get("prepared")
                .is_none()
        );
    }

    #[test]
    fn facts_inline_references_match_known_canonical_json_sha256_vectors() {
        let mut snapshot = interactive();
        snapshot.call("a", "t1", MAIN, "main-id", "failed", 2);
        snapshot.records.get_mut("call:a").unwrap()["prepared"] = json!({"a": 1});
        snapshot.records.get_mut("call:a").unwrap()["evidence"] = json!({"value": null});
        let page = snapshot
            .page("r1", Some("main-id"), None, 0, 50, true)
            .unwrap();
        assert_eq!(
            page["items"][0]["prepared"],
            json!({"ref": {"callRef": "a", "field": "arguments", "bytes": 7,
            "sha256": "015abd7f5cc57a2dd94b7590f04ad8084273905ee33ec5cebeae62276a97f862"}})
        );
        assert_eq!(
            page["items"][0]["evidence"],
            json!({"ref": {"callRef": "a", "field": "evidence", "bytes": 4,
            "sha256": "74234e98afe7498fb5daf1f36ac2d78acc339464f950703b8c019892f982b90b"}})
        );
    }

    #[test]
    fn facts_stored_markers_retain_original_address_without_reading_artifacts() {
        let mut snapshot = interactive();
        snapshot.call("a", "t1", MAIN, "main-id", "succeeded", 2);
        let sha = "a".repeat(64);
        snapshot.records.get_mut("call:a").unwrap()["prepared"] =
            json!({"preparedRef": sha, "bytes": 100000});
        snapshot.records.get_mut("call:a").unwrap()["evidence"] =
            json!({"artifactRef": sha, "bytes": 90000});
        let view = snapshot.view("r1", Some("main-id"), None);
        assert_eq!(
            view["items"][0]["prepared"],
            value_ref("a", "arguments", 100000, &sha)
        );
        assert_eq!(
            view["items"][0]["evidence"],
            value_ref("a", "evidence", 90000, &sha)
        );
        assert_eq!(view["items"][0]["status"], "unknown");
        for (field, marker_key) in [("prepared", "preparedRef"), ("evidence", "artifactRef")] {
            for marker in [
                json!({marker_key: "bad", "bytes": 1}),
                json!({marker_key: "A".repeat(64), "bytes": 1}),
                json!({marker_key: sha, "bytes": -1}),
                json!({marker_key: sha, "bytes": "1"}),
                json!({marker_key: sha, "bytes": 0}),
            ] {
                let original = snapshot.records["call:a"][field].clone();
                snapshot.records.get_mut("call:a").unwrap()[field] = marker;
                assert_eq!(
                    snapshot.error("r1", Some("main-id"), None),
                    ("corrupt-session".into(), 503)
                );
                snapshot.records.get_mut("call:a").unwrap()[field] = original;
            }
        }
        snapshot.records.get_mut("call:a").unwrap()["prepared"] = json!({"preparedRef": "ordinary application value", "bytes": "not a marker", "extra": true});
        assert!(
            snapshot.view("r1", Some("main-id"), None)["items"][0]["prepared"]
                .get("value")
                .is_some()
        );
    }

    #[test]
    fn facts_corrupt_scope_metadata_cannot_become_an_empty_page() {
        for (key, field, value) in [
            ("input:r1", "requestId", json!("other")),
            ("turn:t1", "turnId", json!("other")),
            (MAIN, "key", json!("other")),
            (MAIN, "conversationId", json!(null)),
            (MAIN, "parent", json!({})),
            (
                "request:t1",
                "owner",
                json!({"submissionId": "r1", "turnId": "unknown", "conversationKey": MAIN}),
            ),
        ] {
            let mut snapshot = interactive();
            snapshot.call("a", "t1", MAIN, "main-id", "failed", 2);
            snapshot.records.get_mut(key).unwrap()[field] = value;
            assert_eq!(
                snapshot.error("r1", Some("main-id"), None),
                ("corrupt-session".into(), 503),
                "{key}.{field}"
            );
        }
        let mut snapshot = program("workflow");
        snapshot.child(CHILD, "child-id", "ct", ROOT, "root-id", "t1");
        snapshot.records.get_mut(CHILD).unwrap()["parent"]["conversationId"] = json!("wrong-id");
        assert_eq!(snapshot.error("r1", None, Some(ROOT)).0, "corrupt-session");
        snapshot.records.get_mut(CHILD).unwrap()["parent"] =
            json!({"conversationKey": CHILD, "conversationId": "child-id", "turnId": "ct"});
        assert_eq!(snapshot.error("r1", None, Some(ROOT)).0, "corrupt-session");
        snapshot.records.remove(CHILD);
        snapshot.call("old", "t1", ROOT, "root-id", "failed", 2);
        snapshot.turn("recovered", "r1");
        snapshot.conversation(ROOT, "recovered-id", "recovered");
        snapshot.records.remove("request:t1");
        assert_eq!(
            snapshot.error("r1", None, Some(ROOT)).0,
            "corrupt-session",
            "missing frozen owner must not hide old calls after recovery"
        );
    }

    #[test]
    fn facts_recovery_requires_unambiguous_original_lifecycle_witness() {
        let mut snapshot = program("workflow");
        snapshot.call("old", "t1", ROOT, "root-id", "failed", 2);
        snapshot.turn("recovered", "r1");
        snapshot.conversation(ROOT, "recovered-id", "recovered");
        assert_eq!(
            snapshot.view("r1", None, Some(ROOT))["items"][0]["conversationId"],
            "root-id"
        );
        snapshot.put(
            "message:impostor:1",
            json!({"index": 1, "turnId": "t1", "role": "user"}),
        );
        assert_eq!(snapshot.error("r1", None, Some(ROOT)).0, "corrupt-session");
        snapshot.records.remove("message:impostor:1");
        snapshot.records.remove("message:root-id:1");
        assert_eq!(snapshot.error("r1", None, Some(ROOT)).0, "corrupt-session");
    }

    #[test]
    fn facts_pages_follow_utf8_call_ref_order_and_preserve_fixed_inputs() {
        let mut snapshot = interactive();
        for (index, reference) in ["é", "z", "中", "a"].into_iter().enumerate() {
            snapshot.call(reference, "t1", MAIN, "main-id", "failed", index + 2);
        }
        snapshot.order.reverse();
        let before_records = snapshot.records.clone();
        let before_order = snapshot.order.clone();
        let first = snapshot
            .page("r1", Some("main-id"), None, 0, 2, false)
            .unwrap();
        let second = snapshot
            .page("r1", Some("main-id"), None, 2, 2, false)
            .unwrap();
        assert_eq!(first["items"][0]["callRef"], "a");
        assert_eq!(first["items"][1]["callRef"], "z");
        assert_eq!(first["nextCursor"], 2);
        assert_eq!(second["items"][0]["callRef"], "é");
        assert_eq!(second["items"][1]["callRef"], "中");
        assert!(second["nextCursor"].is_null());
        assert_eq!(snapshot.records, before_records);
        assert_eq!(snapshot.order, before_order);
        assert!(snapshot.runtime.active_tool_calls.is_empty());
    }
}
